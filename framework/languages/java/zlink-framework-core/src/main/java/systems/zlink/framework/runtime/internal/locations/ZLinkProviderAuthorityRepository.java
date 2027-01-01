package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.locations.ZLinkSpotTypeCapacity;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Implements Framework-owned authority records over the opaque provider SPI. */
final class ZLinkProviderAuthorityRepository {
    private static final int AUTHORITY_RECORD_VERSION = 1;
    private static final String FIELD_RECORD_VERSION = "recordVersion";
    private static final String OWNER_TRANSITION_PRESERVE = "preserve";
    private static final String OWNER_TRANSITION_NEW_OWNER = "newOwner";
    private static final ObjectMapper CANONICAL_JSON = new ObjectMapper();
    private static final String AGGREGATE_PREFIX = "zlink:v11:aggregate:";
    private static final String GENERATION_NAMESPACE = "zlink:v12:";
    private static final String OBJECT_COUNTER_PREFIX = GENERATION_NAMESPACE + "object-counter\0";
    private static final String AUTHORITY_OWNER_COUNTER_PREFIX =
            GENERATION_NAMESPACE + "authority-owner-counter\0";
    private static final byte AGGREGATE_STAGING = 0;
    static final byte AGGREGATE_PREPARED = 1;
    static final byte AGGREGATE_COMMITTED = 2;
    private static final byte AGGREGATE_ABORTED = 3;
    private static final Duration AGGREGATE_PREPARE_RETRY_WINDOW = Duration.ofSeconds(5);
    private final ZLinkLocationStore provider;
    private final ZLinkAuthorityIsolation isolation;
    private final java.util.concurrent.ConcurrentHashMap<
                    ZLinkMeshNodeDescriptorKey, CapacityMetricSource>
            capacityMetrics = new java.util.concurrent.ConcurrentHashMap<>();

    private volatile boolean capacityObservationRegistered;

    ZLinkRuntimeMetrics.Registration registerCapacityObservation() {
        capacityObservationRegistered = true;
        return () -> {
            capacityObservationRegistered = false;
            capacityMetrics.keySet().forEach(this::removeCapacityMetrics);
            capacityMetrics.clear();
        };
    }

    void registerCapacityMetrics(ZLinkMeshNodeDescriptor descriptor) {
        if (!capacityObservationRegistered) return;
        var key = new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid());
        capacityMetrics.compute(
                key,
                (ignored, source) -> {
                    if (source == null) return new CapacityMetricSource(descriptor);
                    source.descriptor = descriptor;
                    return source;
                });
    }

    CompletionStage<Void> refreshCapacityMetrics(ZLinkMeshNodeDescriptorKey descriptor) {
        if (!capacityMetrics.containsKey(descriptor)) return completed(null);
        return readCapacityProjection(descriptor, () -> false).thenAccept(ignored -> {});
    }

    CompletionStage<ZLinkMeshNodeDescriptor> projectCapacity(
            ZLinkMeshNodeDescriptor descriptor, ZLinkStoreCancellation.Admission cancellation) {
        var key = new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid());
        return readCapacityProjection(key, cancellation)
                .thenApply(
                        counts -> {
                            var configured = descriptor.capacity();
                            var projected =
                                    new ZLinkPlacementCapacity(
                                            capacityUsage(
                                                    key,
                                                    counts,
                                                    "actors",
                                                    configured.actors().limit()),
                                            capacityUsage(
                                                    key,
                                                    counts,
                                                    "spots",
                                                    configured.spots().limit()),
                                            configured.spotTypes().stream()
                                                    .map(
                                                            type ->
                                                                    new ZLinkSpotTypeCapacity(
                                                                            type.objectKind(),
                                                                            type.stableType(),
                                                                            capacityUsage(
                                                                                    key,
                                                                                    counts,
                                                                                    ZLinkCapacityCounters
                                                                                            .spotType(
                                                                                                    type
                                                                                                            .objectKind(),
                                                                                                    type
                                                                                                            .stableType()),
                                                                                    type.usage()
                                                                                            .limit())))
                                                    .toList());
                            return new ZLinkMeshNodeDescriptor(
                                    descriptor.meshName(),
                                    descriptor.rid(),
                                    descriptor.lifecycleGeneration(),
                                    descriptor.descriptorRevision(),
                                    descriptor.endpoint(),
                                    descriptor.channelWeights(),
                                    descriptor.applicationVersion(),
                                    descriptor.objectCapabilities(),
                                    descriptor.objectRole(),
                                    descriptor.entrySpotId(),
                                    descriptor.placementWeight(),
                                    projected,
                                    descriptor.activationConcurrency(),
                                    descriptor.maintenanceWave(),
                                    descriptor.state(),
                                    descriptor.securityIdentity(),
                                    descriptor.ownerId(),
                                    descriptor.leaseGeneration(),
                                    descriptor.updatedAt());
                        });
    }

    private static ZLinkCapacityUsage capacityUsage(
            ZLinkMeshNodeDescriptorKey key,
            Map<ZLinkStoreKey, Long> counts,
            String dimension,
            int limit) {
        return new ZLinkCapacityUsage(
                Math.toIntExact(
                        counts.getOrDefault(
                                ZLinkCapacityCounters.key(key, dimension, "active"), 0L)),
                Math.toIntExact(
                        counts.getOrDefault(
                                ZLinkCapacityCounters.key(key, dimension, "pending"), 0L)),
                limit);
    }

    private CompletionStage<Map<ZLinkStoreKey, Long>> readCapacityProjection(
            ZLinkMeshNodeDescriptorKey key, ZLinkStoreCancellation.Admission cancellation) {
        return readCapacityPage(
                        ZLinkCapacityCounters.prefix(key), null, new HashMap<>(), cancellation)
                .thenApply(
                        counts -> {
                            capacityMetrics.computeIfPresent(
                                    key,
                                    (ignored, source) -> {
                                        boolean firstConfirmation = source.current == null;
                                        source.current = counts;
                                        if (firstConfirmation) source.register(key);
                                        return source;
                                    });
                            return counts;
                        });
    }

    private CompletionStage<Map<ZLinkStoreKey, Long>> readCapacityPage(
            String prefix,
            ZLinkStoreScanCursor cursor,
            Map<ZLinkStoreKey, Long> counts,
            ZLinkStoreCancellation.Admission cancellation) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                prefix, cursor, ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (cancellation.isCancellationRequested()) {
                                return CompletableFuture.failedFuture(new CancellationException());
                            }
                            if (result instanceof ZLinkStoreScanExpired) {
                                return CompletableFuture.completedFuture(null)
                                        .thenComposeAsync(
                                                ignored ->
                                                        readCapacityPage(
                                                                prefix,
                                                                null,
                                                                new HashMap<>(),
                                                                cancellation),
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            }
                            var page = ((ZLinkStoreScanPageResult) result).value();
                            page.items()
                                    .forEach(
                                            item ->
                                                    counts.put(
                                                            item.key(),
                                                            decodeCapacityCount(
                                                                    item.value().bytes())));
                            return page.nextCursor() == null
                                    ? completed(counts)
                                    : readCapacityPage(
                                            prefix, page.nextCursor(), counts, cancellation);
                        });
    }

    private static long decodeCapacityCount(byte[] bytes) {
        try {
            return ZLinkLocationStoreFormat.decodeCounter(bytes);
        } catch (NumberFormatException failure) {
            throw new IllegalStateException("Location Store capacity counter is invalid", failure);
        }
    }

    void removeCapacityMetrics(ZLinkMeshNodeDescriptorKey descriptor) {
        capacityMetrics.computeIfPresent(
                descriptor,
                (ignored, source) -> {
                    source.close();
                    return null;
                });
    }

    private final class CapacityMetricSource {
        private volatile ZLinkMeshNodeDescriptor descriptor;
        private volatile Map<ZLinkStoreKey, Long> current;
        private final List<ZLinkRuntimeMetrics.Registration> registrations = new ArrayList<>();

        CapacityMetricSource(ZLinkMeshNodeDescriptor descriptor) {
            this.descriptor = descriptor;
        }

        private void register(ZLinkMeshNodeDescriptorKey key) {
            var actors =
                    Map.of(
                            ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                            descriptor.meshName(),
                            ZLinkRuntimeMetrics.Tag.CAPACITY_SCOPE.wire(),
                            "actor");
            var spots =
                    Map.of(
                            ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                            descriptor.meshName(),
                            ZLinkRuntimeMetrics.Tag.CAPACITY_SCOPE.wire(),
                            "spot");
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_ACTIVE,
                    actors,
                    counter(key, "actors", "active"));
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_RESERVED,
                    actors,
                    counter(key, "actors", "pending"));
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_LIMIT,
                    actors,
                    () -> descriptor.capacity().actors().limit());
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_ACTIVE,
                    spots,
                    counter(key, "spots", "active"));
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_RESERVED,
                    spots,
                    counter(key, "spots", "pending"));
            observe(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                            .OBJECT_CAPACITY_LIMIT,
                    spots,
                    () -> descriptor.capacity().spots().limit());
            for (var type : descriptor.capacity().spotTypes()) {
                String kind =
                        type.objectKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT
                                ? ZLinkRuntimeMetrics.SpotKind.INSTANCE.wire()
                                : ZLinkRuntimeMetrics.SpotKind.USER.wire();
                String dimension =
                        ZLinkCapacityCounters.spotType(type.objectKind(), type.stableType());
                var tags =
                        Map.of(
                                ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                                descriptor.meshName(),
                                ZLinkRuntimeMetrics.Tag.SPOT_KIND.wire(),
                                kind,
                                ZLinkRuntimeMetrics.Tag.STABLE_TYPE.wire(),
                                type.stableType());
                observe(
                        systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                                .SPOT_TYPE_CAPACITY_ACTIVE,
                        tags,
                        counter(key, dimension, "active"));
                observe(
                        systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                                .SPOT_TYPE_CAPACITY_RESERVED,
                        tags,
                        counter(key, dimension, "pending"));
                observe(
                        systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric
                                .SPOT_TYPE_CAPACITY_LIMIT,
                        tags,
                        () -> type.usage().limit());
            }
        }

        private java.util.function.LongSupplier counter(
                ZLinkMeshNodeDescriptorKey descriptorKey, String dimension, String state) {
            ZLinkStoreKey key = ZLinkCapacityCounters.key(descriptorKey, dimension, state);
            return () -> current.getOrDefault(key, 0L);
        }

        private void observe(
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric metric,
                Map<String, String> tags,
                java.util.function.LongSupplier value) {
            registrations.add(
                    systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics
                            .registerObservable(metric, tags, value));
        }

        private void close() {
            registrations.forEach(ZLinkRuntimeMetrics.Registration::close);
            registrations.clear();
        }
    }

    private final ZLinkProviderDescriptorRepository descriptors;
    private final ZLinkAggregateInventoryStore aggregateInventory;
    private final ZLinkOwnerLeaseWaitTracker ownerLeaseWait;
    // Null when no host writes through this repository.
    private final ZLinkWriterLease writer;

    ZLinkProviderAuthorityRepository(ZLinkLocationStore provider) {
        this(
                provider,
                new ZLinkProviderDescriptorRepository(provider),
                new ZLinkOwnerLeaseWaitTracker(System::nanoTime, Duration.ZERO));
    }

    ZLinkProviderAuthorityRepository(
            ZLinkLocationStore provider, ZLinkProviderDescriptorRepository descriptors) {
        this(
                provider,
                descriptors,
                new ZLinkOwnerLeaseWaitTracker(System::nanoTime, Duration.ZERO));
    }

    ZLinkProviderAuthorityRepository(
            ZLinkLocationStore provider,
            ZLinkProviderDescriptorRepository descriptors,
            ZLinkOwnerLeaseWaitTracker ownerLeaseWait) {
        this(provider, descriptors, ownerLeaseWait, null);
    }

    ZLinkProviderAuthorityRepository(
            ZLinkLocationStore provider,
            ZLinkProviderDescriptorRepository descriptors,
            ZLinkOwnerLeaseWaitTracker ownerLeaseWait,
            ZLinkWriterLease writer) {
        this.provider = Objects.requireNonNull(provider, "provider");
        this.isolation = new ZLinkAuthorityIsolation(provider);
        this.descriptors = Objects.requireNonNull(descriptors, "descriptors");
        this.aggregateInventory = new ZLinkAggregateInventoryStore(provider, writer);
        this.ownerLeaseWait = Objects.requireNonNull(ownerLeaseWait, "ownerLeaseWait");
        this.writer = writer;
    }

    CompletionStage<ZLinkAuthorityReadResult> read(
            String key, ZLinkStoreCancellation cancellation) {
        requireKey(key);
        ZLinkStoreKey rowKey = authorityKey(key);
        var opaqueCancellation = adapt(cancellation);
        return readAuthority(rowKey, opaqueCancellation)
                .thenCombine(
                        isolation.requireVisible(key, opaqueCancellation),
                        (result, ignored) -> result)
                .thenCompose(result -> projectRead(rowKey, result, opaqueCancellation));
    }

    CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
            String key,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            ZLinkStoreCancellation cancellation) {
        requireKey(key);
        Objects.requireNonNull(expectation, "expectation");
        Objects.requireNonNull(mutation, "mutation");
        var opaqueCancellation = adapt(cancellation);
        ZLinkStoreKey rowKey = authorityKey(key);
        if (expectation instanceof ZLinkAuthorityExpectFound expected
                && expected.known() != null
                && expected.known().aggregateGeneration() == 0) {
            var known = expected.known();
            var version = new ZLinkStoreVersion(known.storeVersion());
            var current =
                    new AuthorityRecord(
                            known.payload(),
                            known.objectGeneration(),
                            known.authorityOwnerGeneration(),
                            known.ownerId(),
                            known.ownerLeaseGeneration(),
                            known.allocation(),
                            known.pendingCreation(),
                            null,
                            null,
                            known.relocation(),
                            known.decodedAuthority());
            return compareExchangeLoaded(
                    key,
                    rowKey,
                    version,
                    current,
                    known,
                    expected,
                    mutation,
                    true,
                    cancellation,
                    opaqueCancellation);
        }
        return readAuthority(rowKey, opaqueCancellation)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(missingAuthority(read))
                                        .thenApply(visible -> new ZLinkAuthorityConflict(visible));
                            }
                            AuthorityRecord current = exact.record();
                            if (current.aggregate() != null) {
                                return updatePreparedSource(
                                        rowKey,
                                        found,
                                        current,
                                        expectation,
                                        mutation,
                                        opaqueCancellation);
                            }
                            var currentSnapshot =
                                    snapshot(
                                            current,
                                            found.value().version().value(),
                                            found.value().storeNow());
                            return compareExchangeLoaded(
                                    key,
                                    rowKey,
                                    found.value().version(),
                                    current,
                                    currentSnapshot,
                                    expectation,
                                    mutation,
                                    false,
                                    cancellation,
                                    opaqueCancellation);
                        });
    }

    private CompletionStage<ZLinkAuthorityWriteResult> compareExchangeLoaded(
            String key,
            ZLinkStoreKey rowKey,
            ZLinkStoreVersion version,
            AuthorityRecord current,
            ZLinkAuthoritySnapshot currentSnapshot,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            boolean fromKnown,
            ZLinkStoreCancellation cancellation,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation opaqueCancellation) {
        if (!(mutation instanceof ZLinkAuthorityRestore)
                && current.allocation().state() != ZLinkPlacementAllocationState.ACTIVE) {
            return fromKnown
                    ? readAuthorityConflict(
                            rowKey, ZLinkFrameworkErrorKind.UNAVAILABLE, opaqueCancellation)
                    : completed(
                            new ZLinkAuthorityConflict(
                                    currentSnapshot, ZLinkFrameworkErrorKind.UNAVAILABLE));
        }
        if (!(expectation instanceof ZLinkAuthorityExpectFound expected)
                || !version.value().equals(expected.storeVersion())) {
            return completed(new ZLinkAuthorityConflict(currentSnapshot));
        }
        List<ZLinkStoreCondition> conditions = new ArrayList<>();
        conditions.add(new ZLinkStoreVersionCondition(rowKey, version));
        if (mutation instanceof ZLinkAuthorityNewOwner move) {
            return moveStandaloneActor(
                    key,
                    rowKey,
                    null,
                    current,
                    currentSnapshot,
                    move,
                    conditions,
                    opaqueCancellation);
        }
        if (mutation instanceof ZLinkAuthorityDelete) {
            var descriptor = current.allocation().descriptor();
            var descriptorKey =
                    ZLinkProviderDescriptorRepository.meshKey(
                            descriptor.meshName(), descriptor.rid());
            return readConditioned(descriptorKey, conditions, opaqueCancellation)
                    .thenCompose(
                            ignored -> requireLiveOwner(current, conditions, opaqueCancellation))
                    .thenCompose(
                            live -> {
                                if (!live) {
                                    return readAuthorityConflict(rowKey, opaqueCancellation);
                                }
                                var deltas = new ZLinkCapacityCounters();
                                var allocation = current.allocation();
                                deltas.change(
                                        allocation.descriptor(),
                                        allocation.capacityBundle(),
                                        0,
                                        -1);
                                List<ZLinkStoreMutation> mutations = new ArrayList<>();
                                mutations.add(new ZLinkStoreDelete(rowKey));
                                deltas.appendTo(mutations);
                                return writeAuthority(
                                        rowKey,
                                        currentSnapshot,
                                        null,
                                        conditions,
                                        mutations,
                                        cancellation,
                                        key,
                                        mutation);
                            });
        }
        if (mutation instanceof ZLinkAuthorityRestore restore) {
            if (!current.ownerId().equals(restore.expectedOwner().ownerId())
                    || current.ownerLeaseGeneration()
                            != restore.expectedOwner().leaseGeneration()) {
                return fromKnown
                        ? readAuthorityConflict(rowKey, opaqueCancellation)
                        : completed(new ZLinkAuthorityConflict(currentSnapshot));
            }
            AuthorityRecord next = current.withPayload(restore.payload());
            return put(
                    rowKey,
                    currentSnapshot,
                    next,
                    conditions,
                    cancellation,
                    key,
                    mutation,
                    fromKnown);
        }
        byte[] reincarnatePayload = ZLinkAuthorityMutation.reincarnatePayload(mutation);
        ZLinkLocationOwnerToken owner =
                new ZLinkLocationOwnerToken(current.ownerId(), current.ownerLeaseGeneration());
        return requireLiveOwner(owner, conditions, opaqueCancellation)
                .thenCompose(
                        live -> {
                            if (!live) {
                                return readAuthorityConflict(
                                        rowKey,
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        opaqueCancellation);
                            }
                            if (reincarnatePayload != null) {
                                return nextPair(key, conditions, opaqueCancellation)
                                        .thenCompose(
                                                counters -> {
                                                    if (counters.exhausted()) {
                                                        return completed(
                                                                new ZLinkAuthorityGenerationExhausted());
                                                    }
                                                    AuthorityRecord next =
                                                            new AuthorityRecord(
                                                                    reincarnatePayload,
                                                                    counters.objectGeneration(),
                                                                    counters.ownerGeneration(),
                                                                    current.ownerId(),
                                                                    current.ownerLeaseGeneration(),
                                                                    current.allocation(),
                                                                    current.pendingCreation());
                                                    List<ZLinkStoreMutation> mutations =
                                                            new ArrayList<>(counters.mutations());
                                                    mutations.add(
                                                            new ZLinkStorePut(
                                                                    rowKey, encode(next), null));
                                                    return writeAuthority(
                                                            rowKey,
                                                            currentSnapshot,
                                                            next,
                                                            conditions,
                                                            mutations,
                                                            cancellation,
                                                            key,
                                                            mutation);
                                                });
                            }
                            return put(
                                    rowKey,
                                    currentSnapshot,
                                    current.withPayload(((ZLinkAuthorityPut) mutation).payload())
                                            .withRelocation(
                                                    ((ZLinkAuthorityPut) mutation)
                                                                    .replaceRelocation()
                                                            ? ((ZLinkAuthorityPut) mutation)
                                                                    .relocation()
                                                            : current.relocation()),
                                    conditions,
                                    cancellation,
                                    key,
                                    mutation,
                                    fromKnown);
                        });
    }

    private CompletionStage<ZLinkAuthorityWriteResult> moveStandaloneActor(
            String key,
            ZLinkStoreKey rowKey,
            ZLinkStoreReadFound found,
            AuthorityRecord current,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAuthorityNewOwner move,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (!move.matches(snapshot)) {
            return found == null
                    ? readAuthorityConflict(rowKey, cancellation)
                    : completed(new ZLinkAuthorityConflict(snapshot));
        }
        var target = move.targetDescriptor();
        var allocation = current.allocation();
        // The descriptor supplies capacity limits; its version is not a commit fence.
        var descriptorConditions = new ArrayList<ZLinkStoreCondition>();
        var targetLeaseConditions = new ArrayList<ZLinkStoreCondition>();
        var spotConditions = new ArrayList<ZLinkStoreCondition>();
        var counterConditions = new ArrayList<ZLinkStoreCondition>();
        var previousActor = current.decodedAuthority().actor();
        var targetActor = new ZLinkActorAuthorityPayloadCodec().decode(move.payload());
        boolean needsSpotMembershipCheck =
                targetActor.isPresent()
                        && targetActor.get().currentSpotKind()
                                == systems.zlink.framework.spots.ZLinkSpotKind.USER.value()
                        && !(previousActor != null
                                && previousActor.state()
                                        == ZLinkActorAuthorityPayloadCodec.State.READY
                                && previousActor.currentSpotKind()
                                        == targetActor.get().currentSpotKind()
                                && previousActor
                                        .currentSpotId()
                                        .equals(targetActor.get().currentSpotId())
                                && previousActor.currentSpotGeneration()
                                        == targetActor.get().currentSpotGeneration());
        var descriptorRead =
                descriptors
                        .readMeshNode(target, descriptorConditions, cancellation)
                        .toCompletableFuture();
        var liveRead =
                requireLiveOwner(move.targetOwner(), targetLeaseConditions, cancellation)
                        .toCompletableFuture();
        var spotKey =
                needsSpotMembershipCheck
                        ? authorityKey(
                                ZLinkAuthorityKeyCodec.spot(targetActor.get().currentSpotId()))
                        : null;
        var spotRawRead =
                needsSpotMembershipCheck
                        ? provider.read(spotKey, cancellation).toCompletableFuture()
                        : CompletableFuture.<ZLinkStoreReadResult>completedFuture(null);
        var generationRead =
                nextAuthorityOwner(key, counterConditions, cancellation).toCompletableFuture();
        var isolationRead =
                needsSpotMembershipCheck
                        ? isolation.snapshot(cancellation).toCompletableFuture()
                        : CompletableFuture.<ZLinkAuthorityIsolation.Snapshot>completedFuture(null);
        return CompletableFuture.allOf(
                        descriptorRead, liveRead, spotRawRead, generationRead, isolationRead)
                .<CompletionStage<ZLinkAuthorityWriteResult>>handle(
                        (ignored, allError) -> {
                            if (descriptorRead.isCompletedExceptionally()) {
                                return failed(unwrapFutureFailure(descriptorRead));
                            }
                            var descriptor = descriptorRead.join();
                            if (descriptor.isEmpty()
                                    || (!allocation.descriptor().equals(target)
                                            && !ZLinkCapacityCounters.requireRoom(
                                                    descriptor.get(),
                                                    target,
                                                    allocation.capacityBundle(),
                                                    conditions))) {
                                return found == null
                                        ? readAuthorityConflict(rowKey, cancellation)
                                        : completed(new ZLinkAuthorityConflict(snapshot));
                            }
                            if (liveRead.isCompletedExceptionally()) {
                                return failed(unwrapFutureFailure(liveRead));
                            }
                            if (!liveRead.join()) {
                                return found == null
                                        ? readAuthorityConflict(rowKey, cancellation)
                                        : completed(new ZLinkAuthorityConflict(snapshot));
                            }
                            conditions.addAll(targetLeaseConditions);
                            CompletionStage<ZLinkFrameworkErrorKind> spotStage;
                            if (!needsSpotMembershipCheck) {
                                spotStage = completed(null);
                            } else if (spotRawRead.isCompletedExceptionally()) {
                                spotStage = failed(unwrapFutureFailure(spotRawRead));
                            } else {
                                spotStage =
                                        completeReadAuthority(
                                                        spotKey,
                                                        spotRawRead.join(),
                                                        cancellation,
                                                        null)
                                                .thenCompose(
                                                        exact ->
                                                                evaluateSpotMembership(
                                                                        spotKey,
                                                                        exact,
                                                                        targetActor.get(),
                                                                        spotConditions,
                                                                        cancellation));
                            }
                            return spotStage.thenCompose(
                                    failure -> {
                                        if (failure != null) {
                                            return found == null
                                                    ? readAuthorityConflict(
                                                            rowKey, failure, cancellation)
                                                    : completed(
                                                            new ZLinkAuthorityConflict(
                                                                    snapshot, failure));
                                        }
                                        for (var condition : spotConditions) {
                                            if (condition
                                                    instanceof ZLinkStoreValueCondition value) {
                                                var prior =
                                                        conditions.stream()
                                                                .filter(
                                                                        existing ->
                                                                                existing
                                                                                                instanceof
                                                                                                ZLinkStoreValueCondition
                                                                                                        v
                                                                                        && v.key()
                                                                                                .equals(
                                                                                                        value
                                                                                                                .key()))
                                                                .map(
                                                                        existing ->
                                                                                (ZLinkStoreValueCondition)
                                                                                        existing)
                                                                .findFirst();
                                                if (prior.isPresent()) {
                                                    if (!Arrays.equals(
                                                            prior.get().expected(),
                                                            value.expected())) {
                                                        return found == null
                                                                ? readAuthorityConflict(
                                                                        rowKey,
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        cancellation)
                                                                : completed(
                                                                        new ZLinkAuthorityConflict(
                                                                                snapshot,
                                                                                ZLinkFrameworkErrorKind
                                                                                        .UNAVAILABLE));
                                                    }
                                                    continue;
                                                }
                                            }
                                            conditions.add(condition);
                                        }
                                        if (generationRead.isCompletedExceptionally()) {
                                            return failed(unwrapFutureFailure(generationRead));
                                        }
                                        var generation = generationRead.join();
                                        if (generation.exhausted()) {
                                            return completed(
                                                    new ZLinkAuthorityGenerationExhausted());
                                        }
                                        conditions.addAll(counterConditions);
                                        if (isolationRead.isCompletedExceptionally()) {
                                            return failed(unwrapFutureFailure(isolationRead));
                                        }
                                        var next =
                                                current.relocatedTo(
                                                        move.payload(),
                                                        generation.value(),
                                                        move.targetOwner(),
                                                        target,
                                                        move.targetDescriptorLifecycleGeneration());
                                        var deltas = new ZLinkCapacityCounters();
                                        deltas.moveActive(allocation, target);
                                        var mutations = new ArrayList<>(generation.mutations());
                                        deltas.appendTo(mutations);
                                        mutations.add(
                                                new ZLinkStorePut(rowKey, encode(next), null));
                                        ZLinkAggregateCommitBatch.appendReplyRows(
                                                move.prepared().relocationId(),
                                                move.targetOwner(),
                                                Set.of(key),
                                                move.acceptedReplies(),
                                                conditions,
                                                mutations);
                                        var writeRequest =
                                                new ZLinkStoreWriteRequest(conditions, mutations);
                                        var isoSnapshot = isolationRead.join();
                                        CompletionStage<ZLinkStoreWriteResult> submitted =
                                                isoSnapshot != null
                                                        ? writeGuarded(
                                                                isolation.guard(
                                                                        writeRequest, isoSnapshot),
                                                                cancellation)
                                                        : write(writeRequest, cancellation);
                                        return submitted.thenCompose(
                                                result ->
                                                        result
                                                                        instanceof
                                                                        ZLinkStoreWriteApplied
                                                                                applied
                                                                ? completed(
                                                                        stored(
                                                                                next,
                                                                                applied.putVersions()
                                                                                        .get(rowKey)
                                                                                        .value(),
                                                                                applied.storeNow()))
                                                                : readAuthorityConflict(
                                                                        rowKey, cancellation));
                                    });
                        })
                .thenCompose(stage -> stage);
    }

    private static Throwable unwrapFutureFailure(CompletableFuture<?> future) {
        try {
            future.join();
            return new IllegalStateException("Expected completed exceptionally");
        } catch (java.util.concurrent.CompletionException ex) {
            return ex.getCause() == null ? ex : ex.getCause();
        }
    }

    /**
     * Source Preserve releases the reservation. Replacing a target attempt only changes the
     * representative row, while both updates compete with commit on the marker version.
     */
    private CompletionStage<ZLinkAuthorityWriteResult> updatePreparedSource(
            ZLinkStoreKey rowKey,
            ZLinkStoreReadFound found,
            AuthorityRecord current,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        var participant = current.aggregate();
        if (!(expectation instanceof ZLinkAuthorityExpectFound expected)
                || !expected.storeVersion().equals(current.visibleStoreVersion())
                || current.allocation().state() != ZLinkPlacementAllocationState.ACTIVE
                || !(mutation instanceof ZLinkAuthorityPut put)
                || !put.replaceRelocation()
                || current.relocation() == null
                || !current.relocation().relocationId().equals(participant.aggregateId())
                || !Arrays.equals(current.payload(), put.payload())) {
            return projectRead(rowKey, found.value(), current, cancellation)
                    .thenApply(
                            visible ->
                                    new ZLinkAuthorityConflict(
                                            visible, ZLinkFrameworkErrorKind.UNAVAILABLE));
        }
        boolean preserve = current.relocation().phase("aborted").equals(put.relocation());
        if (!preserve && !current.relocation().permitsAttemptReplacement(put.relocation())) {
            return readAuthorityConflict(rowKey, cancellation);
        }
        var fence =
                new ZLinkAggregateFence(
                        participant.aggregateId(), participant.aggregateGeneration());
        var marker = aggregateKey(fence);
        return provider.read(marker, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound markerFound)) {
                                return readAuthorityConflict(rowKey, cancellation);
                            }
                            var root = aggregateRecord(markerFound.value().bytes());
                            var aggregate = decodeAggregate(root, fence);
                            if (aggregate.state() != AGGREGATE_PREPARED) {
                                return readAuthorityConflict(rowKey, cancellation);
                            }
                            var owner =
                                    new ZLinkLocationOwnerToken(
                                            current.ownerId(), current.ownerLeaseGeneration());
                            List<ZLinkStoreCondition> conditions = new ArrayList<>();
                            conditions.add(
                                    new ZLinkStoreVersionCondition(
                                            rowKey, found.value().version()));
                            conditions.add(
                                    new ZLinkStoreVersionCondition(
                                            marker, markerFound.value().version()));
                            var representative =
                                    preserve
                                            ? completed(true)
                                            : recoverMissingAggregateInventory(
                                                            aggregateInventory
                                                                    .representativeIndex(
                                                                            fence,
                                                                            aggregate
                                                                                    .participantCount(),
                                                                            aggregate
                                                                                    .inventoryDigest(),
                                                                            cancellation)
                                                                    .thenApply(
                                                                            index ->
                                                                                    index
                                                                                            == participant
                                                                                                    .index()),
                                                            fence,
                                                            marker,
                                                            markerFound.value().version(),
                                                            AGGREGATE_PREPARED,
                                                            rowKey,
                                                            found.value().version(),
                                                            false,
                                                            cancellation)
                                                    .thenApply(result -> result.orElse(false));
                            return representative
                                    .thenCompose(
                                            matches ->
                                                    matches
                                                            ? requireLiveOwner(
                                                                    owner, conditions, cancellation)
                                                            : completed(false))
                                    .thenCompose(
                                            live -> {
                                                if (!live) {
                                                    return readAuthorityConflict(
                                                            rowKey, cancellation);
                                                }
                                                var updated =
                                                        current.withRelocation(put.relocation());
                                                var next =
                                                        preserve
                                                                ? updated.withAggregate(null, null)
                                                                : updated;
                                                List<ZLinkStoreMutation> mutations =
                                                        new ArrayList<>();
                                                mutations.add(
                                                        new ZLinkStorePut(
                                                                rowKey, encode(next), null));
                                                if (preserve) {
                                                    mutations.add(
                                                            new ZLinkStorePut(
                                                                    marker,
                                                                    ZLinkAggregateInventoryStore
                                                                            .canonical(
                                                                                    root.put(
                                                                                            "state",
                                                                                            "aborted")),
                                                                    null));
                                                    releasePreparedCapacity(aggregate, mutations);
                                                }
                                                return writeStoredAggregate(
                                                                fence,
                                                                aggregate,
                                                                markerFound.value().version(),
                                                                new ZLinkStoreWriteRequest(
                                                                        conditions, mutations),
                                                                cancellation)
                                                        .thenCompose(
                                                                result -> {
                                                                    if (result
                                                                            instanceof
                                                                            ZLinkStoreWriteApplied
                                                                                    applied) {
                                                                        var version =
                                                                                applied.putVersions()
                                                                                        .get(
                                                                                                rowKey);
                                                                        return completed(
                                                                                stored(
                                                                                        next,
                                                                                        preserve
                                                                                                ? version
                                                                                                        .value()
                                                                                                : next
                                                                                                        .visibleStoreVersion(),
                                                                                        applied
                                                                                                .storeNow()));
                                                                    }
                                                                    return readAuthorityConflict(
                                                                            rowKey, cancellation);
                                                                });
                                            });
                        });
    }

    private CompletionStage<ZLinkAuthorityWriteResult> readAuthorityConflict(
            ZLinkStoreKey rowKey,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readAuthorityConflict(rowKey, null, cancellation);
    }

    private CompletionStage<ZLinkAuthorityWriteResult> readAuthorityConflict(
            ZLinkStoreKey rowKey,
            ZLinkFrameworkErrorKind failureKind,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readAuthority(rowKey, cancellation)
                .thenCompose(read -> projectRead(rowKey, read, cancellation))
                .thenApply(
                        current ->
                                failureKind == null
                                        ? new ZLinkAuthorityConflict(current)
                                        : new ZLinkAuthorityConflict(current, failureKind));
    }

    private static boolean descriptorMatchesTarget(
            ZLinkMeshNodeDescriptor descriptor,
            ZLinkMeshNodeDescriptorKey key,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner) {
        return descriptor.meshName().equals(key.meshName())
                && descriptor.rid().equals(key.rid())
                && descriptor.lifecycleGeneration() == lifecycleGeneration
                && descriptor.ownerId().equals(owner.ownerId())
                && descriptor.leaseGeneration() == owner.leaseGeneration();
    }

    private static boolean descriptorAdmits(
            ZLinkMeshNodeDescriptor descriptor, ZLinkObjectReservationRequest request) {
        return descriptorMatchesTarget(
                        descriptor,
                        request.targetDescriptor(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetOwner())
                && descriptor.state() == ZLinkFrameworkRuntimeState.SERVING
                && descriptor.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                && descriptor.placementWeight() > 0
                && descriptor.objectCapabilities().stream()
                        .anyMatch(
                                capability ->
                                        capability.objectKind() == request.objectKind()
                                                && capability
                                                        .stableType()
                                                        .equals(request.stableType()))
                && bundleMatchesObject(
                        request.capacityBundle(), request.objectKind(), request.stableType());
    }

    private static boolean bundleMatchesObject(
            ZLinkPlacementCapacityBundle bundle,
            ZLinkPlacementObjectKind objectKind,
            String stableType) {
        if (objectKind == ZLinkPlacementObjectKind.ACTOR) {
            return bundle.actorSlots() > 0
                    && bundle.spotSlots() == 0
                    && bundle.spotType().isEmpty();
        }
        return bundle.actorSlots() == 0
                && bundle.spotSlots() > 0
                && bundle.spotType().isPresent()
                && bundle.spotType().orElseThrow().objectKind() == objectKind
                && bundle.spotType().orElseThrow().stableType().equals(stableType);
    }

    CompletionStage<ZLinkAuthorityScanResult> list(
            String prefix,
            Optional<ZLinkAuthorityScanCursor> cursor,
            int limit,
            ZLinkStoreCancellation cancellation) {
        if (limit <= 0) {
            throw new IllegalArgumentException("authority scan limit must be positive");
        }
        ZLinkStoreScanCursor providerCursor =
                cursor.map(value -> new ZLinkStoreScanCursor(value.encoded())).orElse(null);
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                authorityScanPrefix(prefix), providerCursor, limit),
                        adapt(cancellation))
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                return completed(new ZLinkAuthorityScanExpired());
                            }
                            ZLinkStoreScanPage page = ((ZLinkStoreScanPageResult) result).value();
                            List<ZLinkAuthorityEntry> items = new ArrayList<>();
                            CompletionStage<Void> visible = CompletableFuture.completedFuture(null);
                            for (ZLinkStoreScanItem item : page.items()) {
                                String authorityKey = decodeScannedAuthorityKey(item.key());
                                if (authorityKey == null || !authorityKey.startsWith(prefix)) {
                                    continue;
                                }
                                AuthorityRecord record = decodeScannedAuthority(item);
                                if (record == null) {
                                    visible =
                                            visible.thenCompose(
                                                    ignored ->
                                                            confirmScanFailure(
                                                                    item, adapt(cancellation)));
                                    continue;
                                }
                                visible =
                                        visible.thenCompose(
                                                ignored ->
                                                        projectRead(
                                                                        item.key(),
                                                                        item.value(),
                                                                        record,
                                                                        adapt(cancellation))
                                                                .thenAccept(
                                                                        read -> {
                                                                            // Deleted after the
                                                                            // scan.
                                                                            if (read
                                                                                    instanceof
                                                                                    ZLinkAuthoritySnapshot
                                                                                            snapshot) {
                                                                                items.add(
                                                                                        new ZLinkAuthorityEntry(
                                                                                                authorityKey,
                                                                                                snapshot));
                                                                            }
                                                                        })
                                                                .exceptionallyCompose(
                                                                        failure ->
                                                                                isDataLost(failure)
                                                                                        ? skipIfIsolated(
                                                                                                authorityKey,
                                                                                                failure,
                                                                                                adapt(
                                                                                                        cancellation))
                                                                                        : failed(
                                                                                                failure)));
                            }
                            return visible.thenApply(
                                    ignored ->
                                            new ZLinkAuthorityPage(
                                                    List.copyOf(items),
                                                    page.nextCursor() == null
                                                            ? Optional.empty()
                                                            : Optional.of(
                                                                    new ZLinkAuthorityScanCursor(
                                                                            page.nextCursor()
                                                                                    .value()))));
                        });
    }

    CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request, ZLinkStoreCancellation cancellation) {
        return reserve(request, cancellation, UUID.randomUUID().toString());
    }

    CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationVersion) {
        if (reservationVersion == null || reservationVersion.isBlank()) {
            throw new IllegalArgumentException("reservationId must not be blank");
        }
        return reserve(request, cancellation, reservationVersion, null, () -> false);
    }

    CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationVersion,
            java.util.function.BooleanSupplier stopRetry) {
        if (reservationVersion == null || reservationVersion.isBlank()) {
            throw new IllegalArgumentException("reservationId must not be blank");
        }
        return reserve(request, cancellation, reservationVersion, null, stopRetry);
    }

    private CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationVersion,
            String reclaimVersion,
            java.util.function.BooleanSupplier stopRetry) {
        if (stopRetry.getAsBoolean() || cancellation.isCancellationRequested()) {
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CancellationException("Reservation retry stopped"));
        }
        Objects.requireNonNull(request, "request");
        var opaqueCancellation = adapt(cancellation);
        ZLinkStoreKey key = authorityKey(request.authorityKey());
        CompletionStage<ZLinkCreationTerminalReadResult> terminalCheck =
                request.creationOperation() == null
                        ? completed(new ZLinkCreationTerminalMissing())
                        : readCreationTerminal(request.creationOperation(), cancellation);
        return terminalCheck.thenCompose(
                terminal -> {
                    if (terminal instanceof ZLinkCreationTerminalFound found) {
                        return completed(
                                new ZLinkObjectOperationCompleted(found.terminalEnvelope()));
                    }
                    return readAuthority(key, opaqueCancellation)
                            .thenCompose(
                                    exact ->
                                            reserveAfterAuthorityRead(
                                                    request,
                                                    cancellation,
                                                    reservationVersion,
                                                    reclaimVersion,
                                                    opaqueCancellation,
                                                    key,
                                                    exact,
                                                    stopRetry));
                });
    }

    private CompletionStage<ZLinkObjectReserveResult> reserveAfterAuthorityRead(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            String reservationVersion,
            String reclaimVersion,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation opaqueCancellation,
            ZLinkStoreKey key,
            ExactAuthority exact,
            java.util.function.BooleanSupplier stopRetry) {
        var read = exact.raw();
        if (read instanceof ZLinkStoreReadFound found) {
            AuthorityRecord record = exact.record();
            ZLinkAuthoritySnapshot current =
                    snapshot(record, found.value().version().value(), found.value().storeNow());
            if (current.allocation().objectKind() != request.objectKind()
                    || !current.allocation().stableType().equals(request.stableType()))
                return completed(new ZLinkObjectTypeMismatch(current));
            if (reclaimVersion != null && !current.storeVersion().equals(reclaimVersion))
                return completed(new ZLinkObjectConflict(current));
            return tryReclaimStaleAuthority(
                            key, found, record, opaqueCancellation, null, null, null)
                    .thenCompose(
                            reclaim -> {
                                if ((reclaim == StaleAuthorityReclaim.RECLAIMED
                                                || reclaim == StaleAuthorityReclaim.CONFLICT)
                                        && (stopRetry.getAsBoolean()
                                                || cancellation.isCancellationRequested()))
                                    return CompletableFuture.failedFuture(
                                            new java.util.concurrent.CancellationException(
                                                    "Reservation retry stopped"));
                                return switch (reclaim) {
                                    case RECLAIMED ->
                                            reserve(
                                                    request,
                                                    cancellation,
                                                    reservationVersion,
                                                    null,
                                                    stopRetry);
                                    case CONFLICT ->
                                            reserve(
                                                    request,
                                                    cancellation,
                                                    reservationVersion,
                                                    current.storeVersion(),
                                                    stopRetry);
                                    case RECOVERY_REQUIRED ->
                                            completed(new ZLinkObjectConflict(current));
                                    case OWNER_LIVE, NOT_RECLAIMABLE ->
                                            reserveExisting(
                                                    key, exact, current, opaqueCancellation);
                                };
                            });
        }
        if (reclaimVersion != null)
            return completed(new ZLinkObjectConflict(missingAuthority(read)));
        List<ZLinkStoreCondition> conditions = new ArrayList<>();
        conditions.add(new ZLinkStoreMissingCondition(key));
        if (request.creationOperation() != null) {
            conditions.add(
                    new ZLinkStoreMissingCondition(
                            creationTerminalKey(request.creationOperation())));
        }
        return requireLiveOwner(request.targetOwner(), conditions, opaqueCancellation)
                .thenCompose(
                        live ->
                                live
                                        ? requireWriter(
                                                request.targetOwner(),
                                                conditions,
                                                opaqueCancellation)
                                        : completed(false))
                .thenCompose(
                        live ->
                                live
                                        ? reserveMissing(
                                                request,
                                                cancellation,
                                                key,
                                                reservationVersion,
                                                conditions,
                                                opaqueCancellation,
                                                stopRetry)
                                        : completed(
                                                new ZLinkObjectConflict(missingAuthority(read))));
    }

    private CompletionStage<ZLinkObjectReserveResult> reserveExisting(
            ZLinkStoreKey key,
            ExactAuthority exact,
            ZLinkAuthoritySnapshot current,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        CompletionStage<ZLinkAuthorityReadResult> visible =
                exact.record().aggregate() == null
                        ? completed(current)
                        : projectRead(key, exact, cancellation);
        return visible.thenApply(
                result -> {
                    // A committed projection exposes the target without the transaction marker.
                    if (result instanceof ZLinkAuthoritySnapshot row
                            && row.aggregateGeneration() == 0
                            && row.allocation().state() == ZLinkPlacementAllocationState.ACTIVE) {
                        return new ZLinkObjectAlreadyExists(row);
                    }
                    return new ZLinkObjectConflict(result);
                });
    }

    private CompletionStage<ZLinkObjectReserveResult> reserveMissing(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            ZLinkStoreKey key,
            String reservationVersion,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation opaqueCancellation,
            java.util.function.BooleanSupplier stopRetry) {
        return descriptors
                .readMeshNode(request.targetDescriptor(), conditions, opaqueCancellation)
                .thenCompose(
                        descriptor -> {
                            if (descriptor.isEmpty()
                                    || !descriptorAdmits(descriptor.orElseThrow(), request)) {
                                return completed(
                                        new ZLinkObjectConflict(
                                                new ZLinkAuthorityMissing(Instant.now())));
                            }
                            List<ZLinkStoreMutation> mutations = new ArrayList<>();
                            if (!ZLinkCapacityCounters.reserve(
                                    descriptor.orElseThrow(),
                                    request.capacityBundle(),
                                    conditions,
                                    mutations)) {
                                return completed(
                                        new ZLinkObjectConflict(
                                                new ZLinkAuthorityMissing(Instant.now())));
                            }
                            return nextPair(request.authorityKey(), conditions, opaqueCancellation)
                                    .thenCompose(
                                            counters -> {
                                                if (counters.exhausted()) {
                                                    return completed(
                                                            new ZLinkObjectGenerationExhausted());
                                                }
                                                var allocation =
                                                        new ZLinkPlacementAllocation(
                                                                ZLinkPlacementAllocationState
                                                                        .PENDING,
                                                                request.objectKind(),
                                                                request.stableType(),
                                                                request.targetDescriptor(),
                                                                request
                                                                        .targetDescriptorLifecycleGeneration(),
                                                                request.capacityBundle());
                                                var creation =
                                                        request.describeCreation(
                                                                reservationVersion);
                                                var record =
                                                        new AuthorityRecord(
                                                                request.creatingPayload(),
                                                                counters.objectGeneration(),
                                                                counters.ownerGeneration(),
                                                                request.targetOwner().ownerId(),
                                                                request.targetOwner()
                                                                        .leaseGeneration(),
                                                                allocation,
                                                                Optional.of(creation));
                                                mutations.addAll(counters.mutations());
                                                mutations.add(
                                                        new ZLinkStorePut(
                                                                key, encode(record), null));
                                                if (stopRetry.getAsBoolean()
                                                        || cancellation.isCancellationRequested()) {
                                                    return CompletableFuture.failedFuture(
                                                            new java.util.concurrent
                                                                    .CancellationException(
                                                                    "Reservation retry stopped"));
                                                }
                                                return write(
                                                                new ZLinkStoreWriteRequest(
                                                                        conditions, mutations),
                                                                opaqueCancellation)
                                                        .thenCompose(
                                                                result -> {
                                                                    if (result
                                                                            instanceof
                                                                            ZLinkStoreWriteApplied
                                                                                    applied) {
                                                                        return completed(
                                                                                new ZLinkObjectReserved(
                                                                                        new ZLinkObjectReservation(
                                                                                                request
                                                                                                        .authorityKey(),
                                                                                                applied.putVersions()
                                                                                                        .get(
                                                                                                                key)
                                                                                                        .value(),
                                                                                                counters
                                                                                                        .objectGeneration(),
                                                                                                counters
                                                                                                        .ownerGeneration(),
                                                                                                reservationVersion,
                                                                                                request
                                                                                                        .targetDescriptor(),
                                                                                                request
                                                                                                        .targetDescriptorLifecycleGeneration(),
                                                                                                request
                                                                                                        .targetOwner())));
                                                                    }
                                                                    return resolveReserveConflict(
                                                                            request,
                                                                            cancellation,
                                                                            key,
                                                                            reservationVersion,
                                                                            conditions,
                                                                            opaqueCancellation,
                                                                            stopRetry);
                                                                });
                                            });
                        });
    }

    private CompletionStage<ZLinkObjectReserveResult> resolveReserveConflict(
            ZLinkObjectReservationRequest request,
            ZLinkStoreCancellation cancellation,
            ZLinkStoreKey key,
            String reservationVersion,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation opaqueCancellation,
            java.util.function.BooleanSupplier stopRetry) {
        // §7: read authority first, then the creation terminal record.
        return readAuthority(key, opaqueCancellation)
                .thenComposeAsync(
                        exact -> {
                            CompletionStage<ZLinkCreationTerminalReadResult> terminalCheck =
                                    request.creationOperation() == null
                                            ? completed(new ZLinkCreationTerminalMissing())
                                            : readCreationTerminal(
                                                    request.creationOperation(), cancellation);
                            return terminalCheck.thenCompose(
                                    terminal -> {
                                        if (terminal instanceof ZLinkCreationTerminalFound found) {
                                            return completed(
                                                    new ZLinkObjectOperationCompleted(
                                                            found.terminalEnvelope()));
                                        }
                                        var current = exact.raw();
                                        // The competing claim may be gone by the time the caller
                                        // sees it.
                                        // Classify this conflict using the authority observed here.
                                        if (current instanceof ZLinkStoreReadFound) {
                                            return projectRead(key, exact, opaqueCancellation)
                                                    .thenCompose(
                                                            visible ->
                                                                    visible
                                                                                    instanceof
                                                                                    ZLinkAuthorityMissing
                                                                            ? resolveReserveConflict(
                                                                                    request,
                                                                                    cancellation,
                                                                                    key,
                                                                                    reservationVersion,
                                                                                    conditions,
                                                                                    opaqueCancellation,
                                                                                    stopRetry)
                                                                            : completed(
                                                                                    new ZLinkObjectConflict(
                                                                                            visible)));
                                        }
                                        return requireLiveOwner(
                                                        request.targetOwner(),
                                                        new ArrayList<>(),
                                                        opaqueCancellation)
                                                .thenCompose(
                                                        live -> {
                                                            if (!live) {
                                                                return completed(
                                                                        new ZLinkObjectConflict(
                                                                                missingAuthority(
                                                                                        current)));
                                                            }
                                                            return capacityAvailable(
                                                                            conditions,
                                                                            opaqueCancellation)
                                                                    .thenCompose(
                                                                            available ->
                                                                                    available
                                                                                            ? reserve(
                                                                                                    request,
                                                                                                    cancellation,
                                                                                                    reservationVersion,
                                                                                                    null,
                                                                                                    stopRetry)
                                                                                            : completed(
                                                                                                    new ZLinkPlacementCapacityExhausted()));
                                                        });
                                    });
                        },
                        ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private CompletionStage<Boolean> capacityAvailable(
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        var limits =
                conditions.stream().filter(ZLinkStoreSumAtMostCondition.class::isInstance).toList();
        if (limits.isEmpty()) return completed(true);
        // Batch conflicts do not identify which condition failed. Recheck just the limits
        // atomically, without mutating capacity or any authority.
        return write(new ZLinkStoreWriteRequest(limits, List.of()), cancellation)
                .thenApply(ZLinkStoreWriteApplied.class::isInstance);
    }

    CompletionStage<Boolean> cleanupDiscarded(
            String key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken currentOwner,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(discarded, "discarded");
        Objects.requireNonNull(currentOwner, "currentOwner");
        return releaseEndedReservation(
                key, null, adapt(cancellation), null, discarded, currentOwner);
    }

    CompletionStage<Boolean> releaseEndedReservation(
            String key,
            String expectedStoreVersion,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return releaseEndedReservation(key, expectedStoreVersion, cancellation, null, null, null);
    }

    private CompletionStage<Boolean> releaseEndedReservation(
            String key,
            String expectedStoreVersion,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            ZLinkLocationOwnerToken requiredOwner,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken currentOwner) {
        ZLinkStoreKey rowKey = authorityKey(key);
        return readAuthority(rowKey, cancellation, discarded == null ? expectedStoreVersion : null)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (!(read instanceof ZLinkStoreReadFound found))
                                return completed(discarded != null);
                            boolean versionMatches = canRebuild(exact, expectedStoreVersion, null);
                            if (discarded == null && !versionMatches) return completed(false);
                            var current = exact.record();
                            if (discarded != null) {
                                if (!discarded.sameIncarnation(
                                        snapshot(
                                                current,
                                                found.value().version().value(),
                                                found.value().storeNow()))) return completed(true);
                                if (expectedStoreVersion != null && !versionMatches)
                                    return completed(false);
                            }
                            return tryReclaimStaleAuthority(
                                            rowKey,
                                            found,
                                            current,
                                            cancellation,
                                            requiredOwner,
                                            discarded == null ? null : currentOwner,
                                            key)
                                    .thenComposeAsync(
                                            result ->
                                                    result == StaleAuthorityReclaim.CONFLICT
                                                            ? releaseEndedReservation(
                                                                    key,
                                                                    found.value().version().value(),
                                                                    cancellation,
                                                                    requiredOwner,
                                                                    discarded,
                                                                    currentOwner)
                                                            : completed(
                                                                    result
                                                                            == StaleAuthorityReclaim
                                                                                    .RECLAIMED),
                                            ZLinkExecutionSubmission.infrastructureExecutor());
                        });
    }

    private CompletionStage<StaleAuthorityReclaim> tryReclaimStaleAuthority(
            ZLinkStoreKey authorityKey,
            ZLinkStoreReadFound authority,
            AuthorityRecord current,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            ZLinkLocationOwnerToken requiredOwner,
            ZLinkLocationOwnerToken discardedOwner,
            String discardedKey) {
        boolean discarded = discardedOwner != null;
        boolean active = current.allocation().state() == ZLinkPlacementAllocationState.ACTIVE;
        var currentSnapshot =
                snapshot(
                        current, authority.value().version().value(), authority.value().storeNow());
        if (!active
                && (discarded
                        || current.pendingCreation().isEmpty()
                        || current.aggregate() != null
                        || current.relocation() != null
                        || ZLinkCanonicalRelocationAuthorityStateCodec.decode(current.payload())
                                != null)) return completed(StaleAuthorityReclaim.NOT_RECLAIMABLE);
        boolean steadyReady =
                active && current.aggregate() == null && currentSnapshot.steadyReady();
        CompletionStage<ZLinkAuthorityReadResult> evidence =
                current.aggregate() == null
                        ? completed(currentSnapshot)
                        : projectRead(authorityKey, authority.value(), current, cancellation);
        return evidence.thenCompose(
                projected -> {
                    if (!(projected instanceof ZLinkAuthoritySnapshot ownerEvidence)) {
                        // Deleted after the caller read it.
                        return completed(StaleAuthorityReclaim.CONFLICT);
                    }
                    var owner =
                            new ZLinkLocationOwnerToken(
                                    ownerEvidence.ownerId(), ownerEvidence.ownerLeaseGeneration());
                    var source = current.allocation().descriptor();
                    var sourceKey =
                            ZLinkProviderDescriptorRepository.meshKey(
                                    source.meshName(), source.rid());
                    return provider.read(ownerKey(owner.ownerId()), cancellation)
                            .thenCompose(
                                    lease -> {
                                        boolean ownerLive =
                                                ZLinkProviderOwnerLeaseRepository.isLive(
                                                        lease,
                                                        owner.ownerId(),
                                                        owner.leaseGeneration());
                                        if (requiredOwner != null
                                                && (!ownerLive || !requiredOwner.equals(owner))) {
                                            return completed(StaleAuthorityReclaim.NOT_RECLAIMABLE);
                                        }
                                        // §6.1: this process recorded the discard itself, so it
                                        // does not wait for its own previous lease.
                                        boolean authorityOwnerWaiting =
                                                !ownerLive
                                                        && !discarded
                                                        && steadyReady
                                                        && waitsForRelease(owner, lease);
                                        if (active) {
                                            if (ownerLive && !owner.equals(discardedOwner)) {
                                                return completed(StaleAuthorityReclaim.OWNER_LIVE);
                                            }
                                            if (current.aggregate() != null
                                                    || current.relocation() != null
                                                    || ZLinkCanonicalRelocationAuthorityStateCodec
                                                                    .decode(current.payload())
                                                            != null) {
                                                throw new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "Ended authority requires relocation"
                                                                + " recovery");
                                            }
                                        }
                                        return provider.read(sourceKey, cancellation)
                                                .thenCompose(
                                                        descriptor -> {
                                                            ZLinkStoreCondition sourceCondition;
                                                            if (descriptor
                                                                    instanceof
                                                                    ZLinkStoreReadFound found) {
                                                                if (!active
                                                                        && ownerLive
                                                                        && ZLinkProviderDescriptorRepository
                                                                                        .decodeMeshNodeRecord(
                                                                                                found.value()
                                                                                                        .bytes())
                                                                                        .lifecycleGeneration()
                                                                                == current.allocation()
                                                                                        .descriptorLifecycleGeneration()) {
                                                                    return completed(
                                                                            StaleAuthorityReclaim
                                                                                    .OWNER_LIVE);
                                                                }
                                                                sourceCondition =
                                                                        new ZLinkStoreVersionCondition(
                                                                                sourceKey,
                                                                                found.value()
                                                                                        .version());
                                                            } else {
                                                                sourceCondition =
                                                                        new ZLinkStoreMissingCondition(
                                                                                sourceKey);
                                                            }
                                                            return readEndedMembers(
                                                                            current,
                                                                            active,
                                                                            discarded,
                                                                            cancellation)
                                                                    .thenCompose(
                                                                            ended -> {
                                                                                if (discarded
                                                                                        && !ended
                                                                                                .isEmpty()) {
                                                                                    return completed(
                                                                                            StaleAuthorityReclaim
                                                                                                    .NOT_RECLAIMABLE);
                                                                                }
                                                                                if (discarded
                                                                                        && ownerLive) {
                                                                                    return compareExchange(
                                                                                                    discardedKey,
                                                                                                    new ZLinkAuthorityExpectFound(
                                                                                                            authority
                                                                                                                    .value()
                                                                                                                    .version()
                                                                                                                    .value()),
                                                                                                    new ZLinkAuthorityDelete(),
                                                                                                    cancellation
                                                                                                            ::isCancellationRequested)
                                                                                            .thenApply(
                                                                                                    result ->
                                                                                                            result
                                                                                                                            instanceof
                                                                                                                            ZLinkAuthorityDeleted
                                                                                                                    ? StaleAuthorityReclaim
                                                                                                                            .RECLAIMED
                                                                                                                    : StaleAuthorityReclaim
                                                                                                                            .CONFLICT);
                                                                                }
                                                                                return releaseEndedAuthority(
                                                                                        authorityKey,
                                                                                        authority,
                                                                                        current,
                                                                                        active,
                                                                                        owner
                                                                                                .ownerId(),
                                                                                        lease,
                                                                                        sourceCondition,
                                                                                        ended,
                                                                                        authorityOwnerWaiting,
                                                                                        cancellation);
                                                                            });
                                                        });
                                    });
                });
    }

    private CompletionStage<List<EndedMember>> readEndedMembers(
            AuthorityRecord current,
            boolean active,
            boolean discarded,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (!active || current.allocation().objectKind() == ZLinkPlacementObjectKind.ACTOR) {
            return completed(List.of());
        }
        var spot = current.decodedAuthority().spot();
        if (!discarded && spot.state() != ZLinkServiceAuthorityPayloadCodec.State.READY) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE, "Ended Spot authority is not reclaimable");
        }
        if (spot.user().isEmpty()) return completed(List.of());
        return readEndedSpotMembers(
                spot.spotId(),
                current.objectGeneration(),
                null,
                new ArrayList<>(),
                cancellation,
                !discarded);
    }

    /** An Actor membership of an ended User Spot incarnation, read from one scan snapshot. */
    private record EndedMember(
            ZLinkStoreKey key, ZLinkStoreVersion version, AuthorityRecord record) {}

    /**
     * Reads every Actor membership of one User Spot incarnation from one complete snapshot scan
     * (location runtime §6.1). An expired snapshot discards the earlier pages and restarts; a Store
     * failure propagates. A member that is relocating, part of an aggregate or not yet activated
     * keeps the Spot.
     */
    private CompletionStage<List<EndedMember>> readEndedSpotMembers(
            String spotId,
            long generation,
            ZLinkStoreScanCursor cursor,
            List<EndedMember> members,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean requireSteadyReady) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                ACTOR_AUTHORITY_PREIMAGE_PREFIX,
                                cursor,
                                ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired)
                                return readEndedSpotMembers(
                                        spotId,
                                        generation,
                                        null,
                                        new ArrayList<>(),
                                        cancellation,
                                        requireSteadyReady);
                            var page = ((ZLinkStoreScanPageResult) result).value();
                            CompletionStage<Void> pageRead = completed(null);
                            for (var item : page.items()) {
                                if (decodeScannedAuthorityKey(item.key()) == null) continue;
                                AuthorityRecord record;
                                try {
                                    record = decodeStored(item.key(), item.value().bytes());
                                } catch (ZLinkFrameworkException invalid) {
                                    if (invalid.kind() != ZLinkFrameworkErrorKind.DATA_LOST)
                                        throw invalid;
                                    // An incomplete membership snapshot cannot justify an aggregate
                                    // release.
                                    return readAuthority(item.key(), cancellation)
                                            .thenCompose(ignored -> failed(invalid));
                                }
                                if (record.allocation().objectKind()
                                        != ZLinkPlacementObjectKind.ACTOR) continue;
                                pageRead =
                                        pageRead.thenCompose(
                                                ignored ->
                                                        projectRead(
                                                                        item.key(),
                                                                        item.value(),
                                                                        record,
                                                                        cancellation)
                                                                .thenAccept(
                                                                        read -> {
                                                                            if (!(read
                                                                                    instanceof
                                                                                    ZLinkAuthoritySnapshot
                                                                                            snapshot))
                                                                                return;
                                                                            var actor =
                                                                                    snapshot
                                                                                            .requireActor(
                                                                                                    ZLinkAuthorityKeyCodec
                                                                                                            .decode(
                                                                                                                    decodeAuthorityKey(
                                                                                                                            item
                                                                                                                                    .key()))
                                                                                                            .id());
                                                                            if (!isSpotMember(
                                                                                    actor,
                                                                                    spotId,
                                                                                    generation))
                                                                                return;
                                                                            if (requireSteadyReady
                                                                                    && (record
                                                                                                            .aggregate()
                                                                                                    != null
                                                                                            || !snapshot
                                                                                                    .steadyReady()))
                                                                                throw new ZLinkFrameworkException(
                                                                                        ZLinkFrameworkErrorKind
                                                                                                .UNAVAILABLE,
                                                                                        "User Spot"
                                                                                                + " still"
                                                                                                + " has a"
                                                                                                + " relocating"
                                                                                                + " or unactivated"
                                                                                                + " member");
                                                                            members.add(
                                                                                    new EndedMember(
                                                                                            item
                                                                                                    .key(),
                                                                                            item.value()
                                                                                                    .version(),
                                                                                            record));
                                                                        }));
                            }
                            return pageRead.thenCompose(
                                    ignored ->
                                            page.nextCursor() == null
                                                    ? completed(members)
                                                    : readEndedSpotMembers(
                                                            spotId,
                                                            generation,
                                                            page.nextCursor(),
                                                            members,
                                                            cancellation,
                                                            requireSteadyReady));
                        });
    }

    private boolean requireEndedMemberOwnerWaitElapsed(
            EndedMember member, ZLinkStoreReadResult ownerRead) {
        var owner =
                new ZLinkLocationOwnerToken(
                        member.record().ownerId(), member.record().ownerLeaseGeneration());
        boolean live =
                ZLinkProviderOwnerLeaseRepository.isLive(
                        ownerRead, owner.ownerId(), owner.leaseGeneration());
        return !live && waitsForRelease(owner, ownerRead);
    }

    /** The caller found in this exact read that {@code owner} no longer holds its lease. */
    private boolean waitsForRelease(ZLinkLocationOwnerToken owner, ZLinkStoreReadResult lease) {
        return ownerLeaseWait.shouldWait(owner, ZLinkProviderStoreRead.storeNow(lease));
    }

    private static boolean isSpotMember(
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor, String spotId, long generation) {
        return actor.currentSpotKind() == systems.zlink.framework.spots.ZLinkSpotKind.USER.value()
                && actor.currentSpotId().equals(spotId)
                && actor.currentSpotGeneration() == generation;
    }

    /**
     * Releases an ended authority in one conditional batch (location runtime §6.1). For a User Spot
     * the batch also releases every ended-owner member: each member authority is fenced by its
     * Store version and the observed (invalid) state of its owner lease, and its capacity is
     * returned. A member with a live owner lease, or a batch beyond the provider bound, changes
     * nothing and is Unavailable.
     */
    private CompletionStage<StaleAuthorityReclaim> releaseEndedAuthority(
            ZLinkStoreKey authorityKey,
            ZLinkStoreReadFound authority,
            AuthorityRecord current,
            boolean active,
            String ownerId,
            ZLinkStoreReadResult ownerLease,
            ZLinkStoreCondition descriptorCondition,
            List<EndedMember> members,
            boolean authorityOwnerWaiting,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        Map<String, ZLinkStoreReadResult> owners = new java.util.LinkedHashMap<>();
        owners.put(ownerId, ownerLease);
        CompletionStage<Boolean> ownersRead = completed(authorityOwnerWaiting);
        for (var member : members) {
            String memberOwner = member.record().ownerId();
            ownersRead =
                    ownersRead.thenCompose(
                            waitingSoFar -> {
                                ZLinkStoreReadResult existing = owners.get(memberOwner);
                                CompletionStage<ZLinkStoreReadResult> read =
                                        existing == null
                                                ? provider.read(ownerKey(memberOwner), cancellation)
                                                : completed(existing);
                                return read.thenApply(
                                        ownerRead -> {
                                            boolean memberWaiting =
                                                    requireEndedMemberOwnerWaitElapsed(
                                                            member, ownerRead);
                                            owners.putIfAbsent(memberOwner, ownerRead);
                                            return waitingSoFar || memberWaiting;
                                        });
                            });
        }
        return ownersRead.thenCompose(
                waiting -> {
                    if (waiting)
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "Owner lease is within its authority release wait");
                    List<ZLinkStoreCondition> conditions = new ArrayList<>();
                    List<ZLinkStoreMutation> mutations = new ArrayList<>();
                    conditions.add(
                            new ZLinkStoreVersionCondition(
                                    authorityKey, authority.value().version()));
                    conditions.add(descriptorCondition);
                    mutations.add(new ZLinkStoreDelete(authorityKey));
                    for (var member : members) {
                        if (ZLinkProviderOwnerLeaseRepository.isLive(
                                owners.get(member.record().ownerId()),
                                member.record().ownerId(),
                                member.record().ownerLeaseGeneration()))
                            throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                    "User Spot still has a member with a live owner lease");
                        conditions.add(
                                new ZLinkStoreVersionCondition(member.key(), member.version()));
                        mutations.add(new ZLinkStoreDelete(member.key()));
                        // No creation request record to delete: a member here is steady Ready
                        // (readEndedMembers requires it, and a discarded Spot with members is
                        // NOT_RECLAIMABLE), so it has no pendingCreation.
                    }
                    owners.forEach(
                            (id, read) ->
                                    conditions.add(
                                            read instanceof ZLinkStoreReadFound found
                                                    ? new ZLinkStoreVersionCondition(
                                                            ownerKey(id), found.value().version())
                                                    : new ZLinkStoreMissingCondition(
                                                            ownerKey(id))));
                    var deltas = new ZLinkCapacityCounters();
                    deltas.change(
                            current.allocation().descriptor(),
                            current.allocation().capacityBundle(),
                            active ? 0 : -1,
                            active ? -1 : 0);
                    for (var member : members) {
                        var allocation = member.record().allocation();
                        deltas.change(allocation.descriptor(), allocation.capacityBundle(), 0, -1);
                    }
                    deltas.appendTo(mutations);
                    var request = new ZLinkStoreWriteRequest(conditions, mutations);
                    return write(request, cancellation)
                            .thenCompose(
                                    result -> {
                                        if (!(result instanceof ZLinkStoreWriteApplied)) {
                                            CompletionStage<Void> visible =
                                                    isolation.requireVisible(
                                                            decodeAuthorityKey(authorityKey),
                                                            cancellation);
                                            for (var member : members) {
                                                ZLinkStoreKey memberKey = member.key();
                                                visible =
                                                        visible.thenCompose(
                                                                ignored ->
                                                                        isolation.requireVisible(
                                                                                decodeAuthorityKey(
                                                                                        memberKey),
                                                                                cancellation));
                                            }
                                            return visible.thenApply(
                                                    ignored -> StaleAuthorityReclaim.CONFLICT);
                                        }
                                        return completed(StaleAuthorityReclaim.RECLAIMED);
                                    });
                });
    }

    CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation, byte[] readyPayload, long deadlineUnixMs) {
        return commit(reservation, readyPayload, null, deadlineUnixMs);
    }

    CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            long deadlineUnixMs) {
        return commit(
                reservation,
                readyPayload,
                terminal,
                () -> {
                    if (System.currentTimeMillis() >= deadlineUnixMs)
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                "Instance activation deadline expired");
                    return false;
                });
    }

    CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(reservation, "reservation");
        Objects.requireNonNull(readyPayload, "readyPayload");
        if (terminal != null) {
            requireTerminal(reservation, terminal, ZLinkCreationTerminalState.CREATED);
        }
        ZLinkStoreKey key = authorityKey(reservation.authorityKey());
        var opaqueCancellation = adapt(cancellation);
        return readAuthority(key, opaqueCancellation)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(ZLinkObjectCommitResult.STALE);
                            }
                            AuthorityRecord current = exact.record();
                            if (current.aggregate() != null) {
                                return completed(ZLinkObjectCommitResult.STALE);
                            }
                            if (!matches(found.value(), current, reservation)) {
                                return completed(
                                        current.pendingCreation().isEmpty()
                                                        && reservedAs(current, reservation)
                                                ? ZLinkObjectCommitResult.ALREADY_COMMITTED
                                                : ZLinkObjectCommitResult.STALE);
                            }
                            return writeCreationTransition(
                                            key,
                                            found.value(),
                                            current,
                                            readyPayload,
                                            terminal,
                                            opaqueCancellation,
                                            ZLinkTargetReservation.RETRY_DELAY_MILLIS)
                                    .thenApply(
                                            outcome ->
                                                    switch (outcome) {
                                                        case APPLIED ->
                                                                ZLinkObjectCommitResult.COMMITTED;
                                                        case TERMINAL_FOUND ->
                                                                ZLinkObjectCommitResult
                                                                        .ALREADY_COMMITTED;
                                                        case STALE -> ZLinkObjectCommitResult.STALE;
                                                    });
                        });
    }

    CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation, ZLinkStoreCancellation cancellation) {
        return abortCreation(reservation, null, cancellation);
    }

    CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        requireTerminal(reservation, terminal, ZLinkCreationTerminalState.FAILED);
        return abortCreation(reservation, terminal, cancellation);
    }

    private CompletionStage<ZLinkObjectAbortResult> abortCreation(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(reservation, "reservation");
        ZLinkStoreKey key = authorityKey(reservation.authorityKey());
        var opaqueCancellation = adapt(cancellation);
        return readAuthority(key, opaqueCancellation)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(ZLinkObjectAbortResult.STALE);
                            }
                            AuthorityRecord current = exact.record();
                            if (current.aggregate() != null
                                    || current.relocation() != null
                                    || !matches(found.value(), current, reservation)) {
                                return completed(ZLinkObjectAbortResult.STALE);
                            }
                            return writeCreationTransition(
                                            key,
                                            found.value(),
                                            current,
                                            null,
                                            terminal,
                                            opaqueCancellation,
                                            ZLinkTargetReservation.RETRY_DELAY_MILLIS)
                                    .thenApply(
                                            outcome ->
                                                    switch (outcome) {
                                                        case APPLIED ->
                                                                ZLinkObjectAbortResult.ABORTED;
                                                        case TERMINAL_FOUND ->
                                                                ZLinkObjectAbortResult
                                                                        .ALREADY_ABORTED;
                                                        case STALE -> ZLinkObjectAbortResult.STALE;
                                                    });
                        });
    }

    CompletionStage<ZLinkObjectRejectResult> reject(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        requireTerminal(reservation, terminal, ZLinkCreationTerminalState.REJECTED);
        return abortCreation(reservation, terminal, cancellation)
                .thenApply(
                        result ->
                                switch (result) {
                                    case ABORTED -> ZLinkObjectRejectResult.REJECTED;
                                    case ALREADY_ABORTED ->
                                            ZLinkObjectRejectResult.ALREADY_REJECTED;
                                    case STALE -> ZLinkObjectRejectResult.STALE;
                                });
    }

    private enum CreationTransitionOutcome {
        APPLIED,
        TERMINAL_FOUND,
        STALE
    }

    private CompletionStage<CreationTransitionOutcome> writeCreationTransition(
            ZLinkStoreKey key,
            ZLinkStoreValue authority,
            AuthorityRecord current,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            long delayMillis) {
        if (cancellation.isCancellationRequested()) {
            return completed(CreationTransitionOutcome.STALE);
        }
        List<ZLinkStoreCondition> conditions =
                new ArrayList<>(List.of(new ZLinkStoreVersionCondition(key, authority.version())));
        ZLinkLocationOwnerToken owner =
                new ZLinkLocationOwnerToken(current.ownerId(), current.ownerLeaseGeneration());
        return descriptors
                .readMeshNode(current.allocation().descriptor(), conditions, cancellation)
                .thenCompose(
                        descriptor -> {
                            if (descriptor.isEmpty()
                                    || !descriptorMatchesTarget(
                                            descriptor.orElseThrow(),
                                            current.allocation().descriptor(),
                                            current.allocation().descriptorLifecycleGeneration(),
                                            owner)) {
                                return completed(CreationTransitionOutcome.STALE);
                            }
                            List<ZLinkStoreMutation> mutations = new ArrayList<>();
                            if (readyPayload == null) {
                                mutations.add(new ZLinkStoreDelete(key));
                            } else {
                                AuthorityRecord next =
                                        new AuthorityRecord(
                                                readyPayload,
                                                current.objectGeneration(),
                                                current.authorityOwnerGeneration(),
                                                current.ownerId(),
                                                current.ownerLeaseGeneration(),
                                                current.allocation()
                                                        .withState(
                                                                ZLinkPlacementAllocationState
                                                                        .ACTIVE),
                                                Optional.empty());
                                mutations.add(new ZLinkStorePut(key, encode(next), null));
                            }
                            var deltas = new ZLinkCapacityCounters();
                            deltas.change(
                                    current.allocation().descriptor(),
                                    current.allocation().capacityBundle(),
                                    -1,
                                    readyPayload == null ? 0 : 1);
                            deltas.appendTo(mutations);
                            if (terminal != null) {
                                Duration retention =
                                        Duration.between(
                                                authority.storeNow(), terminal.expiresAt());
                                // §7: when retention has already expired, submit the rest without
                                // the terminal record.
                                if (!retention.isZero() && !retention.isNegative()) {
                                    ZLinkStoreKey terminalKey =
                                            creationTerminalKey(terminal.operation());
                                    conditions.add(new ZLinkStoreMissingCondition(terminalKey));
                                    // A full 1 MiB envelope needs its own provider value.
                                    mutations.add(
                                            new ZLinkStorePut(
                                                    terminalKey,
                                                    terminal.terminalEnvelope(),
                                                    retention));
                                }
                            }
                            return requireLiveOwner(owner, conditions, cancellation)
                                    .thenCompose(
                                            live ->
                                                    live && readyPayload != null
                                                            ? spotMembershipFailure(
                                                                            current.decodedAuthority()
                                                                                    .actor(),
                                                                            readyPayload,
                                                                            conditions,
                                                                            cancellation)
                                                                    .thenApply(
                                                                            failure ->
                                                                                    failure == null)
                                                            : completed(live))
                                    .thenCompose(
                                            live -> {
                                                if (!live) {
                                                    return completed(
                                                            CreationTransitionOutcome.STALE);
                                                }
                                                return write(
                                                                new ZLinkStoreWriteRequest(
                                                                        conditions, mutations),
                                                                cancellation)
                                                        .handle(
                                                                (result, writeFailure) ->
                                                                        writeFailure == null
                                                                                        && result
                                                                                                instanceof
                                                                                                ZLinkStoreWriteApplied
                                                                                ? completed(
                                                                                        CreationTransitionOutcome
                                                                                                .APPLIED)
                                                                                : writeFailure
                                                                                                        != null
                                                                                                && !ZLinkTargetReservation
                                                                                                        .isUnanswered(
                                                                                                                writeFailure)
                                                                                        ? CompletableFuture
                                                                                                .<CreationTransitionOutcome>
                                                                                                        failedFuture(
                                                                                                                writeFailure)
                                                                                        : recoverCreationTransition(
                                                                                                key,
                                                                                                authority,
                                                                                                current,
                                                                                                readyPayload,
                                                                                                terminal,
                                                                                                owner,
                                                                                                cancellation,
                                                                                                delayMillis))
                                                        .thenCompose(stage -> stage);
                                            });
                        });
    }

    private CompletionStage<CreationTransitionOutcome> recoverCreationTransition(
            ZLinkStoreKey key,
            ZLinkStoreValue authority,
            AuthorityRecord current,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            ZLinkLocationOwnerToken owner,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            long delayMillis) {
        if (cancellation.isCancellationRequested()) {
            return completed(CreationTransitionOutcome.STALE);
        }
        String reservationId =
                current.pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .orElse(null);
        // §7: check isolation marker and read authority first, then the creation terminal record.
        // Do not pass expectedVersion here: a lost response may have already transitioned the
        // authority to ACTIVE, and we still need the decoded record to confirm our own Ready.
        return isolation
                .requireVisible(decodeAuthorityKey(key), cancellation)
                .thenCompose(ignored -> readAuthority(key, cancellation))
                .thenCompose(
                        exact -> {
                            CompletionStage<ZLinkStoreReadResult> terminalRead =
                                    terminal == null
                                            ? completed(new ZLinkStoreReadMissing(Instant.now()))
                                            : provider.read(
                                                    creationTerminalKey(terminal.operation()),
                                                    cancellation);
                            return terminalRead.thenCompose(
                                    read -> {
                                        if (read instanceof ZLinkStoreReadFound found) {
                                            return completed(
                                                    terminal != null
                                                                    && Arrays.equals(
                                                                            found.value().bytes(),
                                                                            terminal
                                                                                    .terminalEnvelope())
                                                            ? CreationTransitionOutcome
                                                                    .TERMINAL_FOUND
                                                            : CreationTransitionOutcome.STALE);
                                        }
                                        if (terminal == null
                                                && readyPayload != null
                                                && exact.raw() instanceof ZLinkStoreReadFound found
                                                && exact.record().pendingCreation().isEmpty()
                                                && exact.record().objectGeneration()
                                                        == current.objectGeneration()
                                                && exact.record().authorityOwnerGeneration()
                                                        == current.authorityOwnerGeneration()
                                                && exact.record()
                                                        .ownerId()
                                                        .equals(current.ownerId())
                                                && exact.record().ownerLeaseGeneration()
                                                        == current.ownerLeaseGeneration()) {
                                            return completed(
                                                    CreationTransitionOutcome.TERMINAL_FOUND);
                                        }
                                        if (!canRebuild(
                                                exact,
                                                authority.version().value(),
                                                reservationId)) {
                                            return completed(CreationTransitionOutcome.STALE);
                                        }
                                        return requireLiveOwner(
                                                        owner, new ArrayList<>(), cancellation)
                                                .thenCompose(
                                                        live -> {
                                                            if (!live
                                                                    || cancellation
                                                                            .isCancellationRequested()) {
                                                                return completed(
                                                                        CreationTransitionOutcome
                                                                                .STALE);
                                                            }
                                                            return CompletableFuture.supplyAsync(
                                                                            () ->
                                                                                    !cancellation
                                                                                            .isCancellationRequested(),
                                                                            ZLinkExecutionSubmission
                                                                                    .delayedExecutor(
                                                                                            delayMillis,
                                                                                            java
                                                                                                    .util
                                                                                                    .concurrent
                                                                                                    .TimeUnit
                                                                                                    .MILLISECONDS))
                                                                    .thenCompose(
                                                                            keepGoing ->
                                                                                    keepGoing
                                                                                            ? writeCreationTransition(
                                                                                                    key,
                                                                                                    exact
                                                                                                                            .raw()
                                                                                                                    instanceof
                                                                                                                    ZLinkStoreReadFound
                                                                                                                            found
                                                                                                            ? found
                                                                                                                    .value()
                                                                                                            : authority,
                                                                                                    exact
                                                                                                            .record(),
                                                                                                    readyPayload,
                                                                                                    terminal,
                                                                                                    cancellation,
                                                                                                    ZLinkTargetReservation
                                                                                                            .nextRetryDelayMillis(
                                                                                                                    delayMillis))
                                                                                            : completed(
                                                                                                    CreationTransitionOutcome
                                                                                                            .STALE));
                                                        });
                                    });
                        });
    }

    CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
            ZLinkCreationOperationIdentity operation, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(operation, "operation");
        return provider.read(creationTerminalKey(operation), adapt(cancellation))
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return new ZLinkCreationTerminalMissing();
                            }
                            return new ZLinkCreationTerminalFound(found.value().bytes());
                        });
    }

    private static void requireTerminal(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkCreationTerminalState expectedState) {
        Objects.requireNonNull(terminal, "terminal");
        if (!terminal.reservation().equals(reservation)) {
            throw new IllegalArgumentException(
                    "terminal reservation must match the exact reservation");
        }
        if (terminal.state() != expectedState) {
            throw new IllegalArgumentException("terminal state must be " + expectedState);
        }
    }

    private static ZLinkStoreKey creationTerminalKey(ZLinkCreationOperationIdentity operation) {
        return ZLinkOpaqueRecordKey.of(
                "creation-terminal",
                operation.sourceNodeRid().toHex(),
                Long.toUnsignedString(operation.sourceLifecycleGeneration()),
                HexFormat.of().toHexDigits(operation.operationIdHigh())
                        + HexFormat.of().toHexDigits(operation.operationIdLow()));
    }

    CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
        return prepareAggregate(
                request, cancellation, Instant.now().plus(AGGREGATE_PREPARE_RETRY_WINDOW));
    }

    private CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
            ZLinkAggregatePrepareRequest request,
            ZLinkStoreCancellation cancellation,
            Instant retryDeadline) {
        Objects.requireNonNull(request, "request");
        ZLinkAggregateFence fence =
                new ZLinkAggregateFence(request.aggregateId(), request.aggregateGeneration());
        ZLinkStoreKey key = aggregateKey(fence);
        var opaqueCancellation = adapt(cancellation);
        return provider.read(key, opaqueCancellation)
                .thenCompose(
                        existing -> {
                            if (existing instanceof ZLinkStoreReadFound found) {
                                PreparedAggregate prepared =
                                        decodeAggregate(found.value().bytes(), fence);
                                if (!sameAggregateRequest(prepared, request)) {
                                    return completed(new ZLinkAggregateConflict());
                                }
                                if (prepared.state() == AGGREGATE_COMMITTED) {
                                    return completed(new ZLinkAggregateStale());
                                }
                                if (prepared.state() == AGGREGATE_PREPARED) {
                                    return aggregateInventory
                                            .load(
                                                    fence,
                                                    prepared.participantCount(),
                                                    prepared.inventoryDigest(),
                                                    opaqueCancellation)
                                            .thenApply(
                                                    ignored ->
                                                            new ZLinkAggregateAlreadyPrepared(
                                                                    fence));
                                }
                                if (prepared.state() != AGGREGATE_STAGING) {
                                    return completed(new ZLinkAggregateConflict());
                                }
                                return continueAggregatePrepare(
                                        request,
                                        fence,
                                        key,
                                        found,
                                        opaqueCancellation,
                                        false,
                                        retryDeadline);
                            }
                            List<ZLinkStoreCondition> conditions = new ArrayList<>();
                            conditions.add(new ZLinkStoreMissingCondition(key));
                            return requireWriter(null, conditions, opaqueCancellation)
                                    .thenCompose(
                                            live ->
                                                    live
                                                            ? aggregateInventory.storeForPrepare(
                                                                    request, opaqueCancellation)
                                                            : completed(true))
                                    .thenCompose(
                                            refused ->
                                                    refused
                                                            ? completed(
                                                                    (ZLinkAggregatePrepareResult)
                                                                            new ZLinkAggregateConflict())
                                                            : writeAggregate(
                                                                            request,
                                                                            new ZLinkStoreWriteRequest(
                                                                                    conditions,
                                                                                    List.of(
                                                                                            new ZLinkStorePut(
                                                                                                    key,
                                                                                                    encodeAggregate(
                                                                                                            AGGREGATE_STAGING,
                                                                                                            request),
                                                                                                    null))),
                                                                            opaqueCancellation)
                                                                    .thenCompose(
                                                                            result -> {
                                                                                if (!(result
                                                                                        instanceof
                                                                                        ZLinkStoreWriteApplied
                                                                                                applied)) {
                                                                                    return prepareAggregate(
                                                                                            request,
                                                                                            cancellation,
                                                                                            retryDeadline);
                                                                                }
                                                                                ZLinkStoreVersion
                                                                                        version =
                                                                                                applied.putVersions()
                                                                                                        .get(
                                                                                                                key);
                                                                                if (version
                                                                                        == null) {
                                                                                    return failed(
                                                                                            new IllegalStateException(
                                                                                                    "aggregate"
                                                                                                            + " staging"
                                                                                                            + " did not"
                                                                                                            + " return"
                                                                                                            + " a StoreVersion"));
                                                                                }
                                                                                return continueAggregatePrepare(
                                                                                        request,
                                                                                        fence,
                                                                                        key,
                                                                                        new ZLinkStoreReadFound(
                                                                                                new ZLinkStoreValue(
                                                                                                        encodeAggregate(
                                                                                                                AGGREGATE_STAGING,
                                                                                                                request),
                                                                                                        version,
                                                                                                        null,
                                                                                                        applied
                                                                                                                .storeNow())),
                                                                                        opaqueCancellation,
                                                                                        true,
                                                                                        retryDeadline);
                                                                            }));
                        });
    }

    private CompletionStage<ZLinkAggregatePrepareResult> continueAggregatePrepare(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            ZLinkStoreKey key,
            ZLinkStoreReadFound staging,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean ownsStaging,
            Instant retryDeadline) {
        // Decide target admission before any participant marker is written, so a refused
        // relocation leaves every participant authority untouched.
        return reserveAggregateCapacity(request, cancellation)
                .thenCompose(
                        reservation ->
                                reservation.isEmpty()
                                        ? refuseAggregatePrepare(
                                                fence, staging, cancellation, ownsStaging)
                                        : aggregateInventory
                                                .store(request, cancellation)
                                                .thenCompose(
                                                        ignored ->
                                                                installAggregateMarkers(
                                                                        request,
                                                                        fence,
                                                                        cancellation,
                                                                        retryDeadline))
                                                .thenCompose(
                                                        markers ->
                                                                finishAggregatePrepare(
                                                                        request,
                                                                        fence,
                                                                        key,
                                                                        staging,
                                                                        cancellation,
                                                                        ownsStaging,
                                                                        retryDeadline,
                                                                        reservation.orElseThrow(),
                                                                        markers)));
    }

    private CompletionStage<ZLinkAggregatePrepareResult> finishAggregatePrepare(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            ZLinkStoreKey key,
            ZLinkStoreReadFound staging,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean ownsStaging,
            Instant retryDeadline,
            AggregateCapacityReservation reservation,
            AggregateMarkerInstallation markers) {
        if (markers.reenteredResult() != null) {
            ZLinkAggregatePrepareResult reentered = markers.reenteredResult();
            boolean needsCleanup =
                    reentered instanceof ZLinkAggregateConflict
                            || reentered instanceof ZLinkAggregateGenerationExhausted;
            CompletionStage<Boolean> cleanup =
                    ownsStaging && needsCleanup
                            ? abortOwnedAggregateStaging(
                                    fence, staging.value().version().value(), cancellation)
                            : completed(false);
            return cleanup.thenApply(ignored -> reentered);
        }
        if (!markers.installed()) {
            CompletionStage<Boolean> cleanup =
                    ownsStaging
                            ? abortOwnedAggregateStaging(
                                    fence, staging.value().version().value(), cancellation)
                            : completed(false);
            return cleanup.thenApply(
                    ignored ->
                            markers.exhausted()
                                    ? new ZLinkAggregateGenerationExhausted()
                                    : new ZLinkAggregateConflict());
        }
        return publishAggregatePrepared(
                request,
                fence,
                key,
                staging,
                cancellation,
                ownsStaging,
                retryDeadline,
                reservation,
                markers.targetOwnerGenerations());
    }

    /**
     * Location runtime §6.1 {@code NewOwner}: the STAGING to PREPARED write is the one place that
     * reserves the relocation's target capacity. The same conditional write holds {@code
     * request.capacityBundle()} as pending usage on the target, so new placements see it from
     * prepare on; commit turns exactly that reservation into active usage and abort returns it. A
     * write that raced another change to the target descriptor or capacity record re-reads them and
     * decides again.
     */
    private CompletionStage<ZLinkAggregatePrepareResult> publishAggregatePrepared(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            ZLinkStoreKey key,
            ZLinkStoreReadFound staging,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean ownsStaging,
            Instant retryDeadline,
            AggregateCapacityReservation reservation,
            Map<String, Long> targetOwnerGenerations) {
        List<ZLinkStoreCondition> conditions = new ArrayList<>();
        conditions.add(new ZLinkStoreVersionCondition(key, staging.value().version()));
        conditions.addAll(reservation.conditions());
        List<ZLinkStoreMutation> mutations = new ArrayList<>();
        mutations.add(new ZLinkStorePut(key, encodeAggregate(AGGREGATE_PREPARED, request), null));
        mutations.addAll(reservation.mutations());
        return writeAggregate(
                        request, new ZLinkStoreWriteRequest(conditions, mutations), cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreWriteApplied) {
                                return completed(
                                        new ZLinkAggregatePrepared(fence, targetOwnerGenerations));
                            }
                            return provider.read(key, cancellation)
                                    .thenCompose(
                                            raced ->
                                                    afterAggregatePrepareRace(
                                                            request,
                                                            fence,
                                                            key,
                                                            staging,
                                                            cancellation,
                                                            ownsStaging,
                                                            retryDeadline,
                                                            raced,
                                                            targetOwnerGenerations));
                        });
    }

    private CompletionStage<ZLinkAggregatePrepareResult> afterAggregatePrepareRace(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            ZLinkStoreKey key,
            ZLinkStoreReadFound staging,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean ownsStaging,
            Instant retryDeadline,
            ZLinkStoreReadResult raced,
            Map<String, Long> targetOwnerGenerations) {
        if (!(raced instanceof ZLinkStoreReadFound found)) {
            return completed(new ZLinkAggregateConflict());
        }
        PreparedAggregate current = decodeAggregate(found.value().bytes(), fence);
        if (!sameAggregateRequest(current, request)) {
            return completed(new ZLinkAggregateConflict());
        }
        if (current.state() == AGGREGATE_PREPARED) {
            return completed(new ZLinkAggregateAlreadyPrepared(fence, targetOwnerGenerations));
        }
        if (current.state() == AGGREGATE_COMMITTED) {
            return completed(new ZLinkAggregateStale());
        }
        if (!found.value().version().equals(staging.value().version())
                || cancellation.isCancellationRequested()
                || !Instant.now().isBefore(retryDeadline)) {
            return refuseAggregatePrepare(fence, staging, cancellation, ownsStaging);
        }
        return reserveAggregateCapacity(request, cancellation)
                .thenCompose(
                        reservation ->
                                reservation.isEmpty()
                                        ? refuseAggregatePrepare(
                                                fence, staging, cancellation, ownsStaging)
                                        : publishAggregatePrepared(
                                                request,
                                                fence,
                                                key,
                                                staging,
                                                cancellation,
                                                ownsStaging,
                                                retryDeadline,
                                                reservation.orElseThrow(),
                                                targetOwnerGenerations));
    }

    private CompletionStage<Optional<AggregateCapacityReservation>> reserveAggregateCapacity(
            ZLinkAggregatePrepareRequest request,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        ZLinkPlacementCapacityBundle bundle = request.capacityBundle();
        if (isEmptyBundle(bundle)) {
            return completed(Optional.of(new AggregateCapacityReservation(List.of(), List.of())));
        }
        List<ZLinkStoreCondition> conditions = new ArrayList<>();
        return descriptors
                .readMeshNode(request.targetDescriptor(), conditions, cancellation)
                .thenCompose(
                        descriptor -> {
                            if (descriptor.isEmpty()
                                    || !descriptorMatchesTarget(
                                            descriptor.orElseThrow(),
                                            request.targetDescriptor(),
                                            request.targetDescriptorLifecycleGeneration(),
                                            request.targetOwner())) {
                                return completed(Optional.empty());
                            }
                            List<ZLinkStoreMutation> mutations = new ArrayList<>();
                            if (!ZLinkCapacityCounters.reserve(
                                    descriptor.orElseThrow(), bundle, conditions, mutations)) {
                                return completed(Optional.empty());
                            }
                            // A full target must refuse prepare before installing participant
                            // markers.
                            // The PREPARED write evaluates the same conditions and takes the
                            // reservation.
                            return capacityAvailable(conditions, cancellation)
                                    .thenApply(
                                            available ->
                                                    available
                                                            ? Optional.of(
                                                                    new AggregateCapacityReservation(
                                                                            conditions, mutations))
                                                            : Optional.empty());
                        });
    }

    private CompletionStage<ZLinkAggregatePrepareResult> refuseAggregatePrepare(
            ZLinkAggregateFence fence,
            ZLinkStoreReadFound staging,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            boolean ownsStaging) {
        CompletionStage<Boolean> cleanup =
                ownsStaging
                        ? abortOwnedAggregateStaging(
                                fence, staging.value().version().value(), cancellation)
                        : completed(false);
        return cleanup.thenApply(ignored -> new ZLinkAggregateConflict());
    }

    private static boolean isEmptyBundle(ZLinkPlacementCapacityBundle bundle) {
        return bundle.actorSlots() == 0 && bundle.spotSlots() == 0;
    }

    private CompletionStage<Boolean> abortOwnedAggregateStaging(
            ZLinkAggregateFence fence,
            String expectedStoreVersion,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        ZLinkStoreKey key = aggregateKey(fence);
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)
                                    || !found.value()
                                            .version()
                                            .value()
                                            .equals(expectedStoreVersion)) {
                                return completed(false);
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (aggregate.state() != AGGREGATE_STAGING) {
                                return completed(false);
                            }
                            var aborted = aggregateRecord(found.value().bytes());
                            aborted.put("state", "aborted");
                            return writeStoredAggregate(
                                            fence,
                                            aggregate,
                                            found.value().version(),
                                            new ZLinkStoreWriteRequest(
                                                    List.of(
                                                            new ZLinkStoreVersionCondition(
                                                                    key, found.value().version())),
                                                    List.of(
                                                            new ZLinkStorePut(
                                                                    key,
                                                                    ZLinkAggregateInventoryStore
                                                                            .canonical(aborted),
                                                                    null))),
                                            cancellation)
                                    .thenCompose(
                                            result -> {
                                                if (!(result instanceof ZLinkStoreWriteApplied)) {
                                                    return completed(false);
                                                }
                                                return cleanUpAbortedAggregate(
                                                                fence,
                                                                cancellation
                                                                        ::isCancellationRequested)
                                                        .thenApply(
                                                                cleanup ->
                                                                        cleanup
                                                                                == ZLinkAggregateAbortResult
                                                                                        .ABORTED);
                                            });
                        });
    }

    CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
            ZLinkAggregateFence fence,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion) {
        return commitAggregate(
                fence,
                acceptedReplies,
                cancellation,
                representativeKey,
                targetAttemptGeneration,
                representativeStoreVersion,
                true);
    }

    CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
            ZLinkAggregateFence fence,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion,
            boolean normalize) {
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(cancellation, "cancellation");
        Objects.requireNonNull(representativeKey, "representativeKey");
        Objects.requireNonNull(representativeStoreVersion, "representativeStoreVersion");
        var completion = new CompletableFuture<ZLinkAggregateCommitResult>();
        completeAggregateCommit(
                fence,
                representativeKey,
                targetAttemptGeneration,
                representativeStoreVersion,
                List.copyOf(acceptedReplies),
                cancellation,
                normalize,
                completion);
        return completion;
    }

    private void completeAggregateCommit(
            ZLinkAggregateFence fence,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            boolean normalize,
            CompletableFuture<ZLinkAggregateCommitResult> completion) {
        CompletionStage<Optional<ZLinkAggregateCommitResult>> attempt;
        try {
            attempt =
                    readAggregateCommitAttempt(
                            fence,
                            representativeKey,
                            targetAttemptGeneration,
                            representativeStoreVersion,
                            acceptedReplies,
                            cancellation,
                            normalize);
        } catch (RuntimeException failure) {
            completion.completeExceptionally(failure);
            return;
        }
        attempt.whenComplete(
                (terminal, failure) -> {
                    if (failure != null) {
                        completion.completeExceptionally(failure);
                    } else if (terminal.isPresent()) {
                        completion.complete(terminal.orElseThrow());
                    } else {
                        ZLinkExecutionSubmission.infrastructureExecutor()
                                .execute(
                                        () ->
                                                completeAggregateCommit(
                                                        fence,
                                                        representativeKey,
                                                        targetAttemptGeneration,
                                                        representativeStoreVersion,
                                                        acceptedReplies,
                                                        cancellation,
                                                        normalize,
                                                        completion));
                    }
                });
    }

    private CompletionStage<Optional<ZLinkAggregateCommitResult>> readAggregateCommitAttempt(
            ZLinkAggregateFence fence,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            boolean normalize) {
        var opaqueCancellation = adapt(cancellation);
        return provider.read(aggregateKey(fence), opaqueCancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            }
                            var aggregate = decodeAggregate(found.value().bytes(), fence);
                            boolean committed = aggregate.state() == AGGREGATE_COMMITTED;
                            if (!committed && aggregate.state() != AGGREGATE_PREPARED) {
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            }
                            return recoverMissingAggregateInventory(
                                            loadAggregateParticipants(
                                                    fence, aggregate, opaqueCancellation),
                                            fence,
                                            aggregateKey(fence),
                                            found.value().version(),
                                            aggregate.state(),
                                            null,
                                            null,
                                            committed,
                                            opaqueCancellation)
                                    .thenCompose(
                                            loaded -> {
                                                if (loaded.isEmpty()) {
                                                    return completed(
                                                            Optional.of(
                                                                    ZLinkAggregateCommitResult
                                                                            .STALE));
                                                }
                                                var participants = loaded.get();
                                                var request = participants.request();
                                                var rows = participants.rows();
                                                if (rows.isEmpty()) {
                                                    return completed(
                                                            Optional.of(
                                                                    ZLinkAggregateCommitResult
                                                                            .STALE));
                                                }
                                                int index = request.representativeIndex();
                                                var participant = request.participants().get(index);
                                                var representative = rows.get(index);
                                                var authority = representative.record();
                                                var attempt =
                                                        ZLinkAuthorityRelocation.matchCommitAttempt(
                                                                authority.relocation(),
                                                                fence.aggregateId(),
                                                                targetAttemptGeneration);
                                                if (!participant
                                                                .authorityKey()
                                                                .equals(representativeKey)
                                                        || !attempt.accepts(committed)
                                                        || (!committed
                                                                && !representativeStoreVersion
                                                                        .equals(
                                                                                authority
                                                                                        .visibleStoreVersion()))) {
                                                    return completed(
                                                            Optional.of(
                                                                    ZLinkAggregateCommitResult
                                                                            .STALE));
                                                }
                                                if (committed) {
                                                    var alreadyCommitted =
                                                            Optional.of(
                                                                    ZLinkAggregateCommitResult
                                                                            .ALREADY_COMMITTED);
                                                    var payloads =
                                                            ZLinkAggregateRelocationCoordinator
                                                                    .committedAuthorityPayloads(
                                                                            request);
                                                    return normalizeAggregateParticipants(
                                                                    fence,
                                                                    request,
                                                                    rows,
                                                                    payloads,
                                                                    cancellation,
                                                                    normalize)
                                                            .thenApply(ignored -> alreadyCommitted);
                                                }
                                                if (!aggregateMarkersMatch(request, fence, rows)) {
                                                    return completed(
                                                            Optional.of(
                                                                    ZLinkAggregateCommitResult
                                                                            .STALE));
                                                }
                                                List<ZLinkStoreCondition> conditions =
                                                        new ArrayList<>();
                                                conditions.add(
                                                        new ZLinkStoreVersionCondition(
                                                                representative.key(),
                                                                representative.value().version()));
                                                conditions.add(
                                                        ZLinkAggregateCommitBatch.markerCondition(
                                                                fence, found.value().version()));
                                                return publishAggregateCommit(
                                                        fence,
                                                        found.value().version(),
                                                        request,
                                                        rows,
                                                        acceptedReplies,
                                                        conditions,
                                                        cancellation,
                                                        normalize);
                                            });
                        });
    }

    private CompletionStage<Optional<ZLinkAggregateCommitResult>> publishAggregateCommit(
            ZLinkAggregateFence fence,
            ZLinkStoreVersion markerVersion,
            ZLinkAggregatePrepareRequest request,
            List<LoadedParticipant> rows,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            List<ZLinkStoreCondition> conditions,
            ZLinkStoreCancellation cancellation,
            boolean normalize) {
        var opaqueCancellation = adapt(cancellation);
        var committedPayloads =
                ZLinkAggregateRelocationCoordinator.committedAuthorityPayloads(request);
        return requireLiveOwner(request.targetOwner(), conditions, opaqueCancellation)
                .thenCompose(
                        live ->
                                live
                                        ? requireAggregateMembership(
                                                request,
                                                committedPayloads,
                                                rows,
                                                conditions,
                                                opaqueCancellation)
                                        : completed(false))
                .thenCompose(
                        live -> {
                            if (!live)
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            var batch =
                                    ZLinkAggregateCommitBatch.create(
                                            fence,
                                            request,
                                            acceptedReplies,
                                            conditions,
                                            index -> rows.get(index).record().allocation());
                            return writeAggregate(request, batch, opaqueCancellation)
                                    .whenComplete(
                                            (result, failure) -> {
                                                if (failure != null) {
                                                    // A read can confirm the commit.
                                                    normalizeAggregateParticipants(
                                                            fence,
                                                            request,
                                                            rows,
                                                            committedPayloads,
                                                            cancellation,
                                                            false);
                                                }
                                            })
                                    .thenCompose(
                                            result -> {
                                                if (!(result instanceof ZLinkStoreWriteApplied)) {
                                                    return retryAggregateCommit(
                                                            fence,
                                                            cancellation,
                                                            markerVersion,
                                                            request);
                                                }
                                                return normalizeAggregateParticipants(
                                                                fence,
                                                                request,
                                                                rows,
                                                                committedPayloads,
                                                                cancellation,
                                                                normalize)
                                                        .thenApply(
                                                                ignored ->
                                                                        Optional.of(
                                                                                ZLinkAggregateCommitResult
                                                                                        .COMMITTED));
                                            });
                        });
    }

    CompletionStage<ZLinkRelocationReplyRow> updateRelocationReply(
            ZLinkRelocationReplyRow update, ZLinkStoreCancellation cancellation) {
        return updateRelocationReply(update, adapt(cancellation), null);
    }

    private CompletionStage<ZLinkRelocationReplyRow> updateRelocationReply(
            ZLinkRelocationReplyRow update,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            Throwable uncertainWrite) {
        var key = update.key();
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return failed(
                                        new ZLinkAggregateRelocationCoordinator
                                                .RelocationDataLostException(
                                                "Accepted relocation reply row is missing."));
                            }
                            var value = found.value();
                            var current = ZLinkRelocationReplyRow.decode(key, value.bytes());
                            var next =
                                    update.transition(current, value.storeNow(), value.expiresAt());
                            if (next == null) return completed(current);
                            if (uncertainWrite != null) return failed(uncertainWrite);
                            var conditions = new ArrayList<ZLinkStoreCondition>();
                            conditions.add(new ZLinkStoreVersionCondition(key, value.version()));
                            return requireLiveOwner(update.writer(), conditions, cancellation)
                                    .thenCompose(
                                            live -> {
                                                if (!live) {
                                                    return failed(
                                                            new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .DATA_LOST,
                                                                    "Relocation reply writer lease"
                                                                            + " ended."));
                                                }
                                                return completed(null)
                                                        .thenCompose(
                                                                ignored ->
                                                                        write(
                                                                                new ZLinkStoreWriteRequest(
                                                                                        conditions,
                                                                                        List.of(
                                                                                                new ZLinkStorePut(
                                                                                                        key,
                                                                                                        next
                                                                                                                .encode(),
                                                                                                        next
                                                                                                                .retention()))),
                                                                                cancellation))
                                                        .handle(
                                                                (result, failure) ->
                                                                        new ReplyWrite(
                                                                                result, failure))
                                                        .thenCompose(
                                                                outcome -> {
                                                                    if (outcome.result()
                                                                            instanceof
                                                                            ZLinkStoreWriteApplied) {
                                                                        return completed(next);
                                                                    }
                                                                    return updateRelocationReply(
                                                                            update,
                                                                            cancellation,
                                                                            outcome.failure()
                                                                                            == null
                                                                                    ? new ZLinkFrameworkException(
                                                                                            ZLinkFrameworkErrorKind
                                                                                                    .UNAVAILABLE,
                                                                                            "Relocation"
                                                                                                    + " reply"
                                                                                                    + " row CAS"
                                                                                                    + " conflicted.")
                                                                                    : unwrapReplyWrite(
                                                                                            outcome
                                                                                                    .failure()));
                                                                });
                                            });
                        });
    }

    private record ReplyWrite(ZLinkStoreWriteResult result, Throwable failure) {}

    private static boolean isDataLost(Throwable failure) {
        return unwrapReplyWrite(failure) instanceof ZLinkFrameworkException lost
                && lost.kind() == ZLinkFrameworkErrorKind.DATA_LOST;
    }

    private static Throwable unwrapReplyWrite(Throwable cause) {
        while (cause instanceof java.util.concurrent.CompletionException
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause;
    }

    CompletionStage<Optional<ZLinkRelocationReplyRow>> readRelocationReply(
            UUID relocationId,
            ZLinkRelocationReplyRow.Source source,
            String operationId,
            ZLinkStoreCancellation cancellation) {
        var key = ZLinkRelocationReplyRow.key(relocationId, source, operationId);
        return provider.read(key, adapt(cancellation))
                .thenApply(
                        read ->
                                read instanceof ZLinkStoreReadFound found
                                        ? Optional.of(
                                                ZLinkRelocationReplyRow.decode(
                                                        key, found.value().bytes()))
                                        : Optional.empty());
    }

    CompletionStage<List<ZLinkRelocationReplyRow.Stored>> readActiveRelocationReplies(
            UUID relocationId, ZLinkStoreCancellation cancellation) {
        return scanActiveReplies(
                ZLinkRelocationReplyRow.prefix(relocationId),
                null,
                new ArrayList<>(),
                adapt(cancellation));
    }

    private CompletionStage<List<ZLinkRelocationReplyRow.Stored>> scanActiveReplies(
            String prefix,
            ZLinkStoreScanCursor cursor,
            List<ZLinkRelocationReplyRow.Stored> rows,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                prefix, cursor, ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreScanPageResult pageResult)) {
                                return failed(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Relocation reply snapshot expired."));
                            }
                            var page = pageResult.value();
                            for (var item : page.items()) {
                                ZLinkRelocationReplyRow row;
                                try {
                                    row =
                                            ZLinkRelocationReplyRow.decode(
                                                    item.key(), item.value().bytes());
                                } catch (
                                        ZLinkAggregateRelocationCoordinator
                                                        .RelocationDataLostException
                                                unreadable) {
                                    // The decoder reports the failed row. Other operations can
                                    // still renew.
                                    continue;
                                }
                                if (!row.terminal()) {
                                    rows.add(
                                            new ZLinkRelocationReplyRow.Stored(
                                                    row, item.value().expiresAt()));
                                }
                            }
                            return page.nextCursor() == null
                                    ? completed(List.copyOf(rows))
                                    : scanActiveReplies(
                                            prefix, page.nextCursor(), rows, cancellation);
                        });
    }

    private CompletionStage<Optional<ZLinkAggregateCommitResult>> retryAggregateCommit(
            ZLinkAggregateFence fence,
            ZLinkStoreCancellation cancellation,
            ZLinkStoreVersion initialVersion,
            ZLinkAggregatePrepareRequest request) {
        ZLinkStoreKey marker = aggregateKey(fence);
        var opaqueCancellation = adapt(cancellation);
        return provider.read(marker, opaqueCancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            }
                            PreparedAggregate current =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (!sameAggregateRequest(current, request)) {
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            }
                            if (current.state() == AGGREGATE_COMMITTED) {
                                // Re-enter through the representative attempt check.
                                return completed(Optional.empty());
                            }
                            if (current.state() != AGGREGATE_PREPARED
                                    || !found.value().version().equals(initialVersion)
                                    || cancellation.isCancellationRequested()) {
                                return completed(Optional.of(ZLinkAggregateCommitResult.STALE));
                            }
                            return requireLiveOwner(
                                            request.targetOwner(),
                                            new ArrayList<>(),
                                            opaqueCancellation)
                                    .thenCompose(
                                            live ->
                                                    live
                                                            ? completed(Optional.empty())
                                                            : completed(
                                                                    Optional.of(
                                                                            ZLinkAggregateCommitResult
                                                                                    .STALE)));
                        });
    }

    CompletionStage<byte[]> sealAggregateInventory(
            ZLinkAggregateFence fence,
            List<ZLinkAggregateParticipant> participants,
            ZLinkStoreCancellation cancellation) {
        return aggregateInventory.store(fence, participants, adapt(cancellation));
    }

    CompletionStage<List<ZLinkAggregateInventoryStore.StoredParticipant>> readAggregateInventory(
            ZLinkAggregateFence fence, byte[] digest, ZLinkStoreCancellation cancellation) {
        return aggregateInventory.load(fence, -1, digest, adapt(cancellation));
    }

    CompletionStage<Void> deleteAggregateInventory(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return provider.read(aggregateKey(fence), adapt(cancellation))
                .thenCompose(
                        aggregate ->
                                aggregate instanceof ZLinkStoreReadFound
                                        ? completed(null)
                                        : aggregateInventory.delete(fence, adapt(cancellation)));
    }

    CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(fence, "fence");
        return provider.read(aggregateKey(fence), adapt(cancellation))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(Optional.empty());
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (aggregate.state() != AGGREGATE_COMMITTED) {
                                return completed(Optional.empty());
                            }
                            return loadAggregateParticipants(fence, aggregate, adapt(cancellation))
                                    .handle(
                                            (participants, failure) -> {
                                                CompletionStage<
                                                                Optional<
                                                                        ZLinkAggregateProgressSnapshot>>
                                                        progress;
                                                if (failure == null) {
                                                    progress =
                                                            completed(
                                                                    Optional.of(
                                                                            new ZLinkAggregateProgressSnapshot(
                                                                                    fence,
                                                                                    found.value()
                                                                                            .version()
                                                                                            .value(),
                                                                                    participants
                                                                                            .request())));
                                                } else if (!ZLinkAggregateInventoryStore
                                                        .isMissingInventoryValue(failure)) {
                                                    progress = failed(failure);
                                                } else {
                                                    progress =
                                                            aggregateInventory
                                                                    .rootMissing(
                                                                            fence,
                                                                            adapt(cancellation))
                                                                    .thenCompose(
                                                                            missing ->
                                                                                    missing
                                                                                            ? completed(
                                                                                                    Optional
                                                                                                            .empty())
                                                                                            : failed(
                                                                                                    failure));
                                                }
                                                return progress;
                                            })
                                    .thenCompose(stage -> stage);
                        });
    }

    CompletionStage<Boolean> removeCommittedRemainder(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return provider.read(aggregateKey(fence), adapt(cancellation))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)
                                    || decodeAggregate(found.value().bytes(), fence).state()
                                            != AGGREGATE_COMMITTED) {
                                return completed(true);
                            }
                            return removeAggregateProgress(
                                    fence, found.value().version().value(), cancellation);
                        });
    }

    CompletionStage<Boolean> removeAggregateProgress(
            ZLinkAggregateFence fence,
            String expectedStoreVersion,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(fence, "fence");
        Objects.requireNonNull(expectedStoreVersion, "expectedStoreVersion");
        ZLinkStoreKey marker = aggregateKey(fence);
        var opaqueCancellation = adapt(cancellation);
        return provider.read(marker, opaqueCancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return aggregateInventory
                                        .delete(fence, opaqueCancellation)
                                        .thenApply(ignored -> true);
                            }
                            if (!found.value().version().value().equals(expectedStoreVersion)) {
                                return completed(false);
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (aggregate.state() != AGGREGATE_COMMITTED) {
                                return completed(false);
                            }
                            List<ZLinkStoreCondition> conditions = new ArrayList<>();
                            conditions.add(
                                    new ZLinkStoreVersionCondition(
                                            marker, found.value().version()));
                            // One cleanup order (01-location-runtime.ko.md:1685-1686): the
                            // inventory first, the aggregate record last. readAggregateProgress
                            // has already verified the inventory against the record's digest.
                            return requireLiveOwner(
                                            aggregate.targetOwner(), conditions, opaqueCancellation)
                                    .thenCompose(
                                            live ->
                                                    !live
                                                            ? completed(false)
                                                            : aggregateInventory
                                                                    .delete(
                                                                            fence,
                                                                            opaqueCancellation)
                                                                    .thenCompose(
                                                                            ignored ->
                                                                                    write(
                                                                                            new ZLinkStoreWriteRequest(
                                                                                                    conditions,
                                                                                                    List
                                                                                                            .of(
                                                                                                                    new ZLinkStoreDelete(
                                                                                                                            marker))),
                                                                                            opaqueCancellation))
                                                                    .thenApply(
                                                                            result ->
                                                                                    result
                                                                                            instanceof
                                                                                            ZLinkStoreWriteApplied));
                        });
    }

    CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        ZLinkStoreKey key = aggregateKey(fence);
        var opaqueCancellation = adapt(cancellation);
        return provider.read(key, opaqueCancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return clearAggregateMarkersByScan(fence, opaqueCancellation)
                                        .thenCompose(
                                                cleaned ->
                                                        cleaned
                                                                ? aggregateInventory
                                                                        .delete(
                                                                                fence,
                                                                                opaqueCancellation)
                                                                        .thenApply(
                                                                                ignored ->
                                                                                        ZLinkAggregateAbortResult
                                                                                                .ALREADY_ABORTED)
                                                                : completed(
                                                                        ZLinkAggregateAbortResult
                                                                                .STALE));
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (aggregate.state() == AGGREGATE_COMMITTED) {
                                return completed(ZLinkAggregateAbortResult.STALE);
                            }
                            if (aggregate.state() == AGGREGATE_ABORTED) {
                                return cleanUpAbortedAggregate(fence, cancellation);
                            }
                            // preparing and prepared need a complete inventory
                            // (01-location-runtime.ko.md:1688): anything missing or different is
                            // DataLost and nothing is written.
                            return persistAborted(fence, key, found, aggregate, cancellation);
                        });
    }

    // The state moves to aborted first (01-location-runtime.ko.md:1618) and returns the prepared
    // capacity in the same conditional write; only then is the inventory cleaned up.
    private CompletionStage<ZLinkAggregateAbortResult> persistAborted(
            ZLinkAggregateFence fence,
            ZLinkStoreKey key,
            ZLinkStoreReadFound found,
            PreparedAggregate aggregate,
            ZLinkStoreCancellation cancellation) {
        List<ZLinkStoreCondition> conditions = new ArrayList<>();
        conditions.add(new ZLinkStoreVersionCondition(key, found.value().version()));
        List<ZLinkStoreMutation> mutations = new ArrayList<>();
        var record = aggregateRecord(found.value().bytes());
        record.put("state", "aborted");
        mutations.add(new ZLinkStorePut(key, ZLinkAggregateInventoryStore.canonical(record), null));
        releasePreparedCapacity(aggregate, mutations);
        return writeStoredAggregate(
                        fence,
                        aggregate,
                        found.value().version(),
                        new ZLinkStoreWriteRequest(conditions, mutations),
                        adapt(cancellation))
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreWriteApplied)) {
                                // Reconstruct the abort from the current record.
                                return cancellation.isCancellationRequested()
                                        ? completed(ZLinkAggregateAbortResult.STALE)
                                        : abortAggregate(fence, cancellation);
                            }
                            return cleanUpAbortedAggregate(fence, cancellation);
                        });
    }

    // Spec order (01-location-runtime.ko.md:1685-1689): pages and participant change records, then
    // the root, then the aggregate record last. An aborted record without a root is already
    // cleaned; a root with children missing is an interrupted cleanup.
    private CompletionStage<ZLinkAggregateAbortResult> cleanUpAbortedAggregate(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        ZLinkStoreKey key = aggregateKey(fence);
        var opaqueCancellation = adapt(cancellation);
        return provider.read(key, opaqueCancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return abortAggregate(fence, cancellation);
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(found.value().bytes(), fence);
                            if (aggregate.state() != AGGREGATE_ABORTED) {
                                return abortAggregate(fence, cancellation);
                            }
                            return clearAggregateMarkersByScan(fence, opaqueCancellation)
                                    .thenCompose(
                                            cleaned -> {
                                                if (!cleaned) {
                                                    return completed(
                                                            ZLinkAggregateAbortResult.STALE);
                                                }
                                                return aggregateInventory
                                                        .delete(
                                                                fence,
                                                                aggregate.inventoryDigest(),
                                                                opaqueCancellation)
                                                        .thenCompose(
                                                                ignored ->
                                                                        write(
                                                                                        new ZLinkStoreWriteRequest(
                                                                                                List
                                                                                                        .of(
                                                                                                                new ZLinkStoreVersionCondition(
                                                                                                                        key,
                                                                                                                        found.value()
                                                                                                                                .version())),
                                                                                                List
                                                                                                        .of(
                                                                                                                new ZLinkStoreDelete(
                                                                                                                        key))),
                                                                                        opaqueCancellation)
                                                                                .thenCompose(
                                                                                        result ->
                                                                                                result
                                                                                                                instanceof
                                                                                                                ZLinkStoreWriteApplied
                                                                                                        ? completed(
                                                                                                                ZLinkAggregateAbortResult
                                                                                                                        .ABORTED)
                                                                                                        : cancellation
                                                                                                                        .isCancellationRequested()
                                                                                                                ? completed(
                                                                                                                        ZLinkAggregateAbortResult
                                                                                                                                .STALE)
                                                                                                                : abortAggregate(
                                                                                                                        fence,
                                                                                                                        cancellation)));
                                            });
                        });
    }

    private static void releasePreparedCapacity(
            PreparedAggregate aggregate, List<ZLinkStoreMutation> mutations) {
        if (aggregate.state() == AGGREGATE_PREPARED) {
            var deltas = new ZLinkCapacityCounters();
            deltas.change(aggregate.targetDescriptor(), aggregate.capacityBundle(), -1, 0);
            deltas.appendTo(mutations);
        }
    }

    CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner) {
        Objects.requireNonNull(owner, "owner");
        return removeAllByOwner(owner, () -> false);
    }

    private static final int OWNER_CLEANUP_MAX_BATCH_SIZE = 512;
    private static final ZLinkStoreCondition OWNER_CLEANUP_WORST_CASE_FENCE =
            new ZLinkStoreVersionCondition(
                    new ZLinkStoreKey(
                            "z" + "0".repeat(ZLinkLocationStoreLimits.MAXIMUM_KEY_BYTES - 1)),
                    new ZLinkStoreVersion(
                            "0".repeat(ZLinkLocationStoreLimits.MAXIMUM_VERSION_BYTES)));

    private record OwnerCleanupActiveItem(
            ZLinkStoreKey rowKey,
            ZLinkStoreVersion version,
            ZLinkPlacementAllocation allocation) {}

    private record OwnerCleanupBatchResult(long removed, boolean ownerInvalid) {}

    CompletionStage<Long> removeAllByOwner(
            ZLinkLocationOwnerToken owner,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return removeAllByOwner(owner, null, 0L, 0, cancellation);
    }

    private CompletionStage<Long> removeAllByOwner(
            ZLinkLocationOwnerToken owner,
            ZLinkStoreScanCursor cursor,
            long removed,
            int restartCount,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested())
            return failed(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                AUTHORITY_PREIMAGE_PREFIX,
                                cursor,
                                ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                if (restartCount >= 8) {
                                    return failed(
                                            new IllegalStateException(
                                                    "authority cleanup scan repeatedly expired"));
                                }
                                return removeAllByOwner(
                                        owner, null, removed, restartCount + 1, cancellation);
                            }
                            ZLinkStoreScanPage page = ((ZLinkStoreScanPageResult) result).value();
                            CompletionStage<OwnerCleanupBatchResult> cleanup =
                                    completed(new OwnerCleanupBatchResult(removed, false));
                            List<OwnerCleanupActiveItem> pendingActive = new ArrayList<>();
                            for (ZLinkStoreScanItem item : page.items()) {
                                if (decodeScannedAuthorityKey(item.key()) == null) continue;
                                AuthorityRecord record = decodeScannedAuthority(item);
                                if (record == null) {
                                    cleanup =
                                            flushPendingOwnerCleanup(
                                                    cleanup, owner, pendingActive, cancellation);
                                    cleanup =
                                            cleanup.thenCompose(
                                                    state -> {
                                                        if (state.ownerInvalid())
                                                            return completed(state);
                                                        if (cancellation.isCancellationRequested())
                                                            return failed(
                                                                    new java.util.concurrent
                                                                            .TimeoutException(
                                                                            "host shutdown deadline expired"));
                                                        return confirmScanFailure(
                                                                        item, cancellation)
                                                                .thenApply(ignored -> state);
                                                    });
                                    continue;
                                }
                                if (record.aggregate() != null
                                        || !record.ownerId().equals(owner.ownerId())
                                        || record.ownerLeaseGeneration()
                                                != owner.leaseGeneration()) {
                                    continue;
                                }
                                if (record.allocation().state()
                                        == ZLinkPlacementAllocationState.ACTIVE) {
                                    pendingActive.add(
                                            new OwnerCleanupActiveItem(
                                                    item.key(),
                                                    item.value().version(),
                                                    record.allocation()));
                                    if (pendingActive.size() >= OWNER_CLEANUP_MAX_BATCH_SIZE) {
                                        cleanup =
                                                flushPendingOwnerCleanup(
                                                        cleanup,
                                                        owner,
                                                        pendingActive,
                                                        cancellation);
                                    }
                                } else if (record.pendingCreation().isPresent()) {
                                    cleanup =
                                            flushPendingOwnerCleanup(
                                                    cleanup, owner, pendingActive, cancellation);
                                    String key = decodeAuthorityKey(item.key());
                                    var reservation =
                                            new ZLinkObjectReservation(
                                                    key,
                                                    item.value().version().value(),
                                                    record.objectGeneration(),
                                                    record.authorityOwnerGeneration(),
                                                    record.pendingCreation()
                                                            .get()
                                                            .reservationId(),
                                                    record.allocation().descriptor(),
                                                    record.allocation()
                                                            .descriptorLifecycleGeneration(),
                                                    owner);
                                    cleanup =
                                            cleanup.thenCompose(
                                                    state -> {
                                                        if (state.ownerInvalid())
                                                            return completed(state);
                                                        if (cancellation.isCancellationRequested())
                                                            return failed(
                                                                    new java.util.concurrent
                                                                            .TimeoutException(
                                                                            "host shutdown deadline expired"));
                                                        return abort(
                                                                        reservation,
                                                                        cancellation
                                                                                ::isCancellationRequested)
                                                                .thenCompose(
                                                                        write ->
                                                                                write
                                                                                                == ZLinkObjectAbortResult
                                                                                                        .ABORTED
                                                                                        ? completed(
                                                                                                true)
                                                                                        : write
                                                                                                        == ZLinkObjectAbortResult
                                                                                                                .STALE
                                                                                                ? releaseEndedReservation(
                                                                                                        key,
                                                                                                        item.value()
                                                                                                                .version()
                                                                                                                .value(),
                                                                                                        cancellation,
                                                                                                        owner,
                                                                                                        null,
                                                                                                        null)
                                                                                                : completed(
                                                                                                        false))
                                                                .thenApply(
                                                                        released ->
                                                                                released
                                                                                        ? new OwnerCleanupBatchResult(
                                                                                                Math
                                                                                                        .addExact(
                                                                                                                state
                                                                                                                        .removed(),
                                                                                                                1L),
                                                                                                false)
                                                                                        : state);
                                                    });
                                }
                            }
                            cleanup =
                                    flushPendingOwnerCleanup(
                                            cleanup, owner, pendingActive, cancellation);
                            return cleanup.thenCompose(
                                    state ->
                                            state.ownerInvalid()
                                                    ? completed(state.removed())
                                                    : continueOwnerCleanupScan(
                                                            owner,
                                                            page.nextCursor(),
                                                            state.removed(),
                                                            restartCount,
                                                            cancellation));
                        });
    }

    private CompletionStage<OwnerCleanupBatchResult> flushPendingOwnerCleanup(
            CompletionStage<OwnerCleanupBatchResult> prior,
            ZLinkLocationOwnerToken owner,
            List<OwnerCleanupActiveItem> pendingActive,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (pendingActive.isEmpty()) return prior;
        List<OwnerCleanupActiveItem> batch = List.copyOf(pendingActive);
        pendingActive.clear();
        return prior.thenCompose(
                state ->
                        state.ownerInvalid()
                                ? completed(state)
                                : flushActiveCleanupItems(owner, batch, 0, state.removed(), cancellation));
    }

    private static ZLinkStoreWriteRequest buildOwnerCleanupBatchRequest(
            ZLinkLocationOwnerToken owner, List<OwnerCleanupActiveItem> items) {
        List<ZLinkStoreCondition> conditions = new ArrayList<>(items.size() + 1);
        conditions.add(
                ZLinkOwnerLeaseRecordCodec.valueCondition(
                        owner.ownerId(), owner.leaseGeneration()));
        List<ZLinkStoreMutation> mutations = new ArrayList<>(items.size() + 4);
        var deltas = new ZLinkCapacityCounters();
        for (OwnerCleanupActiveItem item : items) {
            conditions.add(new ZLinkStoreVersionCondition(item.rowKey(), item.version()));
            mutations.add(new ZLinkStoreDelete(item.rowKey()));
            deltas.change(
                    item.allocation().descriptor(), item.allocation().capacityBundle(), 0, -1);
        }
        deltas.appendTo(mutations);
        return new ZLinkStoreWriteRequest(conditions, mutations);
    }

    private static boolean fitsOwnerCleanupBatchLimit(
            ZLinkLocationOwnerToken owner, List<OwnerCleanupActiveItem> items) {
        ZLinkStoreWriteRequest base = buildOwnerCleanupBatchRequest(owner, items);
        List<ZLinkStoreCondition> fencedConditions = new ArrayList<>(base.conditions().size() + 1);
        fencedConditions.addAll(base.conditions());
        fencedConditions.add(OWNER_CLEANUP_WORST_CASE_FENCE);
        return ZLinkLocationStoreLimits.batchLimit(
                        new ZLinkStoreWriteRequest(fencedConditions, base.mutations()))
                == ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS;
    }

    private CompletionStage<OwnerCleanupBatchResult> flushActiveCleanupItems(
            ZLinkLocationOwnerToken owner,
            List<OwnerCleanupActiveItem> items,
            int offset,
            long removed,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (offset >= items.size()) {
            return completed(new OwnerCleanupBatchResult(removed, false));
        }
        if (cancellation.isCancellationRequested()) {
            return failed(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        }
        int end = items.size();
        if (end - offset > 1 && !fitsOwnerCleanupBatchLimit(owner, items.subList(offset, end))) {
            int lo = 1;
            int hi = end - offset - 1;
            while (lo < hi) {
                int mid = (lo + hi + 1) >>> 1;
                if (fitsOwnerCleanupBatchLimit(owner, items.subList(offset, offset + mid))) {
                    lo = mid;
                } else {
                    hi = mid - 1;
                }
            }
            end = offset + lo;
        }
        int nextOffset = end;
        return deleteActiveCleanupChunk(owner, items.subList(offset, end), cancellation)
                .thenCompose(
                        result -> {
                            long total = Math.addExact(removed, result.removed());
                            if (result.ownerInvalid()) {
                                return completed(new OwnerCleanupBatchResult(total, true));
                            }
                            return flushActiveCleanupItems(
                                    owner, items, nextOffset, total, cancellation);
                        });
    }

    private CompletionStage<OwnerCleanupBatchResult> deleteActiveCleanupChunk(
            ZLinkLocationOwnerToken owner,
            List<OwnerCleanupActiveItem> chunk,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return failed(
                    new java.util.concurrent.TimeoutException("host shutdown deadline expired"));
        }
        ZLinkStoreWriteRequest request = buildOwnerCleanupBatchRequest(owner, chunk);
        return isolation
                .fence(request, cancellation)
                .handle(
                        (fenced, failure) -> {
                            if (failure != null) {
                                if (isDataLost(failure)) {
                                    return chunk.size() == 1
                                            ? completed(new OwnerCleanupBatchResult(0L, false))
                                            : bisectActiveCleanupChunk(owner, chunk, cancellation);
                                }
                                return this.<OwnerCleanupBatchResult>failed(failure);
                            }
                            return writeGuarded(fenced, cancellation)
                                    .thenCompose(
                                            result -> {
                                                if (result instanceof ZLinkStoreWriteApplied) {
                                                    return completed(
                                                            new OwnerCleanupBatchResult(
                                                                    chunk.size(), false));
                                                }
                                                if (cancellation.isCancellationRequested()) {
                                                    return failed(
                                                            new java.util.concurrent
                                                                    .TimeoutException(
                                                                    "host shutdown deadline expired"));
                                                }
                                                return isOwnerLeaseLive(owner, cancellation)
                                                        .thenCompose(
                                                                live -> {
                                                                    if (!live) {
                                                                        return completed(
                                                                                new OwnerCleanupBatchResult(
                                                                                        0L, true));
                                                                    }
                                                                    if (chunk.size() == 1) {
                                                                        return completed(
                                                                                new OwnerCleanupBatchResult(
                                                                                        0L, false));
                                                                    }
                                                                    return bisectActiveCleanupChunk(
                                                                            owner,
                                                                            chunk,
                                                                            cancellation);
                                                                });
                                            });
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<OwnerCleanupBatchResult> bisectActiveCleanupChunk(
            ZLinkLocationOwnerToken owner,
            List<OwnerCleanupActiveItem> chunk,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        int mid = chunk.size() >>> 1;
        return deleteActiveCleanupChunk(owner, chunk.subList(0, mid), cancellation)
                .thenCompose(
                        left -> {
                            if (left.ownerInvalid()) return completed(left);
                            return deleteActiveCleanupChunk(
                                            owner, chunk.subList(mid, chunk.size()), cancellation)
                                    .thenApply(
                                            right ->
                                                    new OwnerCleanupBatchResult(
                                                            Math.addExact(
                                                                    left.removed(),
                                                                    right.removed()),
                                                            right.ownerInvalid()));
                        });
    }

    private CompletionStage<Boolean> isOwnerLeaseLive(
            ZLinkLocationOwnerToken owner,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.read(ownerKey(owner.ownerId()), cancellation)
                .thenApply(
                        read ->
                                read instanceof ZLinkStoreReadFound found
                                        && ownerGeneration(found.value().bytes())
                                                == owner.leaseGeneration());
    }

    private CompletionStage<Long> continueOwnerCleanupScan(
            ZLinkLocationOwnerToken owner,
            ZLinkStoreScanCursor cursor,
            long removed,
            int restartCount,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return cursor == null
                ? completed(removed)
                : removeAllByOwner(owner, cursor, removed, restartCount, cancellation);
    }

    private CompletionStage<LoadedAggregate> loadAggregateParticipants(
            ZLinkAggregateFence fence,
            PreparedAggregate marker,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return aggregateInventory
                .load(fence, marker.participantCount(), marker.inventoryDigest(), cancellation)
                .thenCompose(
                        entries -> {
                            List<LoadedParticipant> rows = new ArrayList<>(entries.size());
                            List<ZLinkAggregateParticipant> participants =
                                    new ArrayList<>(entries.size());
                            CompletionStage<Void> reads = completed(null);
                            for (var entry : entries) {
                                var key = authorityKey(entry.authorityKey());
                                reads =
                                        reads.thenCompose(
                                                ignored ->
                                                        readAuthority(key, cancellation)
                                                                .thenAccept(
                                                                        exact -> {
                                                                            var read = exact.raw();
                                                                            if (!(read
                                                                                    instanceof
                                                                                    ZLinkStoreReadFound
                                                                                            found)) {
                                                                                throw new ZLinkAggregateRelocationCoordinator
                                                                                        .RelocationDataLostException(
                                                                                        "aggregate"
                                                                                                + " participant"
                                                                                                + " authority"
                                                                                                + " is missing");
                                                                            }
                                                                            var authority =
                                                                                    exact.record();
                                                                            rows.add(
                                                                                    new LoadedParticipant(
                                                                                            key,
                                                                                            found
                                                                                                    .value(),
                                                                                            authority));
                                                                            participants.add(
                                                                                    new ZLinkAggregateParticipant(
                                                                                            entry
                                                                                                    .authorityKey(),
                                                                                            authority
                                                                                                    .objectGeneration(),
                                                                                            authority
                                                                                                    .authorityOwnerGeneration(),
                                                                                            entry
                                                                                                    .expectedStoreVersion(),
                                                                                            entry
                                                                                                    .ownerTransition(),
                                                                                            entry
                                                                                                    .authorityPayload(),
                                                                                            entry
                                                                                                    .membershipMutation()));
                                                                        }));
                            }
                            return reads.thenApply(
                                    ignored ->
                                            new LoadedAggregate(
                                                    marker.request(participants), rows));
                        });
    }

    private static boolean aggregateMarkersMatch(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            List<LoadedParticipant> rows) {
        for (int index = 0; index < rows.size(); index++) {
            ZLinkAggregateParticipant participant = request.participants().get(index);
            AuthorityRecord record = rows.get(index).record();
            AggregateParticipantMarker marker = record.aggregate();
            if (marker == null
                    || !marker.aggregateId().equals(fence.aggregateId())
                    || marker.aggregateGeneration() != fence.aggregateGeneration()
                    || marker.index() != index
                    || !marker.expectedStoreVersion().equals(participant.expectedStoreVersion())
                    || marker.ownerTransition() != participant.ownerTransition()
                    || !Arrays.equals(
                            marker.authorityPayloadSha256(),
                            ZLinkAggregateInventoryStore.sha256(participant.authorityPayload()))
                    || !Arrays.equals(
                            marker.membershipMutationSha256(),
                            ZLinkAggregateInventoryStore.sha256(
                                    participant.membershipMutation()))) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameAggregateMarker(
            AggregateParticipantMarker marker,
            ZLinkAggregateFence fence,
            int index,
            ZLinkAggregateParticipant participant) {
        return marker != null
                && marker.aggregateId().equals(fence.aggregateId())
                && marker.aggregateGeneration() == fence.aggregateGeneration()
                && marker.index() == index
                && marker.expectedStoreVersion().equals(participant.expectedStoreVersion())
                && marker.ownerTransition() == participant.ownerTransition()
                && Arrays.equals(
                        marker.authorityPayloadSha256(),
                        ZLinkAggregateInventoryStore.sha256(participant.authorityPayload()))
                && Arrays.equals(
                        marker.membershipMutationSha256(),
                        ZLinkAggregateInventoryStore.sha256(participant.membershipMutation()));
    }

    private record MarkerKey(ZLinkAggregateFence fence, String key) {}

    private final Map<MarkerKey, Function<ZLinkStoreCancellation, CompletionStage<Void>>>
            unfinishedMarkers = new ConcurrentHashMap<>();

    CompletionStage<Void> normalizeCommittedMarker(
            ZLinkAggregateFence fence, String key, ZLinkStoreCancellation cancellation) {
        var marker = new MarkerKey(fence, key);
        var retry = unfinishedMarkers.get(marker);
        if (retry == null) return completed(null);
        if (cancellation.isCancellationRequested()) return failed(new CancellationException());
        return retry.apply(cancellation)
                .thenAccept(done -> unfinishedMarkers.remove(marker, retry));
    }

    void discardCommittedMarkers() {
        unfinishedMarkers.clear();
    }

    private CompletionStage<Void> normalizeAggregateParticipants(
            ZLinkAggregateFence fence,
            ZLinkAggregatePrepareRequest request,
            List<LoadedParticipant> rows,
            List<byte[]> committedPayloads,
            ZLinkStoreCancellation cancellation,
            boolean normalize) {
        var writes = new ArrayList<CompletableFuture<Void>>();
        for (int index = 0; index < request.participants().size(); index++) {
            int slot = index;
            var key = new MarkerKey(fence, request.participants().get(slot).authorityKey());
            var original = rows.get(slot).record();
            if (original.aggregate() == null) continue;
            var payload = committedPayloads.get(slot);
            unfinishedMarkers.putIfAbsent(
                    key,
                    signal ->
                            normalizeAggregateParticipant(
                                    fence, request, slot, payload, original, adapt(signal)));
            if (normalize) {
                writes.add(
                        completed((Void) null)
                                .thenCompose(
                                        ignored ->
                                                normalizeCommittedMarker(
                                                        fence, key.key(), cancellation))
                                .exceptionally(failure -> null)
                                .toCompletableFuture());
            }
        }
        return CompletableFuture.allOf(writes.toArray(CompletableFuture[]::new));
    }

    private CompletionStage<Void> normalizeAggregateParticipant(
            ZLinkAggregateFence fence,
            ZLinkAggregatePrepareRequest request,
            int index,
            byte[] committedPayload,
            AuthorityRecord original,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        ZLinkAggregateParticipant participant = request.participants().get(index);
        ZLinkStoreKey rowKey = authorityKey(participant.authorityKey());
        return readAuthority(rowKey, cancellation)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (read instanceof ZLinkStoreReadMissing) return completed(null);
                            var found = (ZLinkStoreReadFound) read;
                            AuthorityRecord current = exact.record();
                            AggregateParticipantMarker marker = current.aggregate();
                            if (marker == null
                                    || current.objectGeneration() != participant.objectGeneration()
                                    || current.authorityOwnerGeneration()
                                            != participant.sourceAuthorityOwnerGeneration()
                                    || !current.ownerId().equals(original.ownerId())
                                    || current.ownerLeaseGeneration()
                                            != original.ownerLeaseGeneration()
                                    || (current.relocation() != null
                                            && !current.relocation()
                                                    .relocationId()
                                                    .equals(fence.aggregateId()))
                                    || marker.targetAuthorityOwnerGeneration()
                                            != original.aggregate().targetAuthorityOwnerGeneration()
                                    || !marker.aggregateId().equals(fence.aggregateId())
                                    || marker.aggregateGeneration()
                                            != fence.aggregateGeneration()) {
                                return completed(null);
                            }
                            if (marker.index() != index
                                    || !marker.expectedStoreVersion()
                                            .equals(participant.expectedStoreVersion())
                                    || marker.ownerTransition() != participant.ownerTransition()) {
                                return failed(
                                        new IllegalStateException(
                                                "aggregate participant fence changed during"
                                                        + " normalization"));
                            }
                            if (!Arrays.equals(
                                    marker.authorityPayloadSha256(),
                                    ZLinkAggregateInventoryStore.sha256(
                                            participant.authorityPayload()))) {
                                return failed(
                                        new ZLinkAggregateRelocationCoordinator
                                                .RelocationDataLostException(
                                                "aggregate participant payload is invalid"));
                            }
                            if (cancellation.isCancellationRequested()) {
                                return failed(new CancellationException());
                            }
                            // A post-commit payload update belongs to the current StoreVersion.
                            byte[] payload =
                                    Arrays.equals(current.payload(), original.payload())
                                            ? committedPayload
                                            : current.payload();
                            AuthorityRecord next =
                                    current.committedAggregateParticipant(
                                            payload,
                                            request.targetDescriptor(),
                                            request.targetDescriptorLifecycleGeneration(),
                                            request.targetOwner(),
                                            Optional.empty());
                            List<ZLinkStoreMutation> mutations = new ArrayList<>();
                            mutations.add(new ZLinkStorePut(rowKey, encode(next), null));
                            return write(
                                            new ZLinkStoreWriteRequest(
                                                    List.of(
                                                            new ZLinkStoreVersionCondition(
                                                                    rowKey,
                                                                    found.value().version())),
                                                    mutations),
                                            cancellation)
                                    .thenCompose(
                                            result -> {
                                                if (result instanceof ZLinkStoreWriteApplied) {
                                                    return completed(null);
                                                }
                                                return failed(
                                                        new IllegalStateException(
                                                                "aggregate marker CAS conflicted"));
                                            });
                        });
    }

    private CompletionStage<AggregateMarkerInstallation> installAggregateMarkers(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            Instant retryDeadline) {
        Map<String, Long> targetOwnerGenerations = new java.util.LinkedHashMap<>();
        CompletionStage<AggregateMarkerInstallation> chain =
                completed(AggregateMarkerInstallation.installedResult(targetOwnerGenerations));
        List<ZLinkStoreKey> installed = new ArrayList<>();
        for (int index = 0; index < request.participants().size(); index++) {
            int participantIndex = index;
            chain =
                    chain.thenCompose(
                            result ->
                                    result.installed()
                                            ? installAggregateMarker(
                                                    request,
                                                    fence,
                                                    participantIndex,
                                                    installed,
                                                    targetOwnerGenerations,
                                                    cancellation,
                                                    retryDeadline)
                                            : completed(result));
        }
        return chain.thenCompose(
                result ->
                        result.installed()
                                ? completed(
                                        AggregateMarkerInstallation.installedResult(
                                                targetOwnerGenerations))
                                : clearAggregateMarkers(fence, installed, cancellation)
                                        .thenApply(ignored -> result));
    }

    private CompletionStage<AggregateMarkerInstallation> installAggregateMarker(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            int index,
            List<ZLinkStoreKey> installed,
            Map<String, Long> targetOwnerGenerations,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            Instant retryDeadline) {
        var participant = request.participants().get(index);
        var rowKey = authorityKey(participant.authorityKey());
        return readAuthority(rowKey, cancellation)
                .thenCompose(
                        exact -> {
                            var read = exact.raw();
                            if (!(read instanceof ZLinkStoreReadFound found)) {
                                return completed(AggregateMarkerInstallation.conflictResult());
                            }
                            var current = exact.record();
                            boolean newOwner =
                                    participant.ownerTransition()
                                            == ZLinkAuthorityGenerationTransition.NEW_OWNER;
                            var owner =
                                    newOwner
                                            ? request.targetOwner()
                                            : new ZLinkLocationOwnerToken(
                                                    current.ownerId(),
                                                    current.ownerLeaseGeneration());
                            List<ZLinkStoreCondition> conditions = new ArrayList<>();
                            return requireLiveOwner(owner, conditions, cancellation)
                                    .thenCompose(
                                            live -> {
                                                if (!live)
                                                    return completed(
                                                            AggregateMarkerInstallation
                                                                    .conflictResult());
                                                if (current.aggregate() != null) {
                                                    if (sameAggregateMarker(
                                                            current.aggregate(),
                                                            fence,
                                                            index,
                                                            participant)) {
                                                        targetOwnerGenerations.put(
                                                                participant.authorityKey(),
                                                                current.aggregate()
                                                                        .targetAuthorityOwnerGeneration());
                                                        return completed(
                                                                AggregateMarkerInstallation
                                                                        .installedResult(
                                                                                targetOwnerGenerations));
                                                    }
                                                    return completed(
                                                            AggregateMarkerInstallation
                                                                    .conflictResult());
                                                }
                                                if (!found.value()
                                                                .version()
                                                                .value()
                                                                .equals(
                                                                        participant
                                                                                .casStoreVersion())
                                                        || current.allocation().state()
                                                                != ZLinkPlacementAllocationState
                                                                        .ACTIVE) {
                                                    return completed(
                                                            AggregateMarkerInstallation
                                                                    .conflictResult());
                                                }
                                                CompletionStage<Counter> generation =
                                                        newOwner
                                                                ? nextAuthorityOwner(
                                                                        participant.authorityKey(),
                                                                        conditions,
                                                                        cancellation)
                                                                : completed(
                                                                        new Counter(
                                                                                current
                                                                                        .authorityOwnerGeneration(),
                                                                                List.of(),
                                                                                false));
                                                return generation.thenCompose(
                                                        counter -> {
                                                            if (counter.exhausted())
                                                                return completed(
                                                                        AggregateMarkerInstallation
                                                                                .exhaustedResult());
                                                            var visibleVersion =
                                                                    current.visibleStoreVersion()
                                                                                    == null
                                                                            ? found.value()
                                                                                    .version()
                                                                                    .value()
                                                                            : current
                                                                                    .visibleStoreVersion();
                                                            var marked =
                                                                    markAggregateParticipant(
                                                                            current,
                                                                            request,
                                                                            index,
                                                                            counter.value(),
                                                                            visibleVersion);
                                                            conditions.add(
                                                                    new ZLinkStoreVersionCondition(
                                                                            rowKey,
                                                                            found.value()
                                                                                    .version()));
                                                            List<ZLinkStoreMutation> mutations =
                                                                    new ArrayList<>(
                                                                            counter.mutations());
                                                            mutations.add(
                                                                    new ZLinkStorePut(
                                                                            rowKey,
                                                                            encode(marked),
                                                                            null));
                                                            return write(
                                                                            new ZLinkStoreWriteRequest(
                                                                                    conditions,
                                                                                    mutations),
                                                                            cancellation)
                                                                    .thenCompose(
                                                                            result -> {
                                                                                if (result
                                                                                        instanceof
                                                                                        ZLinkStoreWriteApplied) {
                                                                                    installed.add(
                                                                                            rowKey);
                                                                                    targetOwnerGenerations
                                                                                            .put(
                                                                                                    participant
                                                                                                            .authorityKey(),
                                                                                                    counter
                                                                                                            .value());
                                                                                    return completed(
                                                                                            AggregateMarkerInstallation
                                                                                                    .installedResult(
                                                                                                            targetOwnerGenerations));
                                                                                }
                                                                                return resolveAggregateMarkerRace(
                                                                                        request,
                                                                                        fence,
                                                                                        index,
                                                                                        rowKey,
                                                                                        cancellation,
                                                                                        retryDeadline);
                                                                            });
                                                        });
                                            });
                        });
    }

    private CompletionStage<AggregateMarkerInstallation> resolveAggregateMarkerRace(
            ZLinkAggregatePrepareRequest request,
            ZLinkAggregateFence fence,
            int index,
            ZLinkStoreKey rowKey,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            Instant retryDeadline) {
        return readAuthority(rowKey, cancellation)
                .thenCompose(
                        exact -> {
                            var raced = exact.raw();
                            if (!(raced instanceof ZLinkStoreReadFound found)
                                    || !sameAggregateMarker(
                                            exact.record().aggregate(),
                                            fence,
                                            index,
                                            request.participants().get(index))) {
                                return completed(AggregateMarkerInstallation.conflictResult());
                            }
                            return provider.read(aggregateKey(fence), cancellation)
                                    .thenCompose(
                                            aggregateRead -> {
                                                if (!(aggregateRead
                                                        instanceof
                                                        ZLinkStoreReadFound aggregateFound)) {
                                                    return completed(
                                                            AggregateMarkerInstallation
                                                                    .conflictResult());
                                                }
                                                var aggregate =
                                                        decodeAggregate(
                                                                aggregateFound.value().bytes(),
                                                                fence);
                                                if (!sameAggregateRequest(aggregate, request)
                                                        || (aggregate.state() != AGGREGATE_STAGING
                                                                && aggregate.state()
                                                                        != AGGREGATE_PREPARED)) {
                                                    return completed(
                                                            AggregateMarkerInstallation
                                                                    .conflictResult());
                                                }
                                                return prepareAggregate(
                                                                request,
                                                                cancellation
                                                                        ::isCancellationRequested,
                                                                retryDeadline)
                                                        .thenApply(
                                                                AggregateMarkerInstallation
                                                                        ::reenteredResult);
                                            });
                        });
    }

    private CompletionStage<Boolean> clearAggregateMarkers(
            ZLinkAggregateFence fence,
            List<ZLinkStoreKey> installed,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        CompletionStage<Boolean> chain = completed(true);
        for (ZLinkStoreKey rowKey : installed) {
            chain =
                    chain.thenCompose(
                            ok ->
                                    readAuthority(rowKey, cancellation)
                                            .thenCompose(
                                                    exact -> {
                                                        var read = exact.raw();
                                                        if (!(read
                                                                instanceof
                                                                ZLinkStoreReadFound found)) {
                                                            return completed(ok);
                                                        }
                                                        AuthorityRecord current = exact.record();
                                                        AggregateParticipantMarker marker =
                                                                current.aggregate();
                                                        if (marker == null
                                                                || !marker.aggregateId()
                                                                        .equals(fence.aggregateId())
                                                                || marker.aggregateGeneration()
                                                                        != fence
                                                                                .aggregateGeneration()) {
                                                            return completed(ok);
                                                        }
                                                        return clearAggregateMarker(
                                                                        fence,
                                                                        rowKey,
                                                                        found,
                                                                        current,
                                                                        false,
                                                                        cancellation)
                                                                .thenApply(
                                                                        cleared -> ok && cleared);
                                                    }));
        }
        return chain;
    }

    private CompletionStage<Boolean> clearAggregateMarkersByScan(
            ZLinkAggregateFence fence,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return clearAggregateMarkersByScan(fence, null, cancellation, 0);
    }

    private CompletionStage<Boolean> clearAggregateMarkersByScan(
            ZLinkAggregateFence fence,
            ZLinkStoreScanCursor cursor,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            int restartCount) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                AUTHORITY_PREIMAGE_PREFIX,
                                cursor,
                                ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreScanExpired) {
                                if (restartCount >= 8) {
                                    return failed(
                                            new IllegalStateException(
                                                    "aggregate marker cleanup scan repeatedly"
                                                            + " expired"));
                                }
                                return clearAggregateMarkersByScan(
                                        fence, null, cancellation, restartCount + 1);
                            }
                            ZLinkStoreScanPage page = ((ZLinkStoreScanPageResult) result).value();
                            CompletionStage<Boolean> cleared = completed(true);
                            for (ZLinkStoreScanItem item : page.items()) {
                                if (decodeScannedAuthorityKey(item.key()) == null) continue;
                                AuthorityRecord record = decodeScannedAuthority(item);
                                if (record == null) {
                                    cleared =
                                            cleared.thenCompose(
                                                    ok ->
                                                            confirmScanFailure(item, cancellation)
                                                                    .thenApply(ignored -> ok));
                                    continue;
                                }
                                AggregateParticipantMarker marker = record.aggregate();
                                if (marker == null
                                        || !marker.aggregateId().equals(fence.aggregateId())
                                        || marker.aggregateGeneration()
                                                != fence.aggregateGeneration()) {
                                    continue;
                                }
                                cleared =
                                        cleared.thenCompose(
                                                ok ->
                                                        clearAggregateMarker(
                                                                        fence,
                                                                        item.key(),
                                                                        new ZLinkStoreReadFound(
                                                                                item.value()),
                                                                        record,
                                                                        true,
                                                                        cancellation)
                                                                .thenApply(value -> ok && value));
                            }
                            return cleared.thenCompose(
                                    ok ->
                                            page.nextCursor() == null
                                                    ? completed(ok)
                                                    : clearAggregateMarkersByScan(
                                                                    fence,
                                                                    page.nextCursor(),
                                                                    cancellation,
                                                                    restartCount)
                                                            .thenApply(next -> ok && next));
                        });
    }

    private CompletionStage<Boolean> clearAggregateMarker(
            ZLinkAggregateFence fence,
            ZLinkStoreKey rowKey,
            ZLinkStoreReadFound found,
            AuthorityRecord current,
            boolean clearRelocation,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        AggregateParticipantMarker marker = current.aggregate();
        if (marker == null
                || !marker.aggregateId().equals(fence.aggregateId())
                || marker.aggregateGeneration() != fence.aggregateGeneration()) {
            return completed(true);
        }
        AuthorityRecord clearedRecord =
                clearRelocation
                        ? current.withoutAbortedAggregate(fence.aggregateId())
                        : current.withAggregate(null, null);
        return write(
                        new ZLinkStoreWriteRequest(
                                List.of(
                                        new ZLinkStoreVersionCondition(
                                                rowKey, found.value().version())),
                                List.of(new ZLinkStorePut(rowKey, encode(clearedRecord), null))),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkStoreWriteApplied) {
                                return completed(true);
                            }
                            if (cancellation.isCancellationRequested()) {
                                return completed(false);
                            }
                            // Reconstruct the cleanup from the current row: an overlapping cleanup
                            // may already have cleared this marker.
                            return readConfirmed(rowKey, cancellation)
                                    .thenCompose(
                                            exact -> {
                                                if (!(exact.raw()
                                                        instanceof ZLinkStoreReadFound latest)) {
                                                    return completed(true);
                                                }
                                                // Unchanged: its isolation marker rejects every
                                                // write, so a retry cannot succeed.
                                                if (latest.value()
                                                        .version()
                                                        .equals(found.value().version())) {
                                                    return completed(false);
                                                }
                                                return clearAggregateMarker(
                                                        fence,
                                                        rowKey,
                                                        latest,
                                                        exact.record(),
                                                        clearRelocation,
                                                        cancellation);
                                            });
                        });
    }

    private <T> CompletionStage<Optional<T>> recoverMissingAggregateInventory(
            CompletionStage<T> read,
            ZLinkAggregateFence fence,
            ZLinkStoreKey aggregateKey,
            ZLinkStoreVersion expectedAggregateVersion,
            byte expectedAggregateState,
            ZLinkStoreKey expectedRowKey,
            ZLinkStoreVersion expectedRowVersion,
            boolean allowCommittedRootMissing,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return read.handle(
                        (value, failure) -> {
                            if (failure == null) {
                                return completed(Optional.of(value));
                            }
                            if (!ZLinkAggregateInventoryStore.isMissingInventoryValue(failure)) {
                                return this.<Optional<T>>failed(failure);
                            }
                            return provider.read(aggregateKey, cancellation)
                                    .thenCompose(
                                            aggregateRead -> {
                                                if (!(aggregateRead
                                                                instanceof
                                                                ZLinkStoreReadFound latestAggregate)
                                                        || !latestAggregate
                                                                .value()
                                                                .version()
                                                                .equals(expectedAggregateVersion)
                                                        || decodeAggregate(
                                                                                latestAggregate
                                                                                        .value()
                                                                                        .bytes(),
                                                                                fence)
                                                                        .state()
                                                                != expectedAggregateState) {
                                                    return completed(Optional.<T>empty());
                                                }
                                                if (expectedRowKey != null) {
                                                    return provider.read(
                                                                    expectedRowKey, cancellation)
                                                            .thenCompose(
                                                                    rowRead ->
                                                                            rowRead
                                                                                                    instanceof
                                                                                                    ZLinkStoreReadFound
                                                                                                            latestRow
                                                                                            && latestRow
                                                                                                    .value()
                                                                                                    .version()
                                                                                                    .equals(
                                                                                                            expectedRowVersion)
                                                                                    ? this
                                                                                            .<Optional<
                                                                                                            T>>
                                                                                                    failed(
                                                                                                            failure)
                                                                                    : completed(
                                                                                            Optional
                                                                                                    .<T>
                                                                                                            empty()));
                                                }
                                                if (allowCommittedRootMissing) {
                                                    return aggregateInventory
                                                            .rootMissing(fence, cancellation)
                                                            .thenCompose(
                                                                    missing ->
                                                                            missing
                                                                                    ? completed(
                                                                                            Optional
                                                                                                    .<T>
                                                                                                            empty())
                                                                                    : this
                                                                                            .<Optional<
                                                                                                            T>>
                                                                                                    failed(
                                                                                                            failure));
                                                }
                                                return this.<Optional<T>>failed(failure);
                                            });
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<ZLinkAuthorityWriteResult> put(
            ZLinkStoreKey key,
            ZLinkAuthoritySnapshot current,
            AuthorityRecord next,
            List<ZLinkStoreCondition> conditions,
            ZLinkStoreCancellation cancellation,
            String authorityKey,
            ZLinkAuthorityMutation mutation,
            boolean rereadOnConflict) {
        var opaqueCancellation = adapt(cancellation);
        return spotMembershipFailure(
                        current.decodedAuthority().actor(),
                        next.payload(),
                        conditions,
                        opaqueCancellation)
                .thenCompose(
                        failure -> {
                            if (failure != null)
                                return rereadOnConflict
                                        ? readAuthorityConflict(key, failure, opaqueCancellation)
                                        : completed(new ZLinkAuthorityConflict(current, failure));
                            return writeAuthority(
                                    key,
                                    current,
                                    next,
                                    conditions,
                                    List.of(new ZLinkStorePut(key, encode(next), null)),
                                    cancellation,
                                    authorityKey,
                                    mutation);
                        });
    }

    private CompletionStage<ZLinkFrameworkErrorKind> spotMembershipFailure(
            ZLinkActorAuthorityPayloadCodec.ActorAuthority previous,
            byte[] payload,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload);
        if (actor.isEmpty()
                || actor.get().currentSpotKind()
                        != systems.zlink.framework.spots.ZLinkSpotKind.USER.value()) {
            return completed(null);
        }
        var membership = actor.get();
        if (previous != null
                && previous.state() == ZLinkActorAuthorityPayloadCodec.State.READY
                && previous.currentSpotKind() == membership.currentSpotKind()
                && previous.currentSpotId().equals(membership.currentSpotId())
                && previous.currentSpotGeneration() == membership.currentSpotGeneration())
            return completed(null);
        var key = authorityKey(ZLinkAuthorityKeyCodec.spot(membership.currentSpotId()));
        return readAuthority(key, cancellation)
                .thenCompose(
                        exact ->
                                evaluateSpotMembership(
                                        key, exact, membership, conditions, cancellation));
    }

    private CompletionStage<ZLinkFrameworkErrorKind> evaluateSpotMembership(
            ZLinkStoreKey key,
            ExactAuthority exact,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority membership,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        var read = exact.raw();
        if (!(read instanceof ZLinkStoreReadFound found))
            return completed(ZLinkFrameworkErrorKind.NOT_FOUND);
        return projectRead(key, exact, cancellation)
                .thenCompose(
                        projected -> {
                            if (!(projected instanceof ZLinkAuthoritySnapshot record)) {
                                return completed(ZLinkFrameworkErrorKind.NOT_FOUND);
                            }
                            var spot = record.decodedAuthority().spot();
                            if (!record.storeVersion().equals(found.value().version().value())
                                    || record.objectGeneration()
                                            != membership.currentSpotGeneration()
                                    || spot == null
                                    || spot.user().isEmpty()
                                    || !spot.spotId().equals(membership.currentSpotId())
                                    || spot.state()
                                            != ZLinkServiceAuthorityPayloadCodec.State.READY)
                                return completed(ZLinkFrameworkErrorKind.UNAVAILABLE);
                            var priorVersion =
                                    conditions.stream()
                                            .filter(
                                                    condition ->
                                                            condition
                                                                            instanceof
                                                                            ZLinkStoreVersionCondition
                                                                                    version
                                                                    && version.key().equals(key))
                                            .map(
                                                    condition ->
                                                            (ZLinkStoreVersionCondition) condition)
                                            .findFirst();
                            if (priorVersion.isPresent()
                                    && !priorVersion
                                            .get()
                                            .expected()
                                            .equals(found.value().version()))
                                return completed(ZLinkFrameworkErrorKind.UNAVAILABLE);
                            if (priorVersion.isEmpty())
                                conditions.add(
                                        new ZLinkStoreVersionCondition(
                                                key, found.value().version()));
                            return provider.read(ownerKey(record.ownerId()), cancellation)
                                    .thenApply(
                                            ownerRead -> {
                                                if (!(ownerRead
                                                                instanceof
                                                                ZLinkStoreReadFound ownerFound)
                                                        || ownerGeneration(
                                                                        ownerFound.value().bytes())
                                                                != record.ownerLeaseGeneration()
                                                        || ownerFound.value().expiresAt() == null
                                                        || !ownerFound
                                                                .value()
                                                                .expiresAt()
                                                                .isAfter(
                                                                        ownerFound
                                                                                .value()
                                                                                .storeNow()))
                                                    return ZLinkFrameworkErrorKind.UNAVAILABLE;
                                                var required =
                                                        ZLinkOwnerLeaseRecordCodec.valueCondition(
                                                                record.ownerId(),
                                                                record.ownerLeaseGeneration());
                                                var prior =
                                                        conditions.stream()
                                                                .filter(
                                                                        condition ->
                                                                                condition
                                                                                                instanceof
                                                                                                ZLinkStoreValueCondition
                                                                                                        value
                                                                                        && value.key()
                                                                                                .equals(
                                                                                                        required
                                                                                                                .key()))
                                                                .map(
                                                                        condition ->
                                                                                (ZLinkStoreValueCondition)
                                                                                        condition)
                                                                .findFirst();
                                                if (prior.isPresent())
                                                    return Arrays.equals(
                                                                    prior.get().expected(),
                                                                    required.expected())
                                                            ? null
                                                            : ZLinkFrameworkErrorKind.UNAVAILABLE;
                                                conditions.add(required);
                                                return null;
                                            });
                        });
    }

    private CompletionStage<Boolean> requireAggregateMembership(
            ZLinkAggregatePrepareRequest request,
            List<byte[]> committedPayloads,
            List<LoadedParticipant> rows,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        CompletionStage<Boolean> valid = completed(true);
        var participants = request.participants();
        for (int index = 0; index < participants.size(); index++) {
            byte[] payload = committedPayloads.get(index);
            var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload);
            if (actor.isPresent()) {
                String spotKey = ZLinkAuthorityKeyCodec.spot(actor.get().currentSpotId());
                var targetIndex =
                        java.util.stream.IntStream.range(0, participants.size())
                                .filter(i -> participants.get(i).authorityKey().equals(spotKey))
                                .findFirst();
                if (targetIndex.isPresent()) {
                    int i = targetIndex.getAsInt();
                    if (participants.get(i).objectGeneration()
                                    != actor.get().currentSpotGeneration()
                            || new ZLinkServiceAuthorityPayloadCodec()
                                    .decode(committedPayloads.get(i))
                                    .filter(
                                            spot ->
                                                    spot.user().isPresent()
                                                            && spot.spotId()
                                                                    .equals(
                                                                            actor.get()
                                                                                    .currentSpotId()))
                                    .isEmpty()) return completed(false);
                    continue;
                }
            }
            var row = rows.get(index);
            var previousActor = row.record().decodedAuthority().actor();
            valid =
                    valid.thenCompose(
                            previous ->
                                    previous
                                            ? spotMembershipFailure(
                                                            previousActor,
                                                            payload,
                                                            conditions,
                                                            cancellation)
                                                    .thenApply(failure -> failure == null)
                                            : completed(false));
        }
        return valid;
    }

    private CompletionStage<ZLinkAuthorityWriteResult> writeAuthority(
            ZLinkStoreKey key,
            ZLinkAuthoritySnapshot initial,
            AuthorityRecord next,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations,
            ZLinkStoreCancellation cancellation,
            String authorityKey,
            ZLinkAuthorityMutation mutation) {
        var opaqueCancellation = adapt(cancellation);
        return write(new ZLinkStoreWriteRequest(conditions, mutations), opaqueCancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreWriteApplied applied)) {
                                return canRebuild(
                                                key,
                                                initial.storeVersion(),
                                                null,
                                                new ZLinkLocationOwnerToken(
                                                        initial.ownerId(),
                                                        initial.ownerLeaseGeneration()),
                                                opaqueCancellation)
                                        .thenComposeAsync(
                                                unchanged ->
                                                        unchanged
                                                                ? compareExchange(
                                                                        authorityKey,
                                                                        new ZLinkAuthorityExpectFound(
                                                                                initial
                                                                                        .storeVersion()),
                                                                        mutation,
                                                                        cancellation)
                                                                : read(authorityKey, cancellation)
                                                                        .thenApply(
                                                                                ZLinkAuthorityConflict
                                                                                        ::new),
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            }
                            if (mutation instanceof ZLinkAuthorityDelete) {
                                return completed(
                                        new ZLinkAuthorityDeleted(
                                                initial.storeVersion(), applied.storeNow()));
                            }
                            ZLinkStoreVersion version = applied.putVersions().get(key);
                            return completed(stored(next, version.value(), applied.storeNow()));
                        });
    }

    private CompletionStage<Boolean> canRebuild(
            ZLinkStoreKey key,
            String initialVersion,
            String reservationId,
            ZLinkLocationOwnerToken owner,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) return completed(false);
        return isolation
                .requireVisible(decodeAuthorityKey(key), cancellation)
                .thenCompose(ignored -> readAuthority(key, cancellation, initialVersion))
                .thenCompose(
                        read ->
                                canRebuild(read, initialVersion, reservationId)
                                        ? requireLiveOwner(owner, new ArrayList<>(), cancellation)
                                        : completed(false));
    }

    private static boolean canRebuild(
            ExactAuthority exact, String initialVersion, String reservationId) {
        var read = exact.raw();
        if (initialVersion == null) return read instanceof ZLinkStoreReadMissing;
        if (!(read instanceof ZLinkStoreReadFound found)
                || !found.value().version().value().equals(initialVersion)) return false;
        return reservationId == null
                || exact.record()
                        .pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .filter(reservationId::equals)
                        .isPresent();
    }

    private CompletionStage<Boolean> requireLiveOwner(
            AuthorityRecord record,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return requireLiveOwner(
                new ZLinkLocationOwnerToken(record.ownerId(), record.ownerLeaseGeneration()),
                conditions,
                cancellation);
    }

    private CompletionStage<Boolean> requireLiveOwner(
            ZLinkLocationOwnerToken owner,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        ZLinkStoreKey key = ownerKey(owner.ownerId());
        return provider.read(key, cancellation)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found)
                                    || ownerGeneration(found.value().bytes())
                                            != owner.leaseGeneration()) {
                                return false;
                            }
                            conditions.add(
                                    ZLinkOwnerLeaseRecordCodec.valueCondition(
                                            owner.ownerId(), owner.leaseGeneration()));
                            return true;
                        });
    }

    /**
     * Adds the lease this host writes with, unless the batch already holds the same lease. False
     * when the host does not hold it any more.
     */
    private CompletionStage<Boolean> requireWriter(
            ZLinkLocationOwnerToken alreadyRequired,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (writer == null) return completed(true);
        return writer.token()
                .map(
                        token ->
                                token.equals(alreadyRequired)
                                        ? completed(true)
                                        : requireLiveOwner(token, conditions, cancellation))
                .orElseGet(() -> completed(false));
    }

    private CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return isolation
                .fence(request, cancellation)
                .thenCompose(batch -> writeGuarded(batch, cancellation));
    }

    private CompletionStage<ZLinkStoreWriteResult> writeAggregate(
            ZLinkAggregatePrepareRequest aggregate,
            ZLinkStoreWriteRequest request,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return isolation
                .guardAggregate(
                        request,
                        aggregate.participants().stream()
                                .map(ZLinkAggregateParticipant::authorityKey),
                        cancellation)
                .thenCompose(batch -> writeGuarded(batch, cancellation));
    }

    /**
     * Changing the aggregate root also changes the projection of every participant.
     *
     * @param version the version of the aggregate record that {@code aggregate} was read from
     */
    private CompletionStage<ZLinkStoreWriteResult> writeStoredAggregate(
            ZLinkAggregateFence fence,
            PreparedAggregate aggregate,
            ZLinkStoreVersion version,
            ZLinkStoreWriteRequest request,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return aggregateInventory
                .load(
                        fence,
                        aggregate.participantCount(),
                        aggregate.inventoryDigest(),
                        cancellation)
                .<CompletionStage<ZLinkStoreWriteResult>>handle(
                        (participants, failure) -> {
                            if (failure != null) {
                                return isDataLost(failure)
                                        ? conflictIfChanged(
                                                aggregateKey(fence), version, failure, cancellation)
                                        : failed(failure);
                            }
                            return isolation
                                    .guardAggregate(
                                            request,
                                            participants.stream()
                                                    .map(
                                                            ZLinkAggregateInventoryStore
                                                                            .StoredParticipant
                                                                    ::authorityKey),
                                            cancellation)
                                    .thenCompose(batch -> writeGuarded(batch, cancellation));
                        })
                .thenCompose(stage -> stage);
    }

    /**
     * A lost inventory only proves damage while the aggregate record is the one the caller read. If
     * the record changed, an overlapping cleanup may have deleted the inventory, so the caller's
     * write lost the race.
     */
    private CompletionStage<ZLinkStoreWriteResult> conflictIfChanged(
            ZLinkStoreKey key,
            ZLinkStoreVersion version,
            Throwable lost,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkStoreReadFound found) {
                                return found.value().version().equals(version)
                                        ? failed(lost)
                                        : completed(
                                                new ZLinkStoreWriteConflict(
                                                        found.value().storeNow()));
                            }
                            return completed(
                                    new ZLinkStoreWriteConflict(
                                            ((ZLinkStoreReadMissing) read).storeNow()));
                        });
    }

    private CompletionStage<ZLinkStoreWriteResult> writeGuarded(
            ZLinkStoreWriteRequest request,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (ZLinkLocationStoreLimits.batchLimit(request)
                != ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Authority change exceeds one Location Store batch");
        return provider.write(request, cancellation)
                .thenApply(ZLinkProviderAuthorityRepository::requireConsistent);
    }

    private static ZLinkStoreWriteResult requireConsistent(ZLinkStoreWriteResult result) {
        if (result instanceof ZLinkStoreWriteCorrupt)
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DATA_LOST,
                    "Location Store capacity record is inconsistent");
        return result;
    }

    private CompletionStage<ZLinkStoreReadResult> readConditioned(
            ZLinkStoreKey key,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.read(key, cancellation)
                .thenApply(
                        read -> {
                            conditions.add(
                                    read instanceof ZLinkStoreReadFound found
                                            ? new ZLinkStoreVersionCondition(
                                                    key, found.value().version())
                                            : new ZLinkStoreMissingCondition(key));
                            return read;
                        });
    }

    /** No normal authority write can bypass the marker. Only §3.5 may end it. */
    CompletionStage<Boolean> cleanupIsolation(String key, ZLinkStoreCancellation cancellation) {
        var active = adapt(cancellation);
        return isolation.end(
                key,
                ownerLeaseWait,
                active,
                raw -> {
                    var conditions = new ArrayList<ZLinkStoreCondition>();
                    // A new claim must invalidate the holder scan before deletion.
                    return readConditioned(
                                    ZLinkProviderOwnerLeaseRepository.OWNER_COUNTER,
                                    conditions,
                                    active)
                            .thenCompose(
                                    counter ->
                                            readConditioned(
                                                    generationKey("object-counter", key),
                                                    conditions,
                                                    active))
                            .thenCompose(
                                    object ->
                                            readConditioned(
                                                            generationKey(
                                                                    "authority-owner-counter", key),
                                                            conditions,
                                                            active)
                                                    .thenCompose(
                                                            owner ->
                                                                    cleanupAllocation(
                                                                            key,
                                                                            raw,
                                                                            object,
                                                                            owner,
                                                                            conditions,
                                                                            active)));
                });
    }

    private CompletionStage<ZLinkAuthorityIsolation.Cleanup> cleanupAllocation(
            String key,
            ZLinkStoreValue raw,
            ZLinkStoreReadResult object,
            ZLinkStoreReadResult owner,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        // Both permanent counters are absent only for an unissued ID, even if JSON claims
        // otherwise.
        if (object instanceof ZLinkStoreReadMissing && owner instanceof ZLinkStoreReadMissing)
            return completed(new ZLinkAuthorityIsolation.Cleanup(conditions, List.of()));
        if (!(object instanceof ZLinkStoreReadFound incarnation)
                || !(owner instanceof ZLinkStoreReadFound ownership)) return completed(null);
        var current = cleanupMetadata(raw.bytes());
        if (current == null
                || !issued(incarnation, current.objectGeneration())
                || !issued(ownership, current.authorityOwnerGeneration())) return completed(null);
        var identity = ZLinkAuthorityKeyCodec.decode(key);
        var allocation = current.allocation();
        var kind = allocation.objectKind();
        boolean actor = kind == ZLinkPlacementObjectKind.ACTOR;
        var expected =
                actor
                        ? ZLinkPlacementCapacityBundle.actor(1)
                        : ZLinkPlacementCapacityBundle.spot(kind, allocation.stableType(), 1);
        var pending = allocation.state() == ZLinkPlacementAllocationState.PENDING;
        if (identity.kind().equals("actor") != actor
                || !expected.equals(allocation.capacityBundle())
                || pending != current.pendingCreation().isPresent()
                || current.aggregate() != null
                || current.relocation() != null
                || current.visibleStoreVersion() != null
                || ZLinkAuthoritySnapshot.DecodedAuthority.decode(current.payload(), kind) != null
                || ZLinkCanonicalRelocationAuthorityStateCodec.decode(current.payload()) != null)
            return completed(null);

        var changes = new ArrayList<ZLinkStoreMutation>();
        var descriptor = allocation.descriptor();
        var descriptorKey =
                ZLinkProviderDescriptorRepository.meshKey(descriptor.meshName(), descriptor.rid());
        var deltas = new ZLinkCapacityCounters();
        deltas.change(descriptor, allocation.capacityBundle(), pending ? -1 : 0, pending ? 0 : -1);
        deltas.appendTo(changes);
        return readConditioned(descriptorKey, conditions, cancellation)
                .thenCompose(
                        ignored -> {
                            var cleanup = new ZLinkAuthorityIsolation.Cleanup(conditions, changes);
                            if (pending || kind != ZLinkPlacementObjectKind.USER_SPOT)
                                return completed(cleanup);
                            // User Spot membership is stored on the Actor.
                            return readEndedSpotMembers(
                                            identity.id(),
                                            current.objectGeneration(),
                                            null,
                                            new ArrayList<>(),
                                            cancellation,
                                            false)
                                    .thenApply(members -> members.isEmpty() ? cleanup : null);
                        });
    }

    private static boolean issued(ZLinkStoreReadFound counter, long generation) {
        try {
            return generation > 0
                    && generation
                            < ZLinkLocationStoreFormat.decodeGeneration(counter.value().bytes());
        } catch (ZLinkFrameworkException invalid) {
            if (invalid.kind() != ZLinkFrameworkErrorKind.DATA_LOST) throw invalid;
            return false;
        }
    }

    /** Validate all canonical fields independently of the broken ZLAU envelope. */
    private static AuthorityRecord cleanupMetadata(byte[] bytes) {
        try {
            var fields = CANONICAL_JSON.readTree(bytes);
            var record = decode(bytes);
            if (record.ownerLeaseGeneration() <= 0
                    || !fields.equals(CANONICAL_JSON.readTree(encodeUnchecked(record))))
                return null;
            return record;
        } catch (IOException
                | IllegalStateException
                | ZLinkAggregateRelocationCoordinator.RelocationDataLostException invalid) {
            return null;
        }
    }

    private static ZLinkStoreKey generationKey(String counter, String authorityKey) {
        var identity = ZLinkAuthorityKeyCodec.decode(authorityKey);
        return ZLinkOpaqueRecordKey.of(
                GENERATION_NAMESPACE + counter, identity.kind(), identity.id());
    }

    /** True for the two issuing counters of one ID (Location Store §8). */
    static boolean isGenerationKey(ZLinkStoreKey key) {
        return key.value().startsWith(OBJECT_COUNTER_PREFIX)
                || key.value().startsWith(AUTHORITY_OWNER_COUNTER_PREFIX);
    }

    private CompletionStage<Counters> nextPair(
            String authorityKey,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        var objectKey = generationKey("object-counter", authorityKey);
        var ownerKey = generationKey("authority-owner-counter", authorityKey);
        return provider.read(objectKey, cancellation)
                .thenCompose(
                        object ->
                                provider.read(ownerKey, cancellation)
                                        .thenCompose(
                                                owner -> {
                                                    CompletionStage<Long> floor =
                                                            object instanceof ZLinkStoreReadFound
                                                                            && owner
                                                                                    instanceof
                                                                                    ZLinkStoreReadFound
                                                                    ? completed(1L)
                                                                    : generationFloor(cancellation);
                                                    return floor.thenApply(
                                                            initial -> {
                                                                var nextObject =
                                                                        issue(
                                                                                objectKey,
                                                                                object,
                                                                                initial,
                                                                                conditions);
                                                                if (nextObject.exhausted()) {
                                                                    return Counters
                                                                            .exhaustedResult();
                                                                }
                                                                var nextOwner =
                                                                        issue(
                                                                                ownerKey,
                                                                                owner,
                                                                                initial,
                                                                                conditions);
                                                                return nextOwner.exhausted()
                                                                        ? Counters.exhaustedResult()
                                                                        : new Counters(
                                                                                nextObject.value(),
                                                                                nextOwner.value(),
                                                                                concat(
                                                                                        nextObject
                                                                                                .mutations(),
                                                                                        nextOwner
                                                                                                .mutations()),
                                                                                false);
                                                            });
                                                }));
    }

    private CompletionStage<Counter> nextAuthorityOwner(
            String key,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return nextCounter(generationKey("authority-owner-counter", key), conditions, cancellation);
    }

    private CompletionStage<Counter> nextCounter(
            ZLinkStoreKey key,
            List<ZLinkStoreCondition> conditions,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkStoreReadFound) {
                                return completed(issue(key, read, 1L, conditions));
                            }
                            return generationFloor(cancellation)
                                    .thenApply(initial -> issue(key, read, initial, conditions));
                        });
    }

    private CompletionStage<Long> generationFloor(
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return provider.read(ZLinkLocationStoreFormat.FLOOR, cancellation)
                .thenApply(
                        floor ->
                                floor instanceof ZLinkStoreReadFound found
                                        ? ZLinkLocationStoreFormat.decodeGeneration(
                                                found.value().bytes())
                                        : 1L);
    }

    private static Counter issue(
            ZLinkStoreKey key,
            ZLinkStoreReadResult read,
            long initial,
            List<ZLinkStoreCondition> conditions) {
        long value;
        if (read instanceof ZLinkStoreReadFound found) {
            conditions.add(new ZLinkStoreVersionCondition(key, found.value().version()));
            value = ZLinkLocationStoreFormat.decodeGeneration(found.value().bytes());
        } else {
            conditions.add(new ZLinkStoreMissingCondition(key));
            value = initial;
        }
        return value == Long.MAX_VALUE
                ? Counter.exhaustedResult()
                : new Counter(
                        value,
                        List.of(
                                new ZLinkStorePut(
                                        key,
                                        ZLinkLocationStoreFormat.encodeCounter(value + 1),
                                        null)),
                        false);
    }

    private static ZLinkAuthorityMissing missingAuthority(ZLinkStoreReadResult result) {
        return new ZLinkAuthorityMissing(((ZLinkStoreReadMissing) result).storeNow());
    }

    private CompletionStage<ZLinkAuthorityReadResult> projectRead(
            ZLinkStoreKey key,
            ExactAuthority exact,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        if (!(exact.raw() instanceof ZLinkStoreReadFound found)) {
            return completed(missingAuthority(exact.raw()));
        }
        ZLinkStoreValue value = found.value();
        return projectRead(key, value, exact.record(), cancellation);
    }

    private CompletionStage<ZLinkAuthorityReadResult> projectRead(
            ZLinkStoreKey key,
            ZLinkStoreValue value,
            AuthorityRecord record,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        AggregateParticipantMarker marker = record.aggregate();
        if (marker == null) {
            return completed(snapshot(record, value.version().value(), value.storeNow()));
        }
        ZLinkAggregateFence fence =
                new ZLinkAggregateFence(marker.aggregateId(), marker.aggregateGeneration());
        return provider.read(aggregateKey(fence), cancellation)
                .thenCompose(
                        aggregateRead -> {
                            if (!(aggregateRead instanceof ZLinkStoreReadFound aggregateFound)) {
                                return projectIfChanged(
                                        key,
                                        value.version(),
                                        new IllegalStateException(
                                                "aggregate participant references a missing"
                                                        + " aggregate marker"),
                                        cancellation);
                            }
                            PreparedAggregate aggregate =
                                    decodeAggregate(aggregateFound.value().bytes(), fence);
                            if (aggregate.state() == AGGREGATE_ABORTED) {
                                return completed(
                                        snapshot(
                                                record.withoutAbortedAggregate(fence.aggregateId()),
                                                value.version().value(),
                                                value.storeNow()));
                            }
                            if (aggregate.state() != AGGREGATE_COMMITTED) {
                                return completed(
                                        snapshot(
                                                record,
                                                record.visibleStoreVersion(),
                                                value.storeNow()));
                            }
                            return aggregateInventory
                                    .readParticipantPayload(
                                            fence,
                                            marker.index(),
                                            marker.authorityPayloadSha256(),
                                            cancellation)
                                    .<ZLinkAuthorityReadResult>thenApply(
                                            payload -> {
                                                byte[] committedPayload =
                                                        ZLinkAggregateRelocationCoordinator
                                                                .committedAuthorityPayload(
                                                                        payload,
                                                                        aggregate
                                                                                .targetDescriptor(),
                                                                        aggregate
                                                                                .targetDescriptorLifecycleGeneration(),
                                                                        aggregate.targetOwner(),
                                                                        marker.ownerTransition());
                                                AuthorityRecord projected =
                                                        record.committedAggregateParticipant(
                                                                        committedPayload,
                                                                        aggregate
                                                                                .targetDescriptor(),
                                                                        aggregate
                                                                                .targetDescriptorLifecycleGeneration(),
                                                                        aggregate.targetOwner(),
                                                                        record.pendingCreation())
                                                                .withDecodedAuthority(
                                                                        ZLinkAuthoritySnapshot
                                                                                .DecodedAuthority
                                                                                .read(
                                                                                        committedPayload,
                                                                                        record.allocation()
                                                                                                .objectKind(),
                                                                                        decodeAuthorityKey(
                                                                                                key)));
                                                return snapshot(
                                                        projected,
                                                        value.version().value(),
                                                        value.storeNow());
                                            })
                                    .exceptionallyCompose(
                                            failure ->
                                                    isDataLost(failure)
                                                            ? projectIfChanged(
                                                                    key,
                                                                    value.version(),
                                                                    failure,
                                                                    cancellation)
                                                            : failed(failure));
                        });
    }

    /**
     * A cleanup deletes the aggregate values once it has cleared the markers, so a lost value only
     * proves damage while the row is the one the marker was read from. A changed row is projected
     * again, unless it was isolated meanwhile.
     */
    private CompletionStage<ZLinkAuthorityReadResult> projectIfChanged(
            ZLinkStoreKey key,
            ZLinkStoreVersion version,
            Throwable lost,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readAuthority(key, cancellation)
                .thenCompose(
                        exact -> {
                            if (!(exact.raw() instanceof ZLinkStoreReadFound found)) {
                                return completed(missingAuthority(exact.raw()));
                            }
                            if (found.value().version().equals(version)) return failed(lost);
                            return isolation
                                    .requireVisible(decodeAuthorityKey(key), cancellation)
                                    .thenCompose(ignored -> projectRead(key, exact, cancellation));
                        });
    }

    private static ZLinkAuthoritySnapshot snapshot(
            AuthorityRecord record, String version, Instant storeNow) {
        return new ZLinkAuthoritySnapshot(
                version,
                record.payload(),
                record.objectGeneration(),
                record.authorityOwnerGeneration(),
                record.ownerId(),
                record.ownerLeaseGeneration(),
                record.allocation(),
                record.pendingCreation(),
                storeNow,
                record.relocation(),
                record.aggregate() == null ? 0 : record.aggregate().aggregateGeneration(),
                record.decodedAuthority());
    }

    private static ZLinkAuthorityStored stored(
            AuthorityRecord record, String version, Instant storeNow) {
        return new ZLinkAuthorityStored(
                version,
                record.payload(),
                record.objectGeneration(),
                record.authorityOwnerGeneration(),
                record.ownerId(),
                record.ownerLeaseGeneration(),
                record.allocation(),
                storeNow);
    }

    private static boolean matches(
            ZLinkStoreValue authority,
            AuthorityRecord current,
            ZLinkObjectReservation reservation) {
        return authority.version().value().equals(reservation.storeVersion())
                && reservedAs(current, reservation)
                && current.pendingCreation()
                        .map(ZLinkPendingObjectCreation::reservationId)
                        .filter(reservation.reservationVersion()::equals)
                        .isPresent();
    }

    /** Whether the record holds the incarnation and the owner of this reservation. */
    private static boolean reservedAs(AuthorityRecord current, ZLinkObjectReservation reservation) {
        return current.objectGeneration() == reservation.objectGeneration()
                && current.authorityOwnerGeneration() == reservation.authorityOwnerGeneration()
                && current.ownerId().equals(reservation.targetOwner().ownerId())
                && current.ownerLeaseGeneration() == reservation.targetOwner().leaseGeneration();
    }

    // --- Authority record canonical JSON (21-location-runtime.md#2.4) ---
    //
    // Top-level: {recordVersion:1, payload(base64), objectGeneration,
    // authorityOwnerGeneration, ownerId, ownerLeaseGeneration, allocation,
    // pendingCreation}. Except for `payload`, integer fields are JSON
    // strings (64-bit values). Aggregate markers and visibleStoreVersion
    // use the shared top-level fields during aggregate recovery.

    static AuthorityRecord markAggregateParticipant(
            AuthorityRecord current,
            ZLinkAggregatePrepareRequest request,
            int index,
            long targetOwnerGeneration,
            String visibleVersion) {
        var participant = request.participants().get(index);
        var marker =
                new AggregateParticipantMarker(
                        request.aggregateId(),
                        request.aggregateGeneration(),
                        index,
                        participant.expectedStoreVersion(),
                        participant.ownerTransition(),
                        targetOwnerGeneration,
                        ZLinkAggregateInventoryStore.sha256(participant.authorityPayload()),
                        ZLinkAggregateInventoryStore.sha256(participant.membershipMutation()));
        return current.withAggregate(marker, visibleVersion)
                .withRelocation(
                        participant.relocation() == null
                                ? current.relocation()
                                : participant.relocation());
    }

    static byte[] encode(AuthorityRecord value) {
        byte[] encoded = encodeUnchecked(value);
        // Location runtime §3.2: the whole authority record value must fit the Store value
        // limit. This is the single check; every authority write encodes through here and a
        // record over the limit is rejected as a caller error before anything is written.
        if (encoded.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    "authority record encoded size "
                            + encoded.length
                            + " exceeds the Store value limit "
                            + ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES);
        }
        return encoded;
    }

    private static byte[] encodeUnchecked(AuthorityRecord value) {
        ObjectNode root = CANONICAL_JSON.createObjectNode();
        root.put(FIELD_RECORD_VERSION, AUTHORITY_RECORD_VERSION);
        root.put("payload", Base64.getEncoder().encodeToString(value.payload()));
        root.put("objectGeneration", Long.toUnsignedString(value.objectGeneration()));
        root.put(
                "authorityOwnerGeneration",
                Long.toUnsignedString(value.authorityOwnerGeneration()));
        root.put("ownerId", value.ownerId());
        root.put("ownerLeaseGeneration", Long.toUnsignedString(value.ownerLeaseGeneration()));
        root.set("allocation", encodeAllocation(value.allocation()));
        if (value.pendingCreation().isPresent()) {
            root.set(
                    "pendingCreation",
                    encodePendingCreation(
                            value.pendingCreation().orElseThrow(),
                            value.allocation().objectKind()));
        } else {
            root.putNull("pendingCreation");
        }
        if (value.aggregate() != null || value.relocation() != null) {
            ObjectNode aggregate =
                    value.aggregate() == null
                            ? CANONICAL_JSON.createObjectNode()
                            : encodeAggregateMarker(value.aggregate());
            if (value.relocation() != null) aggregate.set("relocation", value.relocation().json());
            root.set("aggregate", aggregate);
        }
        if (value.visibleStoreVersion() != null) {
            root.put("visibleStoreVersion", value.visibleStoreVersion());
        }
        try {
            return CANONICAL_JSON.writeValueAsBytes(root);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Failed to encode authority record", error);
        }
    }

    private static ObjectNode encodeAllocation(ZLinkPlacementAllocation allocation) {
        ObjectNode node = CANONICAL_JSON.createObjectNode();
        node.put("state", allocationStateWire(allocation.state()));
        node.put("objectKind", authorityObjectKindWire(allocation.objectKind()));
        node.put("stableType", allocation.stableType());
        ObjectNode descriptor = CANONICAL_JSON.createObjectNode();
        descriptor.put("meshName", allocation.descriptor().meshName());
        descriptor.put("routingIdHex", allocation.descriptor().rid().toHex());
        node.set("descriptor", descriptor);
        node.put(
                "descriptorLifecycleGeneration",
                Long.toUnsignedString(allocation.descriptorLifecycleGeneration()));
        node.set("capacity", encodeCapacityBundle(allocation.capacityBundle()));
        return node;
    }

    private static ObjectNode encodeCapacityBundle(ZLinkPlacementCapacityBundle bundle) {
        ObjectNode node = CANONICAL_JSON.createObjectNode();
        node.put("actors", bundle.actorSlots());
        node.put("spots", bundle.spotSlots());
        if (bundle.spotType().isPresent()) {
            ZLinkSpotTypeCapacityDelta delta = bundle.spotType().orElseThrow();
            ObjectNode spotType = CANONICAL_JSON.createObjectNode();
            spotType.put("objectKind", authorityObjectKindWire(delta.objectKind()));
            spotType.put("stableType", delta.stableType());
            spotType.put("count", delta.slots());
            node.set("spotType", spotType);
        } else {
            node.putNull("spotType");
        }
        return node;
    }

    private static ObjectNode encodePendingCreation(
            ZLinkPendingObjectCreation pending, ZLinkPlacementObjectKind kind) {
        ObjectNode node = CANONICAL_JSON.createObjectNode();
        node.put("reservationId", pending.reservationId());
        return node;
    }

    private static ObjectNode encodeAggregateMarker(AggregateParticipantMarker aggregate) {
        ObjectNode marker = CANONICAL_JSON.createObjectNode();
        marker.put("aggregateId", aggregate.aggregateId().toString());
        marker.put("aggregateGeneration", Long.toUnsignedString(aggregate.aggregateGeneration()));
        marker.put("index", aggregate.index());
        marker.put("expectedStoreVersion", aggregate.expectedStoreVersion());
        marker.put(
                "ownerTransition",
                switch (aggregate.ownerTransition()) {
                    case PRESERVE -> OWNER_TRANSITION_PRESERVE;
                    case NEW_OWNER -> OWNER_TRANSITION_NEW_OWNER;
                });
        marker.put(
                "targetAuthorityOwnerGeneration",
                Long.toUnsignedString(aggregate.targetAuthorityOwnerGeneration()));
        marker.put(
                "authorityPayloadSha256",
                HexFormat.of().formatHex(aggregate.authorityPayloadSha256()));
        marker.put(
                "membershipMutationSha256",
                HexFormat.of().formatHex(aggregate.membershipMutationSha256()));
        return marker;
    }

    private static String allocationStateWire(ZLinkPlacementAllocationState state) {
        return switch (state) {
            case PENDING -> "reserved";
            case ACTIVE -> "active";
        };
    }

    private static ZLinkPlacementAllocationState allocationStateFromWire(String value) {
        return switch (value) {
            case "reserved" -> ZLinkPlacementAllocationState.PENDING;
            case "active" -> ZLinkPlacementAllocationState.ACTIVE;
            default -> throw new IllegalStateException("Unrecognized allocation state: " + value);
        };
    }

    private static String authorityObjectKindWire(ZLinkPlacementObjectKind kind) {
        return switch (kind) {
            case ACTOR -> "actor";
            case USER_SPOT -> "userSpot";
            case INSTANCE_SPOT -> "instanceSpot";
        };
    }

    private static ZLinkPlacementObjectKind authorityObjectKindFromWire(String value) {
        return switch (value) {
            case "actor" -> ZLinkPlacementObjectKind.ACTOR;
            case "userSpot" -> ZLinkPlacementObjectKind.USER_SPOT;
            case "instanceSpot" -> ZLinkPlacementObjectKind.INSTANCE_SPOT;
            default -> throw new IllegalStateException("Unrecognized objectKind: " + value);
        };
    }

    private record ExactAuthority(ZLinkStoreReadResult raw, AuthorityRecord record) {}

    /** Only a successful exact read supplies the version we may isolate. */
    private CompletionStage<ExactAuthority> readAuthority(
            ZLinkStoreKey key,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readAuthority(key, cancellation, null);
    }

    private CompletionStage<ExactAuthority> readAuthority(
            ZLinkStoreKey key,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            String expectedVersion) {
        return provider.read(key, cancellation)
                .thenCompose(raw -> completeReadAuthority(key, raw, cancellation, expectedVersion));
    }

    private CompletionStage<ExactAuthority> completeReadAuthority(
            ZLinkStoreKey key,
            ZLinkStoreReadResult raw,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation,
            String expectedVersion) {
        // Rebuilding a failed CAS only concerns the version that lost the race.
        if (!(raw instanceof ZLinkStoreReadFound found)
                || expectedVersion != null
                        && !expectedVersion.equals(found.value().version().value()))
            return completed(new ExactAuthority(raw, null));
        try {
            return completed(new ExactAuthority(raw, decodeStored(key, found.value().bytes())));
        } catch (ZLinkFrameworkException failure) {
            if (failure.kind() != ZLinkFrameworkErrorKind.DATA_LOST) throw failure;
            return isolation
                    .isolate(decodeAuthorityKey(key), found.value(), cancellation)
                    .exceptionally(
                            error -> {
                                var cause = unwrapReplyWrite(error);
                                if (cause instanceof ZLinkLocationStoreFailure) {
                                    failure.addSuppressed(cause);
                                    throw failure;
                                }
                                throw new java.util.concurrent.CompletionException(cause);
                            })
                    .thenComposeAsync(
                            isolated ->
                                    isolated
                                            ? failed(failure)
                                            : readAuthority(key, cancellation, expectedVersion),
                            ZLinkExecutionSubmission.infrastructureExecutor());
        }
    }

    private static AuthorityRecord decodeStored(ZLinkStoreKey key, byte[] bytes) {
        AuthorityRecord record;
        try {
            record = decode(bytes);
        } catch (IllegalStateException
                | ZLinkAggregateRelocationCoordinator.RelocationDataLostException invalid) {
            throw ZLinkAuthoritySnapshot.unreadable(decodeAuthorityKey(key), invalid);
        }
        return record.withDecodedAuthority(
                ZLinkAuthoritySnapshot.DecodedAuthority.read(
                        record.payload(),
                        record.allocation().objectKind(),
                        decodeAuthorityKey(key)));
    }

    // Snapshot bytes may already be stale. Only isolate what an exact read confirms.
    private CompletionStage<Void> confirmScanFailure(
            ZLinkStoreScanItem item,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readConfirmed(item.key(), cancellation).thenApply(ignored -> null);
    }

    /** A row isolated after the scan is skipped like a row the scan could not read. */
    private CompletionStage<Void> skipIfIsolated(
            String authorityKey,
            Throwable failure,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return isolation
                .requireVisible(authorityKey, cancellation)
                .<CompletionStage<Void>>handle(
                        (visible, isolated) ->
                                isDataLost(isolated)
                                        ? completed(null)
                                        : failed(isolated == null ? failure : isolated))
                .thenCompose(stage -> stage);
    }

    /** A row the exact read confirms as unreadable is isolated and returned without a value. */
    private CompletionStage<ExactAuthority> readConfirmed(
            ZLinkStoreKey key,
            systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
        return readAuthority(key, cancellation)
                .exceptionally(
                        failure -> {
                            if (!isDataLost(failure))
                                throw new java.util.concurrent.CompletionException(failure);
                            return new ExactAuthority(null, null);
                        });
    }

    private static AuthorityRecord decodeScannedAuthority(ZLinkStoreScanItem item) {
        try {
            return decodeStored(item.key(), item.value().bytes());
        } catch (ZLinkFrameworkException failure) {
            if (failure.kind() != ZLinkFrameworkErrorKind.DATA_LOST) throw failure;
            return null;
        }
    }

    static AuthorityRecord decode(byte[] bytes) {
        try {
            JsonNode root = CANONICAL_JSON.readTree(bytes);
            if (root.path(FIELD_RECORD_VERSION).asInt(-1) != AUTHORITY_RECORD_VERSION) {
                throw new IllegalStateException(
                        "Location Store authority record has an unrecognized" + " recordVersion");
            }
            byte[] payload = Base64.getDecoder().decode(root.path("payload").asText());
            long objectGeneration = Long.parseUnsignedLong(root.path("objectGeneration").asText());
            long ownerGeneration =
                    Long.parseUnsignedLong(root.path("authorityOwnerGeneration").asText());
            JsonNode owner = root.path("ownerId");
            if (!owner.isTextual() || owner.textValue().isEmpty()) {
                throw new IllegalStateException(
                        "Location Store authority record has invalid ownerId");
            }
            String ownerId = owner.textValue();
            long ownerLeaseGeneration =
                    Long.parseUnsignedLong(root.path("ownerLeaseGeneration").asText());
            ZLinkPlacementAllocation allocation = decodeAllocation(root.path("allocation"));
            JsonNode pendingNode = root.path("pendingCreation");
            Optional<ZLinkPendingObjectCreation> pending =
                    pendingNode.isMissingNode() || pendingNode.isNull()
                            ? Optional.empty()
                            : Optional.of(
                                    decodePendingCreation(pendingNode, allocation.objectKind()));
            JsonNode markerNode = root.path("aggregate");
            if (markerNode.isNull())
                throw new IllegalStateException("Invalid null authority aggregate");
            AggregateParticipantMarker aggregate =
                    markerNode.isMissingNode() ? null : decodeAggregateMarker(markerNode);
            JsonNode visible = root.path("visibleStoreVersion");
            String visibleStoreVersion = visible.isTextual() ? visible.asText() : null;
            return new AuthorityRecord(
                    payload,
                    objectGeneration,
                    ownerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pending,
                    aggregate,
                    visibleStoreVersion,
                    markerNode.has("relocation")
                            ? new ZLinkAuthorityRelocation(markerNode.get("relocation"))
                            : null);
        } catch (ZLinkAggregateRelocationCoordinator.RelocationDataLostException failure) {
            throw failure;
        } catch (IOException | RuntimeException failure) {
            throw new IllegalStateException("Location Store authority record is invalid", failure);
        }
    }

    private static ZLinkPlacementAllocation decodeAllocation(JsonNode node) {
        JsonNode descriptor = node.path("descriptor");
        return new ZLinkPlacementAllocation(
                allocationStateFromWire(node.path("state").asText()),
                authorityObjectKindFromWire(node.path("objectKind").asText()),
                node.path("stableType").asText(),
                new ZLinkMeshNodeDescriptorKey(
                        descriptor.path("meshName").asText(),
                        RoutingId.fromHex(descriptor.path("routingIdHex").asText())),
                Long.parseUnsignedLong(node.path("descriptorLifecycleGeneration").asText()),
                decodeCapacityBundle(node.path("capacity")));
    }

    private static ZLinkPlacementCapacityBundle decodeCapacityBundle(JsonNode node) {
        JsonNode spotTypeNode = node.path("spotType");
        Optional<ZLinkSpotTypeCapacityDelta> spotType =
                spotTypeNode.isMissingNode() || spotTypeNode.isNull()
                        ? Optional.empty()
                        : Optional.of(
                                new ZLinkSpotTypeCapacityDelta(
                                        authorityObjectKindFromWire(
                                                spotTypeNode.path("objectKind").asText()),
                                        spotTypeNode.path("stableType").asText(),
                                        spotTypeNode.path("count").asInt()));
        return new ZLinkPlacementCapacityBundle(
                node.path("actors").asInt(), node.path("spots").asInt(), spotType);
    }

    private static ZLinkPendingObjectCreation decodePendingCreation(
            JsonNode node, ZLinkPlacementObjectKind kind) {
        if (node.size() != 1 || !node.path("reservationId").isTextual()) {
            throw new IllegalStateException("Invalid pending creation");
        }
        return new ZLinkPendingObjectCreation(node.path("reservationId").textValue());
    }

    private static AggregateParticipantMarker decodeAggregateMarker(JsonNode node) {
        ZLinkAuthorityRelocation.object(node);
        String[] fields = {
            "aggregateId",
            "aggregateGeneration",
            "index",
            "expectedStoreVersion",
            "ownerTransition",
            "targetAuthorityOwnerGeneration",
            "authorityPayloadSha256",
            "membershipMutationSha256"
        };
        int count = 0;
        for (String field : fields) if (node.has(field)) count++;
        if (count == 0 && node.has("relocation")) return null;
        if (count != fields.length)
            throw new IllegalStateException(
                    "Authority aggregate marker must be complete or absent");
        ZLinkAuthorityRelocation.uuid(node.get("aggregateId"));
        ZLinkAuthorityRelocation.integer(node.get("aggregateGeneration"));
        ZLinkAuthorityRelocation.integer(node.get("targetAuthorityOwnerGeneration"));
        ZLinkAuthorityRelocation.text(node.get("expectedStoreVersion"));
        ZLinkAuthorityRelocation.sha(node.get("authorityPayloadSha256"));
        ZLinkAuthorityRelocation.sha(node.get("membershipMutationSha256"));
        if (!node.path("index").isIntegralNumber()
                || !node.path("index").canConvertToInt()
                || node.path("index").intValue() < 0)
            throw new IllegalStateException("Invalid aggregate index");
        return new AggregateParticipantMarker(
                UUID.fromString(node.path("aggregateId").asText()),
                Long.parseUnsignedLong(node.path("aggregateGeneration").asText()),
                node.path("index").asInt(),
                node.path("expectedStoreVersion").asText(),
                switch (node.path("ownerTransition").asText()) {
                    case OWNER_TRANSITION_PRESERVE -> ZLinkAuthorityGenerationTransition.PRESERVE;
                    case OWNER_TRANSITION_NEW_OWNER -> ZLinkAuthorityGenerationTransition.NEW_OWNER;
                    default -> throw new IllegalStateException("Invalid aggregate ownerTransition");
                },
                Long.parseUnsignedLong(node.path("targetAuthorityOwnerGeneration").asText()),
                HexFormat.of().parseHex(node.path("authorityPayloadSha256").asText()),
                HexFormat.of().parseHex(node.path("membershipMutationSha256").asText()));
    }

    static byte[] encodeAggregate(byte state, ZLinkAggregatePrepareRequest request) {
        var root = com.fasterxml.jackson.databind.node.JsonNodeFactory.instance.objectNode();
        root.put("aggregateId", request.aggregateId().toString());
        root.put("aggregateGeneration", Long.toString(request.aggregateGeneration()));
        root.put(
                "state",
                switch (state) {
                    case AGGREGATE_STAGING -> "preparing";
                    case AGGREGATE_PREPARED -> "prepared";
                    case AGGREGATE_COMMITTED -> "committed";
                    case AGGREGATE_ABORTED -> "aborted";
                    default -> throw new IllegalArgumentException("invalid aggregate state");
                });
        root.put("participantCount", request.participants().size());
        root.put("inventoryDigestSha256", HexFormat.of().formatHex(request.inventoryDigest()));
        root.putObject("targetDescriptor")
                .put("meshName", request.targetDescriptor().meshName())
                .put("routingIdHex", request.targetDescriptor().rid().toHex());
        root.put(
                "targetDescriptorLifecycleGeneration",
                Long.toUnsignedString(request.targetDescriptorLifecycleGeneration()));
        root.putObject("targetOwner")
                .put("ownerId", request.targetOwner().ownerId())
                .put(
                        "ownerLeaseGeneration",
                        Long.toString(request.targetOwner().leaseGeneration()));
        var capacity =
                root.putObject("capacity")
                        .put("actors", request.capacityBundle().actorSlots())
                        .put("spots", request.capacityBundle().spotSlots());
        var spot = request.capacityBundle().spotType();
        if (spot.isEmpty()) {
            capacity.putNull("spotType");
        } else {
            var delta = spot.orElseThrow();
            capacity.putObject("spotType")
                    .put("objectKind", authorityObjectKindWire(delta.objectKind()))
                    .put("stableType", delta.stableType())
                    .put("count", delta.slots());
        }
        return ZLinkAggregateInventoryStore.canonical(root);
    }

    private static ObjectNode aggregateRecord(byte[] bytes) {
        return ZLinkAggregateInventoryStore.object(
                bytes,
                "aggregateId",
                "aggregateGeneration",
                "state",
                "participantCount",
                "inventoryDigestSha256",
                "targetDescriptor",
                "targetDescriptorLifecycleGeneration",
                "targetOwner",
                "capacity");
    }

    private static PreparedAggregate decodeAggregate(byte[] bytes, ZLinkAggregateFence fence) {
        return decodeAggregate(aggregateRecord(bytes), fence);
    }

    private static PreparedAggregate decodeAggregate(ObjectNode root, ZLinkAggregateFence fence) {
        var descriptor =
                ZLinkAggregateInventoryStore.object(
                        root.get("targetDescriptor"), "meshName", "routingIdHex");
        var owner =
                ZLinkAggregateInventoryStore.object(
                        root.get("targetOwner"), "ownerId", "ownerLeaseGeneration");
        var capacity =
                ZLinkAggregateInventoryStore.object(
                        root.get("capacity"), "actors", "spots", "spotType");
        Optional<ZLinkSpotTypeCapacityDelta> spot = Optional.empty();
        if (!capacity.get("spotType").isNull()) {
            var type =
                    ZLinkAggregateInventoryStore.object(
                            capacity.get("spotType"), "objectKind", "stableType", "count");
            spot =
                    Optional.of(
                            new ZLinkSpotTypeCapacityDelta(
                                    authorityObjectKindFromWire(
                                            ZLinkAggregateInventoryStore.text(type, "objectKind")),
                                    ZLinkAggregateInventoryStore.text(type, "stableType"),
                                    ZLinkAggregateInventoryStore.number(type, "count")));
        }
        byte state =
                switch (ZLinkAggregateInventoryStore.text(root, "state")) {
                    case "preparing" -> AGGREGATE_STAGING;
                    case "prepared" -> AGGREGATE_PREPARED;
                    case "committed" -> AGGREGATE_COMMITTED;
                    case "aborted" -> AGGREGATE_ABORTED;
                    default -> throw new IllegalStateException("invalid aggregate state");
                };
        String aggregateId = ZLinkAggregateInventoryStore.text(root, "aggregateId");
        UUID id = UUID.fromString(aggregateId);
        if (!id.toString().equals(aggregateId)) {
            throw new IllegalStateException("noncanonical aggregate id");
        }
        long generation = aggregateGeneration(root, "aggregateGeneration");
        if (!id.equals(fence.aggregateId()) || generation != fence.aggregateGeneration()) {
            throw new IllegalStateException("aggregate record does not match its key");
        }
        String routingIdHex = ZLinkAggregateInventoryStore.text(descriptor, "routingIdHex");
        RoutingId routingId = RoutingId.fromHex(routingIdHex);
        if (!routingId.toHex().equals(routingIdHex)) {
            throw new IllegalStateException("noncanonical aggregate target routing id");
        }
        return new PreparedAggregate(
                state,
                id,
                generation,
                new ZLinkMeshNodeDescriptorKey(
                        ZLinkAggregateInventoryStore.text(descriptor, "meshName"), routingId),
                aggregateGeneration(root, "targetDescriptorLifecycleGeneration"),
                new ZLinkLocationOwnerToken(
                        ZLinkAggregateInventoryStore.text(owner, "ownerId"),
                        aggregateGeneration(owner, "ownerLeaseGeneration")),
                HexFormat.of()
                        .parseHex(
                                ZLinkAggregateInventoryStore.checksum(
                                        root, "inventoryDigestSha256")),
                ZLinkAggregateInventoryStore.number(capacity, "actors"),
                ZLinkAggregateInventoryStore.number(capacity, "spots"),
                spot,
                ZLinkAggregateInventoryStore.number(root, "participantCount"));
    }

    private static long aggregateGeneration(JsonNode node, String field) {
        String text = ZLinkAggregateInventoryStore.text(node, field);
        long generation = Long.parseUnsignedLong(text);
        if (generation == 0 || !Long.toUnsignedString(generation).equals(text)) {
            throw new IllegalStateException("noncanonical aggregate generation");
        }
        return generation;
    }

    private static final String AUTHORITY_PREIMAGE_PREFIX = "authority\0";
    private static final String ACTOR_AUTHORITY_PREIMAGE_PREFIX =
            AUTHORITY_PREIMAGE_PREFIX + "actor\0";

    private static String authorityScanPrefix(String prefix) {
        return switch (prefix) {
            case "" -> AUTHORITY_PREIMAGE_PREFIX;
            case "zla1:a:" -> ACTOR_AUTHORITY_PREIMAGE_PREFIX;
            case "zla1:s:" -> AUTHORITY_PREIMAGE_PREFIX + "spot\0";
            default ->
                    throw new IllegalArgumentException(
                            "unsupported authority scan prefix: " + prefix);
        };
    }

    static ZLinkStoreKey authorityKey(String key) {
        return ZLinkAuthorityKeyCodec.storeKey(key);
    }

    // Reverses authorityKey(): recovers the "zla1:..." authority-key
    // contract value from a scanned opaque record's logical key preimage.
    static String decodeAuthorityKey(ZLinkStoreKey key) {
        String preimage = key.value();
        if (!preimage.startsWith(AUTHORITY_PREIMAGE_PREFIX)) {
            throw new IllegalStateException("authority scan returned a non-authority logical key");
        }
        String rest = preimage.substring(AUTHORITY_PREIMAGE_PREFIX.length());
        int separator = rest.indexOf('\0');
        if (separator < 0) {
            throw new IllegalStateException("authority logical key preimage is malformed");
        }
        String kind = rest.substring(0, separator);
        String id = rest.substring(separator + 1);
        return switch (kind) {
            case "actor" -> ZLinkAuthorityKeyCodec.actor(id);
            case "spot" -> ZLinkAuthorityKeyCodec.spot(id);
            default -> throw new IllegalStateException("unrecognized authority key kind: " + kind);
        };
    }

    // The one place that judges a key returned by an authority scan. A key that cannot be
    // decoded is DataLost for that row only (01-location-runtime.ko.md:521): the row is logged
    // with its object kind, ID and Store key, left untouched and skipped so the scan continues.
    private static String decodeScannedAuthorityKey(ZLinkStoreKey key) {
        try {
            return decodeAuthorityKey(key);
        } catch (IllegalStateException | IllegalArgumentException invalid) {
            String preimage = key.value();
            String rest =
                    preimage.startsWith(AUTHORITY_PREIMAGE_PREFIX)
                            ? preimage.substring(AUTHORITY_PREIMAGE_PREFIX.length())
                            : "";
            int separator = rest.indexOf('\0');
            String kind = separator < 0 ? rest : rest.substring(0, separator);
            String id = separator < 0 ? "" : rest.substring(separator + 1);
            ZLinkTelemetryOwner.log(
                    null,
                    Logger.getLogger(ZLinkProviderAuthorityRepository.class.getName()),
                    Level.SEVERE,
                    () ->
                            "Unreadable authority record kind="
                                    + kind
                                    + " id="
                                    + id
                                    + " storeKey="
                                    + preimage.replace("\0", "\\0"),
                    invalid);
            return null;
        }
    }

    // Canonical cross-language logical key preimage
    // (21-location-runtime.md#2.4): "owner-lease\0{OwnerId}".
    private static ZLinkStoreKey ownerKey(String ownerId) {
        return ZLinkOwnerLeaseRecordCodec.key(ownerId);
    }

    static ZLinkStoreKey aggregateKey(ZLinkAggregateFence fence) {
        return new ZLinkStoreKey(
                AGGREGATE_PREFIX + fence.aggregateId() + ":" + fence.aggregateGeneration());
    }

    private static long ownerGeneration(byte[] bytes) {
        return ZLinkOwnerLeaseRecordCodec.decode(bytes).leaseGeneration();
    }

    // Counter rows are stored as UTF-8 decimal strings, matching the
    // cross-language owner-counter convention (dotnet/cpp/node parse
    // counters with a decimal-string reader; raw big-endian bytes are
    // unreadable to them).
    static systems.zlink.framework.locationprovider.ZLinkStoreCancellation adapt(
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(cancellation, "cancellation");
        return cancellation instanceof ZLinkStoreCancellation.Admission admission
                ? admission
                : cancellation::isCancellationRequested;
    }

    private static void requireKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("authority key must not be blank");
        }
    }

    private static <T> CompletionStage<T> completed(T value) {
        return CompletableFuture.completedFuture(value);
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    private static boolean sameAggregateRequest(
            PreparedAggregate prepared, ZLinkAggregatePrepareRequest request) {
        return prepared.aggregateId().equals(request.aggregateId())
                && prepared.aggregateGeneration() == request.aggregateGeneration()
                && prepared.targetDescriptor().equals(request.targetDescriptor())
                && prepared.targetDescriptorLifecycleGeneration()
                        == request.targetDescriptorLifecycleGeneration()
                && prepared.targetOwner().equals(request.targetOwner())
                && prepared.capacityBundle().equals(request.capacityBundle())
                && prepared.participantCount() == request.participants().size()
                && Arrays.equals(prepared.inventoryDigest(), request.inventoryDigest());
    }

    private static List<ZLinkStoreMutation> concat(
            List<ZLinkStoreMutation> left, List<ZLinkStoreMutation> right) {
        List<ZLinkStoreMutation> result = new ArrayList<>(left);
        result.addAll(right);
        return result;
    }

    record AuthorityRecord(
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkPlacementAllocation allocation,
            Optional<ZLinkPendingObjectCreation> pendingCreation,
            AggregateParticipantMarker aggregate,
            String visibleStoreVersion,
            ZLinkAuthorityRelocation relocation,
            ZLinkAuthoritySnapshot.DecodedAuthority decodedAuthority) {
        AuthorityRecord(
                byte[] payload,
                long objectGeneration,
                long authorityOwnerGeneration,
                String ownerId,
                long ownerLeaseGeneration,
                ZLinkPlacementAllocation allocation,
                Optional<ZLinkPendingObjectCreation> pendingCreation,
                AggregateParticipantMarker aggregate,
                String visibleStoreVersion,
                ZLinkAuthorityRelocation relocation) {
            this(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    aggregate,
                    visibleStoreVersion,
                    relocation,
                    null);
        }

        AuthorityRecord withDecodedAuthority(ZLinkAuthoritySnapshot.DecodedAuthority decoded) {
            return new AuthorityRecord(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    aggregate,
                    visibleStoreVersion,
                    relocation,
                    decoded);
        }

        AuthorityRecord(
                byte[] payload,
                long objectGeneration,
                long authorityOwnerGeneration,
                String ownerId,
                long ownerLeaseGeneration,
                ZLinkPlacementAllocation allocation,
                Optional<ZLinkPendingObjectCreation> pendingCreation,
                AggregateParticipantMarker aggregate,
                String visibleStoreVersion) {
            this(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    aggregate,
                    visibleStoreVersion,
                    null);
        }

        AuthorityRecord(
                byte[] payload,
                long objectGeneration,
                long authorityOwnerGeneration,
                String ownerId,
                long ownerLeaseGeneration,
                ZLinkPlacementAllocation allocation,
                Optional<ZLinkPendingObjectCreation> pendingCreation) {
            this(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    null,
                    null);
        }

        AuthorityRecord {
            payload = payload.clone();
        }

        AuthorityRecord relocatedTo(
                byte[] payload,
                long generation,
                ZLinkLocationOwnerToken owner,
                ZLinkMeshNodeDescriptorKey target,
                long targetLifecycleGeneration) {
            return new AuthorityRecord(
                            payload,
                            objectGeneration,
                            generation,
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            allocation.moveTo(target, targetLifecycleGeneration),
                            Optional.empty())
                    .withCommittedRelocation(relocation);
        }

        AuthorityRecord committedAggregateParticipant(
                byte[] payload,
                ZLinkMeshNodeDescriptorKey target,
                long targetLifecycleGeneration,
                ZLinkLocationOwnerToken owner,
                Optional<ZLinkPendingObjectCreation> nextPendingCreation) {
            var transition = aggregate.ownerTransition();
            if (transition == ZLinkAuthorityGenerationTransition.NEW_OWNER) {
                return relocatedTo(
                        payload,
                        aggregate.targetAuthorityOwnerGeneration(),
                        owner,
                        target,
                        targetLifecycleGeneration);
            }
            return new AuthorityRecord(
                            payload,
                            objectGeneration,
                            authorityOwnerGeneration,
                            ownerId,
                            ownerLeaseGeneration,
                            allocation,
                            nextPendingCreation)
                    .withCommittedRelocation(relocation);
        }

        AuthorityRecord withCommittedRelocation(ZLinkAuthorityRelocation value) {
            return withRelocation(value == null ? null : value.phase("committed"));
        }

        AuthorityRecord withRelocation(ZLinkAuthorityRelocation next) {
            return new AuthorityRecord(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    aggregate,
                    visibleStoreVersion,
                    next,
                    decodedAuthority);
        }

        AuthorityRecord withPayload(byte[] next) {
            return new AuthorityRecord(
                    next,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    aggregate,
                    visibleStoreVersion,
                    relocation);
        }

        AuthorityRecord withAggregate(
                AggregateParticipantMarker next, String nextVisibleStoreVersion) {
            return new AuthorityRecord(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    next,
                    nextVisibleStoreVersion,
                    relocation,
                    decodedAuthority);
        }

        AuthorityRecord withoutAbortedAggregate(UUID aggregateId) {
            ZLinkAuthorityRelocation nextRelocation =
                    relocation != null && relocation.relocationId().equals(aggregateId)
                            ? null
                            : relocation;
            return new AuthorityRecord(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    ownerId,
                    ownerLeaseGeneration,
                    allocation,
                    pendingCreation,
                    null,
                    null,
                    nextRelocation,
                    decodedAuthority);
        }
    }

    private record AggregateParticipantMarker(
            UUID aggregateId,
            long aggregateGeneration,
            int index,
            String expectedStoreVersion,
            ZLinkAuthorityGenerationTransition ownerTransition,
            long targetAuthorityOwnerGeneration,
            byte[] authorityPayloadSha256,
            byte[] membershipMutationSha256) {
        AggregateParticipantMarker {
            authorityPayloadSha256 = authorityPayloadSha256.clone();
            membershipMutationSha256 = membershipMutationSha256.clone();
        }

        @Override
        public byte[] authorityPayloadSha256() {
            return authorityPayloadSha256.clone();
        }

        @Override
        public byte[] membershipMutationSha256() {
            return membershipMutationSha256.clone();
        }
    }

    private enum StaleAuthorityReclaim {
        OWNER_LIVE,
        RECLAIMED,
        CONFLICT,
        RECOVERY_REQUIRED,
        NOT_RECLAIMABLE
    }

    private record AggregateCapacityReservation(
            List<ZLinkStoreCondition> conditions, List<ZLinkStoreMutation> mutations) {
        AggregateCapacityReservation {
            conditions = List.copyOf(conditions);
            mutations = List.copyOf(mutations);
        }
    }

    private record Counter(long value, List<ZLinkStoreMutation> mutations, boolean exhausted) {
        private static Counter exhaustedResult() {
            return new Counter(0, List.of(), true);
        }
    }

    private record AggregateMarkerInstallation(
            boolean installed,
            boolean exhausted,
            ZLinkAggregatePrepareResult reenteredResult,
            Map<String, Long> targetOwnerGenerations) {
        private static AggregateMarkerInstallation installedResult(
                Map<String, Long> targetOwnerGenerations) {
            return new AggregateMarkerInstallation(
                    true, false, null, Map.copyOf(targetOwnerGenerations));
        }

        private static AggregateMarkerInstallation conflictResult() {
            return new AggregateMarkerInstallation(false, false, null, Map.of());
        }

        private static AggregateMarkerInstallation exhaustedResult() {
            return new AggregateMarkerInstallation(false, true, null, Map.of());
        }

        private static AggregateMarkerInstallation reenteredResult(
                ZLinkAggregatePrepareResult result) {
            return new AggregateMarkerInstallation(false, false, result, Map.of());
        }
    }

    private record Counters(
            long objectGeneration,
            long ownerGeneration,
            List<ZLinkStoreMutation> mutations,
            boolean exhausted) {
        private static Counters exhaustedResult() {
            return new Counters(0, 0, List.of(), true);
        }
    }

    private record LoadedAggregate(
            ZLinkAggregatePrepareRequest request, List<LoadedParticipant> rows) {}

    private record LoadedParticipant(
            ZLinkStoreKey key, ZLinkStoreValue value, AuthorityRecord record) {}

    private record PreparedAggregate(
            byte state,
            UUID aggregateId,
            long aggregateGeneration,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetDescriptorLifecycleGeneration,
            ZLinkLocationOwnerToken targetOwner,
            byte[] inventoryDigest,
            int actors,
            int spots,
            Optional<ZLinkSpotTypeCapacityDelta> spotType,
            int participantCount) {
        PreparedAggregate {
            inventoryDigest = inventoryDigest.clone();
        }

        ZLinkPlacementCapacityBundle capacityBundle() {
            return new ZLinkPlacementCapacityBundle(actors, spots, spotType);
        }

        ZLinkAggregatePrepareRequest request(List<ZLinkAggregateParticipant> participants) {
            if (participants.size() != participantCount) {
                throw new IllegalStateException(
                        "aggregate inventory participant count differs from marker");
            }
            ZLinkAggregatePrepareRequest request =
                    new ZLinkAggregatePrepareRequest(
                            aggregateId,
                            aggregateGeneration,
                            participants,
                            inventoryDigest,
                            targetDescriptor,
                            targetDescriptorLifecycleGeneration,
                            capacityBundle(),
                            targetOwner);
            return request;
        }

        @Override
        public byte[] inventoryDigest() {
            return inventoryDigest.clone();
        }
    }
}
