package systems.zlink.framework.runtime.internal.locations;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.io.IOException;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Location §3.5. The provider owns raw versions. Only this repository interprets isolation records.
 */
final class ZLinkAuthorityIsolation {
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final String PREFIX = "authority-isolation";
    private static final ZLinkStoreKey REVISION = new ZLinkStoreKey(PREFIX + "-revision");
    private static final String LEASES = ZLinkOwnerLeaseRecordCodec.PREFIX;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final ZLinkLocationStore provider;
    private final ConcurrentHashMap<Marker, Holders> holders = new ConcurrentHashMap<>();

    ZLinkAuthorityIsolation(ZLinkLocationStore provider) {
        this.provider = provider;
    }

    private static ZLinkStoreKey markerKey(String authority) {
        var identity = ZLinkAuthorityKeyCodec.decode(authority);
        return ZLinkOpaqueRecordKey.of(PREFIX, identity.kind(), identity.id());
    }

    /** A projected aggregate version cannot fence a malformed provider row. */
    CompletionStage<Boolean> isolate(
            String authority, ZLinkStoreValue broken, ZLinkStoreCancellation cancellation) {
        var key = markerKey(authority);
        return provider.read(key, cancellation)
                .thenCompose(
                        existing -> {
                            if (existing instanceof ZLinkStoreReadFound found)
                                return confirmMarker(
                                        key, broken.version(), found.value(), cancellation);
                            return revision(cancellation)
                                    .thenCompose(
                                            previous ->
                                                    createMarker(
                                                            authority,
                                                            broken.version(),
                                                            previous,
                                                            cancellation));
                        });
    }

    private CompletionStage<Boolean> createMarker(
            String authority,
            ZLinkStoreVersion version,
            Revision previous,
            ZLinkStoreCancellation cancellation) {
        var key = markerKey(authority);
        var generation = new byte[16];
        RANDOM.nextBytes(generation);
        var marker =
                new Marker(authority, HexFormat.of().formatHex(generation), version, null, false);
        var batch =
                new ZLinkStoreWriteRequest(
                        List.of(
                                new ZLinkStoreVersionCondition(
                                        ZLinkAuthorityKeyCodec.storeKey(authority), version),
                                new ZLinkStoreMissingCondition(key),
                                previous.condition()),
                        List.of(marker.put(), previous.advance()));
        // A reply can be lost after commit. Reconcile the marker before choosing q.
        return CompletableFuture.completedFuture(batch)
                .thenCompose(request -> provider.write(request, cancellation))
                .<CompletionStage<Boolean>>handle(
                        (result, error) -> {
                            if (error != null) {
                                if (!(error.getCause() instanceof ZLinkLocationStoreFailure))
                                    return CompletableFuture.failedFuture(error);
                                return provider.read(key, cancellation)
                                        .thenCompose(
                                                confirmed ->
                                                        confirmed
                                                                        instanceof
                                                                        ZLinkStoreReadFound saved
                                                                ? confirmMarker(
                                                                        key,
                                                                        version,
                                                                        saved.value(),
                                                                        cancellation)
                                                                : CompletableFuture.failedFuture(
                                                                        error));
                            }
                            if (!(result instanceof ZLinkStoreWriteApplied applied))
                                return CompletableFuture.completedFuture(false);
                            return stamp(
                                    marker,
                                    applied.putVersions().get(key),
                                    applied.storeNow(),
                                    cancellation);
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Boolean> confirmMarker(
            ZLinkStoreKey key,
            ZLinkStoreVersion broken,
            ZLinkStoreValue value,
            ZLinkStoreCancellation cancellation) {
        var marker = Marker.read(key, value);
        if (!marker.version().equals(broken))
            throw unreadable(
                    key,
                    new IllegalStateException("Isolation marker and authority version disagree"));
        if (marker.invalidIsolatedAt()) return CompletableFuture.completedFuture(true);
        return marker.isolatedAt() == null
                ? stamp(marker, value.version(), value.storeNow(), cancellation)
                : CompletableFuture.completedFuture(true);
    }

    /** Filling q does not change the marker set. A competing exact reader can only set it once. */
    private CompletionStage<Boolean> stamp(
            Marker marker,
            ZLinkStoreVersion version,
            Instant storeNow,
            ZLinkStoreCancellation cancellation) {
        var stamped =
                new Marker(
                        marker.authority(), marker.generation(), marker.version(), storeNow, false);
        var request =
                new ZLinkStoreWriteRequest(
                        List.of(
                                new ZLinkStoreVersionCondition(
                                        markerKey(marker.authority()), version)),
                        List.of(stamped.put()));
        return provider.write(request, cancellation)
                .thenApply(result -> result instanceof ZLinkStoreWriteApplied);
    }

    CompletionStage<Void> requireVisible(String authority, ZLinkStoreCancellation cancellation) {
        return provider.read(markerKey(authority), cancellation)
                .thenAccept(
                        result -> {
                            if (result instanceof ZLinkStoreReadFound)
                                throw ZLinkAuthoritySnapshot.unreadable(authority, null);
                        });
    }

    /**
     * Include dependencies as well as mutations: an aggregate can commit by changing its root
     * alone.
     */
    CompletionStage<ZLinkStoreWriteRequest> fence(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        var keys = dependencies(request);
        if (keys.isEmpty()) return CompletableFuture.completedFuture(request);
        if (keys.size() > 1) return guardAuthorities(request, keys, cancellation);
        var conditions = new ArrayList<>(request.conditions());
        conditions.add(new ZLinkStoreMissingCondition(markerKey(keys.iterator().next())));
        return CompletableFuture.completedFuture(
                new ZLinkStoreWriteRequest(conditions, request.mutations()));
    }

    private static Set<String> dependencies(ZLinkStoreWriteRequest request) {
        Set<String> keys = new HashSet<>();
        for (var condition : request.conditions())
            for (var key : condition.keys()) addAuthority(keys, key);
        for (var mutation : request.mutations()) addAuthority(keys, mutation.key());
        return keys;
    }

    private static void addAuthority(Set<String> keys, ZLinkStoreKey key) {
        if (key.value().startsWith("authority\0"))
            keys.add(ZLinkProviderAuthorityRepository.decodeAuthorityKey(key));
    }

    /**
     * Read the revision before opening the scan. A concurrent change invalidates the whole result.
     */
    private CompletionStage<Snapshot> snapshot(ZLinkStoreCancellation cancellation) {
        var prior = Set.copyOf(holders.keySet());
        return revision(cancellation)
                .thenCompose(
                        revision -> {
                            var markers = new ArrayList<Marker>();
                            return scanRows(
                                            PREFIX + "\0",
                                            null,
                                            ignored -> {},
                                            item -> {
                                                markers.add(Marker.read(item.key(), item.value()));
                                                return true;
                                            },
                                            cancellation)
                                    .thenApply(
                                            complete -> {
                                                if (!complete)
                                                    throw new IllegalStateException(
                                                            "Cannot confirm the complete authority isolation set");
                                                // A peer may already have ended the isolation.
                                                for (var marker : prior)
                                                    if (!markers.contains(marker))
                                                        holders.remove(marker);
                                                return new Snapshot(revision, markers);
                                            });
                        });
    }

    private record Snapshot(Revision revision, List<Marker> markers) {
        Set<String> keys() {
            return markers.stream()
                    .map(Marker::authority)
                    .collect(java.util.stream.Collectors.toUnmodifiableSet());
        }

        ZLinkStoreWriteRequest guard(
                ZLinkStoreWriteRequest request, List<ZLinkStoreMutation> mutations) {
            var conditions = new ArrayList<>(request.conditions());
            conditions.add(revision.condition());
            return new ZLinkStoreWriteRequest(conditions, mutations);
        }
    }

    /**
     * The lease commit is fenced by the revision after missing acknowledgments are written.
     *
     * @param discard closes the admission of every isolated ID and answers with the IDs whose local
     *     cleanup has not ended (null when there is none). Only their acknowledgment is left to a
     *     later heartbeat; the lease is written now (§3.5 item 3).
     */
    CompletionStage<ZLinkStoreWriteResult> writeLease(
            ZLinkStoreWriteRequest request,
            ZLinkLocationOwnerToken token,
            Function<Set<String>, CompletionStage<Set<String>>> discard,
            ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenCompose(
                        snapshot ->
                                discard.apply(snapshot.keys())
                                        .thenCompose(
                                                putOff ->
                                                        missingAcknowledgments(
                                                                        due(snapshot, putOff),
                                                                        token,
                                                                        cancellation)
                                                                .thenCompose(
                                                                        acknowledgments ->
                                                                                writeLeaseBatches(
                                                                                        snapshot,
                                                                                        request,
                                                                                        acknowledgments,
                                                                                        cancellation))));
    }

    /** The markers that this lease acknowledges now. */
    private static List<Marker> due(Snapshot snapshot, Set<String> putOff) {
        if (putOff == null || putOff.isEmpty()) return snapshot.markers();
        return snapshot.markers().stream()
                .filter(marker -> !putOff.contains(marker.authority()))
                .toList();
    }

    private CompletionStage<List<ZLinkStoreMutation>> missingAcknowledgments(
            List<Marker> markers,
            ZLinkLocationOwnerToken token,
            ZLinkStoreCancellation cancellation) {
        CompletionStage<List<ZLinkStoreMutation>> result =
                CompletableFuture.completedFuture(new ArrayList<>());
        for (var marker : markers) {
            var expected = marker.acknowledge(token);
            result =
                    result.thenCompose(
                            missing ->
                                    provider.read(expected.key(), cancellation)
                                            .thenApply(
                                                    read -> {
                                                        if (read
                                                                instanceof
                                                                ZLinkStoreReadFound found) {
                                                            if (!sameJson(
                                                                    expected.bytes(),
                                                                    found.value().bytes()))
                                                                throw unreadable(
                                                                        markerKey(
                                                                                marker.authority()),
                                                                        malformed());
                                                        } else {
                                                            missing.add(expected);
                                                        }
                                                        return missing;
                                                    }));
        }
        return result.thenApply(List::copyOf);
    }

    private static boolean sameJson(byte[] left, byte[] right) {
        try {
            return JSON.readTree(left).equals(JSON.readTree(right));
        } catch (IOException invalid) {
            return false;
        }
    }

    private CompletionStage<ZLinkStoreWriteResult> writeLeaseBatches(
            Snapshot snapshot,
            ZLinkStoreWriteRequest request,
            List<ZLinkStoreMutation> acknowledgments,
            ZLinkStoreCancellation cancellation) {
        var completeMutations = new ArrayList<>(request.mutations());
        completeMutations.addAll(acknowledgments);
        var completeBatch = snapshot.guard(request, completeMutations);
        if (ZLinkLocationStoreLimits.batchLimit(completeBatch)
                == ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
            return provider.write(completeBatch, cancellation);

        var batch = snapshot.guard(request, request.mutations());
        if (ZLinkLocationStoreLimits.batchLimit(batch)
                != ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
            throw new IllegalStateException("Owner lease batch exceeds the Location Store limit");

        var chunks = splitAcknowledgments(snapshot, acknowledgments);

        CompletionStage<ZLinkStoreWriteResult> staged = CompletableFuture.completedFuture(null);
        for (var chunk : chunks) {
            var write = acknowledgmentBatch(snapshot, chunk);
            staged =
                    staged.thenCompose(
                            previous -> {
                                if (previous != null)
                                    return CompletableFuture.completedFuture(previous);
                                return provider.write(write, cancellation)
                                        .thenApply(
                                                result ->
                                                        result instanceof ZLinkStoreWriteApplied
                                                                ? null
                                                                : result);
                            });
        }
        return staged.thenCompose(
                result ->
                        result == null
                                ? provider.write(batch, cancellation)
                                : CompletableFuture.completedFuture(result));
    }

    private static ZLinkStoreWriteRequest acknowledgmentBatch(
            Snapshot snapshot, List<ZLinkStoreMutation> acknowledgments) {
        return new ZLinkStoreWriteRequest(
                List.of(snapshot.revision().condition()), acknowledgments);
    }

    private static List<List<ZLinkStoreMutation>> splitAcknowledgments(
            Snapshot snapshot, List<ZLinkStoreMutation> acknowledgments) {
        if (acknowledgments.isEmpty()) return List.of();
        if (ZLinkLocationStoreLimits.batchLimit(acknowledgmentBatch(snapshot, acknowledgments))
                == ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
            return List.of(List.copyOf(acknowledgments));
        if (acknowledgments.size() == 1)
            throw new IllegalStateException(
                    "An authority isolation acknowledgment exceeds the Location Store limit");
        int middle = acknowledgments.size() / 2;
        var chunks = new ArrayList<List<ZLinkStoreMutation>>();
        chunks.addAll(splitAcknowledgments(snapshot, acknowledgments.subList(0, middle)));
        chunks.addAll(
                splitAcknowledgments(
                        snapshot, acknowledgments.subList(middle, acknowledgments.size())));
        return List.copyOf(chunks);
    }

    /** A lost claim reply can establish a deadline only if the same lease and ACKs still hold. */
    CompletionStage<Void> confirmLease(
            ZLinkStoreKey key,
            ZLinkStoreVersion version,
            ZLinkLocationOwnerToken token,
            Function<Set<String>, CompletionStage<Set<String>>> discard,
            ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenCompose(
                        snapshot ->
                                discard.apply(snapshot.keys())
                                        .thenCompose(
                                                putOff ->
                                                        missingAcknowledgments(
                                                                        due(snapshot, putOff),
                                                                        token,
                                                                        cancellation)
                                                                .thenCompose(
                                                                        missing -> {
                                                                            if (!missing.isEmpty())
                                                                                return CompletableFuture
                                                                                        .failedFuture(
                                                                                                new IllegalStateException(
                                                                                                        "Cannot confirm owner lease acknowledgments"));
                                                                            List<
                                                                                            ZLinkStoreCondition>
                                                                                    conditions =
                                                                                            new ArrayList<>();
                                                                            conditions.add(
                                                                                    new ZLinkStoreVersionCondition(
                                                                                            key,
                                                                                            version));
                                                                            conditions.add(
                                                                                    snapshot.revision()
                                                                                            .condition());
                                                                            return provider.write(
                                                                                            new ZLinkStoreWriteRequest(
                                                                                                    conditions,
                                                                                                    List
                                                                                                            .of()),
                                                                                            cancellation)
                                                                                    .thenAccept(
                                                                                            result -> {
                                                                                                if (!(result
                                                                                                        instanceof
                                                                                                        ZLinkStoreWriteApplied))
                                                                                                    throw new IllegalStateException(
                                                                                                            "Cannot confirm owner lease acknowledgments");
                                                                                            });
                                                                        })));
    }

    /** A large aggregate cannot carry one independent condition per participant. */
    CompletionStage<ZLinkStoreWriteRequest> guardAggregate(
            ZLinkStoreWriteRequest request,
            java.util.stream.Stream<String> authorities,
            ZLinkStoreCancellation cancellation) {
        var keys = dependencies(request);
        authorities.forEach(keys::add);
        return guardAuthorities(request, keys, cancellation);
    }

    private CompletionStage<ZLinkStoreWriteRequest> guardAuthorities(
            ZLinkStoreWriteRequest request, Set<String> keys, ZLinkStoreCancellation cancellation) {
        return snapshot(cancellation)
                .thenApply(
                        snapshot -> {
                            for (var marker : snapshot.markers()) {
                                if (keys.contains(marker.authority()))
                                    throw ZLinkAuthoritySnapshot.unreadable(
                                            marker.authority(), null);
                            }
                            return snapshot.guard(request, request.mutations());
                        });
    }

    record Cleanup(List<ZLinkStoreCondition> conditions, List<ZLinkStoreMutation> mutations) {}

    CompletionStage<Boolean> end(
            String authority,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation,
            Function<ZLinkStoreValue, CompletionStage<Cleanup>> cleanup) {
        var key = markerKey(authority);
        return provider.read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkStoreReadFound found))
                                return CompletableFuture.completedFuture(true);
                            var marker = Marker.read(key, found.value());
                            if (marker.invalidIsolatedAt()) throw unreadable(key, malformed());
                            if (marker.isolatedAt() == null)
                                return stamp(
                                                marker,
                                                found.value().version(),
                                                found.value().storeNow(),
                                                cancellation)
                                        .thenApply(ignored -> false);
                            return holders(marker, wait, cancellation)
                                    .thenCompose(
                                            known ->
                                                    known == null
                                                                    || !wait.passed(
                                                                            known.scanned(),
                                                                            known.lifetime(),
                                                                            found.value()
                                                                                    .storeNow())
                                                            ? CompletableFuture.completedFuture(
                                                                    false)
                                                            : end(
                                                                    marker,
                                                                    found.value().version(),
                                                                    wait,
                                                                    cancellation,
                                                                    cleanup));
                        });
    }

    /**
     * The last lease scan that decides the wait. A generation that put its acknowledgment off can
     * renew, so every scan that shows a live lease without an acknowledgment replaces this one.
     *
     * @param scanned the first page of the lease scan
     * @param lifetime from the Store time of that page until the last such lease ends
     * @param unacknowledged whether the scan showed a live lease without an acknowledgment
     */
    private record Holders(
            ZLinkOwnerLeaseWaitTracker.Observation scanned,
            Duration lifetime,
            boolean unacknowledged) {}

    private CompletionStage<Holders> holders(
            Marker marker, ZLinkOwnerLeaseWaitTracker wait, ZLinkStoreCancellation cancellation) {
        var known = holders.get(marker);
        if (known != null) return CompletableFuture.completedFuture(known);
        return acknowledgments(marker, cancellation)
                .thenCompose(
                        acknowledged ->
                                acknowledged == null
                                        ? CompletableFuture.completedFuture(null)
                                        : scanHolders(
                                                        marker,
                                                        acknowledged,
                                                        wait,
                                                        token -> true,
                                                        cancellation)
                                                .thenApply(
                                                        found -> {
                                                            if (found != null)
                                                                holders.put(marker, found);
                                                            return found;
                                                        }));
    }

    /**
     * Null when the scan is incomplete or older than the isolation.
     *
     * @param holder receives each lease that left an acknowledgment and ends the scan with false
     */
    private CompletionStage<Holders> scanHolders(
            Marker marker,
            Map<ZLinkLocationOwnerToken, ZLinkStoreCondition> acknowledged,
            ZLinkOwnerLeaseWaitTracker wait,
            java.util.function.Predicate<ZLinkLocationOwnerToken> holder,
            ZLinkStoreCancellation cancellation) {
        var scanned = new AtomicReference<ZLinkOwnerLeaseWaitTracker.Observation>();
        var lastExpiry = new AtomicReference<Instant>();
        var unacknowledged = new java.util.concurrent.atomic.AtomicBoolean();
        return scanRows(
                        LEASES,
                        null,
                        storeNow -> {
                            if (scanned.compareAndSet(null, wait.observe(storeNow)))
                                lastExpiry.set(storeNow);
                        },
                        item -> {
                            var token = leaseToken(item);
                            if (token == null) return false;
                            if (acknowledged.containsKey(token)) return holder.test(token);
                            var expiresAt = item.value().expiresAt();
                            if (expiresAt == null) throw malformedLease();
                            unacknowledged.set(true);
                            lastExpiry.accumulateAndGet(
                                    expiresAt, (left, right) -> left.isAfter(right) ? left : right);
                            return true;
                        },
                        cancellation)
                .thenApply(
                        complete -> {
                            // A Store that went back shows leases from before the isolation.
                            if (!complete || scanned.get().storeNow().isBefore(marker.isolatedAt()))
                                return null;
                            return new Holders(
                                    scanned.get(),
                                    Duration.between(scanned.get().storeNow(), lastExpiry.get()),
                                    unacknowledged.get());
                        });
    }

    /** Only a complete scan begun after the wait can show that every live host let go. */
    private CompletionStage<Boolean> end(
            Marker marker,
            ZLinkStoreVersion markerVersion,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation,
            Function<ZLinkStoreValue, CompletionStage<Cleanup>> cleanup) {
        ZLinkAuthoritySnapshot.reportUnreadable(marker.authority(), null);
        return snapshot(cancellation)
                .thenCompose(
                        snapshot -> {
                            if (!snapshot.markers().contains(marker))
                                return CompletableFuture.completedFuture(false);
                            return cleanupPlan(marker, cleanup, cancellation)
                                    .thenCompose(
                                            plan ->
                                                    delete(
                                                            snapshot.revision(),
                                                            marker,
                                                            markerVersion,
                                                            plan,
                                                            wait,
                                                            cancellation));
                        });
    }

    private CompletionStage<Cleanup> cleanupPlan(
            Marker marker,
            Function<ZLinkStoreValue, CompletionStage<Cleanup>> cleanup,
            ZLinkStoreCancellation cancellation) {
        var row = ZLinkAuthorityKeyCodec.storeKey(marker.authority());
        return provider.read(row, cancellation)
                .thenCompose(
                        raw -> {
                            if (!(raw instanceof ZLinkStoreReadFound broken)
                                    || !marker.version().equals(broken.value().version()))
                                return CompletableFuture.completedFuture(null);
                            return cleanup.apply(broken.value());
                        });
    }

    private CompletionStage<Boolean> delete(
            Revision revision,
            Marker marker,
            ZLinkStoreVersion markerVersion,
            Cleanup plan,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation) {
        if (plan == null) return CompletableFuture.completedFuture(false);
        var row = ZLinkAuthorityKeyCodec.storeKey(marker.authority());
        var key = markerKey(marker.authority());
        var conditions = new ArrayList<>(plan.conditions());
        conditions.add(new ZLinkStoreVersionCondition(row, marker.version()));
        conditions.add(new ZLinkStoreVersionCondition(key, markerVersion));
        conditions.add(revision.condition());
        var mutations = new ArrayList<>(plan.mutations());
        mutations.add(new ZLinkStoreDelete(row));
        mutations.add(new ZLinkStoreDelete(key));
        mutations.add(revision.advance());
        return guardHolders(marker, conditions, mutations, wait, cancellation)
                .thenCompose(
                        eligible -> {
                            if (!eligible) return CompletableFuture.completedFuture(false);
                            var batch = new ZLinkStoreWriteRequest(conditions, mutations);
                            if (ZLinkLocationStoreLimits.batchLimit(batch)
                                    != ZLinkLocationStoreLimits.BatchLimit.WITHIN_LIMITS)
                                return CompletableFuture.completedFuture(false);
                            return provider.write(batch, cancellation)
                                    .thenApply(
                                            result -> {
                                                if (!(result instanceof ZLinkStoreWriteApplied))
                                                    return false;
                                                holders.remove(marker);
                                                return true;
                                            });
                        });
    }

    /** Every live lease acknowledged the marker, and the final batch holds all of them. */
    private CompletionStage<Boolean> guardHolders(
            Marker marker,
            List<ZLinkStoreCondition> conditions,
            List<ZLinkStoreMutation> mutations,
            ZLinkOwnerLeaseWaitTracker wait,
            ZLinkStoreCancellation cancellation) {
        return acknowledgments(marker, cancellation)
                .thenCompose(
                        acknowledged -> {
                            if (acknowledged == null)
                                return CompletableFuture.completedFuture(false);
                            for (var condition : acknowledged.values()) {
                                conditions.add(condition);
                                for (var key : condition.keys())
                                    mutations.add(new ZLinkStoreDelete(key));
                            }
                            return scanHolders(
                                            marker,
                                            acknowledged,
                                            wait,
                                            token -> {
                                                conditions.add(
                                                        ZLinkOwnerLeaseRecordCodec.valueCondition(
                                                                token.ownerId(),
                                                                token.leaseGeneration()));
                                                return conditions.size()
                                                        <= ZLinkLocationStoreLimits
                                                                .MAXIMUM_BATCH_KEYS;
                                            },
                                            cancellation)
                                    .thenApply(
                                            found -> {
                                                if (found == null) return false;
                                                if (!found.unacknowledged()) return true;
                                                // The wait counts again from this scan (§3.5 item
                                                // 4).
                                                holders.put(marker, found);
                                                return false;
                                            });
                        });
    }

    /** Null when the acknowledgments cannot be read completely or do not fit one batch. */
    private CompletionStage<Map<ZLinkLocationOwnerToken, ZLinkStoreCondition>> acknowledgments(
            Marker marker, ZLinkStoreCancellation cancellation) {
        var acknowledged = new LinkedHashMap<ZLinkLocationOwnerToken, ZLinkStoreCondition>();
        var id = ZLinkAuthorityKeyCodec.decode(marker.authority());
        var prefix =
                ZLinkOpaqueRecordKey.of(PREFIX + "-ack", id.kind(), id.id(), marker.generation())
                                .value()
                        + "\0";
        return scanRows(
                        prefix,
                        null,
                        ignored -> {},
                        item -> {
                            var json = parse(item.value());
                            var token =
                                    new ZLinkLocationOwnerToken(
                                            field(json, "ownerId"),
                                            Long.parseUnsignedLong(field(json, "leaseGeneration")));
                            var ack = marker.acknowledge(token);
                            if (!item.key().equals(ack.key())
                                    || !java.util.Arrays.equals(item.value().bytes(), ack.bytes()))
                                return false;
                            acknowledged.put(
                                    token,
                                    new ZLinkStoreValueCondition(item.key(), item.value().bytes()));
                            return acknowledged.size()
                                    <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
                        },
                        cancellation)
                .thenApply(complete -> complete ? acknowledged : null);
    }

    /** Null when the row is not the lease of the owner it names. */
    private static ZLinkLocationOwnerToken leaseToken(ZLinkStoreScanItem item) {
        var lease = ZLinkOwnerLeaseRecordCodec.decode(item.value().bytes());
        return ZLinkOwnerLeaseRecordCodec.key(lease.ownerId()).equals(item.key())
                ? new ZLinkLocationOwnerToken(lease.ownerId(), lease.leaseGeneration())
                : null;
    }

    private static IllegalStateException malformedLease() {
        return new IllegalStateException("Location Store owner lease record is invalid");
    }

    private CompletionStage<Boolean> scanRows(
            String prefix,
            ZLinkStoreScanCursor cursor,
            Consumer<Instant> pageRead,
            java.util.function.Predicate<ZLinkStoreScanItem> accept,
            ZLinkStoreCancellation cancellation) {
        return provider.scan(
                        new ZLinkStoreScanRequest(
                                prefix, cursor, ZLinkLocationStoreLimits.MAXIMUM_SCAN_ITEMS),
                        cancellation)
                .thenCompose(
                        result -> {
                            if (!(result instanceof ZLinkStoreScanPageResult page))
                                return CompletableFuture.completedFuture(false);
                            pageRead.accept(page.value().storeNow());
                            for (var item : page.value().items())
                                if (!accept.test(item))
                                    return CompletableFuture.completedFuture(false);
                            var next = page.value().nextCursor();
                            return next == null
                                    ? CompletableFuture.completedFuture(true)
                                    : scanRows(prefix, next, pageRead, accept, cancellation);
                        });
    }

    private CompletionStage<Revision> revision(ZLinkStoreCancellation cancellation) {
        return provider.read(REVISION, cancellation)
                .thenApply(
                        raw -> {
                            if (raw instanceof ZLinkStoreReadMissing)
                                return new Revision(new ZLinkStoreMissingCondition(REVISION), 0);
                            var value = ((ZLinkStoreReadFound) raw).value();
                            try {
                                var text = field(parse(value), "revision");
                                long revision = Long.parseUnsignedLong(text);
                                if (!Long.toUnsignedString(revision).equals(text))
                                    throw malformed();
                                return new Revision(
                                        new ZLinkStoreVersionCondition(REVISION, value.version()),
                                        revision);
                            } catch (RuntimeException invalid) {
                                throw unreadable(REVISION, invalid);
                            }
                        });
    }

    private record Revision(ZLinkStoreCondition condition, long number) {
        ZLinkStorePut advance() {
            if (number == -1L)
                throw new IllegalStateException("Authority isolation revision exhausted");
            return new ZLinkStorePut(
                    REVISION,
                    encode(record().put("revision", Long.toUnsignedString(number + 1))),
                    null);
        }
    }

    private record Marker(
            String authority,
            String generation,
            ZLinkStoreVersion version,
            Instant isolatedAt,
            boolean invalidIsolatedAt) {
        static Marker read(ZLinkStoreKey key, ZLinkStoreValue value) {
            try {
                var json = parse(value);
                var id = field(json, "id");
                String authority =
                        switch (field(json, "kind")) {
                            case "actor" -> ZLinkAuthorityKeyCodec.actor(id);
                            case "spot" -> ZLinkAuthorityKeyCodec.spot(id);
                            default -> throw malformed();
                        };
                var generation = field(json, "isolationGeneration");
                var at = json.path("isolatedAtStoreMs");
                boolean invalidAt =
                        !at.isNull()
                                && (!at.isIntegralNumber()
                                        || !at.canConvertToLong()
                                        || at.longValue() < 0);
                if (!markerKey(authority).equals(key) || !generation.matches("[0-9a-f]{32}"))
                    throw malformed();
                return new Marker(
                        authority,
                        generation,
                        new ZLinkStoreVersion(field(json, "brokenRawVersion")),
                        at.isNull() || invalidAt ? null : Instant.ofEpochMilli(at.longValue()),
                        invalidAt);
            } catch (RuntimeException invalid) {
                throw unreadable(key, invalid);
            }
        }

        ZLinkStorePut put() {
            var id = ZLinkAuthorityKeyCodec.decode(authority);
            var json =
                    record().put("kind", id.kind())
                            .put("id", id.id())
                            .put("isolationGeneration", generation)
                            .put("brokenRawVersion", version.value());
            if (isolatedAt == null) json.putNull("isolatedAtStoreMs");
            else json.put("isolatedAtStoreMs", isolatedAt.toEpochMilli());
            return new ZLinkStorePut(markerKey(authority), encode(json), null);
        }

        ZLinkStorePut acknowledge(ZLinkLocationOwnerToken owner) {
            var id = ZLinkAuthorityKeyCodec.decode(authority);
            var lease = Long.toUnsignedString(owner.leaseGeneration());
            var key =
                    ZLinkOpaqueRecordKey.of(
                            PREFIX + "-ack",
                            id.kind(),
                            id.id(),
                            generation,
                            owner.ownerId(),
                            lease);
            var json =
                    record().put("isolationGeneration", generation)
                            .put("brokenRawVersion", version.value())
                            .put("ownerId", owner.ownerId())
                            .put("leaseGeneration", lease);
            return new ZLinkStorePut(key, encode(json), null);
        }
    }

    private static IllegalStateException malformed() {
        return new IllegalStateException("Invalid authority isolation record");
    }

    private static systems.zlink.framework.errors.ZLinkFrameworkException unreadable(
            ZLinkStoreKey key, Throwable cause) {
        var parts = key.value().split("\u0000", -1);
        if (parts.length == 3 && parts[0].equals(PREFIX)) {
            var authority =
                    switch (parts[1]) {
                        case "actor" -> ZLinkAuthorityKeyCodec.actor(parts[2]);
                        case "spot" -> ZLinkAuthorityKeyCodec.spot(parts[2]);
                        default -> null;
                    };
            if (authority != null) return ZLinkAuthoritySnapshot.unreadable(authority, cause);
        }
        return new systems.zlink.framework.errors.ZLinkFrameworkException(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                "Unreadable authority isolation Store key=" + key.value().replace("\0", "\\0"),
                cause);
    }

    private static String field(JsonNode json, String name) {
        var field = json.path(name);
        if (!field.isTextual() || field.textValue().isEmpty()) throw malformed();
        return field.textValue();
    }

    private static JsonNode parse(ZLinkStoreValue value) {
        try {
            var json = JSON.readTree(value.bytes());
            if (!json.path("recordVersion").isInt() || json.path("recordVersion").intValue() != 1)
                throw malformed();
            return json;
        } catch (IOException invalid) {
            throw new IllegalStateException("Cannot decode authority isolation record", invalid);
        }
    }

    private static ObjectNode record() {
        return JSON.createObjectNode().put("recordVersion", 1);
    }

    private static byte[] encode(ObjectNode json) {
        try {
            return JSON.writeValueAsBytes(json);
        } catch (JsonProcessingException invalid) {
            throw new IllegalStateException("Cannot encode authority isolation record", invalid);
        }
    }
}
