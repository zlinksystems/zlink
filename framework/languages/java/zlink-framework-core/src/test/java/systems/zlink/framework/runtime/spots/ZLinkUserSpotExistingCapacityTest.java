package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateState;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkUserSpotExistingCapacityTest {
    private static final AtomicInteger FACTORY_CALLS = new AtomicInteger();
    private static final AtomicReference<CompletableFuture<Void>> INITIALIZE_HOLD =
            new AtomicReference<>();
    private static final AtomicReference<CompletableFuture<Void>> INITIALIZE_ENTERED =
            new AtomicReference<>();

    @Test
    void existingReadySpotDoesNotRequireNewPlacementCapacity() throws Exception {
        FACTORY_CALLS.set(0);
        var store = new ZLinkInMemoryLocationRepository();
        var options = options(store);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options)) {
            var manager = runtime.spotManager();
            var created =
                    manager.getOrCreate("room-one", "room")
                            .submit()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(ZLinkSpotCreateState.CREATED, created.state());
            var repository = new ZLinkProviderLocationRepository(store);
            var descriptor =
                    repository
                            .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            assertEquals(1, descriptor.capacity().spots().active());
            assertEquals(0, descriptor.capacity().spots().reserved());
            assertEquals(1, descriptor.capacity().spots().limit());
            var other = manager.getOrCreate("room-two", "room").submit().toCompletableFuture();
            var failure =
                    assertThrows(ExecutionException.class, () -> other.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            var existing =
                    manager.getOrCreate("room-one", "room")
                            .submit()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(ZLinkSpotCreateState.EXISTING, existing.state());
            assertEquals(created.spot(), existing.spot());
            assertEquals(1, FACTORY_CALLS.get());
        }
    }

    @Test
    void readyAuthorityReplaysCreationWithoutLocalActivation() throws Exception {
        FACTORY_CALLS.set(0);
        var store = new ZLinkInMemoryLocationRepository();
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, Duration.ofSeconds(5));
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            var target = spots.userSpotOperationHandlers.get("existing-capacity");
            var repository = target.authorityStore;
            var descriptor =
                    repository
                            .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            var owner =
                    new ZLinkLocationOwnerToken(descriptor.ownerId(), descriptor.leaseGeneration());
            var codec = new ZLinkServiceAuthorityPayloadCodec();
            String spotId = "restored-room";
            String key = ZLinkAuthorityKeyCodec.spot(spotId);
            Function<ZLinkServiceAuthorityPayloadCodec.State, byte[]> encode =
                    state ->
                            codec.encodeUser(
                                    state,
                                    "room",
                                    spotId,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    descriptor.meshName(),
                                    descriptor.rid(),
                                    descriptor.lifecycleGeneration());
            var reserveRequest =
                    new ZLinkObjectReservationRequest(
                            ZLinkPlacementObjectKind.USER_SPOT,
                            key,
                            "room",
                            new ZLinkCreationOperationIdentity(
                                    descriptor.rid(), descriptor.lifecycleGeneration(), 0, 1),
                            new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid()),
                            descriptor.lifecycleGeneration(),
                            owner,
                            encode.apply(ZLinkServiceAuthorityPayloadCodec.State.CREATING),
                            ZLinkPlacementCapacityBundle.spot(
                                    ZLinkPlacementObjectKind.USER_SPOT, "room", 1));
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(reserveRequest, () -> false)
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS))
                            .reservation();
            long deadline = System.currentTimeMillis() + 5_000;
            var request =
                    new ZLinkInternalMeshNode.UserSpotCreateRequest(
                            descriptor.rid(),
                            descriptor.lifecycleGeneration(),
                            0,
                            1,
                            new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                    spotId,
                                    "room",
                                    descriptor.rid(),
                                    descriptor.lifecycleGeneration(),
                                    new systems.zlink.framework.runtime.internal.service
                                            .ZLinkServiceM6AWireCodec.ApplicationPayload(
                                            "ZLinkFrameworkCreationRequest",
                                            "application/json",
                                            new byte[] {'{', '}'}),
                                    deadline));

            // Seed the durable Created terminal alongside Ready before replaying the same request.
            var operation =
                    new ZLinkCreationOperationIdentity(
                            request.sourceNodeRid(), request.sourceNodeGeneration(),
                            request.operationHigh(), request.operationLow());
            byte[] envelope =
                    new ZLinkServiceM6BWireCodec()
                            .encodeCreationOperationTerminal(
                                    new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                            systems.zlink.contracts.sockets.RequestResult.OK
                                                    .value(),
                                            0,
                                            new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                                    ZLinkServiceM6BWireCodec.ActorCreateResult
                                                            .CREATED,
                                                    new systems.zlink.framework.actors.ActorRef(
                                                            spotId,
                                                            reservation.objectGeneration(),
                                                            descriptor.meshName(),
                                                            descriptor.rid())),
                                            null));
            var createdTerminal =
                    new ZLinkCreationOperationTerminal(
                            operation,
                            reservation,
                            ZLinkCreationTerminalState.CREATED,
                            envelope,
                            java.time.Instant.ofEpochMilli(deadline)
                                    .plus(java.time.Duration.ofMinutes(5)));
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(
                                    reservation,
                                    encode.apply(ZLinkServiceAuthorityPayloadCodec.State.READY),
                                    createdTerminal,
                                    deadline)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            assertTrue(spots.activeUserSpotIds().isEmpty());

            var response = target.create(request).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertEquals(ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, response.result());
            assertEquals(spotId, response.spotId());
            assertEquals(reservation.objectGeneration(), response.objectGeneration());
            assertTrue(response.applicationReply().isEmpty());
            assertEquals(0, FACTORY_CALLS.get());
            assertTrue(spots.activeUserSpotIds().isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiredReadyOwnerIsReleasedBeforeCapacityFailure(boolean descriptorConditionConflict)
            throws Exception {
        FACTORY_CALLS.set(0);
        var clock = new MutableClock();
        var store = new ReleaseConflictStore(clock);
        var monotonicNanos = new AtomicLong();
        var releaseWait = Duration.ofSeconds(1);
        var options = options(store);
        var runtimeStores =
                ZLinkRegisteredLocationStores.fromUnified(
                        new ZLinkProviderLocationRepository(
                                store, monotonicNanos::get, releaseWait));
        try (var runtime = start(options, runtimeStores)) {
            ZLinkFrameworkRuntimeTestAccess.awaitServing(runtime, Duration.ofSeconds(5));
            runtime.spotManager()
                    .getOrCreate("occupied-room", "room")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var repository = new ZLinkProviderLocationRepository(store);
            var source =
                    repository
                            .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .getFirst();
            assertEquals(1, source.capacity().spots().active());
            var oldOwner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    repository
                                            .claimOwnerLease(
                                                    "expired-room-owner", Duration.ofSeconds(1))
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS))
                            .token();
            var oldDescriptor =
                    new ZLinkMeshNodeDescriptor(
                            source.meshName(),
                            RoutingId.from("expired-room-node"),
                            17,
                            1,
                            "inproc://expired-room-node",
                            source.channelWeights(),
                            source.applicationVersion(),
                            source.objectCapabilities(),
                            source.objectRole(),
                            Optional.of("expired-owner-entry"),
                            source.placementWeight(),
                            new ZLinkPlacementCapacity(
                                    new ZLinkCapacityUsage(
                                            0, 0, source.capacity().actors().limit()),
                                    new ZLinkCapacityUsage(0, 0, source.capacity().spots().limit()),
                                    source.capacity().spotTypes().stream()
                                            .map(
                                                    t ->
                                                            new ZLinkSpotTypeCapacity(
                                                                    t.objectKind(),
                                                                    t.stableType(),
                                                                    new ZLinkCapacityUsage(
                                                                            0,
                                                                            0,
                                                                            t.usage().limit())))
                                            .toList()),
                            source.activationConcurrency(),
                            source.maintenanceWave(),
                            source.state(),
                            source.securityIdentity(),
                            oldOwner.ownerId(),
                            oldOwner.leaseGeneration(),
                            source.updatedAt());
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    repository
                            .updateMeshNode(oldDescriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .status());
            var codec = new ZLinkServiceAuthorityPayloadCodec();
            String key = ZLinkAuthorityKeyCodec.spot("expired-room");
            var reservation =
                    assertInstanceOf(
                                    ZLinkObjectReserved.class,
                                    repository
                                            .reserve(
                                                    new ZLinkObjectReservationRequest(
                                                            ZLinkPlacementObjectKind.USER_SPOT,
                                                            key,
                                                            "room",
                                                            systems.zlink.framework.testing
                                                                    .ZLinkTestCreationOperations
                                                                    .next(),
                                                            new ZLinkMeshNodeDescriptorKey(
                                                                    oldDescriptor.meshName(),
                                                                    oldDescriptor.rid()),
                                                            oldDescriptor.lifecycleGeneration(),
                                                            oldOwner,
                                                            codec.encodeUser(
                                                                    ZLinkServiceAuthorityPayloadCodec
                                                                            .State.CREATING,
                                                                    "room",
                                                                    "expired-room",
                                                                    oldOwner.ownerId(),
                                                                    oldOwner.leaseGeneration(),
                                                                    oldDescriptor.meshName(),
                                                                    oldDescriptor.rid(),
                                                                    oldDescriptor
                                                                            .lifecycleGeneration()),
                                                            ZLinkPlacementCapacityBundle.spot(
                                                                    ZLinkPlacementObjectKind
                                                                            .USER_SPOT,
                                                                    "room",
                                                                    1)),
                                                    () -> false)
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS))
                            .reservation();
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    repository
                            .commit(
                                    reservation,
                                    codec.encodeUser(
                                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                                            "room",
                                            "expired-room",
                                            oldOwner.ownerId(),
                                            oldOwner.leaseGeneration(),
                                            oldDescriptor.meshName(),
                                            oldDescriptor.rid(),
                                            oldDescriptor.lifecycleGeneration()),
                                    null,
                                    () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            clock.advance(Duration.ofSeconds(2));
            store.armed.set(descriptorConditionConflict);
            var firstRequest =
                    runtime.spotManager()
                            .getOrCreate("expired-room", "room")
                            .submit()
                            .toCompletableFuture();
            var waitFailure =
                    assertThrows(
                            ExecutionException.class, () -> firstRequest.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, waitFailure.getCause()).kind());
            monotonicNanos.addAndGet(releaseWait.toNanos());
            clock.advance(releaseWait);
            var requested =
                    runtime.spotManager()
                            .getOrCreate("expired-room", "room")
                            .submit()
                            .toCompletableFuture();
            var failure =
                    assertThrows(
                            ExecutionException.class, () -> requested.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            assertEquals(descriptorConditionConflict ? 1 : 0, store.conflicts.get());
            if (descriptorConditionConflict) {
                assertEquals(store.beforeVersion.get(), store.afterVersion.get());
            }
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repository
                            .read(key, () -> false)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
            var released =
                    repository
                            .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .items()
                            .stream()
                            .filter(d -> d.rid().equals(oldDescriptor.rid()))
                            .findFirst()
                            .orElseThrow();
            assertEquals(0, released.capacity().spots().active());
            assertEquals(0, released.capacity().spots().reserved());
            assertEquals(1, FACTORY_CALLS.get());
        }
    }

    @RepeatTest(100)
    void expiredReadyOwnerWaitsBeforeCapacityReleaseAcrossCasOutcomes() throws Exception {
        expiredReadyOwnerIsReleasedBeforeCapacityFailure(false);
        expiredReadyOwnerIsReleasedBeforeCapacityFailure(true);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void sameIdWinnerBetweenMissingObservationAndCapacitySelectionReturnsExisting(
            int holdMissingNumber) throws Exception {
        FACTORY_CALLS.set(0);
        var store = new MissingReadBarrier(holdMissingNumber);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            store.armed.set(true);
            var first =
                    runtime.spotManager()
                            .getOrCreate("raced-room", "room")
                            .submit()
                            .toCompletableFuture();
            try {
                store.observed.get(5, TimeUnit.SECONDS);
                var winner =
                        runtime.spotManager()
                                .getOrCreate("raced-room", "room")
                                .submit()
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkSpotCreateState.CREATED, winner.state());
                var descriptor =
                        new ZLinkProviderLocationRepository(store)
                                .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .items()
                                .getFirst();
                assertEquals(1, descriptor.capacity().spots().active());
                store.release.complete(null);
                var existing = first.get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkSpotCreateState.EXISTING, existing.state());
                assertEquals(winner.spot(), existing.spot());
                assertEquals(1, FACTORY_CALLS.get());
            } finally {
                store.release.complete(null);
            }
        }
    }

    @RepeatTest(40)
    void failedCreatingWinnerReleasesCapacityForFreshSelection() throws Exception {
        FACTORY_CALLS.set(0);
        var store = new MissingReadBarrier(2);
        var hold = new CompletableFuture<Void>();
        var entered = new CompletableFuture<Void>();
        INITIALIZE_ENTERED.set(entered);
        INITIALIZE_HOLD.set(hold);
        try (var runtime = ZLinkFrameworkRuntimeTestAccess.start(options(store))) {
            store.armed.set(true);
            var first =
                    runtime.spotManager()
                            .getOrCreate("raced-room", "room")
                            .submit()
                            .toCompletableFuture();
            try {
                store.observed.get(5, TimeUnit.SECONDS);
                var winner =
                        runtime.spotManager()
                                .getOrCreate("raced-room", "room")
                                .submit()
                                .toCompletableFuture();
                entered.get(5, TimeUnit.SECONDS);
                store.watchFoundAfterRelease.set(true);
                store.release.complete(null);
                store.foundAfterRelease.get(5, TimeUnit.SECONDS);
                hold.completeExceptionally(
                        new IllegalStateException("controlled winner initialization failure"));
                store.missingAfterFailureObserved.get(5, TimeUnit.SECONDS);
                // MeshNode §5.2 selects the discovery projection, not a request-owned Store list.
                ZLinkFrameworkRuntimeTestAccess.discovery(runtime)
                        .listPeers(
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkAutoConnectType.ROUTE_MESH,
                                "existing-capacity",
                                null)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                store.capacityDiscoveryPublished.complete(null);
                assertThrows(ExecutionException.class, () -> winner.get(5, TimeUnit.SECONDS));
                var created = first.get(5, TimeUnit.SECONDS);
                assertEquals(ZLinkSpotCreateState.CREATED, created.state());
                assertEquals(2, FACTORY_CALLS.get());
                var descriptor =
                        new ZLinkProviderLocationRepository(store)
                                .listMeshNodes("existing-capacity", new ZLinkPageRequest(10, null))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                                .items()
                                .getFirst();
                assertEquals(1, descriptor.capacity().spots().active());
                assertEquals(0, descriptor.capacity().spots().reserved());
            } finally {
                store.capacityDiscoveryPublished.complete(null);
                store.release.complete(null);
                hold.completeExceptionally(new IllegalStateException("test cleanup"));
            }
        } finally {
            INITIALIZE_HOLD.set(null);
            INITIALIZE_ENTERED.set(null);
        }
    }

    private static DefaultZLinkFrameworkOptions options(ZLinkLocationStore store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRouteMesh("existing-capacity")
                .listen("tcp://127.0.0.1:0")
                .setSpotCapacity(1)
                .objects()
                .server()
                .addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        return options;
    }

    private static systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, ZLinkRegisteredLocationStores stores) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                new systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory(),
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().locationStores(stores));
    }

    private static final class MutableClock extends Clock {
        private final AtomicReference<Instant> now = new AtomicReference<>(Instant.now());

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return this;
        }

        public Instant instant() {
            return now.get();
        }

        void advance(Duration duration) {
            now.updateAndGet(value -> value.plus(duration));
        }
    }

    private static final class MissingReadBarrier implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository inner = new ZLinkInMemoryLocationRepository();
        final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicInteger missingReads = new AtomicInteger();
        private final int holdMissingNumber;
        final AtomicBoolean watchFoundAfterRelease = new AtomicBoolean();
        final CompletableFuture<Void> foundAfterRelease = new CompletableFuture<>();
        final CompletableFuture<Void> capacityDiscoveryPublished = new CompletableFuture<>();
        final CompletableFuture<Void> missingAfterFailureObserved = new CompletableFuture<>();

        MissingReadBarrier(int holdMissingNumber) {
            this.holdMissingNumber = holdMissingNumber;
        }

        final CompletableFuture<Void> observed = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation)
                    .thenCompose(
                            result -> {
                                if (key.value().startsWith("authority\0")
                                        && key.value().endsWith("\0raced-room")
                                        && result instanceof ZLinkStoreReadMissing
                                        && armed.get()
                                        && missingReads.incrementAndGet() == holdMissingNumber
                                        && armed.compareAndSet(true, false)) {
                                    observed.complete(null);
                                    return release.thenApply(ignored -> result);
                                }
                                if (key.value().startsWith("authority\0")
                                        && key.value().endsWith("\0raced-room")
                                        && result instanceof ZLinkStoreReadFound
                                        && watchFoundAfterRelease.get()) {
                                    foundAfterRelease.complete(null);
                                }
                                if (key.value().startsWith("authority\0")
                                        && key.value().endsWith("\0raced-room")
                                        && result instanceof ZLinkStoreReadMissing
                                        && watchFoundAfterRelease.get()
                                        && foundAfterRelease.isDone()) {
                                    missingAfterFailureObserved.complete(null);
                                    return capacityDiscoveryPublished.thenApply(ignored -> result);
                                }
                                return CompletableFuture.completedFuture(result);
                            });
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            return inner.write(request, cancellation);
        }
    }

    private static final class ReleaseConflictStore implements ZLinkLocationStore {
        private final ZLinkInMemoryLocationRepository inner;
        final AtomicBoolean armed = new AtomicBoolean();
        final AtomicInteger conflicts = new AtomicInteger();
        final AtomicReference<String> beforeVersion = new AtomicReference<>();
        final AtomicReference<String> afterVersion = new AtomicReference<>();

        ReleaseConflictStore(Clock clock) {
            inner = new ZLinkInMemoryLocationRepository(clock);
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
            return inner.scan(request, cancellation);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
            var deletion =
                    request.mutations().stream()
                            .filter(
                                    m ->
                                            m instanceof ZLinkStoreDelete removed
                                                    && removed.key()
                                                            .value()
                                                            .startsWith("authority\0")
                                                    && removed.key()
                                                            .value()
                                                            .endsWith("\0expired-room"))
                            .map(ZLinkStoreDelete.class::cast)
                            .findFirst();
            if (deletion.isEmpty() || !armed.compareAndSet(true, false))
                return inner.write(request, cancellation);
            var descriptor =
                    request.conditions().stream()
                            .filter(ZLinkStoreVersionCondition.class::isInstance)
                            .map(ZLinkStoreVersionCondition.class::cast)
                            .filter(condition -> condition.key().value().startsWith("mesh-node\0"))
                            .findFirst()
                            .orElseThrow();
            var authorityKey = deletion.orElseThrow().key();
            return inner.read(authorityKey, cancellation)
                    .thenCompose(
                            read -> {
                                beforeVersion.set(
                                        assertInstanceOf(ZLinkStoreReadFound.class, read)
                                                .value()
                                                .version()
                                                .value());
                                return inner.read(descriptor.key(), cancellation);
                            })
                    .thenCompose(
                            read -> {
                                var value =
                                        assertInstanceOf(ZLinkStoreReadFound.class, read).value();
                                return inner.write(
                                        new ZLinkStoreWriteRequest(
                                                java.util.List.of(descriptor),
                                                java.util.List.of(
                                                        new ZLinkStorePut(
                                                                descriptor.key(),
                                                                value.bytes(),
                                                                null))),
                                        cancellation);
                            })
                    .thenCompose(
                            rewritten -> {
                                assertInstanceOf(ZLinkStoreWriteApplied.class, rewritten);
                                return inner.write(request, cancellation);
                            })
                    .thenCompose(
                            result -> {
                                assertInstanceOf(ZLinkStoreWriteConflict.class, result);
                                conflicts.incrementAndGet();
                                return inner.read(authorityKey, cancellation)
                                        .thenApply(
                                                read -> {
                                                    afterVersion.set(
                                                            assertInstanceOf(
                                                                            ZLinkStoreReadFound
                                                                                    .class,
                                                                            read)
                                                                    .value()
                                                                    .version()
                                                                    .value());
                                                    return result;
                                                });
                            });
        }
    }

    public static final class Room implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
            FACTORY_CALLS.incrementAndGet();
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onInitialize() {
            var hold = INITIALIZE_HOLD.get();
            if (hold != null && FACTORY_CALLS.get() == 1) {
                INITIALIZE_ENTERED.get().complete(null);
                return hold;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
