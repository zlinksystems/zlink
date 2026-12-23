package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.monitoring.ZLinkMeshNodeSnapshot;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.InMemoryRelocationStore;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

final class ZLinkEndedInstanceIntentTest {
    private static final RoutingId TARGET_RID = RoutingId.from("new-instance");
    private static final String MESH_NAME = "mesh";
    private static final int PEER_OBSERVATION_CAPACITY = 1;
    private static final AtomicInteger factories = new AtomicInteger();

    @ParameterizedTest
    @CsvSource({"provider, false", "provider, true", "memory, false", "memory, true"})
    void endedSteadyReadyInstanceIntentCreatesNewGenerationAndRunsOneFactory(
            String backend, boolean fromClientNode) throws Exception {
        recreateEndedSpot(backend, ZLinkPlacementObjectKind.INSTANCE_SPOT, fromClientNode, null);
    }

    @RepeatTest(100)
    void endedSteadyReadyInstanceIntentWaitsBeforeRecreatingAcrossBackends() throws Exception {
        for (String backend : List.of("provider", "memory"))
            for (boolean fromClientNode : List.of(false, true))
                recreateEndedSpot(
                        backend, ZLinkPlacementObjectKind.INSTANCE_SPOT, fromClientNode, null);
    }

    @ParameterizedTest
    @CsvSource({"provider, false", "provider, true", "memory, false", "memory, true"})
    void endedEmptyUserGetOrCreateUsesFactoryTargetPolicy(String backend, boolean fromClientNode)
            throws Exception {
        recreateEndedSpot(backend, ZLinkPlacementObjectKind.USER_SPOT, fromClientNode, null);
    }

    @RepeatTest(100)
    void endedEmptyUserGetOrCreateWaitsBeforeApplyingFactoryTargetPolicy() throws Exception {
        for (String backend : List.of("provider", "memory"))
            for (boolean fromClientNode : List.of(false, true))
                recreateEndedSpot(
                        backend, ZLinkPlacementObjectKind.USER_SPOT, fromClientNode, null);
    }

    @ParameterizedTest
    @CsvSource({"provider, false", "provider, true", "memory, false", "memory, true"})
    void userReclamationPolicyComesFromFactoryTarget(String backend, boolean requestDisabled)
            throws Exception {
        recreateEndedSpot(backend, ZLinkPlacementObjectKind.USER_SPOT, true, requestDisabled);
    }

    @RepeatTest(100)
    void userReclamationPolicyRemainsTargetOwnedAfterReleaseWait() throws Exception {
        for (String backend : List.of("provider", "memory"))
            for (boolean requestDisabled : List.of(false, true))
                recreateEndedSpot(
                        backend, ZLinkPlacementObjectKind.USER_SPOT, true, requestDisabled);
    }

    @ParameterizedTest
    @CsvSource({"provider, false", "provider, true", "memory, false", "memory, true"})
    void instanceReclamationPolicyComesFromTargetRatherThanRequestNode(
            String backend, boolean requestDisabled) throws Exception {
        recreateEndedSpot(backend, ZLinkPlacementObjectKind.INSTANCE_SPOT, true, requestDisabled);
    }

    @RepeatTest(100)
    void instanceReclamationPolicyRemainsTargetOwnedAfterReleaseWait() throws Exception {
        for (String backend : List.of("provider", "memory"))
            for (boolean requestDisabled : List.of(false, true))
                recreateEndedSpot(
                        backend, ZLinkPlacementObjectKind.INSTANCE_SPOT, true, requestDisabled);
    }

    private static void awaitTargetPeer(ZLinkFrameworkRuntime source) throws Exception {
        var ready = new CompletableFuture<Void>();
        var observer =
                new Flow.Subscriber<ZLinkObservedStatus<ZLinkMeshNodeSnapshot>>() {
                    private Flow.Subscription subscription;

                    @Override
                    public void onSubscribe(Flow.Subscription subscription) {
                        this.subscription = subscription;
                        subscription.request(Long.MAX_VALUE);
                    }

                    @Override
                    public void onNext(ZLinkObservedStatus<ZLinkMeshNodeSnapshot> observed) {
                        if (observed.status().peers().stream()
                                .anyMatch(
                                        peer ->
                                                peer.nodeRid().equals(TARGET_RID)
                                                        && peer.state() == ZLinkPeerState.READY))
                            ready.complete(null);
                    }

                    @Override
                    public void onError(Throwable failure) {
                        ready.completeExceptionally(failure);
                    }

                    @Override
                    public void onComplete() {
                        ready.completeExceptionally(
                                new AssertionError("peer observation ended before READY"));
                    }

                    void cancel() {
                        if (subscription != null) subscription.cancel();
                    }
                };
        try {
            source.routeMeshRuntime()
                    .observe(MESH_NAME, PEER_OBSERVATION_CAPACITY)
                    .subscribe(observer);
            ready.get(10, TimeUnit.SECONDS);
        } finally {
            observer.cancel();
        }
    }

    private static void recreateEndedSpot(
            String backend,
            ZLinkPlacementObjectKind kind,
            boolean fromClientNode,
            Boolean requestingNodeDisabled)
            throws Exception {
        var oldOwnerExpiryClock = new OwnerExpiryClock();
        boolean expireOldOwner = fromClientNode && kind == ZLinkPlacementObjectKind.USER_SPOT;
        Clock storeClock = expireOldOwner ? oldOwnerExpiryClock : Clock.systemUTC();
        ZLinkLocationStore provider =
                backend.equals("memory")
                        ? new ZLinkInMemoryLocationStore(storeClock)
                        : new ZLinkInMemoryProviderLocationStore(storeClock);
        var monotonicNanos = new AtomicLong();
        var fencingMargin = Duration.ofNanos(1);
        // Runtime resolves public LocationStore providers through the provider repository.
        // The internal in-memory repository is exercised separately by EndedSpotRecreationTest.
        ZLinkLocationRepository repository =
                new ZLinkProviderLocationRepository(provider, monotonicNanos::get, fencingMargin);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("ended-instance", Duration.ofMinutes(5))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var rid = RoutingId.from("ended-instance");
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        MESH_NAME,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7100",
                        Map.of(),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        kind,
                                        "room",
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        1)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("old-entry-00000000-0000-4000-8000-000000000001"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 1),
                                new ZLinkCapacityUsage(0, 0, 1),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.now());
        var initialClaimWait =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () ->
                                repository
                                        .updateMeshNode(
                                                descriptor,
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                                        .FIXED_RID_NEW_CLAIM)
                                        .toCompletableFuture()
                                        .join());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                initialClaimWait.getCause())
                        .kind());
        monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repository
                        .updateMeshNode(
                                descriptor,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkDescriptorWriteIntent.FixedRidNewClaim
                                        .FIXED_RID_NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status());
        String key = ZLinkAuthorityKeyCodec.spot("ended-instance-spot");
        var reservation =
                ((ZLinkObjectReserved)
                                repository
                                        .reserve(
                                                new ZLinkObjectReservationRequest(
                                                        kind,
                                                        key,
                                                        "room",
                                                        kind
                                                                        == ZLinkPlacementObjectKind
                                                                                .INSTANCE_SPOT
                                                                ? new byte[0]
                                                                : new byte[1],
                                                        kind
                                                                        == ZLinkPlacementObjectKind
                                                                                .INSTANCE_SPOT
                                                                ? new ZLinkObjectReservationRequest
                                                                        .InstanceActivationContent(
                                                                        "intent", new byte[32], 1)
                                                                : null,
                                                        new ZLinkMeshNodeDescriptorKey(
                                                                MESH_NAME, rid),
                                                        1,
                                                        owner,
                                                        spotPayload(
                                                                kind,
                                                                owner,
                                                                rid,
                                                                ZLinkServiceAuthorityPayloadCodec
                                                                        .State.CREATING),
                                                        ZLinkPlacementCapacityBundle.spot(
                                                                kind, "room", 1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .join())
                        .reservation();
        byte[] ready = spotPayload(kind, owner, rid, ZLinkServiceAuthorityPayloadCodec.State.READY);
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                repository.commit(reservation, ready, () -> false).toCompletableFuture().join());
        if (expireOldOwner) oldOwnerExpiryClock.advance(Duration.ofMinutes(5));
        else repository.releaseOwnerLease(owner).toCompletableFuture().join();
        var endedAuthority =
                (ZLinkAuthoritySnapshot)
                        repository.read(key, () -> false).toCompletableFuture().join();
        var observed =
                new SteadyInstanceProvider(
                        provider, repository, key, reservation.objectGeneration());
        var options = new DefaultZLinkFrameworkOptions();
        var runtimeStore = observed;
        options.addLocationStore(runtimeStore);
        options.configureLocations().setOwnerLeaseFencingMargin(fencingMargin);
        var runtimeStores =
                ZLinkRegisteredLocationStores.fromUnified(
                        new ZLinkProviderLocationRepository(
                                runtimeStore, monotonicNanos::get, fencingMargin));
        options.addRelocationStore(new InMemoryRelocationStore());
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        var server =
                options.addRouteMesh(MESH_NAME)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(TARGET_RID)
                        .objects()
                        .server()
                        .addEntrySpot(Entry.class);
        if (kind == ZLinkPlacementObjectKind.INSTANCE_SPOT)
            server.addInstanceSpotFactory(
                    "room",
                    Instance.class,
                    factory -> {
                        if (Boolean.TRUE.equals(requestingNodeDisabled))
                            factory.recreateOnRelocation();
                        else factory.disableRelocation();
                    });
        else
            server.addSpotFactory(
                    "room",
                    User.class,
                    factory -> {
                        if (Boolean.TRUE.equals(requestingNodeDisabled))
                            factory.recreateOnRelocation();
                        else factory.disableRelocation();
                    });
        factories.set(0);
        try (var runtime = startWithLocationStores(options, runtimeStores)) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
            ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            assertTrue(runtime.isReady());
            var sourceOptions = new DefaultZLinkFrameworkOptions();
            sourceOptions
                    .configureDispatch()
                    .messageFlow(
                            systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
            sourceOptions.addLocationStore(runtimeStore);
            sourceOptions.addRelocationStore(new InMemoryRelocationStore());
            sourceOptions.configureLocations().setOwnerLeaseFencingMargin(fencingMargin);
            var sourceStores =
                    ZLinkRegisteredLocationStores.fromUnified(
                            new ZLinkProviderLocationRepository(
                                    runtimeStore, monotonicNanos::get, fencingMargin));
            var sourceMesh =
                    sourceOptions
                            .addRouteMesh(MESH_NAME)
                            .listen("tcp://127.0.0.1:0")
                            .setRoutingId(RoutingId.from("instance-client"));
            if (requestingNodeDisabled == null) sourceMesh.objects().client();
            else {
                sourceMesh.setPlacementWeight(0);
                var sourceServer = sourceMesh.objects().server().addEntrySpot(Entry.class);
                if (kind == ZLinkPlacementObjectKind.INSTANCE_SPOT)
                    sourceServer.addInstanceSpotFactory(
                            "room",
                            Instance.class,
                            factory -> {
                                if (requestingNodeDisabled) factory.disableRelocation();
                                else factory.recreateOnRelocation();
                            });
                else
                    sourceServer.addSpotFactory(
                            "room",
                            User.class,
                            factory -> {
                                if (requestingNodeDisabled) factory.disableRelocation();
                                else factory.recreateOnRelocation();
                            });
            }
            try (var client =
                    fromClientNode ? startWithLocationStores(sourceOptions, sourceStores) : null) {
                if (client != null)
                    ZLinkFrameworkRuntimeTestAccess.startupCompletion(client)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
                if (client != null) {
                    monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
                    ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(client)
                            .toCompletableFuture()
                            .get(10, TimeUnit.SECONDS);
                    assertTrue(client.isReady());
                }
                if (client != null) awaitTargetPeer(client);
                if (kind == ZLinkPlacementObjectKind.USER_SPOT) {
                    observeReleaseWait(
                            monotonicNanos,
                            fencingMargin,
                            () ->
                                    (client == null ? runtime : client)
                                            .spotManager()
                                            .getOrCreate("ended-instance-spot", "room")
                                            .submit()
                                            .toCompletableFuture());
                    var creation =
                            (client == null ? runtime : client)
                                    .spotManager()
                                    .getOrCreate("ended-instance-spot", "room")
                                    .submit()
                                    .toCompletableFuture();
                    if (Boolean.TRUE.equals(requestingNodeDisabled)) {
                        var failure =
                                assertThrows(
                                        java.util.concurrent.ExecutionException.class,
                                        () -> creation.get(10, TimeUnit.SECONDS));
                        assertEquals(
                                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                                ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                                failure.getCause())
                                        .kind());
                        assertEquals(0, factories.get());
                        assertEquals(
                                reservation.objectGeneration(),
                                ((ZLinkAuthoritySnapshot)
                                                repository
                                                        .read(key, () -> false)
                                                        .toCompletableFuture()
                                                        .join())
                                        .objectGeneration());
                    } else {
                        creation.get(10, TimeUnit.SECONDS);
                        var current = observed.ready.get(10, TimeUnit.SECONDS);
                        assertTrue(current.objectGeneration() > reservation.objectGeneration());
                        assertEquals(TARGET_RID, current.allocation().descriptor().rid());
                        assertEquals(1, factories.get());
                    }
                    return;
                }
                observeReleaseWait(
                        monotonicNanos,
                        fencingMargin,
                        () ->
                                (client == null ? runtime : client)
                                        .route()
                                        .requestToSpot("ended-instance-spot", new Probe("wait"))
                                        .instanceSpot("room")
                                        .inMesh(MESH_NAME)
                                        .timeout(Duration.ofSeconds(10))
                                        .submit(Reply.class)
                                        .toCompletableFuture());
                var replyOperation =
                        (client == null ? runtime : client)
                                .route()
                                .requestToSpot("ended-instance-spot", new Probe("hello"))
                                .instanceSpot("room")
                                .inMesh(MESH_NAME)
                                .timeout(Duration.ofSeconds(10))
                                .submit(Reply.class)
                                .toCompletableFuture();
                if (Boolean.TRUE.equals(requestingNodeDisabled)) {
                    var failure =
                            assertThrows(
                                    java.util.concurrent.ExecutionException.class,
                                    () -> replyOperation.get(10, TimeUnit.SECONDS));
                    assertEquals(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                            failure.getCause())
                                    .kind());
                    assertEquals(0, factories.get());
                    assertEquals(
                            endedAuthority.storeVersion(),
                            ((ZLinkAuthoritySnapshot)
                                            repository
                                                    .read(key, () -> false)
                                                    .toCompletableFuture()
                                                    .join())
                                    .storeVersion());
                    return;
                }
                var reply = replyOperation.get(10, TimeUnit.SECONDS);
                assertTrue(reply.generation() > reservation.objectGeneration());
                assertEquals(1, factories.get());
                // The reply precedes the target's durable first-operation cleanup.
                var current = observed.ready.toCompletableFuture().get(10, TimeUnit.SECONDS);
                assertEquals(reply.generation(), current.objectGeneration());
                assertEquals(TARGET_RID, current.allocation().descriptor().rid());
                assertTrue(
                        new ZLinkServiceAuthorityPayloadCodec()
                                .decode(current.payload())
                                .orElseThrow()
                                .activationRecoveryState()
                                .isEmpty());
            }
        }
    }

    private static byte[] spotPayload(
            ZLinkPlacementObjectKind kind,
            ZLinkLocationOwnerToken owner,
            RoutingId rid,
            ZLinkServiceAuthorityPayloadCodec.State state) {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        return kind == ZLinkPlacementObjectKind.USER_SPOT
                ? codec.encodeUser(
                        state,
                        "room",
                        "ended-instance-spot",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH_NAME,
                        rid,
                        1)
                : codec.encodeInstance(
                        state,
                        "room",
                        "ended-instance-spot",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        MESH_NAME,
                        rid,
                        1);
    }

    private static void observeReleaseWait(
            AtomicLong monotonicNanos,
            Duration fencingMargin,
            Supplier<? extends CompletableFuture<?>> operation)
            throws Exception {
        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> operation.get().get(10, TimeUnit.SECONDS));
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                assertInstanceOf(
                                systems.zlink.framework.errors.ZLinkFrameworkException.class,
                                failure.getCause())
                        .kind());
        monotonicNanos.addAndGet(fencingMargin.multipliedBy(3).toNanos());
    }

    private static ZLinkFrameworkRuntime startWithLocationStores(
            DefaultZLinkFrameworkOptions options, ZLinkRegisteredLocationStores stores) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                new systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory(),
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction().locationStores(stores));
    }

    public record Probe(String value) {}

    public record Reply(long generation) {}

    private static final class OwnerExpiryClock extends Clock {
        private volatile Instant now = Instant.now();

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return Clock.fixed(now, zone);
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    private static final class SteadyInstanceProvider implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final ZLinkLocationRepository repository;
        private final String key;
        private final long oldGeneration;
        private final CompletableFuture<ZLinkAuthoritySnapshot> ready = new CompletableFuture<>();

        private SteadyInstanceProvider(
                ZLinkLocationStore delegate,
                ZLinkLocationRepository repository,
                String key,
                long oldGeneration) {
            this.delegate = delegate;
            this.repository = repository;
            this.key = key;
            this.oldGeneration = oldGeneration;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.read(key, cancellation);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.write(request, cancellation)
                    .thenCompose(
                            result ->
                                    repository
                                            .read(key, () -> false)
                                            .thenApply(
                                                    read -> {
                                                        if (read
                                                                        instanceof
                                                                        ZLinkAuthoritySnapshot
                                                                                snapshot
                                                                && snapshot.objectGeneration()
                                                                        > oldGeneration
                                                                && new ZLinkServiceAuthorityPayloadCodec()
                                                                        .decode(snapshot.payload())
                                                                        .filter(
                                                                                authority ->
                                                                                        authority
                                                                                                                .state()
                                                                                                        == ZLinkServiceAuthorityPayloadCodec
                                                                                                                .State
                                                                                                                .READY
                                                                                                && authority
                                                                                                        .activationRecoveryState()
                                                                                                        .isEmpty())
                                                                        .isPresent()) {
                                                            ready.complete(snapshot);
                                                        }
                                                        return result;
                                                    }));
        }
    }

    public static final class Instance implements ZLinkInstanceSpot {
        private final ZLinkInstanceSpotContext context;

        public Instance(ZLinkInstanceSpotContext context) {
            this.context = context;
            factories.incrementAndGet();
        }

        public ZLinkInstanceSpotContext context() {
            return context;
        }

        public void configure() {
            context.handlers().addPacket(Handler.class);
        }
    }

    public static final class User implements ZLinkSpot<ZLinkActor> {
        private final ZLinkSpotContext context;

        public User(ZLinkSpotContext context) {
            this.context = context;
            factories.incrementAndGet();
        }

        public ZLinkSpotContext context() {
            return context;
        }

        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, systems.zlink.framework.messaging.ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class Handler implements ZLinkSpotRequestHandler<Instance, Probe, Reply> {
        public CompletionStage<Reply> handle(Instance instance, Probe probe) {
            return CompletableFuture.completedFuture(
                    new Reply(instance.context.objectGeneration()));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        public ZLinkEntrySpotContext context() {
            return context;
        }

        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
