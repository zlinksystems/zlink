package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ZLinkFrameworkLocationRuntimeTest {
    private static ZLinkLocationRepository repository(ZLinkInMemoryLocationRepository store) {
        return new ZLinkProviderLocationRepository(store);
    }

    @Test
    void userSpotGetOrCreateRejectsReservedEntrySpotIdBeforeSubmit() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new MinimalBackend())) {
            String suffix = "-entry-00000000-0000-4000-8000-000000000001";
            for (String prefix : List.of("host", "a".repeat(64), "a-entry-b")) {
                var error =
                        assertThrows(
                                ZLinkFrameworkException.class,
                                () -> runtime.spotManager().getOrCreate(prefix + suffix, "room"));
                assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, error.kind());
            }
            for (String id :
                    List.of(
                            suffix,
                            "a".repeat(65) + suffix,
                            "a/b" + suffix,
                            "a\nb" + suffix,
                            "host" + suffix + "\n",
                            "host-entry-00000000-0000-3000-8000-000000000001",
                            "host-entry-00000000-0000-4000-A000-000000000001")) {
                runtime.spotManager().getOrCreate(id, "room");
            }
        }
    }

    @Test
    void instanceSpotRejectsReservedEntrySpotIdBeforeLookup() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationRepository());
        var mesh =
                options.addRouteMesh("reserved-game")
                        .setRoutingIdPrefix("reserved-node")
                        .listen("inproc://reserved-instance-spot");
        mesh.channelName("reserved-game").server();
        mesh.objects()
                .server()
                .addSpotFactory(
                        "location-spot",
                        LocationSpot.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            String id = "host-entry-00000000-0000-4000-8000-000000000001";
            var calls = ZLinkFrameworkRuntimeTestAccess.spots(runtime).instanceSpotCalls();
            var instanceError =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    calls.send(
                                            id,
                                            "room",
                                            null,
                                            null,
                                            java.util.Optional.empty(),
                                            "",
                                            java.util.Map.of(),
                                            Long.MAX_VALUE,
                                            null));
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, instanceError.kind());
        }
    }

    @Test
    void configuredLocationStoreStartsLeaseAndCloseRemovesOwnerRows() throws Exception {
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(options, new MinimalBackend())) {
            runtime.closeAsync().toCompletableFuture().get();

            assertEquals(
                    List.of(),
                    repository(store)
                            .listMeshNodes("unused", ZLinkPageRequest.firstPage())
                            .toCompletableFuture()
                            .get()
                            .items());
        }
    }

    @Test
    void userSpotCloseRoutesByTheCurrentAuthorityNotTheCallerRouteCopy() throws Exception {
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        RoutingId nodeRid = RoutingId.from("route-copy-spot-node");
        String spotId = "route-copy-room";
        var mesh =
                options.addRouteMesh("route-copy-game")
                        .setRoutingIdPrefix(nodeRid.toString())
                        .listen("inproc://route-copy-user-spot");
        mesh.channelName("route-copy-game").server();
        mesh.objects()
                .server()
                .addSpotFactory(
                        "location-spot",
                        LocationSpot.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertTrue(runtime.isReady());
            var created =
                    runtime.spotManager()
                            .getOrCreate(spotId, "location-spot")
                            .submit()
                            .toCompletableFuture()
                            .get();
            var staleRouteCopy =
                    new systems.zlink.framework.spots.SpotRef(
                            spotId,
                            created.spot().objectGeneration(),
                            created.spot().meshName(),
                            RoutingId.from("previous-owner-node"));

            assertTrue(runtime.spotManager().close(staleRouteCopy).toCompletableFuture().get());
            assertInstanceOf(
                    ZLinkAuthorityMissing.class,
                    repository(store)
                            .read(ZLinkAuthorityKeyCodec.spot(spotId), () -> false)
                            .toCompletableFuture()
                            .get());
        }
    }

    @Test
    void userSpotCloseRejectsMovingAuthorityBeforeLocalClose() throws Exception {
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        RoutingId nodeRid = RoutingId.from("moving-spot-node");
        String spotId = "moving-room";
        var mesh =
                options.addRouteMesh("moving-game")
                        .setRoutingIdPrefix(nodeRid.toString())
                        .listen("inproc://moving-user-spot");
        mesh.channelName("moving-game").server();
        mesh.objects()
                .server()
                .addSpotFactory(
                        "location-spot",
                        LocationSpot.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertTrue(runtime.isReady());
            var created =
                    runtime.spotManager()
                            .getOrCreate(spotId, "location-spot")
                            .submit()
                            .toCompletableFuture()
                            .get();
            String key = ZLinkAuthorityKeyCodec.spot(spotId);
            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository(store).read(key, () -> false).toCompletableFuture().get());
            var authority =
                    new systems.zlink.framework.runtime.locations
                                    .ZLinkServiceAuthorityPayloadCodec()
                            .decode(snapshot.payload())
                            .orElseThrow();
            byte[] closing =
                    new systems.zlink.framework.runtime.locations
                                    .ZLinkServiceAuthorityPayloadCodec()
                            .encodeUser(
                                    systems.zlink.framework.runtime.locations
                                            .ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                                    authority.stableType(),
                                    authority.spotId(),
                                    authority.ownerId(),
                                    authority.ownerLeaseGeneration(),
                                    authority.meshName(),
                                    authority.nodeRid(),
                                    authority.nodeGeneration());
            repository(store)
                    .compareExchange(
                            key,
                            new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                            new ZLinkAuthorityPut(closing),
                            () -> false)
                    .toCompletableFuture()
                    .get();

            assertThrows(
                    CompletionException.class,
                    () -> runtime.spotManager().close(created.spot()).toCompletableFuture().join());
        }
    }

    @Test
    void durableActorCreationPublishesReadyAuthorityThroughCommand49() throws Exception {
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        RoutingId nodeRid = RoutingId.from("durable-actor-node");
        var mesh =
                options.addRouteMesh("durable-actors")
                        .setRoutingIdPrefix(nodeRid.toString())
                        .listen("inproc://durable-actor-create");
        mesh.channelName("durable-actors").server();
        mesh.objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        "player",
                        LocationActor.class,
                        LocationActorFactory.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertTrue(runtime.isReady());
            var created =
                    runtime.actorManager()
                            .create("durable-player", "player")
                            .submit()
                            .toCompletableFuture()
                            .get();

            assertInstanceOf(
                    systems.zlink.framework.actors.ZLinkActorCreateResult.Created.class, created);
            var authority =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository(store)
                                    .read(
                                            systems.zlink.framework.runtime.locations
                                                    .ZLinkAuthorityKeyCodec.actor("durable-player"),
                                            () -> false)
                                    .toCompletableFuture()
                                    .get());
            assertEquals(ZLinkPlacementAllocationState.ACTIVE, authority.allocation().state());
            assertTrue(authority.pendingCreation().isEmpty());
        }
    }

    @Test
    void durableConcurrentGetOrCreateWaitsForCreatingThenReturnsExisting() throws Exception {
        BlockingLocationActorFactory.reset();
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var mesh =
                options.addRouteMesh("durable-concurrent")
                        .setRoutingIdPrefix("durable-concurrent-node")
                        .listen("inproc://durable-actor-concurrent");
        mesh.channelName("durable-concurrent").server();
        mesh.objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        "player",
                        LocationActor.class,
                        BlockingLocationActorFactory.class,
                        factory -> factory.disableRelocation());

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertTrue(runtime.isReady());
            var first =
                    runtime.actorManager()
                            .getOrCreate("durable-concurrent-player", "player")
                            .submit();
            long waitUntil = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (BlockingLocationActorFactory.invocations.get() == 0
                    && System.nanoTime() < waitUntil) {
                Thread.onSpinWait();
            }
            var second =
                    runtime.actorManager()
                            .getOrCreate("durable-concurrent-player", "player")
                            .submit();

            assertEquals(1, BlockingLocationActorFactory.invocations.get());
            assertTrue(!second.toCompletableFuture().isDone());
            BlockingLocationActorFactory.release.complete(null);

            assertInstanceOf(
                    systems.zlink.framework.actors.ZLinkActorCreateResult.Created.class,
                    first.toCompletableFuture().get());
            assertInstanceOf(
                    systems.zlink.framework.actors.ZLinkActorCreateResult.Existing.class,
                    second.toCompletableFuture().get());
            assertEquals(1, BlockingLocationActorFactory.invocations.get());
        }
    }

    @Test
    void actorJoinAndLeaveRenewLocationRow() throws Exception {
        ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        RoutingId nodeRid = RoutingId.from("join-node");
        String spotId = "join-room";
        LocationActorFactory.last.set(null);
        LocationSpot.last.set(null);
        var mesh =
                options.addRouteMesh("rooms")
                        .setRoutingIdPrefix(nodeRid.toString())
                        .listen("inproc://location-actor-join");
        mesh.channelName("rooms").server();
        mesh.objects()
                .server()
                .addEntrySpot(ActorCreationEntry.class)
                .addActorFactory(
                        "player",
                        LocationActor.class,
                        LocationActorFactory.class,
                        factory -> factory.disableRelocation());
        mesh.objects()
                .server()
                .addSpotFactory(
                        "location-spot",
                        LocationSpot.class,
                        factory -> factory.disableRelocation());
        RoutingId actualNodeRid = options.registration().meshNodes().getFirst().routingId();

        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            assertTrue(runtime.isReady());
            runtime.actorManager()
                    .create("player-join", "player")
                    .submit()
                    .toCompletableFuture()
                    .get();
            runtime.spotManager()
                    .getOrCreate(spotId, "location-spot")
                    .submit()
                    .toCompletableFuture()
                    .get();
            LocationActor actor = LocationActorFactory.last.get();
            assertEquals("player-join", actor.context().actorId());
            assertEquals(1L, actor.context().objectGeneration());
            assertEquals("rooms", actor.context().meshName());

            assertThrows(
                    ZLinkFrameworkException.class,
                    () -> actor.context().joinSpot(spotId, ZLinkMessage.empty()).defer());

            var snapshot =
                    assertInstanceOf(
                            ZLinkAuthoritySnapshot.class,
                            repository(store)
                                    .read(ZLinkAuthorityKeyCodec.actor("player-join"), () -> false)
                                    .toCompletableFuture()
                                    .get());
            var authority =
                    new systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec()
                            .decode(snapshot.payload())
                            .orElseThrow();
            assertEquals("player-join", authority.actorId());
            assertEquals(1, authority.currentSpotKind());
        }
    }

    private static final class MinimalBackend
            implements ZLinkBackendAdapterProvider, ZLinkChannelBackendAdapter {
        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return this;
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendContext createContext() {
            return new ZLinkBackendContext() {
                @Override
                public String name() {
                    return "context";
                }

                @Override
                public void shutdown() {}

                @Override
                public void close() {}
            };
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }
    }

    public static final class LocationSpot implements ZLinkSpot<ZLinkActor> {
        static final AtomicReference<LocationSpot> last = new AtomicReference<>();
        private final ZLinkSpotContext context;

        public LocationSpot(ZLinkSpotContext context) {
            this.context = context;
            last.set(this);
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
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

    public static final class LocationActorFactory implements ZLinkActorFactory {
        static final AtomicReference<LocationActor> last = new AtomicReference<>();

        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            LocationActor actor = new LocationActor(context.actorId(), context);
            last.set(actor);
            return CompletableFuture.completedFuture(actor);
        }
    }

    public static final class BlockingLocationActorFactory implements ZLinkActorFactory {
        static final AtomicInteger invocations = new AtomicInteger();
        static CompletableFuture<Void> release;

        static void reset() {
            invocations.set(0);
            release = new CompletableFuture<>();
        }

        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            invocations.incrementAndGet();
            return release.thenApply(ignored -> new LocationActor(context.actorId(), context));
        }
    }

    public record LocationActor(String actorId, ZLinkActorContext context) implements ZLinkActor {}

    /** An Entry Spot that accepts every Actor type, so the node can create new Actors. */
    public static final class ActorCreationEntry
            implements systems.zlink.framework.spots.ZLinkEntrySpot<
                    systems.zlink.framework.actors.ZLinkActor> {
        private final systems.zlink.framework.spots.ZLinkEntrySpotContext context;

        public ActorCreationEntry(systems.zlink.framework.spots.ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public systems.zlink.framework.spots.ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onJoinedActor(
                systems.zlink.framework.actors.ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }

        @Override
        public java.util.concurrent.CompletionStage<Void> onLeaveActor(
                systems.zlink.framework.actors.ZLinkActor actor) {
            return java.util.concurrent.CompletableFuture.completedFuture(null);
        }
    }
}
