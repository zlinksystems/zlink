/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.locations.ZLinkSpotTypeCapacity;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementTarget;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotCreateResponse;
import systems.zlink.framework.spots.ZLinkSpotCreateState;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Placement exclusion applies per host execution generation (Location runtime §7). */
@Execution(ExecutionMode.SAME_THREAD)
final class ZLinkCreationGenerationExclusionTest {
    private static final String MESH = "create-gen-exclusion";
    private static final String ACTOR = "gen-player";
    private static final String SPOT = "gen-room";
    private static final RoutingId SOURCE = RoutingId.from("gen-source");
    private static final RoutingId TARGET = RoutingId.from("gen-target");
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration CREATE_TIMEOUT = Duration.ofSeconds(5);

    @Test
    void classifyPlacementExcludesOnlyMatchingLifecycleGeneration() {
        var local = RoutingId.from("local-node");
        var remote = RoutingId.from("remote-node");
        var source =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "status" ->
                                                    new MeshNodeStatus(
                                                            MeshNodeState.READY,
                                                            local,
                                                            MESH,
                                                            "tcp://127.0.0.1:0",
                                                            1L,
                                                            1L,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0,
                                                            0);
                                            case "peers" ->
                                                    List.of(
                                                            new MeshPeerEntry(
                                                                    remote,
                                                                    "tcp://127.0.0.1:0",
                                                                    1L,
                                                                    MeshPeerSource.MANUAL,
                                                                    MeshPeerState.ADMITTED,
                                                                    2L,
                                                                    1L,
                                                                    0,
                                                                    0,
                                                                    0));
                                            default -> throw new AssertionError(method.getName());
                                        });
        var excludedFirst = Set.of(new ZLinkPlacementTarget(MESH, remote, 1L));
        var actorGen1 = descriptor(remote, 1L, ZLinkPlacementObjectKind.ACTOR, "player");
        var actorGen2 = descriptor(remote, 2L, ZLinkPlacementObjectKind.ACTOR, "player");
        assertTrue(
                ZLinkStoreLocationResolvers.classifyPlacement(
                                List.of(actorGen1),
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                source,
                                excludedFirst)
                        .candidates()
                        .isEmpty());
        assertEquals(
                List.of(actorGen2),
                ZLinkStoreLocationResolvers.classifyPlacement(
                                List.of(actorGen2),
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                source,
                                excludedFirst)
                        .candidates());

        var spotGen1 = descriptor(remote, 1L, ZLinkPlacementObjectKind.USER_SPOT, "room");
        var spotGen2 = descriptor(remote, 2L, ZLinkPlacementObjectKind.USER_SPOT, "room");
        assertTrue(
                ZLinkStoreLocationResolvers.classifyPlacement(
                                List.of(spotGen1),
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "room",
                                source,
                                excludedFirst)
                        .candidates()
                        .isEmpty());
        assertEquals(
                List.of(spotGen2),
                ZLinkStoreLocationResolvers.classifyPlacement(
                                List.of(spotGen2),
                                ZLinkPlacementObjectKind.USER_SPOT,
                                "room",
                                source,
                                excludedFirst)
                        .candidates());
    }

    @Test
    void actorCreationAdmitsRestartedNodeWithSameRoutingIdAndNewGeneration() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = new Host(SOURCE, 0, store, "source", null)) {
            awaitReady(source.runtime);
            var target1 = new Host(TARGET, 100, store, "target-1", source.endpoint());
            try {
                awaitReady(target1.runtime);
                awaitPeer(source.runtime, TARGET);
                long firstGeneration =
                        ZLinkFrameworkRuntimeTestAccess.meshNode(target1.runtime, MESH)
                                .status()
                                .lifecycleGeneration();
                awaitDiscovery(
                        source.runtime,
                        ZLinkPlacementObjectKind.ACTOR,
                        "player",
                        TARGET,
                        firstGeneration);
                var rejectedFirst = new CompletableFuture<Void>();
                var rejectOnce = new AtomicBoolean();
                var sourceRefreshedAfterReject = new CompletableFuture<Void>();
                var releaseSourceRefresh = new CompletableFuture<Void>();
                target1.interceptor =
                        (method, args, call) -> {
                            if (method.equals("reserve") && rejectOnce.compareAndSet(false, true)) {
                                rejectedFirst.complete(null);
                                return CompletableFuture.completedFuture(
                                        new ZLinkObjectConflict(
                                                new ZLinkAuthorityMissing(Instant.now())));
                            }
                            return call.get();
                        };
                source.interceptor =
                        (method, args, call) -> {
                            if (method.equals("listMeshNodes") && rejectedFirst.isDone()) {
                                sourceRefreshedAfterReject.complete(null);
                                return releaseSourceRefresh.thenCompose(ignored -> call.get());
                            }
                            return call.get();
                        };

                var create =
                        source.runtime
                                .actorManager()
                                .create(ACTOR, "player")
                                .timeout(CREATE_TIMEOUT)
                                .submit()
                                .toCompletableFuture();

                await(rejectedFirst);
                await(sourceRefreshedAfterReject);
                target1.close();
                target1 = null;

                try (var target2 = new Host(TARGET, 100, store, "target-2", source.endpoint())) {
                    awaitReady(target2.runtime);
                    long secondGeneration =
                            ZLinkFrameworkRuntimeTestAccess.meshNode(target2.runtime, MESH)
                                    .status()
                                    .lifecycleGeneration();
                    assertNotEquals(firstGeneration, secondGeneration);
                    awaitPeer(source.runtime, TARGET);
                    releaseSourceRefresh.complete(null);

                    var result = create.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    var created = assertInstanceOf(ZLinkActorCreateResult.Created.class, result);
                    assertEquals(TARGET, created.actor().nodeRid());
                    assertEquals(1, target2.state.actorFactories.get());
                }
            } finally {
                if (target1 != null) {
                    target1.close();
                }
            }
        }
    }

    @Test
    void userSpotCreationAdmitsRestartedNodeWithSameRoutingIdAndNewGeneration() throws Exception {
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = new Host(SOURCE, 0, store, "spot-source", null)) {
            awaitReady(source.runtime);
            var target1 = new Host(TARGET, 100, store, "spot-target-1", source.endpoint());
            try {
                awaitReady(target1.runtime);
                awaitPeer(source.runtime, TARGET);
                long firstGeneration =
                        ZLinkFrameworkRuntimeTestAccess.meshNode(target1.runtime, MESH)
                                .status()
                                .lifecycleGeneration();
                awaitDiscovery(
                        source.runtime,
                        ZLinkPlacementObjectKind.USER_SPOT,
                        "room",
                        TARGET,
                        firstGeneration);
                var rejectedFirst = new CompletableFuture<Void>();
                var rejectOnce = new AtomicBoolean();
                var sourceRefreshedAfterReject = new CompletableFuture<Void>();
                var releaseSourceRefresh = new CompletableFuture<Void>();
                target1.interceptor =
                        (method, args, call) -> {
                            if (method.equals("reserve") && rejectOnce.compareAndSet(false, true)) {
                                rejectedFirst.complete(null);
                                return CompletableFuture.completedFuture(
                                        new ZLinkObjectConflict(
                                                new ZLinkAuthorityMissing(Instant.now())));
                            }
                            return call.get();
                        };
                source.interceptor =
                        (method, args, call) -> {
                            if (method.equals("listMeshNodes") && rejectedFirst.isDone()) {
                                sourceRefreshedAfterReject.complete(null);
                                return releaseSourceRefresh.thenCompose(ignored -> call.get());
                            }
                            return call.get();
                        };

                var create =
                        source.runtime
                                .spotManager()
                                .getOrCreate(SPOT, "room")
                                .timeout(CREATE_TIMEOUT)
                                .submit()
                                .toCompletableFuture();

                await(rejectedFirst);
                await(sourceRefreshedAfterReject);
                target1.close();
                target1 = null;

                try (var target2 =
                        new Host(TARGET, 100, store, "spot-target-2", source.endpoint())) {
                    awaitReady(target2.runtime);
                    long secondGeneration =
                            ZLinkFrameworkRuntimeTestAccess.meshNode(target2.runtime, MESH)
                                    .status()
                                    .lifecycleGeneration();
                    assertNotEquals(firstGeneration, secondGeneration);
                    awaitPeer(source.runtime, TARGET);
                    releaseSourceRefresh.complete(null);

                    var result = create.get(WAIT.toSeconds(), TimeUnit.SECONDS);
                    assertEquals(ZLinkSpotCreateState.CREATED, result.state());
                    assertEquals(TARGET, result.spot().nodeRid());
                    assertEquals(1, target2.state.spotCreates.get());
                }
            } finally {
                if (target1 != null) {
                    target1.close();
                }
            }
        }
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long lifecycleGeneration,
            ZLinkPlacementObjectKind kind,
            String stableType) {
        var actorCap = new ZLinkCapacityUsage(0, 0, 10);
        var spotCap = new ZLinkCapacityUsage(0, 0, 10);
        var capacity =
                kind == ZLinkPlacementObjectKind.ACTOR
                        ? new ZLinkPlacementCapacity(actorCap, spotCap, List.of())
                        : new ZLinkPlacementCapacity(
                                actorCap,
                                spotCap,
                                List.of(new ZLinkSpotTypeCapacity(kind, stableType, spotCap)));
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycleGeneration,
                1L,
                "tcp://127.0.0.1:0",
                Map.of(),
                1L,
                List.of(
                        new ZLinkObjectCapability(
                                kind,
                                stableType,
                                ZLinkObjectMaintenancePolicyKind.RECREATE,
                                false,
                                kind == ZLinkPlacementObjectKind.ACTOR ? 0 : 10,
                                kind == ZLinkPlacementObjectKind.ACTOR)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + rid.toHex()),
                100,
                capacity,
                new ZLinkActivationConcurrency(0, 4),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "sec",
                "owner",
                1L,
                Instant.now());
    }

    private static void awaitReady(ZLinkFrameworkRuntime runtime) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime));
        if (!runtime.isReady()) {
            assertTrue(await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(runtime)));
        }
        assertTrue(runtime.isReady());
    }

    private static void awaitPeer(ZLinkFrameworkRuntime runtime, RoutingId peerRid)
            throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
        var ready = new CompletableFuture<Void>();
        Runnable observe =
                () -> {
                    if (mesh.observePeerRoute(peerRid).ready()) {
                        ready.complete(null);
                    }
                };
        try (var subscription = mesh.onPeerStateChanged(peerRid, observe, () -> {})) {
            observe.run();
            await(ready);
        }
    }

    private static void awaitDiscovery(
            ZLinkFrameworkRuntime runtime,
            ZLinkPlacementObjectKind kind,
            String stableType,
            RoutingId expectedRid,
            long expectedGeneration)
            throws Exception {
        var mesh = ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH);
        var discovered =
                await(
                        ZLinkFrameworkRuntimeTestAccess.discovery(runtime)
                                .selectPlacement(MESH, kind, stableType, mesh, Set.of(), null));
        assertEquals(expectedRid, discovered.rid());
        assertEquals(expectedGeneration, discovered.lifecycleGeneration());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    @FunctionalInterface
    private interface CallInterceptor {
        CompletionStage<?> invoke(
                String method, Object[] args, Supplier<CompletionStage<?>> proceed);
    }

    private static ZLinkLocationRepository proxyRepo(
            ZLinkLocationRepository delegate, CallInterceptor interceptor) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (method.getDeclaringClass() == Object.class) {
                                return method.invoke(delegate, args);
                            }
                            if (!CompletionStage.class.isAssignableFrom(method.getReturnType())) {
                                return method.invoke(delegate, args);
                            }
                            return interceptor.invoke(
                                    method.getName(),
                                    args,
                                    () -> {
                                        try {
                                            return (CompletionStage<?>)
                                                    method.invoke(delegate, args);
                                        } catch (InvocationTargetException e) {
                                            return CompletableFuture.failedFuture(e.getCause());
                                        } catch (IllegalAccessException e) {
                                            return CompletableFuture.failedFuture(e);
                                        }
                                    });
                        });
    }

    private static final class Host implements AutoCloseable {
        final ZLinkLocationRepository provider;
        final ZLinkLocationRuntime locations;
        final ZLinkFrameworkRuntime runtime;
        final FixtureState state = new FixtureState();
        volatile CallInterceptor interceptor = (method, args, call) -> call.get();

        Host(
                RoutingId rid,
                int placementWeight,
                ZLinkInMemoryLocationRepository backing,
                String name,
                String peer)
                throws Exception {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(backing);
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var node =
                    options.addRouteMesh(MESH)
                            .listen("tcp://127.0.0.1:0")
                            .setRoutingId(rid)
                            .setPlacementWeight(placementWeight);
            if (peer != null) {
                node.peerConnections().connect(peer);
            }
            var objects = node.objects().server();
            objects.addEntrySpot(Entry.class);
            objects.addActorFactory(
                    "player",
                    Player.class,
                    PlayerFactory.class,
                    factory -> factory.recreateOnRelocation());
            objects.addSpotFactory("room", Room.class, factory -> factory.recreateOnRelocation());
            provider = new ZLinkProviderLocationRepository(backing);
            var repo =
                    proxyRepo(
                            provider,
                            (method, args, call) -> interceptor.invoke(method, args, call));
            var registered = ZLinkRegisteredLocationStores.fromUnified(repo);
            locations = new ZLinkLocationRuntime(registered, options.configureLocations(), true);
            runtime =
                    ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.services().add(FixtureState.class, state),
                            null,
                            new ZLinkFrameworkRuntimeTestAccess.Construction()
                                    .locationRuntime(locations)
                                    .locationStores(registered));
        }

        String endpoint() {
            return runtime.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
        }

        @Override
        public void close() {
            runtime.close();
        }
    }

    public static final class FixtureState {
        final AtomicInteger actorFactories = new AtomicInteger();
        final AtomicInteger spotCreates = new AtomicInteger();
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        private final FixtureState state;

        public PlayerFactory(FixtureState state) {
            this.state = state;
        }

        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            state.actorFactories.incrementAndGet();
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public record Entry(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Room(ZLinkSpotContext context, FixtureState state) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<ZLinkSpotCreateResponse> onCreate(ZLinkMessage request) {
            state.spotCreates.incrementAndGet();
            return CompletableFuture.completedFuture(ZLinkSpotCreateResponse.accept());
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
