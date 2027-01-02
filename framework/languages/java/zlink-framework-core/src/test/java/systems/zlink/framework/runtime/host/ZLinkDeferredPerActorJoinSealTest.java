package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

@Execution(ExecutionMode.SAME_THREAD)
final class ZLinkDeferredPerActorJoinSealTest {
    private static final String MESH = "deferred-per-actor-seal";
    private static final String ACTOR = "seal-player";
    private static final String ACTOR_A = "seal-player-a";
    private static final String ACTOR_B = "seal-player-b";
    private static final String SOURCE_ROOM = "seal-source-room";
    private static final String TARGET_ROOM = "seal-target-room";
    private static final RoutingId SOURCE = RoutingId.from("seal-source");
    private static final RoutingId TARGET = RoutingId.from("seal-target");
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration JOIN_TIMEOUT = Duration.ofSeconds(3);
    private static volatile Observations observations;

    @AfterEach
    void clearObservations() {
        observations = null;
    }

    @Test
    void crossNodeJoinDeferredFromPerActorSpotHandlerCompletesWhenBarrierStartsFirst()
            throws Exception {
        var evidence = new Observations();
        observations = evidence;
        var store = new ZLinkInMemoryLocationRepository();
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, store, null, true))) {
            evidence.source = source;
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    options(TARGET, store, endpoint, false));
                    AutoCloseable boundedStop =
                            () -> {
                                source.shutdown(Duration.ofSeconds(2));
                                target.shutdown(Duration.ofSeconds(2));
                            }) {
                awaitReady(target);
                awaitPeer(source, TARGET);
                awaitPeer(target, SOURCE);

                assertEquals(
                        SOURCE,
                        await(source.spotManager().getOrCreate(SOURCE_ROOM, "source-room").submit())
                                .spot()
                                .nodeRid());
                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(TARGET_ROOM, "target-room").submit())
                                .spot()
                                .nodeRid());
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR, "player").submit()));

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR, new EnterSourceRoom())
                                        .submit(String.class)));
                assertInstanceOf(
                        ZLinkActorJoinCompletion.Accepted.class, await(evidence.enteredSource));
                await(ZLinkFrameworkRuntimeTestAccess.actors(source).awaitMembershipSettled());

                assertEquals(
                        "scheduled",
                        await(
                                source.route()
                                        .requestToSpot(SOURCE_ROOM, new MoveMember())
                                        .submit(String.class)));
                var completed = await(evidence.movedToTarget);
                var accepted = assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, completed);
                assertEquals(TARGET, accepted.actor().nodeRid());
            }
        }
    }

    @Test
    void samePerActorSpotHandlerMovesTwoActorsWithoutMixingSealHandles() throws Exception {
        var evidence = new Observations();
        observations = evidence;
        var store = new ZLinkInMemoryLocationRepository();
        try (var source =
                ZLinkFrameworkRuntimeTestAccess.start(options(SOURCE, store, null, true))) {
            evidence.source = source;
            awaitReady(source);
            var endpoint = source.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
            try (var target =
                            ZLinkFrameworkRuntimeTestAccess.start(
                                    options(TARGET, store, endpoint, false));
                    AutoCloseable boundedStop =
                            () -> {
                                source.shutdown(Duration.ofSeconds(2));
                                target.shutdown(Duration.ofSeconds(2));
                            }) {
                awaitReady(target);
                awaitPeer(source, TARGET);
                awaitPeer(target, SOURCE);

                assertEquals(
                        SOURCE,
                        await(source.spotManager().getOrCreate(SOURCE_ROOM, "source-room").submit())
                                .spot()
                                .nodeRid());
                assertEquals(
                        TARGET,
                        await(target.spotManager().getOrCreate(TARGET_ROOM, "target-room").submit())
                                .spot()
                                .nodeRid());
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR_A, "player").submit()));
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(source.actorManager().create(ACTOR_B, "player").submit()));

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR_A, new EnterSourceRoom())
                                        .submit(String.class)));
                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(ACTOR_B, new EnterSourceRoom())
                                        .submit(String.class)));
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(evidence.enteredA));
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(evidence.enteredB));
                await(ZLinkFrameworkRuntimeTestAccess.actors(source).awaitMembershipSettled());

                assertEquals(
                        "scheduled",
                        await(
                                source.route()
                                        .requestToSpot(SOURCE_ROOM, new MoveTwoMembers())
                                        .submit(String.class)));
                var completedA =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class, await(evidence.movedA));
                var completedB =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Accepted.class, await(evidence.movedB));
                assertEquals(TARGET, completedA.actor().nodeRid());
                assertEquals(TARGET, completedB.actor().nodeRid());
                assertEquals(ACTOR_A, completedA.actor().actorId());
                assertEquals(ACTOR_B, completedB.actor().actorId());
            }
        }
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

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    private static DefaultZLinkFrameworkOptions options(
            RoutingId rid, ZLinkLocationStore locations, String peer, boolean hostsSourceRoom) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var node = options.addRouteMesh(MESH).listen("tcp://127.0.0.1:0").setRoutingId(rid);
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
        if (hostsSourceRoom) {
            objects.addSpotFactory(
                    "source-room",
                    SourceRoom.class,
                    factory -> {
                        factory.executionMode(ZLinkUserSpotExecutionMode.PER_ACTOR);
                        factory.recreateOnRelocation();
                    });
        } else {
            objects.addSpotFactory(
                    "target-room", TargetRoom.class, factory -> factory.recreateOnRelocation());
        }
        return options;
    }

    private static final class Observations {
        volatile ZLinkFrameworkRuntime source;
        volatile Player member;
        volatile Player memberA;
        volatile Player memberB;
        final CompletableFuture<ZLinkActorJoinCompletion> enteredSource = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> movedToTarget = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> enteredA = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> enteredB = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> movedA = new CompletableFuture<>();
        final CompletableFuture<ZLinkActorJoinCompletion> movedB = new CompletableFuture<>();
    }

    public record EnterSourceRoom() {}

    public record MoveMember() {}

    public record MoveTwoMembers() {}

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            var evidence = observations;
            String id = context.actorId();
            if (ACTOR_A.equals(id)) {
                if (!evidence.enteredA.complete(completion)) {
                    evidence.movedA.complete(completion);
                }
            } else if (ACTOR_B.equals(id)) {
                if (!evidence.enteredB.complete(completion)) {
                    evidence.movedB.complete(completion);
                }
            } else if (!evidence.enteredSource.complete(completion)) {
                evidence.movedToTarget.complete(completion);
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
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

        @Override
        public void configure() {
            context.handlers().addHandler(EnterSourceHandler.class);
        }
    }

    public static final class EnterSourceHandler
            implements ZLinkEntrySpotActorRequestHandler<Entry, Player, EnterSourceRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Entry entry, Player actor, ZLinkMessageContext context, EnterSourceRoom request) {
            actor.context().joinSpot(SOURCE_ROOM, request).timeout(JOIN_TIMEOUT).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record SourceRoom(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            String id = actor.context().actorId();
            if (ACTOR_A.equals(id)) {
                observations.memberA = actor;
            } else if (ACTOR_B.equals(id)) {
                observations.memberB = actor;
            } else {
                observations.member = actor;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }

        @Override
        public void configure() {
            context.handlers().addHandler(MoveMemberHandler.class);
            context.handlers().addHandler(MoveTwoMembersHandler.class);
        }
    }

    public static final class MoveTwoMembersHandler
            implements ZLinkSpotRequestHandler<SourceRoom, MoveTwoMembers, String> {
        @Override
        public CompletionStage<String> handle(SourceRoom room, MoveTwoMembers request) {
            var evidence = observations;
            var laneA =
                    ZLinkFrameworkRuntimeTestAccess.actors(evidence.source)
                            .actorRelocationLaneAsync(ACTOR_A)
                            .toCompletableFuture()
                            .join();
            var laneB =
                    ZLinkFrameworkRuntimeTestAccess.actors(evidence.source)
                            .actorRelocationLaneAsync(ACTOR_B)
                            .toCompletableFuture()
                            .join();
            evidence.memberA.context().joinSpot(TARGET_ROOM, request).timeout(JOIN_TIMEOUT).defer();
            evidence.memberB.context().joinSpot(TARGET_ROOM, request).timeout(JOIN_TIMEOUT).defer();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((ZLinkSerialExecutionQueueTestAccess.activeRecord(laneA) == null
                            || ZLinkSerialExecutionQueueTestAccess.activeRecord(laneB) == null)
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertNotNull(
                    ZLinkSerialExecutionQueueTestAccess.activeRecord(laneA),
                    "first deferred Join barrier must be active");
            assertNotNull(
                    ZLinkSerialExecutionQueueTestAccess.activeRecord(laneB),
                    "second deferred Join barrier must be active");
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class MoveMemberHandler
            implements ZLinkSpotRequestHandler<SourceRoom, MoveMember, String> {
        @Override
        public CompletionStage<String> handle(SourceRoom room, MoveMember request) {
            var evidence = observations;
            var lane =
                    ZLinkFrameworkRuntimeTestAccess.actors(evidence.source)
                            .actorRelocationLaneAsync(ACTOR)
                            .toCompletableFuture()
                            .join();
            evidence.member.context().joinSpot(TARGET_ROOM, request).timeout(JOIN_TIMEOUT).defer();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (ZLinkSerialExecutionQueueTestAccess.activeRecord(lane) == null
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertNotNull(
                    ZLinkSerialExecutionQueueTestAccess.activeRecord(lane),
                    "deferred Join barrier must be active on the Actor queue");
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record TargetRoom(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
    }
}
