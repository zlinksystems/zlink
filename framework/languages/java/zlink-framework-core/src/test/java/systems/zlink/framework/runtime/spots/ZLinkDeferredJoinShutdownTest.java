/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

@Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkDeferredJoinShutdownTest {
    private static final String MESH = "join-shutdown";
    private static final String ROOM = "target-room";
    private static final String ACTOR = "joining-actor";
    private static volatile CompletableFuture<Void> joinEntered;
    private static volatile CompletableFuture<Void> releaseJoin;
    private static volatile List<ZLinkActorJoinCompletion> completions;

    public record Join(String spotId) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        public Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            completions.add(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class JoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext messageContext, Join request) {
            actor.context().joinSpot(request.spotId()).timeout(Duration.ofSeconds(10)).defer();
            return CompletableFuture.completedFuture("deferred");
        }
    }

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Lobby(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinHandler.class);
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

    public static final class Room implements ZLinkSpot<Player> {
        private final ZLinkSpotContext context;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            joinEntered.complete(null);
            return releaseJoin.thenApply(ignored -> ZLinkSpotActorJoinResult.reject());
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

    @Test
    void waitingShutdownWaitsForPendingOnActorJoinAndDeliversItsResult() throws Exception {
        joinEntered = new CompletableFuture<>();
        releaseJoin = new CompletableFuture<>();
        completions = new CopyOnWriteArrayList<>();
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions(store))) {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(source)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
            source.actorManager().getOrCreate(ACTOR, "player").submit().toCompletableFuture().get();
            try (var target = ZLinkFrameworkRuntimeTestAccess.start(targetOptions(store, source));
                    AutoCloseable release = () -> releaseJoin.complete(null)) {
                awaitPeers(source, 1);
                awaitPeers(target, 1);
                target.spotManager().getOrCreate(ROOM, "room").submit().toCompletableFuture().get();

                String reply =
                        source.actorClient()
                                .requestToActor(ACTOR, new Join(ROOM))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals("deferred", reply);
                joinEntered.get(5, TimeUnit.SECONDS);

                var shutdown = source.shutdown(Duration.ofSeconds(10)).toCompletableFuture();
                // Waiting shutdown publishes draining state and blocks the Spot/Actor drain
                // barriers until the pending deferred Join finishes.
                assertEquals(
                        ZLinkFrameworkRuntimeState.DRAINING,
                        ZLinkFrameworkRuntimeTestAccess.state(source));
                ZLinkFrameworkRuntimeTestAccess.meshDrains(source)
                        .awaitAllZero()
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                var spotDrain =
                        ZLinkFrameworkRuntimeTestAccess.spots(source)
                                .awaitDrainBarrier()
                                .toCompletableFuture();
                var actorDrain =
                        ZLinkFrameworkRuntimeTestAccess.actors(source)
                                .awaitDrainBarrier()
                                .toCompletableFuture();
                assertFalse(spotDrain.isDone(), "spot drain barrier must wait for deferred Join");
                assertFalse(actorDrain.isDone(), "actor drain barrier must wait for deferred Join");
                assertFalse(shutdown.isDone(), "shutdown must wait for the pending deferred Join");
                releaseJoin.complete(null);

                var term = shutdown.get(10, TimeUnit.SECONDS);
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, term.outcome());
                assertEquals(1, completions.size());
                assertInstanceOf(ZLinkActorJoinCompletion.Rejected.class, completions.getFirst());
            }
        }
    }

    @Test
    void shutdownDeadlineBeforeOnActorJoinRepliesDeliversShuttingDownOnce() throws Exception {
        joinEntered = new CompletableFuture<>();
        releaseJoin = new CompletableFuture<>();
        completions = new CopyOnWriteArrayList<>();
        var store = new ZLinkInMemoryLocationRepository();
        try (var source = ZLinkFrameworkRuntimeTestAccess.start(sourceOptions(store))) {
            source.actorManager().getOrCreate(ACTOR, "player").submit().toCompletableFuture().get();
            try (var target = ZLinkFrameworkRuntimeTestAccess.start(targetOptions(store, source));
                    AutoCloseable release = () -> releaseJoin.complete(null)) {
                awaitPeers(source, 1);
                awaitPeers(target, 1);
                target.spotManager().getOrCreate(ROOM, "room").submit().toCompletableFuture().get();

                String reply =
                        source.actorClient()
                                .requestToActor(ACTOR, new Join(ROOM))
                                .submit(String.class)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                assertEquals("deferred", reply);
                joinEntered.get(5, TimeUnit.SECONDS);

                var term =
                        source.shutdown(Duration.ofMillis(400))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS);
                releaseJoin.complete(null);
                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, term.outcome());
                assertEquals(1, completions.size(), "expected one completion, got: " + completions);
                var failed =
                        assertInstanceOf(
                                ZLinkActorJoinCompletion.Failed.class, completions.getFirst());
                assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, failed.kind());
            }
        }
    }

    private static DefaultZLinkFrameworkOptions sourceOptions(
            ZLinkInMemoryLocationRepository store) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var objects =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from("src"))
                        .objects()
                        .server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        return options;
    }

    private static DefaultZLinkFrameworkOptions targetOptions(
            ZLinkInMemoryLocationRepository store, ZLinkFrameworkRuntime peer) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        var node =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from("tgt"));
        node.peerConnections()
                .connect(peer.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint());
        var objects = node.objects().server();
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.recreateOnRelocation());
        objects.addSpotFactory("room", Room.class, factory -> factory.recreateOnRelocation());
        return options;
    }

    private static void awaitPeers(ZLinkFrameworkRuntime host, int count) throws Exception {
        ZLinkStatusAwait.matching(
                        host.routeMeshRuntime().observe(MESH, 8),
                        status -> status.isReady() && status.readyPeerCount() >= count)
                .toCompletableFuture()
                .get(10, TimeUnit.SECONDS);
    }
}
