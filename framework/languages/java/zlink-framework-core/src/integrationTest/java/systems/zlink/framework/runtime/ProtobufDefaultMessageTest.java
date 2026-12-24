package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.BoolValue;
import com.google.protobuf.StringValue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/**
 * A Protobuf message whose fields all have their default values encodes to zero bytes. It is still
 * a message, so the receiver must decode it like any other.
 */
final class ProtobufDefaultMessageTest {
    private static final String MESH = "game";
    private static final String ACTOR_ID = "player-1";
    private static final String ROOM_ID = "room-1";
    private static final RoutingId ACTOR_NODE = RoutingId.from("actor-node");
    private static final RoutingId ROOM_NODE = RoutingId.from("room-node");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static volatile CompletableFuture<StringValue> received;
    private static volatile CompletableFuture<ZLinkActorJoinCompletion> joinCompletion;
    private static volatile ZLinkSpotActorJoinResult joinResult;

    @BeforeEach
    void reset() {
        received = new CompletableFuture<>();
        joinCompletion = new CompletableFuture<>();
        joinResult = ZLinkSpotActorJoinResult.accept(BoolValue.getDefaultInstance());
    }

    @Test
    void channelRequestAndReply() throws Exception {
        var serverOptions = new DefaultZLinkFrameworkOptions();
        serverOptions
                .addClientServerChannel("profile")
                .server()
                .setBindHost("127.0.0.1")
                .listen(0)
                .addRequestHandler(ChannelHandler.class, StringValue.class, BoolValue.class);
        try (var server =
                RuntimeTestSupport.startFramework(
                        serverOptions, new ZLinkJavaBackendAdapterFactory())) {
            var clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions
                    .addClientServerChannel("profile")
                    .client()
                    .connect(
                            server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "profile")
                                    .endpoint());
            try (var client =
                    RuntimeTestSupport.startFramework(
                            clientOptions, new ZLinkJavaBackendAdapterFactory())) {
                BoolValue reply =
                        await(
                                client.client()
                                        .requestToChannel(
                                                "profile", StringValue.getDefaultInstance())
                                        .timeout(TIMEOUT)
                                        .submit(BoolValue.class));

                assertEquals(BoolValue.getDefaultInstance(), reply);
                assertEquals(StringValue.getDefaultInstance(), await(received));
            }
        }
    }

    @Test
    void remoteActorRequestAndReply() throws Exception {
        try (var nodes = new TwoNodes()) {
            BoolValue reply =
                    await(
                            nodes.room
                                    .actorClient()
                                    .requestToActor(ACTOR_ID, StringValue.getDefaultInstance())
                                    .timeout(TIMEOUT)
                                    .submit(BoolValue.class));

            assertEquals(BoolValue.getDefaultInstance(), reply);
            assertEquals(StringValue.getDefaultInstance(), await(received));
        }
    }

    @Test
    void sameNodeJoinReply() throws Exception {
        try (var node =
                start(
                        ACTOR_NODE,
                        new ZLinkInMemoryLocationStore(),
                        new InMemoryRelocationStore(),
                        null,
                        true)) {
            createActor(node);
            createRoom(node);
            requestJoin(node);

            assertAcceptedOn(ACTOR_NODE);
        }
    }

    @Test
    void acceptedCrossNodeJoinReply() throws Exception {
        try (var nodes = new TwoNodes()) {
            createRoom(nodes.room);
            requestJoin(nodes.actor);

            assertAcceptedOn(ROOM_NODE);
        }
    }

    @Test
    void rejectedCrossNodeJoinReply() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject(BoolValue.getDefaultInstance());
        try (var nodes = new TwoNodes()) {
            createRoom(nodes.room);
            requestJoin(nodes.actor);

            var reply = rejectedReply();
            assertEquals(BoolValue.getDefaultInstance(), reply.decode(BoolValue.class));
        }
    }

    /** A Join without a reply must not look like a reply of zero bytes. */
    @Test
    void rejectedCrossNodeJoinWithoutReply() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject();
        try (var nodes = new TwoNodes()) {
            createRoom(nodes.room);
            requestJoin(nodes.actor);

            var reply = rejectedReply();
            assertTrue(reply.isEmpty());
            assertThrows(IllegalStateException.class, () -> reply.decode(BoolValue.class));
        }
    }

    private static ZLinkMessage rejectedReply() throws Exception {
        return assertInstanceOf(ZLinkActorJoinCompletion.Rejected.class, await(joinCompletion))
                .reply();
    }

    private static void assertAcceptedOn(RoutingId node) throws Exception {
        var accepted =
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joinCompletion));
        assertEquals(node, accepted.actor().nodeRid());
        assertEquals(BoolValue.getDefaultInstance(), accepted.reply().decode(BoolValue.class));
    }

    private static void createActor(ZLinkFrameworkRuntime runtime) throws Exception {
        assertInstanceOf(
                ZLinkActorCreateResult.Created.class,
                await(runtime.actorManager().create(ACTOR_ID, "player").submit()));
    }

    private static void createRoom(ZLinkFrameworkRuntime runtime) throws Exception {
        await(runtime.spotManager().getOrCreate(ROOM_ID, "room").submit());
    }

    private static void requestJoin(ZLinkFrameworkRuntime runtime) throws Exception {
        assertEquals(
                "scheduled",
                await(
                        runtime.actorClient()
                                .requestToActor(ACTOR_ID, new JoinRoom(ROOM_ID))
                                .timeout(TIMEOUT)
                                .submit(String.class)));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    private static ZLinkFrameworkRuntime start(
            RoutingId rid,
            ZLinkInMemoryLocationStore locations,
            InMemoryRelocationStore relocations,
            String peerEndpoint,
            boolean hostsRoom) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.addRelocationStore(relocations);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(rid);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Lobby.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.preserveStateWith(PlayerState.class));
        if (hostsRoom) {
            objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        }
        if (peerEndpoint != null) {
            mesh.peerConnections().connect(peerEndpoint);
        }
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    /** The Actor starts in the Entry Spot of one node. Only the other node can host the room. */
    private static final class TwoNodes implements AutoCloseable {
        private final ZLinkFrameworkRuntime actor;
        private final ZLinkFrameworkRuntime room;

        private TwoNodes() throws Exception {
            var locations = new ZLinkInMemoryLocationStore();
            var relocations = new InMemoryRelocationStore();
            actor = start(ACTOR_NODE, locations, relocations, null, false);
            ZLinkFrameworkRuntime started = null;
            try {
                createActor(actor);
                started =
                        start(
                                ROOM_NODE,
                                locations,
                                relocations,
                                actor.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint(),
                                true);
                awaitPeer(started, ACTOR_NODE);
                awaitPeer(actor, ROOM_NODE);
            } catch (Exception | Error failure) {
                if (started != null) {
                    started.close();
                }
                actor.close();
                throw failure;
            }
            room = started;
        }

        private static void awaitPeer(ZLinkFrameworkRuntime runtime, RoutingId rid)
                throws Exception {
            long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (runtime.routeMeshRuntime().snapshot(MESH).peers().stream()
                    .noneMatch(
                            peer ->
                                    peer.nodeRid().equals(rid)
                                            && peer.state() == ZLinkPeerState.READY)) {
                if (System.nanoTime() >= deadline) {
                    throw new AssertionError("RouteMesh peer not ready: " + rid);
                }
                Thread.sleep(2);
            }
        }

        @Override
        public void close() {
            try {
                room.close();
            } finally {
                actor.close();
            }
        }
    }

    public record JoinRoom(String spotId) {}

    public static final class ChannelHandler
            implements ZLinkRequestHandler<StringValue, BoolValue> {
        @Override
        public CompletionStage<BoolValue> handle(StringValue request, ZLinkMessageContext context) {
            received.complete(request);
            return CompletableFuture.completedFuture(BoolValue.getDefaultInstance());
        }
    }

    public static final class ActorHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, StringValue, BoolValue> {
        @Override
        public CompletionStage<BoolValue> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, StringValue request) {
            received.complete(request);
            return CompletableFuture.completedFuture(BoolValue.getDefaultInstance());
        }
    }

    public static final class JoinRoomHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, JoinRoom, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, JoinRoom request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {
        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            joinCompletion.complete(completion);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class PlayerState implements ZLinkActorRelocationAdapter<Player> {
        @Override
        public CompletionStage<byte[]> capture(
                Player actor, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(ActorHandler.class);
            context.handlers().addHandler(JoinRoomHandler.class);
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

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(joinResult);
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
