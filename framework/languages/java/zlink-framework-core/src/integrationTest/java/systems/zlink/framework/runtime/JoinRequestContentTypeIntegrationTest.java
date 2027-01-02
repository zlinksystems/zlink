/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.StringValue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorJoinCall;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.codecs.msgpack.ZLinkMessagePackCodec;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime.EntrySpotTarget;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import zlink.framework.service.v1.ServiceWireV1.PayloadDescriptor;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * The payload descriptor of an actorJoin record names the codec that wrote the application request,
 * and the target Spot receives that request.
 */
final class JoinRequestContentTypeIntegrationTest {
    private static final String MESH = "game";
    private static final String ACTOR_ID = "player-1";
    private static final String ROOM_ID = "room-1";
    private static final String PACKET_NAME = "ZLinkFrameworkActorJoinRequest";
    private static final String JSON = "application/json";
    private static final String PROTOBUF = "application/x-protobuf";
    private static final String APPLICATION_CODEC = "application/x-app";
    private static final RoutingId ACTOR_NODE = RoutingId.from("actor-node");
    private static final RoutingId ROOM_NODE = RoutingId.from("room-node");
    private static final StringValue TICKET = StringValue.of("ticket-7");
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static volatile Function<ZLinkActorContext, ZLinkActorJoinCall> join;
    private static volatile CompletableFuture<ZLinkActorJoinCompletion> joinCompletion;
    private static volatile CompletableFuture<ZLinkMessage> joinRequest;
    private static volatile CompletableFuture<PayloadDescriptor> descriptor;
    private static volatile ZLinkSpotActorJoinResult joinResult;

    @BeforeEach
    void reset() {
        joinResult = ZLinkSpotActorJoinResult.accept();
    }

    @Test
    void sameNodeRoomReceivesTheProtobufRequest() throws Exception {
        try (var node =
                start(ACTOR_NODE, new ZLinkInMemoryLocationRepository(), null, true, false)) {
            createActor(node);
            createRoom(node);
            requestJoin(node, actor -> actor.joinSpot(ROOM_ID, TICKET));

            assertEquals(TICKET, await(joinRequest).decode(StringValue.class));
            assertAcceptedOn(ACTOR_NODE);
        }
    }

    @Test
    void registeredMessagePackCodecDecodesBeforeTheServerHandler() throws Exception {
        try (var node =
                start(ACTOR_NODE, new ZLinkInMemoryLocationRepository(), null, true, false, true)) {
            createActor(node);

            assertEquals(
                    "msgpack:42",
                    await(
                            node.actorClient()
                                    .requestToActor(ACTOR_ID, new PackedScheduleJoin("msgpack:42"))
                                    .timeout(TIMEOUT)
                                    .submit(String.class)));
        }
    }

    @Test
    void sameNodeReceivedRequestKeepsItsCodecOnTheNextJoin() throws Exception {
        try (var node =
                start(ACTOR_NODE, new ZLinkInMemoryLocationRepository(), null, true, false)) {
            joinResult = ZLinkSpotActorJoinResult.reject();
            createActor(node);
            createRoom(node);
            requestJoin(node, actor -> actor.joinSpot(ROOM_ID, TICKET));

            assertEquals(TICKET, await(joinRequest).decode(StringValue.class));
            assertInstanceOf(ZLinkActorJoinCompletion.Rejected.class, await(joinCompletion));
            var received = await(joinRequest);
            var codecs = new ZLinkCodecRegistration();
            var serializer = codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
            var encoded = ZLinkPayloadEncoding.encode(serializer, received);
            try (var payload = encoded.payload()) {
                assertEquals(PROTOBUF, encoded.contentType());
                assertEquals(TICKET, StringValue.parseFrom(payload.getFirst().toByteArray()));
            }
        }
    }

    @Test
    void otherNodeRoomReceivesTheProtobufRequestWithItsContentType() throws Exception {
        try (var nodes = new TwoNodes(false)) {
            createRoom(nodes.room);
            requestJoin(nodes.actor, actor -> actor.joinSpot(ROOM_ID, TICKET));

            assertEquals(TICKET, await(joinRequest).decode(StringValue.class));
            assertDescriptor(PROTOBUF);
            assertAcceptedOn(ROOM_NODE);
        }
    }

    @Test
    void otherNodeEntrySpotReceivesTheProtobufContentType() throws Exception {
        try (var nodes = new TwoNodes(false)) {
            nodes.selectEntrySpotOfRoomNode();
            requestJoin(nodes.actor, actor -> actor.joinEntrySpot(TICKET));

            assertDescriptor(PROTOBUF);
            assertAcceptedOn(ROOM_NODE);
        }
    }

    @Test
    void receivedProtobufRequestKeepsItsCodecWhenForwarded() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject();
        try (var nodes = new TwoNodes(false)) {
            createRoom(nodes.room);
            assertRejectedJoin(nodes, PROTOBUF, TICKET);
            var received = await(joinRequest);
            assertEquals(TICKET, received.decode(StringValue.class));
            requestJoin(nodes.actor, actor -> actor.joinSpot(ROOM_ID, received));
            assertInstanceOf(ZLinkActorJoinCompletion.Rejected.class, await(joinCompletion));
            assertEquals(TICKET, await(joinRequest).decode(StringValue.class));
            assertDescriptor(PROTOBUF);
        }
    }

    @Test
    void receivedEmptyProtobufRequestKeepsItsCodecWhenForwarded() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject();
        try (var nodes = new TwoNodes(false)) {
            createRoom(nodes.room);
            assertRejectedJoin(nodes, PROTOBUF, StringValue.getDefaultInstance());
            var received = await(joinRequest);
            assertTrue(received.isEmpty());
            assertRejectedJoin(nodes, PROTOBUF, received);
        }
    }

    @Test
    void acceptedReplyFromAnotherNodeDoesNotTakeTheMultipartContentType() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.accept(TICKET);
        try (var nodes = new TwoNodes(false)) {
            createRoom(nodes.room);
            requestJoin(nodes.actor, actor -> actor.joinSpot(ROOM_ID, TICKET));

            var accepted =
                    assertInstanceOf(
                            ZLinkActorJoinCompletion.Accepted.class, await(joinCompletion));
            var reply = accepted.reply();
            assertEquals(TICKET, reply.decode(StringValue.class));
            var serializer =
                    new ZLinkCodecRegistration()
                            .serializerWithFallback(new ZLinkJsonMessageSerializer());
            var encoded = ZLinkPayloadEncoding.encode(serializer, reply);
            try (var ignored = encoded.payload()) {
                assertEquals(JSON, encoded.contentType());
            }
        }
    }

    @Test
    void everyRequestCarriesTheContentTypeOfItsCodec() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject();
        try (var nodes = new TwoNodes(false)) {
            createRoom(nodes.room);

            assertRejectedJoin(nodes, PROTOBUF, ZLinkMessage.of(TICKET));
            assertRejectedJoin(nodes, PROTOBUF, StringValue.getDefaultInstance());
            assertRejectedJoin(nodes, JSON, new Ticket("ticket-7"));
            assertRejectedJoin(nodes, JSON, ZLinkMessage.empty());
        }
    }

    @Test
    void applicationCodecNamesItsRequestAndNotAJoinWithoutARequest() throws Exception {
        joinResult = ZLinkSpotActorJoinResult.reject();
        try (var nodes = new TwoNodes(true)) {
            createRoom(nodes.room);

            assertRejectedJoin(nodes, APPLICATION_CODEC, new Ticket("ticket-7"));
            assertEquals(new Ticket("ticket-7"), await(joinRequest).decode(Ticket.class));
            assertRejectedJoin(nodes, APPLICATION_CODEC, await(joinRequest));
            assertRejectedJoin(nodes, JSON, ZLinkMessage.empty());
            requestJoin(nodes.actor, actor -> actor.joinSpot(ROOM_ID));
            assertDescriptor(JSON);
            assertTrue(await(joinRequest).isEmpty());
        }
    }

    private static void assertRejectedJoin(TwoNodes nodes, String contentType, Object request)
            throws Exception {
        requestJoin(nodes.actor, actor -> actor.joinSpot(ROOM_ID, request));
        assertDescriptor(contentType);
        assertInstanceOf(ZLinkActorJoinCompletion.Rejected.class, await(joinCompletion));
    }

    private static void assertDescriptor(String contentType) throws Exception {
        var received = await(descriptor);
        assertEquals(PACKET_NAME, received.getPacketName());
        assertEquals(contentType, received.getContentType());
    }

    private static void assertAcceptedOn(RoutingId node) throws Exception {
        var accepted =
                assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joinCompletion));
        assertEquals(node, accepted.actor().nodeRid());
    }

    private static void createActor(ZLinkFrameworkRuntime runtime) throws Exception {
        assertInstanceOf(
                ZLinkActorCreateResult.Created.class,
                await(runtime.actorManager().create(ACTOR_ID, "player").submit()));
    }

    private static void createRoom(ZLinkFrameworkRuntime runtime) throws Exception {
        await(runtime.spotManager().getOrCreate(ROOM_ID, "room").submit());
    }

    private static void requestJoin(
            ZLinkFrameworkRuntime runtime, Function<ZLinkActorContext, ZLinkActorJoinCall> call)
            throws Exception {
        join = call;
        joinCompletion = new CompletableFuture<>();
        joinRequest = new CompletableFuture<>();
        descriptor = new CompletableFuture<>();
        assertEquals(
                "scheduled",
                await(
                        runtime.actorClient()
                                .requestToActor(ACTOR_ID, new ScheduleJoin(ACTOR_ID))
                                .timeout(TIMEOUT)
                                .submit(String.class)));
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
    }

    private static ZLinkFrameworkRuntime start(
            RoutingId rid,
            ZLinkInMemoryLocationRepository locations,
            String peerEndpoint,
            boolean hostsRoom,
            boolean applicationCodec) {
        return start(rid, locations, peerEndpoint, hostsRoom, applicationCodec, false);
    }

    private static ZLinkFrameworkRuntime start(
            RoutingId rid,
            ZLinkInMemoryLocationRepository locations,
            String peerEndpoint,
            boolean hostsRoom,
            boolean applicationCodec,
            boolean messagePackCodec) {
        var options = new DefaultZLinkFrameworkOptions();
        if (messagePackCodec) {
            options.codecs()
                    .use(ZLinkMessagePackCodec.forPayloadTypes(PackedScheduleJoin.class::equals));
        }
        if (applicationCodec) {
            options.codecs()
                    .use(
                            codecs -> {
                                codecs.addSerializer(
                                        APPLICATION_CODEC, new ZLinkJsonMessageSerializer());
                                codecs.addStreamCodec(
                                        APPLICATION_CODEC, ZLinkStreamCodec.MESSAGE_PACK);
                            });
        }
        options.addLocationStore(locations);
        var mesh = options.addRouteMesh(MESH);
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(rid);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Lobby.class)
                .addActorFactory(
                        "player",
                        Player.class,
                        PlayerFactory.class,
                        factory -> factory.recreateOnRelocation());
        if (hostsRoom) {
            objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        }
        if (peerEndpoint != null) {
            mesh.peerConnections().connect(peerEndpoint);
        }
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    /**
     * The Actor starts in the Entry Spot of one node. Only the other node can host the room, and it
     * records the descriptor it receives.
     */
    private static final class TwoNodes implements AutoCloseable {
        private final ZLinkInMemoryLocationRepository locations =
                new ZLinkInMemoryLocationRepository();
        private final ZLinkFrameworkRuntime actor;
        private final ZLinkFrameworkRuntime room;

        private TwoNodes(boolean applicationCodec) throws Exception {
            actor = start(ACTOR_NODE, locations, null, false, applicationCodec);
            ZLinkFrameworkRuntime started = null;
            try {
                createActor(actor);
                started =
                        start(
                                ROOM_NODE,
                                locations,
                                actor.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint(),
                                true,
                                applicationCodec);
                awaitPeer(started, ACTOR_NODE);
                awaitPeer(actor, ROOM_NODE);
                recordDescriptor(started);
            } catch (Exception | Error failure) {
                if (started != null) {
                    started.close();
                }
                actor.close();
                throw failure;
            }
            room = started;
        }

        private static void recordDescriptor(ZLinkFrameworkRuntime runtime) {
            var spots = ZLinkFrameworkRuntimeTestAccess.spots(runtime);
            ZLinkFrameworkRuntimeTestAccess.meshNode(runtime, MESH)
                    .setCanonicalActorJoinHandler(
                            (source, received, payload) -> {
                                descriptor.complete(received.getPayloadDescriptor());
                                return spots.admitCanonicalActorJoinForServiceWire(
                                        received, source, payload);
                            });
        }

        private void selectEntrySpotOfRoomNode() throws Exception {
            var node =
                    await(
                                    new ZLinkProviderLocationRepository(locations)
                                            .listMeshNodes(MESH, ZLinkPageRequest.firstPage()))
                            .items()
                            .stream()
                            .filter(value -> value.rid().equals(ROOM_NODE))
                            .findFirst()
                            .orElseThrow();
            var target =
                    new EntrySpotTarget(
                            new SpotTransportAddress(
                                    MESH,
                                    ROOM_NODE,
                                    node.entrySpotId().orElseThrow(),
                                    node.lifecycleGeneration(),
                                    node.lifecycleGeneration(),
                                    node.lifecycleGeneration(),
                                    node.leaseGeneration(),
                                    ZLinkSpotKind.ENTRY));
            ZLinkFrameworkRuntimeTestAccess.actors(actor)
                    .setEntrySpotTargetSelector(
                            (type, timeout) -> CompletableFuture.completedFuture(target));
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

    public record ScheduleJoin(String actorId) {}

    public record Ticket(String id) {}

    public record PackedScheduleJoin(String id) {}

    public static final class ScheduleJoinHandler
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, ScheduleJoin, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, ScheduleJoin request) {
            join.apply(actor.context()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class PackedScheduleJoinHandler
            implements ZLinkEntrySpotActorRequestHandler<
                    Lobby, Player, PackedScheduleJoin, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, PackedScheduleJoin request) {
            return CompletableFuture.completedFuture(request.id());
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

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(ScheduleJoinHandler.class);
            context.handlers().addHandler(PackedScheduleJoinHandler.class);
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
            joinRequest.complete(request);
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
