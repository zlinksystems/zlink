package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import static systems.zlink.framework.runtime.spots.ZLinkRelocatedWorkFixture.*;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.*;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.locations.etcd.EtcdTestServer;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationOptions;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaRawMeshNodeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationResult;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.spots.*;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;

import java.lang.reflect.Proxy;
import java.net.Socket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.function.Function;

/**
 * Hosts that register one Location Store and nothing else move every kind of object. Each host has
 * its own etcd provider, and the state travels between the hosts.
 */
@Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
final class ZLinkLocationStoreOnlyRelocationTest {
    private static final String MESH = "location-store-only";
    private static final String OBJECT = "moving-object";
    private static final String STATE = "written on the source";
    private static final String SOURCE = "store-source";
    private static final String TARGET = "store-target";

    enum Moved {
        USER_SPOT,
        ACTOR
    }

    private static volatile CompletableFuture<ZLinkActorJoinCompletion> joined;
    private static volatile CompletableFuture<ZLinkSessionContext> connected;
    private static volatile CompletableFuture<Held> relayed;

    @BeforeEach
    void reset() {
        joined = new CompletableFuture<>();
        connected = new CompletableFuture<>();
        relayed = new CompletableFuture<>();
    }

    @ParameterizedTest
    @EnumSource(Moved.class)
    void hostRelocationMovesTheObjectWithItsState(Moved moved) throws Exception {
        try (var etcd = EtcdTestServer.running();
                var source = host(objects(SOURCE, etcd))) {
            if (moved == Moved.ACTOR) createActor(source);
            else await(source.spotManager().getOrCreate(OBJECT, "room").submit());
            assertEquals(new Held(SOURCE, STATE), ask(source, moved, new Write(STATE)));
            assertEquals(moved == Moved.ACTOR ? 1 : 0, source.activeActorCount(MESH));
            assertEquals(moved == Moved.USER_SPOT ? 1 : 0, source.activeSpotCount(MESH));
            try (var target = host(objects(TARGET, etcd, source))) {
                awaitPeers(source, 1);

                assertRelocated(relocate(source));

                assertEquals(0, source.activeActorCount(MESH));
                assertEquals(0, source.activeSpotCount(MESH));
                assertEquals(new Held(TARGET, STATE), ask(target, moved, new Write("")));
                if (moved == Moved.ACTOR) {
                    assertEquals(new Held(TARGET, STATE), ask(source, moved, new Write("")));
                }
            }
        }
    }

    @Test
    void actorJoinsASpotOnAnotherNodeWithItsState() throws Exception {
        try (var etcd = EtcdTestServer.running();
                var source = host(objects(SOURCE, etcd))) {
            createActor(source);
            assertEquals(new Held(SOURCE, STATE), ask(source, Moved.ACTOR, new Write(STATE)));
            ((ZLinkRouteMeshRuntimeOptions) source.routeMeshRuntime())
                    .mesh(MESH)
                    .setPlacementWeight(0);
            try (var target = host(objects(TARGET, etcd, source))) {
                awaitPeers(source, 1);
                awaitPeers(target, 1);
                var room = await(target.spotManager().getOrCreate("target-room", "room").submit());
                assertEquals(RoutingId.from(TARGET), room.spot().nodeRid());

                assertEquals(
                        "scheduled",
                        await(
                                source.actorClient()
                                        .requestToActor(OBJECT, new Join("target-room"))
                                        .timeout(WAIT)
                                        .submit(String.class)));

                var accepted =
                        assertInstanceOf(ZLinkActorJoinCompletion.Accepted.class, await(joined));
                assertEquals(RoutingId.from(TARGET), accepted.actor().nodeRid());
                // The source ends its Actor on its own, after the target opened it.
                await(
                        ZLinkStatusAwait.matching(
                                source.routeMeshRuntime().observe(MESH, 8),
                                status -> status.placement().activeActorCount() == 0));
                assertEquals(new Held(TARGET, STATE), ask(target, Moved.ACTOR, new Write("")));
                assertEquals(new Held(TARGET, STATE), ask(source, Moved.ACTOR, new Write("")));
            }
        }
    }

    @Test
    void sessionStaysBoundToTheActorThatMoved() throws Exception {
        var trace = new BindingTrace();
        try (var etcd = EtcdTestServer.running();
                var source =
                        start(
                                objects(SOURCE, etcd),
                                new ZLinkFrameworkRuntimeTestAccess.Construction(),
                                trace::observe)) {
            serve(source);
            var actor = createActor(source);
            assertEquals(new Held(SOURCE, STATE), ask(source, Moved.ACTOR, new Write(STATE)));
            try (var target = host(objects(TARGET, etcd, source));
                    var gateway = host(gateway(etcd, source, target))) {
                awaitPeers(source, 2);
                awaitPeers(gateway, 2);
                var address =
                        URI.create(
                                gateway.listenerStatus(ZLinkListenerKind.STREAM, "gateway")
                                        .endpoint());
                try (var client = new Socket(address.getHost(), address.getPort())) {
                    var session = await(connected);
                    var actors = (ZLinkSessionActorsRuntime) session.actors();
                    awaitGatewayOwner(trace.source, gateway);
                    var binding = trace.awaitBinding(actors.bind(actor), source, gateway);

                    assertRelocated(relocate(source));

                    actors.enterRelayDispatch(
                            new ZLinkStreamHeader(
                                    Relay.class.getSimpleName(), Map.of(), Optional.empty()));
                    CompletionStage<Void> submitted;
                    try {
                        submitted = binding.relay(ZLinkMessage.of(new Relay("after the move")));
                    } finally {
                        actors.exitRelayDispatch();
                    }
                    await(submitted);
                    assertEquals(new Held(TARGET, STATE), await(relayed));
                    assertEquals(0, source.activeActorCount(MESH));
                    assertEquals(new Held(TARGET, STATE), ask(source, Moved.ACTOR, new Write("")));
                    assertEquals(List.of(binding), List.copyOf(actors.bound()));
                }
            }
        }
    }

    private static void assertRelocated(ZLinkFrameworkRelocationResult result) {
        assertEquals(ZLinkFrameworkRelocationOutcome.RELOCATED, result.outcome(), result::toString);
        assertEquals(ZLinkFrameworkRelocationReason.NONE, result.reason());
    }

    private static ZLinkFrameworkRelocationResult relocate(ZLinkFrameworkRuntime source)
            throws Exception {
        return source.relocate(
                        new ZLinkFrameworkRelocationOptions(
                                ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE,
                                null,
                                Duration.ofSeconds(30)))
                .toCompletableFuture()
                .get(40, TimeUnit.SECONDS);
    }

    private static ZLinkFrameworkRuntime host(DefaultZLinkFrameworkOptions options)
            throws Exception {
        var host = start(options, new ZLinkFrameworkRuntimeTestAccess.Construction());
        serve(host);
        return host;
    }

    private static void awaitGatewayOwner(
            ZLinkInternalMeshNode receiver, ZLinkFrameworkRuntime gateway) throws Exception {
        var sender = ZLinkFrameworkRuntimeTestAccess.meshNode(gateway, MESH);
        // Session–Actor binding §4 requires a verified session owner.
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            var owner =
                    await(ZLinkJavaRawMeshNodeTestAccess.resolveSourceAuthority(receiver, sender));
            if (owner.isPresent()) return;
        }
        throw new AssertionError("The source did not verify the gateway owner before binding");
    }

    private static void awaitPeers(ZLinkFrameworkRuntime host, int count) throws Exception {
        await(
                ZLinkStatusAwait.matching(
                        host.routeMeshRuntime().observe(MESH, 8),
                        status -> status.isReady() && status.readyPeerCount() >= count));
    }

    private static ActorRef createActor(ZLinkFrameworkRuntime host) throws Exception {
        return assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(host.actorManager().create(OBJECT, "player").submit()))
                .actor();
    }

    private static Held ask(ZLinkFrameworkRuntime host, Moved moved, Write write) throws Exception {
        return await(
                moved == Moved.ACTOR
                        ? host.actorClient()
                                .requestToActor(OBJECT, write)
                                .timeout(WAIT)
                                .submit(Held.class)
                        : host.route()
                                .requestToSpot(OBJECT, write)
                                .inMesh(MESH)
                                .timeout(WAIT)
                                .submit(Held.class));
    }

    private static DefaultZLinkFrameworkOptions objects(
            String rid, EtcdTestServer etcd, ZLinkFrameworkRuntime... peers) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store(etcd));
        var node =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from(rid));
        for (var peer : peers) node.peerConnections().connect(endpoint(peer));
        var objects = node.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.preserveStateWith(PlayerState.class));
        objects.addSpotFactory(
                "room", Room.class, factory -> factory.preserveStateWith(RoomState.class));
        return options;
    }

    private static DefaultZLinkFrameworkOptions gateway(
            EtcdTestServer etcd, ZLinkFrameworkRuntime... peers) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store(etcd));
        var node =
                options.addRouteMesh(MESH)
                        .listen("tcp://127.0.0.1:0")
                        .setRoutingId(RoutingId.from("store-gateway"));
        for (var peer : peers) node.peerConnections().connect(endpoint(peer));
        node.objects().client();
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.enableActorDispatch();
        stream.registerSession(BoundSession.class);
        return options;
    }

    private static ZLinkEtcdLocationStore store(EtcdTestServer etcd) {
        return new ZLinkEtcdLocationStore(
                new ZLinkEtcdLocationOptions()
                        .setEndpoints(List.of(etcd.endpoint()))
                        .setNamespace(EtcdTestServer.NAMESPACE));
    }

    private static String endpoint(ZLinkFrameworkRuntime host) {
        return host.listenerStatus(ZLinkListenerKind.ROUTE_MESH, MESH).endpoint();
    }

    /** Writes the state unless it is empty; the reply names the node and the state it holds. */
    public record Write(String state) {}

    public record Held(String node, String state) {}

    public record Join(String spotId) {}

    public record Relay(String text) {}

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;
        private String state;

        Player(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinCompleted(ZLinkActorJoinCompletion completion) {
            joined.complete(completion);
            return CompletableFuture.completedFuture(null);
        }

        private Held write(RoutingId node, Write request) {
            if (!request.state().isEmpty()) state = request.state();
            return new Held(node.toString(), state);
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
            return CompletableFuture.completedFuture(bytes(actor.state));
        }

        @Override
        public CompletionStage<Void> restore(
                Player actor, byte[] state, ZLinkRelocationCancellation cancellation) {
            actor.state = new String(state, StandardCharsets.UTF_8);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RoomState implements ZLinkSpotRelocationAdapter<Room> {
        @Override
        public CompletionStage<byte[]> capture(
                Room spot, ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(bytes(spot.state));
        }

        @Override
        public CompletionStage<Void> restore(
                Room spot, byte[] state, ZLinkRelocationCancellation cancellation) {
            spot.state = new String(state, StandardCharsets.UTF_8);
            return CompletableFuture.completedFuture(null);
        }
    }

    private static byte[] bytes(String state) {
        return state.getBytes(StandardCharsets.UTF_8);
    }

    public record Lobby(ZLinkEntrySpotContext context) implements ZLinkEntrySpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(LobbyWrite.class);
            context.handlers().addHandler(LobbyJoin.class);
            context.handlers().addHandler(LobbyRelay.class);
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
        private String state;

        public Room(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RoomWrite.class);
            context.handlers().addHandler(RoomActorWrite.class);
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

    public static final class RoomWrite implements ZLinkSpotRequestHandler<Room, Write, Held> {
        @Override
        public CompletionStage<Held> handle(Room spot, Write request) {
            if (!request.state().isEmpty()) spot.state = request.state();
            return CompletableFuture.completedFuture(
                    new Held(spot.context().nodeRid().toString(), spot.state));
        }
    }

    public static final class RoomActorWrite
            implements ZLinkSpotActorRequestHandler<Room, Player, Write, Held> {
        @Override
        public CompletionStage<Held> handle(
                Room spot, Player actor, ZLinkMessageContext context, Write request) {
            return CompletableFuture.completedFuture(
                    actor.write(spot.context().nodeRid(), request));
        }
    }

    public static final class LobbyWrite
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Write, Held> {
        @Override
        public CompletionStage<Held> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Write request) {
            return CompletableFuture.completedFuture(
                    actor.write(spot.context().nodeRid(), request));
        }
    }

    public static final class LobbyJoin
            implements ZLinkEntrySpotActorRequestHandler<Lobby, Player, Join, String> {
        @Override
        public CompletionStage<String> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Join request) {
            actor.context().joinSpot(request.spotId()).defer();
            return CompletableFuture.completedFuture("scheduled");
        }
    }

    public static final class LobbyRelay
            implements ZLinkEntrySpotActorSendHandler<Lobby, Player, Relay> {
        @Override
        public CompletionStage<Void> handle(
                Lobby spot, Player actor, ZLinkMessageContext context, Relay message) {
            relayed.complete(actor.write(spot.context().nodeRid(), new Write("")));
            return CompletableFuture.completedFuture(null);
        }
    }

    public record BoundSession(ZLinkSessionContext context) implements ZLinkSession {
        @Override
        public CompletionStage<Void> onConnected() {
            connected.complete(context);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            relayed.completeExceptionally(new IllegalStateException("the Session disconnected"));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }
    }

    /**
     * The same wire error can come from three checks. The first bind has no duplicate callback, so
     * once admission calls acceptBinding the remaining fence check is the commit.
     */
    private static final class BindingTrace {
        private volatile String stage = "session owner lease";
        private volatile ZLinkInternalMeshNode source;

        ZLinkInternalMeshNode observe(ZLinkInternalMeshNode mesh) {
            source = mesh;
            var spot = mesh.spotNode();
            var observed =
                    proxy(
                            ZLinkInternalSpotNode.class,
                            spot,
                            (method, args) -> {
                                if (method.equals("setRemoteSessionBindingOwner")) {
                                    var owner =
                                            (ZLinkInternalSpotNode.RemoteSessionBindingOwner)
                                                    args[0];
                                    args[0] =
                                            proxy(
                                                    ZLinkInternalSpotNode.RemoteSessionBindingOwner
                                                            .class,
                                                    owner,
                                                    (operation, parameters) -> {
                                                        if (operation.equals("apply"))
                                                            observeTransition(parameters);
                                                    });
                                }
                            });
            return (ZLinkInternalMeshNode)
                    Proxy.newProxyInstance(
                            ZLinkInternalMeshNode.class.getClassLoader(),
                            new Class<?>[] {ZLinkInternalMeshNode.class},
                            (instance, method, args) ->
                                    method.getName().equals("spotNode")
                                            ? observed
                                            : invoke(mesh, method, args));
        }

        @SuppressWarnings("unchecked")
        private void observeTransition(Object[] args) {
            stage = "actor admission";
            Function<ZLinkInternalSpotNode.RemoteSessionBindingTransition, CompletionStage<Boolean>>
                    original =
                            (Function<
                                            ZLinkInternalSpotNode.RemoteSessionBindingTransition,
                                            CompletionStage<Boolean>>)
                                    args[2];
            Function<ZLinkInternalSpotNode.RemoteSessionBindingTransition, CompletionStage<Boolean>>
                    traced =
                            turn ->
                                    original.apply(
                                            proxy(
                                                    ZLinkInternalSpotNode
                                                            .RemoteSessionBindingTransition.class,
                                                    turn,
                                                    (method, parameters) -> {
                                                        if (method.equals("acceptBinding"))
                                                            stage = "actor commit";
                                                    }));
            args[2] = traced;
        }

        private static <T> T proxy(Class<T> type, T target, BiConsumer<String, Object[]> before) {
            return type.cast(
                    Proxy.newProxyInstance(
                            type.getClassLoader(),
                            new Class<?>[] {type},
                            (instance, method, args) -> {
                                before.accept(method.getName(), args);
                                return invoke(target, method, args);
                            }));
        }

        <T> T awaitBinding(
                CompletionStage<T> bind,
                ZLinkFrameworkRuntime source,
                ZLinkFrameworkRuntime gateway)
                throws Exception {
            try {
                return await(bind);
            } catch (java.util.concurrent.ExecutionException failure) {
                int code = ZLinkRequestFailureMapping.causeCode(failure);
                throw new AssertionError(
                        "bind failed at "
                                + stage
                                + ", code="
                                + code
                                + ", source="
                                + source.monitoringLocationRuntimeQuery()
                                        .getStatus()
                                        .toCompletableFuture()
                                        .getNow(null)
                                + ", gateway="
                                + gateway.monitoringLocationRuntimeQuery()
                                        .getStatus()
                                        .toCompletableFuture()
                                        .getNow(null),
                        failure);
            }
        }
    }
}
