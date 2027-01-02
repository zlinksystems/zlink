/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ListValue;
import com.google.protobuf.Value;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;
import systems.zlink.stream.connector.ZLinkStreamErrorCode;
import systems.zlink.stream.connector.ZLinkStreamException;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/** A Protobuf message inside a JSON value is never sent (spec 05-message-model 5 and 16). */
final class ProtobufInJsonIntegrationTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final CompletionStage<Void> DONE = CompletableFuture.completedFuture(null);
    private static final RoutingId NODE = RoutingId.from("protobuf-json-node");
    private static final Logger FLOW = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());

    private static volatile CompletableFuture<ZLinkSessionContext> session;
    private static volatile CompletableFuture<ZLinkEntrySpotContext> entrySpot;
    private static volatile CompletableFuture<Player> player;
    private static final BlockingQueue<Carrier> RECEIVED = new LinkedBlockingQueue<>();

    private final ZLinkInMemoryLocationRepository locations = new ZLinkInMemoryLocationRepository();
    private final List<String> encodeErrors = new CopyOnWriteArrayList<>();
    private final Handler listener =
            new Handler() {
                @Override
                public void publish(LogRecord record) {
                    if (record.getMessage().contains(" reason=encode_error"))
                        encodeErrors.add(record.getMessage());
                }

                @Override
                public void flush() {}

                @Override
                public void close() {}
            };

    @BeforeEach
    void observe() {
        session = new CompletableFuture<>();
        entrySpot = new CompletableFuture<>();
        player = new CompletableFuture<>();
        RECEIVED.clear();
        FLOW.addHandler(listener);
    }

    @AfterEach
    void stopObserving() {
        ZLinkTelemetryTestFence.awaitIdle();
        FLOW.removeHandler(listener);
    }

    @Test
    void sendAndRequestFailTheCallerAndRecordOneEncodeError() throws Exception {
        try (var runtime = startPlay()) {
            createPlayer(runtime);
            var client = runtime.client();
            var route = runtime.route();
            var actors = runtime.actorClient();
            var outbound = await(entrySpot).outbound();

            assertAll(
                    notSent("channel", "send", () -> client.sendToChannel("profile", carrier())),
                    notSent(
                            "channel",
                            "request",
                            () -> client.requestToChannel("profile", carrier())),
                    notSent("node", "send", () -> route.sendToNode("game", NODE, carrier())),
                    notSent("node", "request", () -> route.requestToNode("game", NODE, carrier())),
                    notSent("spot", "send", () -> route.sendToSpot("lobby", carrier())),
                    notSent("spot", "request", () -> route.requestToSpot("lobby", carrier())),
                    notSent(
                            "actor",
                            "send",
                            () -> await(actors.sendToActor("player-1", carrier()).submit())),
                    notSent(
                            "actor",
                            "request",
                            () ->
                                    await(
                                            actors.requestToActor("player-1", carrier())
                                                    .submit(String.class))),
                    notSent("spot", "send", () -> outbound.sendToSpot("lobby", carrier())),
                    notSent("spot", "request", () -> outbound.requestToSpot("lobby", carrier())));

            await(client.sendToChannel("profile", new Carrier("valid", null)).submit());
            assertEquals(
                    new Carrier("valid", null),
                    RECEIVED.poll(TIMEOUT.toSeconds(), TimeUnit.SECONDS));
        }
    }

    @Test
    void refusedReplyReachesTheRequesterAsAnErrorReply() throws Exception {
        // A MeshNode has no peer connection to itself, so the node request needs a second node.
        try (var play = startPlay();
                var gateway = startGateway(play)) {
            createPlayer(gateway);
            await(play.spotManager().getOrCreate("room-1", "room").submit());

            assertAll(
                    () ->
                            assertErrorReply(
                                    play.client()
                                            .requestToChannel("profile", new Ask("channel"))
                                            .timeout(TIMEOUT)
                                            .submit(Carrier.class)),
                    () ->
                            assertErrorReply(
                                    gateway.route()
                                            .requestToNode("game", NODE, new Ask("node"))
                                            .timeout(TIMEOUT)
                                            .submit(Carrier.class)),
                    () ->
                            assertErrorReply(
                                    gateway.route()
                                            .requestToSpot("room-1", new Ask("spot"))
                                            .timeout(TIMEOUT)
                                            .submit(Carrier.class)),
                    () ->
                            assertErrorReply(
                                    gateway.actorClient()
                                            .requestToActor("player-1", new Ask("actor"))
                                            .timeout(TIMEOUT)
                                            .submit(Carrier.class)));
        }
    }

    @Test
    void refusedPushAndSessionReplySendNothingOnTheActorsNode() throws Exception {
        try (var play = startPlay()) {
            assertRefusedPushAndSessionReply(play);
        }
    }

    @Test
    void refusedPushAndSessionReplySendNothingAcrossNodes() throws Exception {
        try (var play = startPlay();
                var gateway = startGateway(play)) {
            assertRefusedPushAndSessionReply(gateway);
        }
    }

    private void assertRefusedPushAndSessionReply(ZLinkFrameworkRuntime runtime) throws Exception {
        var created = createPlayer(runtime);
        var endpoint = runtime.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint();
        var connector =
                ZLinkStreamConnectorFactory.create(
                        new ZLinkStreamConnectorOptions(
                                URI.create(endpoint),
                                ZLinkStreamDispatchMode.IMMEDIATE,
                                TIMEOUT,
                                3,
                                TIMEOUT,
                                false,
                                Duration.ofSeconds(1),
                                TIMEOUT,
                                false,
                                Duration.ofMillis(250),
                                TIMEOUT,
                                2.0));
        var pushes = new CopyOnWriteArrayList<Carrier>();
        var lastPush = new CompletableFuture<Void>();
        var registration =
                connector.on(
                        Carrier.class,
                        message -> {
                            pushes.add(message.payload());
                            if (message.payload().text().equals("last")) {
                                lastPush.complete(null);
                            }
                            return DONE;
                        });
        try {
            await(connector.connect().submit());
            var context = await(session);
            await(context.actors().bindOrGet(created.actor()));

            var bound = await(player).context().boundSession();
            assertAll(
                    notSent("stream", "send", () -> context.client().send(carrier())),
                    notSent("stream", "send", () -> bound.send(carrier())));

            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    await(
                                            connector
                                                    .request(new Ask("session"))
                                                    .timeout(TIMEOUT)
                                                    .submit(Carrier.class)));
            assertEquals(
                    ZLinkStreamErrorCode.REMOTE_ERROR,
                    assertInstanceOf(ZLinkStreamException.class, failure.getCause()).errorCode());

            await(bound.send(new Carrier("last", null)).submit());
            await(lastPush);
            assertEquals(List.of(new Carrier("last", null)), pushes);
        } finally {
            registration.close();
            await(connector.close().submit());
        }
    }

    private Executable notSent(String surface, String kind, Executable call) {
        return () -> assertNotSent(surface, kind, call);
    }

    private void assertNotSent(String surface, String kind, Executable call) {
        ZLinkTelemetryTestFence.awaitIdle();
        encodeErrors.clear();
        Throwable failure = assertThrows(Throwable.class, call);
        if (failure instanceof ExecutionException) failure = failure.getCause();
        assertInstanceOf(IllegalArgumentException.class, failure);
        String refusal =
                "Message '"
                        + Carrier.class.getName()
                        + "': Property 'body': framework-json-v1 does not accept Protobuf message"
                        + " 'com.google.protobuf.ListValue'. If it is inside another value, send"
                        + " it as the message itself. If it is the whole value, send it with the"
                        + " Protobuf codec.";
        assertEquals(refusal, failure.getMessage());

        ZLinkTelemetryTestFence.awaitIdle();
        assertEquals(1, encodeErrors.size(), encodeErrors.toString());
        String record = encodeErrors.getFirst();
        for (String field :
                List.of(
                        " event_id=zlink.dispatch_error ",
                        " surface=" + surface + " ",
                        " kind=" + kind + " ",
                        " packet=Carrier ",
                        " flow=",
                        " outcome=failed ",
                        " action=fail_caller ",
                        " error_message=" + refusal)) {
            assertTrue(record.contains(field), field + " is not in: " + record);
        }
        assertFalse(record.contains(" phase="), record);
    }

    private static void assertErrorReply(CompletionStage<Carrier> reply) {
        var failure = assertThrows(ExecutionException.class, () -> await(reply));
        var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
        assertEquals(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, error.kind());
        assertEquals(
                "Message '"
                        + Carrier.class.getName()
                        + "': Property 'body': framework-json-v1 does not accept Protobuf message"
                        + " 'com.google.protobuf.ListValue'. If it is inside another value, send"
                        + " it as the message itself. If it is the whole value, send it with the"
                        + " Protobuf codec.",
                error.getMessage());
    }

    private ZLinkFrameworkRuntime startPlay() {
        var options = options();
        options.addClientServerChannel("profile").client();
        var channel = options.addClientServerChannel("profile").server().listen();
        channel.addSendHandler(CarrierHandler.class, Carrier.class);
        channel.addRequestHandler(AskHandler.class, Ask.class, Carrier.class);
        var mesh = options.addRouteMesh("game");
        mesh.listen("tcp://127.0.0.1:0")
                .setRoutingId(NODE)
                .addRouteRequestHandler(RouteAskHandler.class, Ask.class, Carrier.class);
        var objects = mesh.objects().server();
        objects.addEntrySpot(Lobby.class);
        objects.addSpotFactory("room", Room.class, factory -> factory.disableRelocation());
        objects.addActorFactory(
                "player",
                Player.class,
                PlayerFactory.class,
                factory -> factory.disableRelocation());
        return start(options);
    }

    private ZLinkFrameworkRuntime startGateway(ZLinkFrameworkRuntime play) {
        var options = options();
        var mesh = options.addRouteMesh("game");
        mesh.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from("protobuf-json-gateway"));
        mesh.objects().client();
        mesh.peerConnections()
                .connect(play.listenerStatus(ZLinkListenerKind.ROUTE_MESH, "game").endpoint());
        return start(options);
    }

    private DefaultZLinkFrameworkOptions options() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.enableActorDispatch();
        stream.registerSession(ClientSession.class);
        return options;
    }

    private static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkActorCreateResult.Created createPlayer(ZLinkFrameworkRuntime runtime)
            throws Exception {
        return assertInstanceOf(
                ZLinkActorCreateResult.Created.class,
                await(runtime.actorManager().create("player-1", "player").submit()));
    }

    private static Carrier carrier() {
        var body =
                ListValue.newBuilder().addValues(Value.newBuilder().setStringValue("kept")).build();
        return new Carrier("refused", body);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        // Longer than the request timeout, so a lost reply shows up as DEADLINE_EXCEEDED.
        return stage.toCompletableFuture().get(TIMEOUT.toSeconds() * 2, TimeUnit.SECONDS);
    }

    public record Carrier(String text, @Nullable ListValue body) {}

    public record Ask(String text) {}

    public static final class CarrierHandler implements ZLinkSendHandler<Carrier> {
        @Override
        public CompletionStage<Void> handle(
                Carrier message, systems.zlink.framework.ZLinkMessageContext context) {
            RECEIVED.add(message);
            return DONE;
        }
    }

    public static final class AskHandler implements ZLinkRequestHandler<Ask, Carrier> {
        @Override
        public CompletionStage<Carrier> handle(
                Ask request, systems.zlink.framework.ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(carrier());
        }
    }

    public static final class RouteAskHandler implements ZLinkRouteRequestHandler<Ask, Carrier> {
        @Override
        public CompletionStage<Carrier> handle(Ask request, ZLinkRouteMessageContext context) {
            return CompletableFuture.completedFuture(carrier());
        }
    }

    public static final class ActorAskHandler {
        @ZLinkSpotActorRequest
        public CompletionStage<Carrier> handle(Player actor, Ask request) {
            return CompletableFuture.completedFuture(carrier());
        }
    }

    public static final class SpotAskHandler {
        @ZLinkSpotRequest
        public CompletionStage<Carrier> handle(Room spot, Ask request) {
            return CompletableFuture.completedFuture(carrier());
        }
    }

    public record Room(ZLinkSpotContext context) implements ZLinkSpot<Player> {
        @Override
        public void configure() {
            context.handlers().addHandler(SpotAskHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return DONE;
        }
    }

    public record Player(ZLinkActorContext context) implements ZLinkActor {}

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            var actor = new Player(context);
            player.complete(actor);
            return CompletableFuture.completedFuture(actor);
        }
    }

    public static final class Lobby implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Lobby(ZLinkEntrySpotContext context) {
            this.context = context;
            entrySpot.complete(context);
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(ActorAskHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(Player actor) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(Player actor) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onLeaveActor(Player actor) {
            return DONE;
        }
    }

    public static final class ClientSession implements ZLinkSession {
        private final ZLinkSessionContext context;

        public ClientSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            session.complete(context);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            return context.client().reply(carrier()).submit();
        }
    }
}
