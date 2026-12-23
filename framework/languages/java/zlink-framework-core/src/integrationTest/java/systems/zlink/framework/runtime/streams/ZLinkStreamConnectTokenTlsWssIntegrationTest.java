package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.SPOT;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.issue;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.key;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.options;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamDispatchMode;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Real TLS, WSS and QUIC STREAM connections: a Core-issued connect token is accepted once, a second
 * connection with the same token is spent, a token for another client or another Spot address is
 * rejected, and each verification increments zlink.stream.connect_token.validations with the
 * matching result label.
 */
final class ZLinkStreamConnectTokenTlsWssIntegrationTest {
    private static final Path CERTS = Path.of("../../../../bindings/java/tests/certs");
    private static final String METRIC = "zlink.stream.connect_token.validations";
    private static final long CLIENT = 0x1234_5678L;

    private static volatile ActorRef bound;

    private static final String DROPPED = "zlink.stream.unreliable.dropped";

    private record Login(String token, long clientId) {}

    private record State(int value) {}

    private record EarlyPush(int value) {}

    private record LatePush(int value) {}

    // The QUIC case needs the C++ QUIC client, so it exists only in the suite that provides it
    // (udp-linux framework_quic). framework-java treats a skipped test as a failure.
    static List<String> schemes() {
        String quicClient = System.getenv("ZLINK_STREAM_QUIC_TEST_CLIENT");
        return quicClient == null || quicClient.isBlank()
                ? List.of("tls", "wss")
                : List.of("tls", "wss", "udp");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("schemes")
    void tokenIsAcceptedOnceAndBindingsAreEnforced(String scheme) throws Throwable {
        String quicClient = System.getenv("ZLINK_STREAM_QUIC_TEST_CLIENT");
        boolean quic = scheme.equals("udp");
        String nativeDirectory = System.getenv("ZLINK_UDP_NATIVE_DIR");
        // The node loads the Core UDP issuer at start; without it the runtime cannot start.
        assumeTrue(
                nativeDirectory != null && !nativeDirectory.isBlank(),
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        Zlink.version();
        byte[] current = key((byte) 1);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("game")
                .listen("tcp://127.0.0.1:0")
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        "player", Player.class, PlayerFactory.class, f -> f.disableRelocation());
        var gateway =
                options.addStreamNode("gateway")
                        .bind(scheme + "://127.0.0.1:0")
                        .enableActorDispatch()
                        .setTlsServer(
                                CERTS.resolve("server.crt").toString(),
                                CERTS.resolve("server.key").toString())
                        .authenticationPacketName("Login")
                        .connectTokenVerification(options(current, null, SPOT))
                        .registerSession(TokenSession.class);
        URI fallback = null;
        if (quic) {
            try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                fallback = URI.create("tls://127.0.0.1:" + socket.getLocalPort());
            }
            gateway.setFallbackEndpoint(fallback.toString());
            options.addStreamNode("websocket")
                    .bind("wss://127.0.0.1:0")
                    .enableActorDispatch()
                    .setTlsServer(
                            CERTS.resolve("server.crt").toString(),
                            CERTS.resolve("server.key").toString())
                    .authenticationPacketName("Login")
                    .connectTokenVerification(options(current, null, SPOT))
                    .registerSession(WebSocketTokenSession.class);
        }

        try (var metrics = ZLinkRuntimeMetricProbe.install();
                var runtime =
                        ZLinkFrameworkRuntimeTestAccess.startHost(
                                options, new ZLinkJavaBackendAdapterFactory())) {
            URI endpoint =
                    URI.create(
                            runtime.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint());
            assertEquals(scheme, endpoint.getScheme());
            bound =
                    ((ZLinkActorCreateResult.Created)
                                    runtime.actorManager()
                                            .create("token-" + scheme, "player")
                                            .submit()
                                            .toCompletableFuture()
                                            .get(5, TimeUnit.SECONDS))
                            .actor();
            Instant now = Instant.now();
            byte[] valid = issue(current, CLIENT, SPOT, now);
            byte[] otherClient = issue(current, CLIENT + 1, SPOT, now);
            byte[] otherServer = issue(current, CLIENT, "127.0.0.1:40002", now);

            if (quic) {
                assertEquals("accepted", quicLogin(quicClient, endpoint, valid));
                assertEquals("rejected", login(fallback, valid, CLIENT));
                var websocket = runtime.listenerStatus(ZLinkListenerKind.STREAM, "websocket");
                assertEquals("rejected", login(URI.create(websocket.endpoint()), valid, CLIENT));
            } else {
                assertEquals("accepted", login(endpoint, valid, CLIENT));
                assertEquals("rejected", login(endpoint, valid, CLIENT));
                assertEquals("rejected", login(endpoint, otherClient, CLIENT));
                assertEquals("rejected", login(endpoint, otherServer, CLIENT));
            }

            assertEquals(
                    quic
                            ? List.of("accepted", "spent", "spent")
                            : List.of("accepted", "spent", "wrong_client", "wrong_server"),
                    metrics.samples.stream()
                            .filter(sample -> sample.name().equals(METRIC))
                            .map(sample -> sample.tags().get("result"))
                            .toList());
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"tls", "wss"})
    void unreliableMessagesAreDroppedUntilTheTokenBindsAnActor(String scheme) throws Throwable {
        String nativeDirectory = System.getenv("ZLINK_UDP_NATIVE_DIR");
        assumeTrue(
                nativeDirectory != null && !nativeDirectory.isBlank(),
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        Zlink.version();
        byte[] current = key((byte) 1);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("game")
                .listen("tcp://127.0.0.1:0")
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        "player", Player.class, PlayerFactory.class, f -> f.disableRelocation());
        options.addStreamNode("gateway")
                .bind(scheme + "://127.0.0.1:0")
                .enableActorDispatch()
                .setTlsServer(
                        CERTS.resolve("server.crt").toString(),
                        CERTS.resolve("server.key").toString())
                .authenticationPacketName("Login")
                .connectTokenVerification(options(current, null, SPOT))
                .registerSession(UnreliableTokenSession.class);

        try (var metrics = ZLinkRuntimeMetricProbe.install();
                var runtime =
                        ZLinkFrameworkRuntimeTestAccess.startHost(
                                options, new ZLinkJavaBackendAdapterFactory())) {
            URI endpoint =
                    URI.create(
                            runtime.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint());
            bound =
                    ((ZLinkActorCreateResult.Created)
                                    get(
                                            runtime.actorManager()
                                                    .create("unreliable-" + scheme, "player")
                                                    .submit()))
                            .actor();
            var received = new LinkedBlockingQueue<Integer>();
            UnreliableTokenSession.received = received;
            byte[] token = issue(current, CLIENT, SPOT, Instant.now());
            ZLinkStreamConnector connector = connector(endpoint);
            try {
                get(connector.connect().submit());
                get(connector.send(new State(1)).unreliable(1).submit());
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                // The send may still wait in the connector's unreliable queue; authenticate only
                // after the server has judged it.
                while (metrics.count(DROPPED) + received.size() == 0) {
                    assertTrue(System.nanoTime() < deadline, "server did not receive the state");
                    Thread.onSpinWait();
                }
                assertEquals(1, metrics.count(DROPPED));
                // The handler pushes EarlyPush before it binds and LatePush after.
                assertEquals("accepted", login(connector, token, CLIENT));
                get(
                        connector
                                .waitFor(LatePush.class)
                                .timeout(Duration.ofSeconds(10))
                                .submit(LatePush.class));
                assertEquals(0, connector.receivedCount("EarlyPush"));
                assertEquals(2, metrics.count(DROPPED));

                get(connector.send(new State(2)).unreliable(1).submit());
                assertEquals(2, received.poll(10, TimeUnit.SECONDS));

                // The connection stays authenticated without a bound Actor. The handler pushes
                // another LatePush after it unbinds.
                assertEquals(
                        "unbound",
                        get(
                                connector
                                        .request("Unbind", new State(0))
                                        .timeout(Duration.ofSeconds(10))
                                        .submit(String.class)));
                get(
                        connector
                                .waitFor(LatePush.class)
                                .timeout(Duration.ofSeconds(10))
                                .submit(LatePush.class));
                get(connector.send(new State(3)).unreliable(1).submit());
                assertEquals(3, received.poll(10, TimeUnit.SECONDS));
                assertEquals(2, metrics.count(DROPPED));
            } finally {
                connector.close();
            }
        }
    }

    // The first connection binds the Actor and its handler then fails. With takenOver, another
    // connection binds the same Actor before that.
    @ParameterizedTest(name = "takenOver={0}")
    @ValueSource(booleans = {false, true})
    void failedAuthenticationUndoesOnlyItsOwnBind(boolean takenOver) throws Throwable {
        String nativeDirectory = System.getenv("ZLINK_UDP_NATIVE_DIR");
        assumeTrue(
                nativeDirectory != null && !nativeDirectory.isBlank(),
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        Zlink.version();
        byte[] current = key((byte) 1);
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        options.addRouteMesh("game")
                .listen("tcp://127.0.0.1:0")
                .objects()
                .server()
                .addEntrySpot(Entry.class)
                .addActorFactory(
                        "player", Player.class, PlayerFactory.class, f -> f.disableRelocation());
        options.addStreamNode("gateway")
                .bind("tls://127.0.0.1:0")
                .enableActorDispatch()
                .setTlsServer(
                        CERTS.resolve("server.crt").toString(),
                        CERTS.resolve("server.key").toString())
                .authenticationPacketName("Login")
                .connectTokenVerification(options(current, null, SPOT))
                .registerSession(FailingTokenSession.class);

        try (var runtime =
                ZLinkFrameworkRuntimeTestAccess.startHost(
                        options, new ZLinkJavaBackendAdapterFactory())) {
            URI endpoint =
                    URI.create(
                            runtime.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint());
            bound =
                    ((ZLinkActorCreateResult.Created)
                                    get(
                                            runtime.actorManager()
                                                    .create("failing-" + takenOver, "player")
                                                    .submit()))
                            .actor();
            var actor = Player.latest;
            var attempt = new FailingTokenSession.Attempt();
            FailingTokenSession.next = attempt;
            byte[] token = issue(current, CLIENT, SPOT, Instant.now());
            ZLinkStreamConnector first = connector(endpoint);
            ZLinkStreamConnector second = connector(endpoint);
            try {
                get(first.connect().submit());
                var failing =
                        first.request(new Login(Base64.getEncoder().encodeToString(token), CLIENT))
                                .timeout(Duration.ofSeconds(10))
                                .submit(String.class);
                get(attempt.bound);
                if (takenOver) {
                    get(second.connect().submit());
                    byte[] other = issue(current, CLIENT, SPOT, Instant.now());
                    assertEquals("accepted", login(second, other, CLIENT));
                }
                attempt.resume.complete(null);
                assertThrows(ExecutionException.class, () -> get(failing));
                // The replacement callback runs after the failed handler of the same session.
                if (takenOver) get(attempt.replaced);

                var owner = takenOver ? second : first;
                if (!takenOver) {
                    // The Actor has no bound session, so a push fails or is dropped.
                    get(push(actor, false).handle((ignored, failure) -> null));
                    get(push(actor, true).handle((ignored, failure) -> null));
                    assertEquals(
                            "ready",
                            get(
                                    first.request("Barrier", new State(0))
                                            .timeout(Duration.ofSeconds(10))
                                            .submit(String.class)));
                    assertEquals(0, first.receivedCount("LatePush"));
                    assertEquals("accepted", login(first, token, CLIENT));
                }
                for (boolean unreliable : new boolean[] {false, true}) {
                    get(push(actor, unreliable));
                    get(
                            owner.waitFor(LatePush.class)
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(LatePush.class));
                }
                if (takenOver) assertEquals(0, first.receivedCount("LatePush"));
            } finally {
                attempt.resume.complete(null);
                first.close();
                second.close();
            }
        }
    }

    private static CompletionStage<Void> push(ZLinkActorContext actor, boolean unreliable) {
        try {
            var call = actor.boundSession().send(new LatePush(1));
            return (unreliable ? call.unreliable(4) : call).submit();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static <T> T get(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static String quicLogin(String probe, URI endpoint, byte[] token) throws Exception {
        var login = new Login(Base64.getEncoder().encodeToString(token), CLIENT);
        var json =
                new String(
                        new ZLinkJsonMessageSerializer().serialize(login).bytes(),
                        StandardCharsets.UTF_8);
        var process =
                new ProcessBuilder(
                                probe,
                                "quic_login",
                                endpoint.toString(),
                                CERTS.resolve("ca.crt").toString(),
                                "Login",
                                json)
                        .redirectErrorStream(true)
                        .start();
        try {
            if (!process.waitFor(15, TimeUnit.SECONDS))
                throw new AssertionError("QUIC test client timed out");
            String output =
                    new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            assertEquals(0, process.exitValue(), output);
            return output.strip();
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    private static ZLinkStreamConnector connector(URI endpoint) {
        var options =
                new ZLinkStreamConnectorOptions(
                        endpoint,
                        ZLinkStreamDispatchMode.MANUAL,
                        Duration.ofSeconds(10),
                        1,
                        Duration.ofSeconds(5),
                        false,
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5),
                        false,
                        Duration.ofMillis(250),
                        Duration.ofSeconds(5),
                        2.0,
                        true);
        return ZLinkStreamConnectorFactory.create(options);
    }

    private static String login(URI endpoint, byte[] token, long clientId) throws Exception {
        ZLinkStreamConnector connector = connector(endpoint);
        try {
            get(connector.connect().submit());
            return login(connector, token, clientId);
        } finally {
            connector.close();
        }
    }

    private static String login(ZLinkStreamConnector connector, byte[] token, long clientId)
            throws Exception {
        return get(
                connector
                        .request(new Login(Base64.getEncoder().encodeToString(token), clientId))
                        .timeout(Duration.ofSeconds(10))
                        .submit(String.class));
    }

    public static class TokenSession implements ZLinkSession {
        private final ZLinkSessionContext context;

        public TokenSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if ("Barrier".equals(dispatch.packetName()))
                return context.client().reply("ready").submit();
            var login = message.decode(Login.class);
            var claims =
                    context.connectTokens()
                            .tryVerify(Base64.getDecoder().decode(login.token()), login.clientId());
            if (claims.isEmpty()) return context.client().reply("rejected").submit();
            return context.actors()
                    .bindOrGet(bound)
                    .thenCompose(actor -> context.client().reply("accepted").submit());
        }
    }

    public static final class UnreliableTokenSession extends TokenSession {
        private static volatile BlockingQueue<Integer> received;

        public UnreliableTokenSession(ZLinkSessionContext context) {
            super(context);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            if ("State".equals(dispatch.packetName())) {
                received.add(message.decode(State.class).value());
                return CompletableFuture.completedFuture(null);
            }
            if ("Unbind".equals(dispatch.packetName())) {
                return context()
                        .actors()
                        .bound()
                        .getFirst()
                        .notifyDisconnected()
                        .thenCompose(
                                ignored -> {
                                    assertEquals(List.of(), context().actors().bound());
                                    return pushLate();
                                })
                        .thenCompose(ignored -> context().client().reply("unbound").submit());
            }
            return context()
                    .client()
                    .send(new EarlyPush(1))
                    .unreliable(1)
                    .submit()
                    .thenCompose(ignored -> super.onDispatch(dispatch, message))
                    .thenCompose(ignored -> pushLate());
        }

        private CompletionStage<Void> pushLate() {
            return context().client().send(new LatePush(2)).unreliable(2).submit();
        }
    }

    public static final class FailingTokenSession extends TokenSession {
        private static final class Attempt {
            final CompletableFuture<Void> bound = new CompletableFuture<>();
            final CompletableFuture<Void> resume = new CompletableFuture<>();
            final CompletableFuture<Void> replaced = new CompletableFuture<>();
        }

        private static volatile Attempt next;
        private Attempt attempt;

        public FailingTokenSession(ZLinkSessionContext context) {
            super(context);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            Attempt failing = next;
            next = null;
            if (failing == null) return super.onDispatch(dispatch, message);

            attempt = failing;
            var login = message.decode(Login.class);
            assertTrue(
                    context()
                            .connectTokens()
                            .tryVerify(Base64.getDecoder().decode(login.token()), login.clientId())
                            .isPresent());
            return context()
                    .actors()
                    .bind(bound)
                    .thenCompose(
                            actor -> {
                                failing.bound.complete(null);
                                return failing.resume;
                            })
                    .thenCompose(
                            ignored ->
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException("handler failed")));
        }

        @Override
        public CompletionStage<Void> onActorBindingReplaced(String actorId) {
            if (attempt != null) attempt.replaced.complete(null);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class WebSocketTokenSession extends TokenSession {
        public WebSocketTokenSession(ZLinkSessionContext context) {
            super(context);
        }
    }

    public static final class Player implements ZLinkActor {
        private static volatile ZLinkActorContext latest;
        private final ZLinkActorContext context;

        Player(ZLinkActorContext context) {
            this.context = context;
            latest = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new Player(context));
        }
    }

    public static final class Entry implements ZLinkEntrySpot<Player> {
        private final ZLinkEntrySpotContext context;

        public Entry(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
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
