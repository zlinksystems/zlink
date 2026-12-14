package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.SPOT;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.issue;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.key;
import static systems.zlink.framework.runtime.streams.ConnectTokenFixture.options;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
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

    private record Login(String token, long clientId) {}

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

    private static String login(URI endpoint, byte[] token, long clientId) throws Exception {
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
        ZLinkStreamConnector connector = ZLinkStreamConnectorFactory.create(options);
        try {
            connector.connect().submit().toCompletableFuture().get(10, TimeUnit.SECONDS);
            return connector
                    .request(new Login(Base64.getEncoder().encodeToString(token), clientId))
                    .timeout(Duration.ofSeconds(10))
                    .submit(String.class)
                    .toCompletableFuture()
                    .get(10, TimeUnit.SECONDS);
        } finally {
            connector.close();
        }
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

    public static final class WebSocketTokenSession extends TokenSession {
        public WebSocketTokenSession(ZLinkSessionContext context) {
            super(context);
        }
    }

    public static final class Player implements ZLinkActor {
        private final ZLinkActorContext context;

        Player(ZLinkActorContext context) {
            this.context = context;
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
