package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.configuration.ZLinkMeshObjectServerBuilder;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationOptions;
import systems.zlink.framework.locations.redis.ZLinkRedisLocationStore;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.Metric;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotActorRequestHandler;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testsupport.ZLinkStreamTestFrames;
import systems.zlink.framework.testsupport.ZLinkTestRedis;

import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

final class StreamSessionTest {
    private static final int REPLACEMENT_ATTEMPTS = 1000;
    private static final int OVERLAPPING_CLOSE_ATTEMPTS = 200;
    private static final int PARALLEL_RELAYS = 64;
    static final int CLIENT_TIMEOUT_MILLIS = 3000;
    private static final String PARALLEL_SEND_PACKET = "StreamActorParallelSend";
    private static final String PARALLEL_REQUEST_PACKET = "StreamActorParallelRequest";
    private static final String HEARTBEAT_PING_PACKET = "$zlink.heartbeat.ping";
    private static final String HEARTBEAT_PONG_PACKET = "$zlink.heartbeat.pong";
    private static final String RETIREMENT_ACTOR_NODE = "remote-binding-actor";
    private static final String RETIREMENT_SESSION_NODE = "remote-binding-session";
    private static final String RETIREMENT_TARGET_NODE = "remote-binding-target";

    private enum CloseOrder {
        BEFORE_BIND,
        DURING_BIND,
        AFTER_BIND
    }

    @Test
    void streamNodeStartsWithoutExplicitSessionRelayAttach() {
        Zlink.version();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://play-router-" + System.nanoTime());
            node.objects()
                    .server()
                    .addSpotFactory(
                            "GameSpot", GameSpot.class, factory -> factory.disableRelocation());
        }
        {
            var stream = options.addStreamNode("gateway");
            stream.bind("inproc://gateway-" + System.nanoTime());
            stream.registerSession(GameSession.class);
        }
        ;

        try (ZLinkFrameworkRuntime ignored =
                RuntimeTestSupport.startFramework(options, new ZLinkJavaBackendAdapterFactory())) {}
    }

    @Test
    void streamNodeDispatchesTcpRequestAndReplies() throws Exception {
        Zlink.version();
        EchoSession.reset();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        {
            var stream = options.addStreamNode("gateway");
            stream.bind("tcp://127.0.0.1:0");
            stream.registerSession(EchoSession.class);
        }
        ;

        try (ZLinkFrameworkRuntime runtime =
                        RuntimeTestSupport.startFramework(
                                options, new ZLinkJavaBackendAdapterFactory());
                Socket client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(frame(requestHeader(7L, "Ping"), bytes("ping")));
            client.getOutputStream().flush();

            byte[] prefix = client.getInputStream().readNBytes(6);
            assertEquals(6, prefix.length);
            ByteBuffer prefixBuffer = ByteBuffer.wrap(prefix);
            int headerSize = Short.toUnsignedInt(prefixBuffer.getShort());
            int bodySize = prefixBuffer.getInt();
            byte[] header = readExact(client.getInputStream(), headerSize);
            byte[] body = readExact(client.getInputStream(), bodySize);

            assertTrue(header.length > 0);
            assertEquals(0xF2, Byte.toUnsignedInt(header[0]));
            assertEquals(3, Byte.toUnsignedInt(header[1]));
            assertEquals(7L, ByteBuffer.wrap(header, 4, Long.BYTES).getLong());
            assertEquals("\"pong\"", new String(body, StandardCharsets.UTF_8));
            assertTrue(EchoSession.dispatchedOnVirtualThread.get());
        }
    }

    @Test
    void streamNodeFailureRepliesErrorAndDoesNotBlockLaterRequests() throws Exception {
        Zlink.version();
        RecoveringSession.reset();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        {
            var stream = options.addStreamNode("gateway");
            stream.bind("tcp://127.0.0.1:0");
            stream.registerSession(RecoveringSession.class);
        }
        ;

        try (ZLinkFrameworkRuntime runtime =
                        RuntimeTestSupport.startFramework(
                                options, new ZLinkJavaBackendAdapterFactory());
                Socket client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);

            client.getOutputStream().write(frame(requestHeader(11L, "MustFail"), bytes("bad")));
            client.getOutputStream().flush();
            assertErrorReply(client, 11L, "internal_failure", "public failure");

            client.getOutputStream()
                    .write(frame(requestHeader(13L, "MustFailFramework"), bytes("bad")));
            client.getOutputStream().flush();
            assertErrorReply(client, 13L, "unavailable", "application framework failure");

            client.getOutputStream().write(frame(requestHeader(12L, "Ping"), bytes("again")));
            client.getOutputStream().flush();
            assertReply(client, 12L, "\"pong\"");
        }
    }

    @Test
    void streamActorGatewayRelaysRequestAndReplies() throws Exception {
        try (ZLinkFrameworkRuntime runtime = startActorRelayRuntime();
                Socket client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);

            client.getOutputStream().write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
            client.getOutputStream().flush();
            assertBoundControl(client, "player-1");
            assertReply(client, 1L, "\"bound\"");

            client.getOutputStream()
                    .write(frame(requestHeader(2L, "StreamActorEcho"), bytes("\"hello\"")));
            client.getOutputStream().flush();
            assertReply(client, 2L, "\"player-1:hello\"");
        }
    }

    @Test
    void assertBoundControlRespondsToHeartbeatPing() throws Exception {
        try (var listener = new java.net.ServerSocket(0);
                var client = new Socket("127.0.0.1", listener.getLocalPort());
                var peer = listener.accept()) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
            peer.setSoTimeout(CLIENT_TIMEOUT_MILLIS);

            var ping =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.CONTROL,
                            ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            HEARTBEAT_PING_PACKET,
                            Map.of());
            byte[] actorId = bytes("player-1");
            byte[] boundBody =
                    ByteBuffer.allocate(4 + actorId.length)
                            .put((byte) 1)
                            .putShort((short) 1)
                            .put((byte) actorId.length)
                            .put(actorId)
                            .array();
            var bound =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.CONTROL,
                            ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "$zlink.actor.bound",
                            Map.of());
            peer.getOutputStream().write(frame(ZLinkStreamHeaderCodec.encode(ping), new byte[0]));
            peer.getOutputStream().write(frame(ZLinkStreamHeaderCodec.encode(bound), boundBody));
            var generation =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.CONTROL,
                            ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "$zlink.actor.generation",
                            Map.of());
            peer.getOutputStream()
                    .write(
                            frame(
                                    ZLinkStreamHeaderCodec.encode(generation),
                                    new byte[] {1, 0, 1, 0, 1}));
            peer.getOutputStream().flush();

            assertBoundControl(client, "player-1");

            ByteBuffer pongSizes = ByteBuffer.wrap(readExact(peer.getInputStream(), 6));
            byte[] pongHeaderBytes =
                    readExact(peer.getInputStream(), Short.toUnsignedInt(pongSizes.getShort()));
            byte[] pongBody = readExact(peer.getInputStream(), pongSizes.getInt());
            var pong = ZLinkStreamHeaderCodec.decodeOrPlain(pongHeaderBytes);
            assertEquals(ZLinkStreamMessageKind.CONTROL, pong.kind());
            assertEquals(HEARTBEAT_PONG_PACKET, pong.packetName());
            assertEquals(0, pongBody.length);
        }
    }

    @Test
    void sameActorRelayAfterPhysicalCloseAndReplacementBind() throws Exception {
        assertReplacementRelay(CloseOrder.BEFORE_BIND);
    }

    @Test
    void remotePhysicalCloseRetiresActorBoundSession() throws Exception {
        exerciseRemoteRetirement(false);
    }

    @Test
    void previousRemoteSessionTombstonePreservesReplacementBinding() throws Exception {
        exerciseRemoteRetirement(true);
    }

    private static void exerciseRemoteRetirement(boolean replaceBeforeCallbackTerminal)
            throws Exception {
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        String redisEndpoint = ZLinkTestRedis.endpoint();
        GameEntrySpot.disconnectCallback =
                actor -> {
                    entered.complete(null);
                    return replaceBeforeCallbackTerminal
                            ? release
                            : CompletableFuture.completedFuture(null);
                };
        try {
            var storeOptions =
                    new ZLinkRedisLocationOptions()
                            .setConnectionString(redisEndpoint)
                            .setKeyPrefix("zlink:remote-retirement:" + java.util.UUID.randomUUID());
            var relocations = new InMemoryRelocationStore();
            var actorOptions =
                    retirementActorOptions(
                            RETIREMENT_ACTOR_NODE,
                            new ZLinkRedisLocationStore(storeOptions),
                            relocations);
            var sessionOptions = new DefaultZLinkFrameworkOptions();
            sessionOptions.addLocationStore(new ZLinkRedisLocationStore(storeOptions));
            var sessionNode = sessionOptions.addRouteMesh("game");
            sessionNode.objects().client();
            sessionNode
                    .listen("tcp://127.0.0.1:0")
                    .setRoutingId(RoutingId.from(RETIREMENT_SESSION_NODE));
            var stream = sessionOptions.addStreamNode("gateway");
            stream.bind("tcp://127.0.0.1:0");
            stream.enableActorDispatch();
            stream.registerSession(ActorRelaySession.class);
            try (var actorHost =
                            RuntimeTestSupport.startFixedRidFramework(
                                    actorOptions, new ZLinkJavaBackendAdapterFactory());
                    var sessionHost =
                            RuntimeTestSupport.startFixedRidFramework(
                                    sessionOptions, new ZLinkJavaBackendAdapterFactory());
                    AutoCloseable completeDisconnectCallback = () -> release.complete(null)) {
                assertEventually(actorHost::isReady);
                assertEventually(sessionHost::isReady);
                actorHost
                        .actorManager()
                        .create("remote-player", "player")
                        .submit()
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                actorHost
                        .spotManager()
                        .getOrCreate("room-a", "retirement-room")
                        .submit()
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                actorHost
                        .actorClient()
                        .requestToActor("remote-player", new JoinUserSpotRequest("join"))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
                assertEventually(
                        () ->
                                "room-a"
                                        .equals(
                                                actorHost
                                                        .actorClient()
                                                        .requestToActor(
                                                                "remote-player",
                                                                new MembershipProbe())
                                                        .submit(String.class)
                                                        .toCompletableFuture()
                                                        .join()));
                assertMeshPeerReady(actorHost, RETIREMENT_SESSION_NODE);
                assertMeshPeerReady(sessionHost, RETIREMENT_ACTOR_NODE);
                ActorRelaySession.lastConnected = null;
                ActorRelaySession previousSession;
                try (var client = new Socket("127.0.0.1", streamPort(sessionHost))) {
                    client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                    client.getOutputStream()
                            .write(frame(requestHeader(1L, "Bind"), bytes("\"remote-player\"")));
                    client.getOutputStream().flush();
                    assertBoundControl(client, "remote-player");
                    assertReply(client, 1L, "\"bound\"");
                    client.getOutputStream()
                            .write(frame(requestHeader(2L, "StreamActorEcho"), bytes("\"live\"")));
                    client.getOutputStream().flush();
                    assertReply(client, 2L, "\"remote-player:live\"");
                    assertEquals(
                            "BOUND",
                            actorHost
                                    .actorClient()
                                    .requestToActor("remote-player", new BoundSessionProbe())
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    assertRetirementPush(client);
                    previousSession = ActorRelaySession.lastConnected;
                }
                entered.get(3, TimeUnit.SECONDS);
                if (replaceBeforeCallbackTerminal) {
                    try (var replacement = new Socket("127.0.0.1", streamPort(sessionHost))) {
                        replacement.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                        replacement
                                .getOutputStream()
                                .write(
                                        frame(
                                                requestHeader(3L, "Bind"),
                                                bytes("\"remote-player\"")));
                        replacement.getOutputStream().flush();
                        assertBoundControl(replacement, "remote-player");
                        assertReply(replacement, 3L, "\"bound\"");
                        release.complete(null);
                        assertEventually(
                                () -> previousSession.context().actors().bound().isEmpty());
                        assertEquals(
                                "BOUND",
                                actorHost
                                        .actorClient()
                                        .requestToActor("remote-player", new BoundSessionProbe())
                                        .submit(String.class)
                                        .toCompletableFuture()
                                        .get(3, TimeUnit.SECONDS));
                        assertRetirementPush(replacement);
                        replacement
                                .getOutputStream()
                                .write(
                                        frame(
                                                requestHeader(4L, "StreamActorEcho"),
                                                bytes("\"replacement\"")));
                        replacement.getOutputStream().flush();
                        assertReply(replacement, 4L, "\"remote-player:replacement\"");
                    }
                    return;
                }
                assertEventually(
                        () ->
                                "INVALID_OPERATION"
                                        .equals(
                                                actorHost
                                                        .actorClient()
                                                        .requestToActor(
                                                                "remote-player",
                                                                new BoundSessionProbe())
                                                        .submit(String.class)
                                                        .toCompletableFuture()
                                                        .join()));
                var targetOptions =
                        retirementActorOptions(
                                RETIREMENT_TARGET_NODE,
                                new ZLinkRedisLocationStore(storeOptions),
                                relocations);
                try (var target =
                                RuntimeTestSupport.startFixedRidFramework(
                                        targetOptions, new ZLinkJavaBackendAdapterFactory());
                        var metrics = ZLinkRuntimeMetricProbe.install()) {
                    assertEventually(target::isReady);
                    assertMeshPeerReady(actorHost, RETIREMENT_TARGET_NODE);
                    target.actorManager()
                            .create("target-ready-player", "player")
                            .submit()
                            .toCompletableFuture()
                            .get(3, TimeUnit.SECONDS);
                    assertEquals(
                            "",
                            actorHost
                                    .actorClient()
                                    .requestToActor("target-ready-player", new MembershipProbe())
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                    var relocation =
                            actorHost
                                    .relocate(
                                            new systems.zlink.framework.runtime.host
                                                    .ZLinkFrameworkRelocationOptions(
                                                    systems.zlink.framework.runtime.host
                                                            .ZLinkFrameworkRelocationMode
                                                            .PLANNED_MAINTENANCE,
                                                    null,
                                                    java.time.Duration.ofSeconds(3)))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                    assertEquals(
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationOutcome
                                    .RELOCATED,
                            relocation.outcome(),
                            relocation::toString);
                    String targetResumeMetric = Metric.RELOCATION_TARGET_RESUME.metricName();
                    var userSpotTags =
                            ZLinkRuntimeMetrics.relocationUnitTags(
                                    ZLinkPlacementObjectKind.USER_SPOT.value());
                    assertEventually(
                            () ->
                                    metrics.samples.stream()
                                            .anyMatch(
                                                    sample ->
                                                            sample.name().equals(targetResumeMetric)
                                                                    && sample.tags()
                                                                            .equals(userSpotTags)));
                    assertEquals(
                            "INVALID_OPERATION",
                            target.actorClient()
                                    .requestToActor("remote-player", new BoundSessionProbe())
                                    .submit(String.class)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS));
                }
            }
        } finally {
            GameEntrySpot.disconnectCallback = GameEntrySpot.DEFAULT_DISCONNECT_CALLBACK;
        }
    }

    private static void assertMeshPeerReady(ZLinkFrameworkRuntime runtime, String nodeRid)
            throws Exception {
        RoutingId expected = RoutingId.from(nodeRid);
        assertEventually(
                () ->
                        runtime.routeMeshRuntime().snapshot("game").peers().stream()
                                .anyMatch(
                                        peer ->
                                                peer.nodeRid().equals(expected)
                                                        && peer.state()
                                                                == systems.zlink.framework
                                                                        .monitoring.ZLinkPeerState
                                                                        .READY));
    }

    private static void assertRetirementPush(Socket client) throws Exception {
        var prefix = ByteBuffer.wrap(readExact(client.getInputStream(), 6));
        var header =
                ZLinkStreamHeaderCodec.decodeOrPlain(
                        readExact(client.getInputStream(), Short.toUnsignedInt(prefix.getShort())));
        var body = readExact(client.getInputStream(), prefix.getInt());
        assertEquals(ZLinkStreamMessageKind.SEND, header.kind());
        assertEquals("StreamActorPush", header.packetName());
        assertEquals("{\"value\":\"probe\"}", new String(body, StandardCharsets.UTF_8));
    }

    private static DefaultZLinkFrameworkOptions retirementActorOptions(
            String routingId,
            systems.zlink.framework.locationprovider.ZLinkLocationStore locations,
            InMemoryRelocationStore relocations) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addHandlersFromPackageOf(StreamSessionTest.class);
        options.addLocationStore(locations);
        options.addRelocationStore(relocations);
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        var node = options.addRouteMesh("game");
        node.listen("tcp://127.0.0.1:0").setRoutingId(RoutingId.from(routingId));
        node.objects().server().addEntrySpot(GameEntrySpot.class);
        node.objects()
                .server()
                .addActorFactory(
                        "player",
                        PlayerActor.class,
                        PlayerActorFactory.class,
                        factory -> factory.preserveStateWith(RetirementStateAdapter.class));
        node.objects()
                .server()
                .addSpotFactory(
                        "retirement-room",
                        UserSpot.class,
                        factory -> factory.preserveStateWith(RetirementSpotStateAdapter.class));
        return options;
    }

    public static final class RetirementSpotStateAdapter
            implements systems.zlink.framework.spots.ZLinkSpotRelocationAdapter<UserSpot> {
        @Override
        public CompletionStage<byte[]> capture(
                UserSpot spot,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                UserSpot spot,
                byte[] state,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            assertEquals(0, state.length);
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RetirementStateAdapter
            implements systems.zlink.framework.actors.ZLinkActorRelocationAdapter<PlayerActor> {
        @Override
        public CompletionStage<byte[]> capture(
                PlayerActor actor,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            return CompletableFuture.completedFuture(new byte[0]);
        }

        @Override
        public CompletionStage<Void> restore(
                PlayerActor actor,
                byte[] state,
                systems.zlink.framework.actors.ZLinkRelocationCancellation cancellation) {
            assertEquals(0, state.length);
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void sameActorRelayAfterReplacementBindBeforePhysicalClose() throws Exception {
        assertReplacementRelay(CloseOrder.AFTER_BIND);
    }

    @Test
    void sameActorRelayWhilePhysicalCloseOverlapsReplacementBind() throws Exception {
        assertReplacementRelay(CloseOrder.DURING_BIND);
    }

    @Test
    void replacementRelaySurvivesPreviousPhysicalDisconnectCallback() throws Exception {
        try (ZLinkFrameworkRuntime runtime = startActorRelayRuntime()) {
            for (int iteration = 0; iteration < OVERLAPPING_CLOSE_ATTEMPTS; iteration++) {
                var disconnectEntered = new CompletableFuture<Void>();
                var releaseDisconnect = new CompletableFuture<Void>();
                GameEntrySpot.disconnectCallback =
                        actor -> {
                            disconnectEntered.complete(null);
                            return releaseDisconnect;
                        };
                try (Socket previous = new Socket("127.0.0.1", streamPort(runtime));
                        AutoCloseable release = () -> releaseDisconnect.complete(null)) {
                    previous.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                    previous.getOutputStream()
                            .write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
                    previous.getOutputStream().flush();
                    assertBoundControl(previous, "player-1");
                    assertReply(previous, 1L, "\"bound\"");
                    ActorRelaySession previousSession = ActorRelaySession.lastConnected;
                    previous.close();
                    disconnectEntered.get(CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);

                    // The old disconnect is still pending when the new bind acknowledges.
                    try (Socket next = new Socket("127.0.0.1", streamPort(runtime))) {
                        next.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                        next.getOutputStream()
                                .write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
                        next.getOutputStream().flush();
                        assertBoundControl(next, "player-1");
                        assertReply(next, 1L, "\"bound\"");
                        ActorRelaySession nextSession = ActorRelaySession.lastConnected;
                        assertFalse(releaseDisconnect.isDone());
                        next.getOutputStream()
                                .write(
                                        frame(
                                                requestHeader(2L, "StreamActorEcho"),
                                                bytes("\"hello\"")));
                        next.getOutputStream().flush();
                        nextSession.relaySubmitted.get(
                                CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                        releaseDisconnect.complete(null);
                        previousSession.disconnected.get(
                                CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                        assertReply(next, 2L, "\"player-1:hello\"");
                        // onDisconnected follows the old Session's bound Actor cleanup.
                        next.getOutputStream()
                                .write(
                                        frame(
                                                requestHeader(3L, "StreamActorEcho"),
                                                bytes("\"after\"")));
                        next.getOutputStream().flush();
                        assertReply(next, 3L, "\"player-1:after\"");
                        next.close();
                        nextSession.disconnected.get(CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                    }
                } finally {
                    GameEntrySpot.disconnectCallback = GameEntrySpot.DEFAULT_DISCONNECT_CALLBACK;
                }
            }
        }
    }

    @Test
    void sameSessionConcurrentRelaysPreserveAcceptedSequence() throws Exception {
        try (ZLinkFrameworkRuntime runtime = startActorRelayRuntime();
                Socket client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
            client.getOutputStream().flush();
            assertBoundControl(client, "player-1");
            assertReply(client, 1L, "\"bound\"");
            for (int iteration = 0; iteration < REPLACEMENT_ATTEMPTS; iteration++) {
                CompletableFuture<Void> completed = new CompletableFuture<>();
                ActorRelaySession.parallelRelayCompleted = completed;
                byte[] header =
                        ZLinkStreamHeaderCodec.encode(
                                new ZLinkStreamHeader(
                                        ZLinkStreamMessageKind.SEND,
                                        ZLinkStreamCodec.JSON,
                                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                        Optional.empty(),
                                        PARALLEL_SEND_PACKET,
                                        Map.of(),
                                        Optional.empty()));
                client.getOutputStream().write(frame(header, bytes("\"hello\"")));
                client.getOutputStream().flush();
                completed.get(CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            }
        }
    }

    @Test
    void sameSessionConcurrentRequestsPreserveAcceptedSequenceAfterBind() throws Exception {
        try (ZLinkFrameworkRuntime runtime = startActorRelayRuntime();
                Socket client = new Socket("127.0.0.1", streamPort(runtime))) {
            client.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
            client.getOutputStream().flush();
            assertBoundControl(client, "player-1");
            assertReply(client, 1L, "\"bound\"");
            client.getOutputStream()
                    .write(frame(requestHeader(2L, "StreamActorEcho"), bytes("\"hello\"")));
            client.getOutputStream().flush();
            assertReply(client, 2L, "\"player-1:hello\"");
            for (int iteration = 0; iteration < REPLACEMENT_ATTEMPTS; iteration++) {
                CompletableFuture<Void> completed = new CompletableFuture<>();
                ActorRelaySession.parallelRelayCompleted = completed;
                long requestSequence = iteration + 3L;
                client.getOutputStream()
                        .write(
                                frame(
                                        requestHeader(requestSequence, PARALLEL_REQUEST_PACKET),
                                        bytes("\"hello\"")));
                client.getOutputStream().flush();
                for (int reply = 0; reply < PARALLEL_RELAYS; reply++) {
                    assertReply(client, requestSequence, "\"player-1:hello\"");
                }
                completed.get(CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
            }
        }
    }

    private static void assertReplacementRelay(CloseOrder closeOrder) throws Exception {
        try (ZLinkFrameworkRuntime runtime = startActorRelayRuntime()) {
            Socket previous = null;
            try {
                for (int iteration = 0; iteration < REPLACEMENT_ATTEMPTS; iteration++) {
                    try (Socket next = new Socket("127.0.0.1", streamPort(runtime))) {
                        next.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                        if (closeOrder == CloseOrder.BEFORE_BIND && previous != null) {
                            previous.close();
                            previous = null;
                        }
                        next.getOutputStream()
                                .write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
                        next.getOutputStream().flush();
                        CompletableFuture<Void> physicalClose = null;
                        if (closeOrder == CloseOrder.DURING_BIND && previous != null) {
                            Socket closing = previous;
                            physicalClose =
                                    CompletableFuture.runAsync(
                                            () -> {
                                                try {
                                                    closing.close();
                                                } catch (java.io.IOException failure) {
                                                    throw new java.io.UncheckedIOException(failure);
                                                }
                                            });
                            previous = null;
                        }
                        assertBoundControl(next, "player-1");
                        assertReply(next, 1L, "\"bound\"");
                        if (previous != null) {
                            previous.close();
                            previous = null;
                        }
                        next.getOutputStream()
                                .write(
                                        frame(
                                                requestHeader(2L, "StreamActorEcho"),
                                                bytes("\"hello\"")));
                        next.getOutputStream().flush();
                        assertReply(next, 2L, "\"player-1:hello\"");
                        if (physicalClose != null) {
                            physicalClose.get(CLIENT_TIMEOUT_MILLIS, TimeUnit.MILLISECONDS);
                        }
                    }
                    // Keep A bound until the next iteration accepts and binds B.
                    previous = new Socket("127.0.0.1", streamPort(runtime));
                    previous.setSoTimeout(CLIENT_TIMEOUT_MILLIS);
                    previous.getOutputStream()
                            .write(frame(requestHeader(1L, "Bind"), bytes("\"player-1\"")));
                    previous.getOutputStream().flush();
                    assertBoundControl(previous, "player-1");
                    assertReply(previous, 1L, "\"bound\"");
                    previous.getOutputStream()
                            .write(frame(requestHeader(2L, "StreamActorEcho"), bytes("\"hello\"")));
                    previous.getOutputStream().flush();
                    assertReply(previous, 2L, "\"player-1:hello\"");
                }
            } finally {
                if (previous != null) {
                    previous.close();
                }
            }
        }
    }

    private static ZLinkFrameworkRuntime startActorRelayRuntime() {
        return startActorRelayRuntime(ActorRelaySession.class);
    }

    static ZLinkFrameworkRuntime startActorRelayRuntime(Class<? extends ZLinkSession> sessionType) {
        return startActorRelayRuntime(sessionType, (options, objects) -> {});
    }

    static ZLinkFrameworkRuntime startActorRelayRuntime(
            Class<? extends ZLinkSession> sessionType,
            BiConsumer<DefaultZLinkFrameworkOptions, ZLinkMeshObjectServerBuilder> additions) {
        Zlink.version();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureDispatch()
                .messageFlow(systems.zlink.framework.configuration.ZLinkMessageFlowLogMode.NORMAL);
        options.addHandlersFromPackageOf(StreamSessionTest.class);
        options.addLocationStore(new ZLinkInMemoryLocationStore());
        {
            var node = options.addRouteMesh("game");
            node.listen("inproc://stream-play-" + System.nanoTime());
            node.objects().server().addEntrySpot(GameEntrySpot.class);
            node.objects()
                    .server()
                    .addActorFactory(
                            "player",
                            PlayerActor.class,
                            PlayerActorFactory.class,
                            factory -> factory.disableRelocation());
            additions.accept(options, node.objects().server());
        }
        {
            var stream = options.addStreamNode("gateway");
            stream.bind("tcp://127.0.0.1:0");
            stream.enableActorDispatch();
            stream.registerSession(sessionType);
        }
        var runtime =
                RuntimeTestSupport.startFramework(options, new ZLinkJavaBackendAdapterFactory());
        if (!runtime.isReady()) {
            runtime.close();
            throw new AssertionError("Actor relay fixture must start in Serving");
        }
        return runtime;
    }

    public static final class GameSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public ZLinkSpotContext context() {
            return null;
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

    public static final class GameEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        private static final java.util.function.Function<ZLinkActor, CompletionStage<Void>>
                DEFAULT_DISCONNECT_CALLBACK = actor -> CompletableFuture.completedFuture(null);
        static volatile java.util.function.Function<ZLinkActor, CompletionStage<Void>>
                disconnectCallback = DEFAULT_DISCONNECT_CALLBACK;

        @Override
        public CompletionStage<Void> onDisconnectActor(ZLinkActor actor) {
            return disconnectCallback.apply(actor);
        }

        private final ZLinkEntrySpotContext context;

        public GameEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(JoinUserSpotHandler.class);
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

    public static final class UserSpot implements ZLinkSpot<ZLinkActor> {
        @Override
        public CompletionStage<Void> onDisconnectActor(ZLinkActor actor) {
            return GameEntrySpot.disconnectCallback.apply(actor);
        }

        static final AtomicBoolean lastLeave = new AtomicBoolean();
        private final ZLinkSpotContext context;

        public UserSpot(ZLinkSpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(LeaveUserSpotHandler.class);
        }

        @Override
        public CompletionStage<ZLinkSpotActorJoinResult> onActorJoin(
                String actorId, ZLinkMessage request) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept("joined"));
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            lastLeave.set(actor.context().spotId().isEmpty());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class PlayerActor implements ZLinkActor {
        private final ZLinkActorContext context;

        PlayerActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }
    }

    public static final class PlayerActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new PlayerActor(context));
        }
    }

    public static final class ActorEchoHandler {
        @ZLinkSpotActorRequest(packetName = "MembershipProbe")
        public CompletionStage<String> membership(PlayerActor actor, MembershipProbe request) {
            return CompletableFuture.completedFuture(actor.context().spotId().orElse(""));
        }

        @ZLinkSpotActorRequest(packetName = "BoundSessionProbe")
        public CompletionStage<String> probe(PlayerActor actor, BoundSessionProbe request) {
            try {
                return actor.context()
                        .boundSession()
                        .send(new StreamActorPush("probe"))
                        .submit()
                        .handle(
                                (ignored, failure) ->
                                        failure == null ? "BOUND" : bindingFailureKind(failure));
            } catch (systems.zlink.framework.errors.ZLinkFrameworkException failure) {
                return CompletableFuture.completedFuture(failure.kind().name());
            }
        }

        private static String bindingFailureKind(Throwable failure) {
            while (failure instanceof java.util.concurrent.CompletionException
                    && failure.getCause() != null) {
                failure = failure.getCause();
            }
            return failure
                            instanceof
                            systems.zlink.framework.errors.ZLinkFrameworkException frameworkFailure
                    ? frameworkFailure.kind().name()
                    : failure.getClass().getSimpleName();
        }

        @ZLinkSpotActorSend(packetName = PARALLEL_SEND_PACKET)
        public CompletionStage<Void> handleSend(PlayerActor actor, String request) {
            return CompletableFuture.completedFuture(null);
        }

        @ZLinkSpotActorRequest(packetName = PARALLEL_REQUEST_PACKET)
        public CompletionStage<String> handleParallelRequest(PlayerActor actor, String request) {
            return CompletableFuture.completedFuture(actor.context().actorId() + ":" + request);
        }

        @ZLinkSpotActorRequest(packetName = "StreamActorEcho")
        public CompletionStage<String> handle(PlayerActor actor, String request) {
            return CompletableFuture.completedFuture(actor.context().actorId() + ":" + request);
        }

        @ZLinkSpotActorRequest(packetName = "StreamActorEchoWithPush")
        public CompletionStage<String> handleWithPush(PlayerActor actor, String request) {
            actor.context().boundSession().send(new StreamActorPush("push:" + request)).submit();
            return CompletableFuture.completedFuture(actor.context().actorId() + ":" + request);
        }
    }

    @ZLinkPacket("StreamActorPush")
    public record StreamActorPush(String value) {}

    @ZLinkPacket("BoundSessionProbe")
    public record BoundSessionProbe() {}

    @ZLinkPacket("MembershipProbe")
    public record MembershipProbe() {}

    @ZLinkPacket("JoinUserSpot")
    public record JoinUserSpotRequest(String value) {}

    public static final class JoinUserSpotHandler
            implements ZLinkEntrySpotActorRequestHandler<
                    GameEntrySpot, PlayerActor, JoinUserSpotRequest, String> {
        @Override
        public CompletionStage<String> handle(
                GameEntrySpot spot,
                PlayerActor actor,
                ZLinkMessageContext context,
                JoinUserSpotRequest request) {
            actor.context().joinSpot("room-a", request.value()).defer();
            return CompletableFuture.completedFuture("deferred");
        }
    }

    public static final class LeaveUserSpotHandler {
        @ZLinkSpotActorRequest(packetName = "LeaveUserSpot")
        public CompletionStage<String> handle(
                UserSpot spot, PlayerActor actor, ZLinkMessageContext context, String request) {
            return spot.context().leaveActor(actor).thenApply(ignored -> "left");
        }
    }

    public static final class GameSession implements ZLinkSession {
        @Override
        public ZLinkSessionContext context() {
            return null;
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
    }

    public static final class EchoSession implements ZLinkSession {
        static final AtomicBoolean dispatchedOnVirtualThread = new AtomicBoolean();
        private final ZLinkSessionContext context;

        public EchoSession(ZLinkSessionContext context) {
            this.context = context;
        }

        static void reset() {
            dispatchedOnVirtualThread.set(false);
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
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            dispatchedOnVirtualThread.set(Thread.currentThread().isVirtual());
            if (!"Ping".equals(dispatch.packetName())) {
                throw new IllegalArgumentException("unexpected packet: " + dispatch.packetName());
            }
            context.client().reply("pong").submit();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class RecoveringSession implements ZLinkSession {
        static final AtomicBoolean recovered = new AtomicBoolean();
        private final ZLinkSessionContext context;

        public RecoveringSession(ZLinkSessionContext context) {
            this.context = context;
        }

        static void reset() {
            recovered.set(false);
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
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            if ("MustFail".equals(dispatch.packetName())) {
                throw new IllegalStateException("public failure");
            }
            if ("MustFailFramework".equals(dispatch.packetName())) {
                throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "application framework failure");
            }
            recovered.set(true);
            context.client().reply("pong").submit();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static class ActorRelaySession implements ZLinkSession {
        static volatile ActorRelaySession lastConnected;
        static volatile CompletableFuture<Void> parallelRelayCompleted;
        final CompletableFuture<Void> disconnected = new CompletableFuture<>();
        final CompletableFuture<Void> relaySubmitted = new CompletableFuture<>();
        private final ZLinkSessionContext context;
        private final ZLinkActorManager actors;

        public ActorRelaySession(ZLinkSessionContext context, ZLinkActorManager actors) {
            this.context = context;
            this.actors = actors;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            lastConnected = this;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            disconnected.complete(null);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            if (PARALLEL_SEND_PACKET.equals(dispatch.packetName())
                    || PARALLEL_REQUEST_PACKET.equals(dispatch.packetName())) {
                var actor = context.actors().bound().get(0);
                CompletableFuture<?>[] relays = new CompletableFuture<?>[PARALLEL_RELAYS];
                for (int index = 0; index < relays.length; index++) {
                    relays[index] =
                            CompletableFuture.supplyAsync(() -> actor.relay(dispatch, payload))
                                    .thenCompose(stage -> stage)
                                    .toCompletableFuture();
                }
                CompletableFuture<Void> observed = parallelRelayCompleted;
                return CompletableFuture.allOf(relays)
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure == null) {
                                        observed.complete(null);
                                    } else {
                                        observed.completeExceptionally(failure);
                                    }
                                });
            }
            if ("Bind".equals(dispatch.packetName())) {
                String actorId = payload.decode(String.class);
                return actors.getOrCreate(actorId, "player")
                        .submit()
                        .thenCompose(
                                result -> {
                                    var actor =
                                            switch (result) {
                                                case ZLinkActorCreateResult.Created created ->
                                                        created.actor();
                                                case ZLinkActorCreateResult.Existing existing ->
                                                        existing.actor();
                                                case ZLinkActorCreateResult.Rejected rejected ->
                                                        throw new IllegalStateException(
                                                                "actor creation rejected: "
                                                                        + rejected.reply());
                                            };
                                    return context.actors().bind(actor);
                                })
                        .thenRun(() -> context.client().reply("bound").submit());
            }
            CompletionStage<Void> relayed = context.actors().bound().get(0).relay(payload);
            relaySubmitted.complete(null);
            return relayed;
        }
    }

    static int streamPort(ZLinkFrameworkRuntime runtime) {
        return URI.create(runtime.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint())
                .getPort();
    }

    static byte[] requestHeader(long requestSeq, String packetName) {
        return ZLinkStreamHeaderCodec.encode(
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(requestSeq),
                        packetName,
                        Map.of(),
                        Optional.empty()));
    }

    static byte[] frame(byte[] header, byte[] body) {
        ByteBuffer buffer = ByteBuffer.allocate(6 + header.length + body.length);
        buffer.putShort((short) header.length);
        buffer.putInt(body.length);
        buffer.put(header);
        buffer.put(body);
        return buffer.array();
    }

    private static byte[] readExact(InputStream input, int size) throws Exception {
        byte[] bytes = input.readNBytes(size);
        assertEquals(size, bytes.length);
        return bytes;
    }

    static void assertReply(Socket client, long requestSeq, String expectedBody) throws Exception {
        var frame = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        byte[] header = frame.headerBytes();
        byte[] body = frame.body();
        assertEquals(
                3,
                Byte.toUnsignedInt(header[1]),
                () ->
                        "unexpected frame kind header="
                                + frame.header()
                                + " body="
                                + new String(body, StandardCharsets.UTF_8));
        assertEquals(0xF2, Byte.toUnsignedInt(header[0]));
        assertEquals(requestSeq, ByteBuffer.wrap(header, 4, Long.BYTES).getLong());
        assertEquals(expectedBody, new String(body, StandardCharsets.UTF_8));
    }

    static void assertBoundControl(Socket client, String actorId) throws Exception {
        var frame = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        var header = frame.header();
        byte[] body = frame.body();
        assertEquals(
                ZLinkStreamMessageKind.CONTROL,
                header.kind(),
                () ->
                        "unexpected stream frame header="
                                + header
                                + " bodyUtf8="
                                + new String(body, StandardCharsets.UTF_8)
                                + " bodyHex="
                                + java.util.HexFormat.of().formatHex(body));
        assertEquals(
                "$zlink.actor.bound",
                header.packetName(),
                () ->
                        "unexpected control packet header="
                                + header
                                + " bodyUtf8="
                                + new String(body, StandardCharsets.UTF_8)
                                + " bodyHex="
                                + java.util.HexFormat.of().formatHex(body));
        ByteBuffer payload = ByteBuffer.wrap(body);
        assertEquals(1, Byte.toUnsignedInt(payload.get()));
        int slot = Short.toUnsignedInt(payload.getShort());
        assertTrue(slot > 0);
        int idLength = Byte.toUnsignedInt(payload.get());
        assertEquals(idLength, payload.remaining());
        assertEquals(actorId, new String(body, 4, idLength, StandardCharsets.UTF_8));
        var generation = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        assertEquals(ZLinkStreamMessageKind.CONTROL, generation.header().kind());
        assertEquals("$zlink.actor.generation", generation.header().packetName());
        org.junit.jupiter.api.Assertions.assertArrayEquals(
                ByteBuffer.allocate(5)
                        .put((byte) 1)
                        .putShort((short) slot)
                        .putShort((short) 1)
                        .array(),
                generation.body());
    }

    private static void assertErrorReply(
            Socket client, long requestSeq, String expectedCode, String expectedMessage)
            throws Exception {
        var frame = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        byte[] header = frame.headerBytes();
        assertEquals(0xF2, Byte.toUnsignedInt(header[0]));
        assertEquals(4, Byte.toUnsignedInt(header[1]));
        assertEquals(1, Byte.toUnsignedInt(header[2]));
        assertEquals(requestSeq, ByteBuffer.wrap(header, 4, Long.BYTES).getLong());
        assertEquals(0, Byte.toUnsignedInt(header[12]));
        var error = new ObjectMapper().readTree(frame.body());
        assertEquals(expectedCode, error.get("code").asText());
        assertEquals(expectedMessage, error.get("message").asText());
    }

    private static void assertSend(
            InputStream input, String expectedPacketName, String expectedBody) throws Exception {
        byte[] prefix = input.readNBytes(6);
        assertEquals(6, prefix.length);
        ByteBuffer prefixBuffer = ByteBuffer.wrap(prefix);
        int headerSize = Short.toUnsignedInt(prefixBuffer.getShort());
        int bodySize = prefixBuffer.getInt();
        byte[] header = readExact(input, headerSize);
        byte[] body = readExact(input, bodySize);

        assertEquals(0xF2, Byte.toUnsignedInt(header[0]));
        assertEquals(1, Byte.toUnsignedInt(header[1]));
        int nameLengthOffset = 4;
        int nameLength = Byte.toUnsignedInt(header[nameLengthOffset]);
        String packetName =
                new String(header, nameLengthOffset + 1, nameLength, StandardCharsets.UTF_8);
        assertEquals(expectedPacketName, packetName);
        assertEquals(expectedBody, new String(body, StandardCharsets.UTF_8));
    }

    private static void assertEventually(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CLIENT_TIMEOUT_MILLIS);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean());
    }

    static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
