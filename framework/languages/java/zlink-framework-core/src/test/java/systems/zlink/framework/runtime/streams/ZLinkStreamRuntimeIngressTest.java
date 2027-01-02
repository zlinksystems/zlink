package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.binding.ZLinkJavaActorAuthorityFailureTest.CloseProbe;
import systems.zlink.framework.runtime.binding.ZLinkStreamRouteMonitorFixture;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import zlink.framework.service.v1.ServiceWireV1;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;

final class ZLinkStreamRuntimeIngressTest {
    static final RoutingId PEER_A = RoutingId.from("peer-a");
    private static final RoutingId PEER_B = RoutingId.from("peer-b");
    private static final String MESH = "replacement-mesh";
    private static final String REPLACEMENT_ACTOR = "replacement-actor";
    private static final String HEARTBEAT_PING = "$zlink.heartbeat.ping";
    private static final String HEARTBEAT_PONG = "$zlink.heartbeat.pong";
    private final List<ZLinkStreamRuntime> runtimes = new ArrayList<>();
    private final List<CompletableFuture<Void>> heldOperations = new ArrayList<>();
    private ZLinkFrameworkRegistration lastRegistration;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void distinctBinaryRoutingIdsWithTheSameDisplayKeepSeparateSessions(boolean connectionReady)
            throws Exception {
        var stream = new FakeStream();
        var binary = RoutingId.fromHex("0000007b");
        var text = RoutingId.from("123");
        var binaryRemoved = new CompletableFuture<Void>();
        var peerSessions =
                new HashMap<RoutingId, ZLinkStreamRuntime.SessionState>() {
                    @Override
                    public boolean remove(Object routingId, Object state) {
                        boolean removed = super.remove(routingId, state);
                        if (removed && binary.equals(routingId)) {
                            binaryRemoved.complete(null);
                        }
                        return removed;
                    }
                };
        var runtime =
                startDeterministic(
                        stream,
                        new java.util.concurrent.atomic.AtomicLong(),
                        ignored -> {},
                        new ZLinkStateLane(),
                        new HashMap<>(Map.of("stream", peerSessions)));
        assertEquals(binary.toString(), text.toString());
        if (connectionReady) {
            stream.errorHandler.handle(binary, MonitorEventType.CONNECTION_READY, 0, "ready");
            stream.errorHandler.handle(text, MonitorEventType.CONNECTION_READY, 0, "ready");
        }

        dispatchDeterministic(runtime, binary, "binary", false);
        dispatchDeterministic(runtime, text, "text", false);

        assertEquals(2, TestSession.created.size());
        var binarySession = TestSession.created.get(0);
        var textSession = TestSession.created.get(1);
        assertNotSame(binarySession.context, textSession.context);
        assertEquals(binary, binarySession.context.routingId().orElseThrow());
        assertEquals(text, textSession.context.routingId().orElseThrow());
        assertEquals("stream:123", binarySession.context.sessionId());
        assertEquals("stream:123", textSession.context.sessionId());
        assertEquals(List.of("binary"), binarySession.packetNames);
        assertEquals(List.of("text"), textSession.packetNames);

        stream.errorHandler.handle(
                RoutingId.fromHex("0000007b"), MonitorEventType.DISCONNECTED, 0, "closed");
        binaryRemoved.get(5, TimeUnit.SECONDS);
        assertTrue(binarySession.transportClosed.isDone());
        dispatchDeterministic(runtime, RoutingId.from("123"), "surviving", false);
        stream.advanceRetirementWindow();
        dispatchDeterministic(runtime, RoutingId.fromHex("0000007b"), "reconnected", false);

        assertEquals(3, TestSession.created.size());
        var reconnected = TestSession.created.get(2);
        assertNotSame(binarySession.context, reconnected.context);
        assertEquals(List.of("text", "surviving"), textSession.packetNames);
        assertEquals(List.of("reconnected"), reconnected.packetNames);
    }

    @Test
    void command44KeepsDuplicateRidAndSealedSessionLookupSemantics() throws Exception {
        var stream = new FakeStream();
        var sessions = new HashMap<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>>();
        var firstStreamSessions = new HashMap<RoutingId, ZLinkStreamRuntime.SessionState>();
        var secondStreamSessions = new HashMap<RoutingId, ZLinkStreamRuntime.SessionState>();
        sessions.put("stream", firstStreamSessions);
        sessions.put("second", secondStreamSessions);
        var stateLane = new ZLinkStateLane();
        var runtime =
                startDeterministic(stream, new AtomicLong(), ignored -> {}, stateLane, sessions);

        stream.enqueue(PEER_A, frame("command44-lookup", "{}"));
        awaitCondition(() -> firstStreamSessions.containsKey(PEER_A), "Session was not registered");
        var state = firstStreamSessions.get(PEER_A);
        secondStreamSessions.put(PEER_A, state);

        var actor = new ZLinkBackendActorRef(RoutingId.from("actor-node"), "route-actor", 1);
        var route =
                sessionAbort(
                        sessionSeal(
                                new ZLinkServiceM6BWireCodec.RelocationIdentity(26, 44),
                                actor,
                                PEER_A,
                                1));
        try {
            var duplicateFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.handleSessionRelocationRoute(
                                                    route.coordinator().nodeRid(), route)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    "command 44 requires one exact local Session",
                    duplicateFailure.getCause().getMessage());

            assertTrue(state.serials().sealAdmission());
            stateLane.awaitTurn(() -> firstStreamSessions.remove(PEER_A));
            var sealedFailure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    runtime.handleSessionRelocationRoute(
                                                    route.coordinator().nodeRid(), route)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    "command 44 requires one exact local Session",
                    sealedFailure.getCause().getMessage());
        } finally {
            stateLane.awaitTurn(
                    () -> {
                        firstStreamSessions.remove(PEER_A);
                        secondStreamSessions.remove(PEER_A);
                        return null;
                    });
        }
    }

    @Test
    void firstPacketKeepsItsPermitWhileConnectedLifecycleIsBlocked() throws Exception {
        var stream = new FakeStream();
        var connectedGate = new CompletableFuture<Void>();
        var connectedEntered = new CompletableFuture<Void>();
        TestSession.connectedGate = connectedGate;
        TestSession.connectedEntered = connectedEntered;
        var runtime = startDeterministic(stream, new AtomicLong());

        try {
            stream.manualReady = true;
            stream.enqueue(PEER_A, frame("first", "{}"));
            stream.awaitReaderProgress();
            assertTrue(TestSession.created.isEmpty());
            assertEquals(
                    1, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            var session = awaitSession();
            connectedEntered.get(5, TimeUnit.SECONDS);
            awaitCondition(
                    () ->
                            lastRegistration
                                            .applicationJobQueue()
                                            .snapshot()
                                            .queuedApplicationJobs()
                                    == 1,
                    "the first packet must remain queued while onConnected is blocked");
            assertTrue(lastRegistration.applicationJobQueue().snapshot().permitsInUse() >= 1);
            assertEquals(0, session.dispatchCount.get());

            var closing = runtime.closeAsync().toCompletableFuture();
            assertFalse(closing.isDone());
            assertTrue(lastRegistration.applicationJobQueue().snapshot().permitsInUse() >= 1);
            connectedGate.complete(null);
            closing.get(5, TimeUnit.SECONDS);
            awaitCondition(
                    () -> lastRegistration.applicationJobQueue().snapshot().permitsInUse() == 0,
                    "closing the host must return the packet permit exactly once");
            assertEquals(
                    0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        } finally {
            connectedGate.complete(null);
        }
    }

    @Test
    void connectionReadyBeforeFirstPacketKeepsPacketPermit() throws Exception {
        var stream = new FakeStream();
        var connectedGate = new CompletableFuture<Void>();
        var connectedEntered = new CompletableFuture<Void>();
        var permitsAtHandlerEntry = new AtomicLong(-1);
        TestSession.connectedGate = connectedGate;
        TestSession.connectedEntered = connectedEntered;
        TestSession.connectionOrderProbe =
                event -> {
                    if (event.equals("packet-handler")) {
                        permitsAtHandlerEntry.set(
                                lastRegistration.applicationJobQueue().snapshot().permitsInUse());
                    }
                };
        var runtime = startDeterministic(stream, new AtomicLong());

        try {
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            stream.enqueue(PEER_A, frame("first", "{}"));
            var session = awaitSession();
            connectedEntered.get(5, TimeUnit.SECONDS);
            awaitCondition(
                    () ->
                            lastRegistration
                                            .applicationJobQueue()
                                            .snapshot()
                                            .queuedApplicationJobs()
                                    == 1,
                    "the first packet must remain queued while onConnected is blocked");
            assertTrue(lastRegistration.applicationJobQueue().snapshot().permitsInUse() >= 1);
            connectedGate.complete(null);
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(0L, permitsAtHandlerEntry.get());
            awaitCondition(
                    () -> lastRegistration.applicationJobQueue().snapshot().permitsInUse() == 0,
                    "the packet permit must be returned after handler entry");
            runtime.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        } finally {
            connectedGate.complete(null);
        }
    }

    @Test
    void onConnectedCompletesBeforeFirstPacketAndReleasesPermitAtHandlerEntry() throws Exception {
        var stream = new FakeStream();
        var connectedGate = new CompletableFuture<Void>();
        var connectedEntered = new CompletableFuture<Void>();
        var order = new CopyOnWriteArrayList<String>();
        var permitsAtHandlerEntry = new AtomicLong(-1);
        TestSession.connectedGate = connectedGate;
        TestSession.connectedEntered = connectedEntered;
        TestSession.connectionOrderProbe =
                event -> {
                    order.add(event);
                    if (event.equals("packet-handler")) {
                        permitsAtHandlerEntry.set(
                                lastRegistration.applicationJobQueue().snapshot().permitsInUse());
                    }
                };
        startDeterministic(stream, new AtomicLong());

        try {
            stream.manualReady = true;
            stream.enqueue(PEER_A, frame("first", "{}"));
            stream.awaitReaderProgress();
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            var session = awaitSession();
            connectedEntered.get(5, TimeUnit.SECONDS);
            awaitCondition(
                    () ->
                            lastRegistration
                                            .applicationJobQueue()
                                            .snapshot()
                                            .queuedApplicationJobs()
                                    == 1,
                    "the first packet must stay queued while onConnected is blocked");
            assertTrue(lastRegistration.applicationJobQueue().snapshot().permitsInUse() >= 1);
            assertEquals(0, session.dispatchCount.get());

            connectedGate.complete(null);
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(
                    List.of("onConnected-enter", "onConnected-complete", "packet-handler"), order);
            assertEquals(0L, permitsAtHandlerEntry.get());
            awaitCondition(
                    () -> lastRegistration.applicationJobQueue().snapshot().permitsInUse() == 0,
                    "the packet permit must be returned at handler entry");
        } finally {
            connectedGate.complete(null);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void udpStartupConfiguresTokenOptionsBeforeBindingBothEndpoints(boolean explicitFallbackBind) {
        org.junit.jupiter.api.Assumptions.assumeTrue(
                System.getenv("ZLINK_UDP_NATIVE_DIR") != null,
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        String udp = "udp://127.0.0.1:0";
        String udpBound = "udp://" + ConnectTokenFixture.SPOT;
        String fallback = "tls://127.0.0.1:40002";
        byte[] key = ConnectTokenFixture.key((byte) 10);
        byte[] previous = ConnectTokenFixture.key((byte) 11);
        var tokens = ConnectTokenFixture.options(key, previous, ConnectTokenFixture.SPOT);
        var callOrder = new ArrayList<String>();
        var transferred = new ArrayList<byte[]>();
        var stream =
                new FakeStream() {
                    @Override
                    public void configureUdp(
                            byte[] current, byte[] previousKey, long protocol, String address) {
                        assertArrayEquals(key, current);
                        assertArrayEquals(previous, previousKey);
                        assertEquals(ConnectTokenFixture.PROTOCOL, protocol);
                        assertEquals(ConnectTokenFixture.SPOT, address);
                        transferred.add(current);
                        transferred.add(previousKey);
                        callOrder.add("configureUdp");
                    }

                    @Override
                    public void bind(String endpoint) {
                        callOrder.add(endpoint);
                    }

                    @Override
                    public String lastEndpoint() {
                        return callOrder.getLast().equals(udp) ? udpBound : fallback;
                    }
                };
        var options = new DefaultZLinkFrameworkOptions();
        var builder =
                options.addStreamNode("stream")
                        .bind("UDP://127.0.0.1:0")
                        .setTlsServer("certificate.pem", "key.pem")
                        .setFallbackEndpoint("TLS://127.0.0.1:40002")
                        .registerSession(TestSession.class)
                        .authenticationPacketName("Login")
                        .connectTokenVerification(tokens);
        if (explicitFallbackBind) {
            builder.bind(fallback);
            var failure =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkConfigurationException.class,
                            options::validate);
            assertTrue(failure.getMessage().contains("fallback is also an explicit bind"));
            return;
        }
        options.validate();
        var registration = options.registration();
        var runtime = start(stream, registration);
        runtimes.add(runtime);

        assertEquals(List.of("configureUdp", udp, fallback), callOrder);
        assertEquals(
                udpBound, runtime.boundListenerEndpoint(registration.streamNodes().getFirst()));
        for (byte[] copy : transferred) {
            assertArrayEquals(new byte[32], copy);
        }
        assertArrayEquals(key, tokens.key());
        assertArrayEquals(previous, tokens.previousKey());
    }

    @ParameterizedTest
    @CsvSource({"true, false", "false, false", "true, true", "false, true"})
    void udpAndTlsShareTokenConsumption(boolean udpWins, boolean closeLoserBeforeLogin)
            throws Throwable {
        // UDP startup loads the Core issuer, like the other UDP startup tests in this class.
        org.junit.jupiter.api.Assumptions.assumeTrue(
                System.getenv("ZLINK_UDP_NATIVE_DIR") != null,
                "Set ZLINK_UDP_NATIVE_DIR to the directory with the Core UDP issuer");
        byte[] key = ConnectTokenFixture.key((byte) 1);
        var tokenOptions = ConnectTokenFixture.options(key, null, ConnectTokenFixture.SPOT);
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("udp")
                .bind("udp://" + ConnectTokenFixture.SPOT)
                .setFallbackEndpoint("tls://127.0.0.1:40002")
                .setTlsServer("certificate.pem", "key.pem")
                .registerSession(TokenSession.class)
                .authenticationPacketName("Login")
                .connectTokenVerification(tokenOptions);
        options.addStreamNode("tls")
                .bind("tls://127.0.0.1:40003")
                .registerSession(TlsTokenSession.class)
                .authenticationPacketName("Login")
                .connectTokenVerification(tokenOptions);
        options.validate();
        var udp =
                new FakeStream() {
                    @Override
                    public void configureUdp(
                            byte[] current, byte[] previous, long protocol, String address) {}
                };
        var tls = new FakeStream();
        var sockets = List.of(udp, tls).iterator();
        var registration = options.registration();
        var actorSpotNode = newProbeSpotNode(new AtomicInteger());
        var actors =
                new ZLinkActorRuntime(
                        actorSpotNode,
                        Map.of("probe", ProbeFactory.class),
                        Duration.ofSeconds(1),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection());
        try {
            actors.setMeshName(MESH);
            actors.getOrCreateLocalActor(TOKEN_ACTOR.actorId(), ZLinkActor.class)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS)
                    .orElseThrow();
            var runtime =
                    start(
                            new FakeProvider(sockets::next),
                            registration,
                            actors,
                            Map.of(MESH, actorSpotNode));
            runtimes.add(runtime);

            udp.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            tls.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
            assertEquals(2, TestSession.created.size());
            assertTrue(
                    TestSession.created.stream()
                            .allMatch(session -> !((TokenSession) session).verified));

            int winner = udpWins ? 0 : 1;
            int loser = 1 - winner;
            var winnerSession = (TokenSession) TestSession.created.get(winner);
            var loserSession = (TokenSession) TestSession.created.get(loser);
            RoutingId winnerPeer = winnerSession.context().routingId().orElseThrow();
            RoutingId loserPeer = loserSession.context().routingId().orElseThrow();
            if (closeLoserBeforeLogin) {
                var losingSocket = udpWins ? tls : udp;
                losingSocket.errorHandler.handle(
                        loserPeer, MonitorEventType.DISCONNECTED, 0, "closed");
                TestSession.created.get(loser).transportClosed.get(5, TimeUnit.SECONDS);
                loserPeer = RoutingId.from("another-peer");
                losingSocket.errorHandler.handle(
                        loserPeer, MonitorEventType.CONNECTION_READY, 0, "ready");
                loserSession = (TokenSession) TestSession.created.getLast();
            }

            byte[] token =
                    ConnectTokenFixture.issue(
                            key,
                            ConnectTokenFixture.CLIENT,
                            ConnectTokenFixture.SPOT,
                            Instant.now());
            var streamNodes = registration.streamNodes();
            dispatchTokenLogin(runtime, streamNodes.get(winner), winnerPeer, token);
            assertTrue(winnerSession.verified);
            assertTrue(winnerSession.context().actors().find(TOKEN_ACTOR.actorId()).isPresent());

            dispatchTokenLogin(runtime, streamNodes.get(loser), loserPeer, token);
            assertFalse(loserSession.verified, "The other transport accepted the consumed token");
            assertTrue(loserSession.context().actors().find(TOKEN_ACTOR.actorId()).isEmpty());
        } finally {
            try {
                closeRuntimes();
            } finally {
                actors.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void dispatchTokenLogin(
            ZLinkStreamRuntime runtime, StreamNodeRegistration node, RoutingId peer, byte[] token)
            throws Exception {
        var login = new TokenLogin(Base64.getEncoder().encodeToString(token));
        try (Message body = Message.from(new ObjectMapper().writeValueAsBytes(login))) {
            runtime.dispatchToSession(node, peer, ConnectTokenFixture.LOGIN, body)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void unreliableReceiveDropsMismatchedGenerationAndUnknownSlotAndKeepsTheSession()
            throws Exception {
        var stream = new FakeStream();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var runtime = start(stream, 0);
            runtimes.add(runtime);
            stream.enqueue(PEER_A, frame("initial", "{}"));
            var session = TestSession.connected.get(5, TimeUnit.SECONDS);
            var completed = new AtomicInteger();
            stream.enqueuePacket(
                    PEER_A,
                    frame("stale-session", "{}"),
                    completed,
                    new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(1, 1, 2, true));
            var slotted =
                    new ZLinkStreamHeader(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.JSON,
                                    EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                                    Optional.empty(),
                                    "unknown-slot",
                                    Map.of())
                            .withActorSlot(1);
            stream.enqueuePacket(
                    PEER_A,
                    ZLinkStreamFrameCodec.encode(slotted, new byte[] {'{', '}'}),
                    completed,
                    new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(2, 1, 2, true));
            stream.enqueuePacket(
                    PEER_A,
                    frame("unreliable", "{}"),
                    completed,
                    new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(3, 0, 2, true));
            var request =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            ZLinkStreamCodec.JSON,
                            null,
                            Optional.of(5L),
                            "unreliable-request",
                            Map.of());
            stream.enqueuePacket(
                    PEER_A,
                    ZLinkStreamFrameCodec.encode(request, new byte[] {'{', '}'}),
                    completed,
                    new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(4, 0, 2, true));
            awaitCondition(() -> completed.get() == 4, "UDP records were not released");
            assertEquals(List.of("initial", "unreliable"), session.packetNames);
            assertFalse(session.transportClosed.isDone());
            var drops =
                    metrics.samples.stream()
                            .filter(
                                    sample ->
                                            sample.name().equals("zlink.stream.unreliable.dropped"))
                            .toList();
            assertEquals(3.0, drops.stream().mapToDouble(sample -> sample.value()).sum());
            assertEquals(
                    List.of("invalid_kind", "stale_binding", "stale_binding"),
                    drops.stream().map(sample -> sample.tags().get("reason")).sorted().toList());
        }
    }

    @Test
    void unreliableSendDropsReservedNamesBeforeApplicationDispatch() throws Exception {
        var stream = new FakeStream();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var runtime =
                    start(
                            stream,
                            0,
                            65536,
                            registration ->
                                    registration
                                            .streamNodes()
                                            .getFirst()
                                            .authenticationPacketName("Login"));
            runtimes.add(runtime);
            stream.enqueue(PEER_A, frame("initial", "{}"));
            var session = TestSession.connected.get(5, TimeUnit.SECONDS);
            var completed = new AtomicInteger();
            var info =
                    new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(1, 0, 2, true);
            stream.enqueuePacket(PEER_A, frame("Login", "{}"), completed, info);
            stream.enqueuePacket(
                    PEER_A,
                    frame(ZLinkStreamAdmissionQueueSupport.ENQUEUE_PACKET, "{}"),
                    completed,
                    info);
            stream.enqueuePacket(PEER_A, frame("application", "{}"), completed, info);
            awaitCondition(() -> completed.get() == 3, "UDP records were not released");
            assertEquals(List.of("initial", "application"), session.packetNames);
            assertFalse(session.transportClosed.isDone());
            assertEquals(
                    List.of("invalid_kind", "invalid_kind"),
                    metrics.samples.stream()
                            .filter(
                                    sample ->
                                            sample.name().equals("zlink.stream.unreliable.dropped"))
                            .map(sample -> sample.tags().get("reason"))
                            .toList());
        }
    }

    private static byte[] unreliableFrame(
            String packetName, int channel, int generation, Integer actorSlot) {
        ZLinkStreamHeader send =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        if (actorSlot != null) {
            send = send.withActorSlot(actorSlot);
        }
        return ZLinkStreamFrameCodec.encode(
                ZLinkStreamHeaderCodec.encode(send.asUnreliable(channel, generation)),
                "{}".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void kindSixOnAByteStreamConnectionGoesToTheSendHandlerAndJudgesTheGeneration()
            throws Exception {
        var stream = new FakeStream();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var runtime = start(stream, 0);
            runtimes.add(runtime);
            stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
            stream.enqueue(PEER_A, frame("initial", "{}"));
            var session = TestSession.connected.get(5, TimeUnit.SECONDS);
            var completed = new AtomicInteger();
            stream.enqueuePacket(PEER_A, unreliableFrame("fresh", 3, 0, null), completed, null);
            // a slot whose generation never arrived: dropped and counted, connection kept
            stream.enqueuePacket(PEER_A, unreliableFrame("unknown-slot", 3, 1, 1), completed, null);
            awaitCondition(() -> completed.get() == 2, "kind 6 records were not released");
            assertEquals(List.of("initial", "fresh"), session.packetNames);
            assertFalse(session.transportClosed.isDone());
            var drops =
                    metrics.samples.stream()
                            .filter(
                                    sample ->
                                            sample.name().equals("zlink.stream.unreliable.dropped"))
                            .toList();
            assertEquals(
                    List.of("stale_binding"),
                    drops.stream().map(sample -> sample.tags().get("reason")).toList());
        }
    }

    @Test
    void kindSixWithTheCorePrefixIsADecodeErrorThatClosesTheConnection() throws Exception {
        var stream = new FakeStream();
        var runtime = start(stream, 0);
        runtimes.add(runtime);
        stream.enqueue(PEER_A, frame("initial", "{}"));
        var session = TestSession.connected.get(5, TimeUnit.SECONDS);
        var completed = new AtomicInteger();
        stream.enqueuePacket(
                PEER_A,
                unreliableFrame("bad", 3, 0, null),
                completed,
                new systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo(1, 0, 3, true));
        awaitCondition(() -> session.transportClosed.isDone(), "kind 6 over UDP did not close");
        assertEquals(List.of("initial"), session.packetNames);
    }

    @Test
    void kindSixWithoutTheCorePrefixOnADatagramRouteIsADecodeError() throws Exception {
        var stream = new FakeStream();
        var runtime = start(stream, 0);
        runtimes.add(runtime);
        stream.routes.put(PEER_A, ZLinkStreamRoute.DATAGRAM);
        stream.enqueue(PEER_A, frame("initial", "{}"));
        var session = TestSession.connected.get(5, TimeUnit.SECONDS);
        stream.enqueuePacket(PEER_A, unreliableFrame("bad", 3, 0, null), new AtomicInteger(), null);
        awaitCondition(
                () -> session.transportClosed.isDone(), "kind 6 on a UDP route did not close");
        assertEquals(List.of("initial"), session.packetNames);
    }

    @Test
    void aConnectionWhoseReadyIsLateDoesNotHoldBackOtherConnectionsAndKeepsItsOrder()
            throws Exception {
        var stream = new FakeStream();
        stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
        stream.routes.put(PEER_B, ZLinkStreamRoute.BYTE_STREAM);
        stream.manualReady = true;
        var runtime = start(stream, 0);
        runtimes.add(runtime);
        stream.enqueue(PEER_A, frame("a1", "{}"));
        stream.enqueue(PEER_A, frame("a2", "{}"));
        stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
        stream.enqueue(PEER_B, frame("b1", "{}"));
        // PEER_B is dispatched at once although PEER_A has not been reported ready.
        awaitCondition(
                () -> TestSession.created.stream().anyMatch(s -> s.packetNames.contains("b1")),
                "the other connection was held back by the late ConnectionReady");
        assertTrue(
                TestSession.created.stream()
                        .noneMatch(
                                s -> s.packetNames.contains("a1") || s.packetNames.contains("a2")),
                "a Session ran before its ConnectionReady");
        assertEquals(1, TestSession.created.size());
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        awaitCondition(
                () ->
                        TestSession.created.stream()
                                .anyMatch(s -> s.packetNames.equals(List.of("a1", "a2"))),
                "PEER_A packets were not dispatched in order after ConnectionReady");
    }

    @Test
    void idleExpiryReleasesAnUnreadySessionWithoutDispatchingItsPackets() throws Exception {
        var stream = new FakeStream();
        var clock = new AtomicLong();
        var ready = new CompletableFuture<Void>();
        stream.routeGates.put(PEER_A, ready);
        var runtime = startDeterministic(stream, clock, b -> b.idleTimeout(Duration.ofSeconds(1)));
        try {
            stream.enqueue(PEER_A, frame("waiting-for-route", "{}"));
            awaitCondition(() -> runtime.sessionContextCount() == 1, "Session was not registered");
            var session = TestSession.created.getFirst();
            // The reader that registered the Session polls again only after it recorded the
            // packet's time, the idle base (04-session/01-stream-session.en.md:292).
            stream.awaitReaderProgress();
            clock.set(Duration.ofSeconds(1).toNanos());
            runLivenessTimers(runtime);
            assertEquals(List.of("disconnected"), session.transportClosed.get(5, TimeUnit.SECONDS));
            assertFalse(TestSession.connected.isDone());
            assertTrue(session.packetNames.isEmpty());
            assertFalse(ready.isDone(), "liveness completed the backend's ready signal");
        } finally {
            ready.complete(null);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completedRouteClosingCannotRunOnConnected(boolean routeReported) throws Exception {
        Map<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>> sessions = new HashMap<>();
        var stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Boolean> routeReady(
                            RoutingId rid, CompletionStage<Void> sessionClosing) {
                        sessions.get("stream").get(rid).serials().sealAdmission();
                        sessionClosing.toCompletableFuture().complete(null);
                        return sessionClosing.thenApply(ignored -> routeReported);
                    }
                };
        var lane = new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane();
        startDeterministic(stream, new AtomicLong(), ignored -> {}, lane, sessions);

        try {
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            sessions.get("stream")
                    .get(PEER_A)
                    .serials()
                    .executeControl(() -> CompletableFuture.completedFuture(null))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertFalse(TestSession.connected.isDone());
        } finally {
            // The injected seal bypasses the normal disconnect callback and registry removal.
            lane.awaitTurn(() -> sessions.get("stream").remove(PEER_A));
        }
    }

    @Test
    void streamAdmissionRetirement() throws Exception {
        try (var monitor = new ZLinkStreamRouteMonitorFixture()) {
            var rid = RoutingId.from(1L);
            FakeStream stream =
                    new FakeStream() {
                        @Override
                        public CompletionStage<Boolean> routeReady(
                                RoutingId peer, CompletionStage<Void> sessionClosing) {
                            return monitor.socket().routeReady(peer, sessionClosing);
                        }
                    };
            var runtime =
                    startDeterministic(stream, new AtomicLong(), b -> b.idleTimeout(Duration.ZERO));

            monitor.deliverDisconnect(rid, stream.errorHandler);
            assertEquals(0, runtime.sessionContextCount());
            var closes = new AtomicInteger();
            stream.enqueueTracked(rid, frame("late", "{}"), closes);
            awaitValue(closes, 1);
            assertTrue(TestSession.created.isEmpty());
            assertFalse(TestSession.connected.isDone());
            assertEquals(0, runtime.sessionContextCount());
        }
    }

    @Test
    void malformedRoutingIdPacketsReuseSessionAndPublicSessionId() throws Exception {
        var stream = new FakeStream();
        var runtime = startDeterministic(stream, new java.util.concurrent.atomic.AtomicLong());
        for (int packet = 0; packet < 8; packet++) {
            dispatchDeterministic(
                    runtime, RoutingId.fromHex("ff000001"), "packet-" + packet, false);
        }
        assertEquals(1, TestSession.created.size());
        var session = TestSession.created.getFirst();
        assertEquals(8, session.dispatchCount.get());
        String sessionId = session.context.sessionId();
        assertEquals("stream:4278190081", sessionId);
        for (int access = 0; access < 8; access++) {
            assertSame(sessionId, session.context.sessionId());
        }
    }

    @Test
    void streamMetricsUseStartupTlsRegistrationInsteadOfEndpointScheme() throws Exception {
        var stream = new FakeStream();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var runtime =
                    start(
                            stream,
                            0,
                            65536,
                            registration ->
                                    registration
                                            .streamNodes()
                                            .getFirst()
                                            .setTlsServer("certificate.pem", "key.pem", false));
            runtimes.add(runtime);
            stream.enqueue(PEER_A, frame("initial", "{}"));
            TestSession.connected.get(5, TimeUnit.SECONDS);
            assertEquals(
                    "tls", metrics.only("zlink.stream.connections.opened").tags().get("transport"));
        }
    }

    @Test
    void heartbeatContractConnectionWithoutInboundClosesAtTimeout() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofSeconds(5).toNanos() - 1);
        runLivenessTimers(runtime);
        assertEquals(0, stream.sessionClosingSends.get());
        clock.incrementAndGet();
        List<String> reasons = new ArrayList<>();
        CountDownLatch heartbeatTimeoutReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(reasons, heartbeatTimeoutReasonRecorded::countDown)) {
            runLivenessTimers(runtime);
            // Await reader expiry send (04-session/01-stream-session.en.md:289).
            assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
            assertEquals(1, stream.sessionClosingSends.get());
            assertTrue(heartbeatTimeoutReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("heartbeat_timeout"), reasons);
        }
    }

    @Test
    void heartbeatExpiryIsRenewedByTheSixtySixthFrameAcrossTwoConnections() throws Exception {
        FakeStream stream = new FakeStream();
        stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
        stream.routes.put(PEER_B, ZLinkStreamRoute.BYTE_STREAM);
        var clock = new AtomicLong();
        ZLinkStreamRuntime runtime =
                startDeterministic(
                        stream,
                        clock,
                        builder -> builder.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(5)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
        assertEquals(2, runtime.sessionContextCount());
        clock.set(Duration.ofSeconds(5).toNanos() - 1);
        runLivenessTimers(runtime);

        CountDownLatch firstReceive = new CountDownLatch(1);
        CountDownLatch releaseFirstReceive = new CountDownLatch(1);
        CountDownLatch sixtySixthReceive = new CountDownLatch(1);
        CountDownLatch releaseSixtySixthReceive = new CountDownLatch(1);
        CountDownLatch emptyAfterHeartbeat = new CountDownLatch(1);
        stream.receiveAttemptObserver =
                attempt -> {
                    if (attempt == 1) {
                        firstReceive.countDown();
                        awaitReceiveGate(releaseFirstReceive);
                    } else if (attempt == 66) {
                        sixtySixthReceive.countDown();
                        awaitReceiveGate(releaseSixtySixthReceive);
                    }
                };
        List<String> closeReasons = new java.util.concurrent.CopyOnWriteArrayList<>();
        try (AutoCloseable ignored = installClosedMetricSink(closeReasons)) {
            clock.set(Duration.ofSeconds(5).toNanos());
            stream.enqueue(PEER_B, controlFrame(HEARTBEAT_PONG));
            assertTrue(firstReceive.await(4, TimeUnit.SECONDS));
            for (int index = 1; index < 65; index++) {
                stream.enqueue(PEER_B, controlFrame(HEARTBEAT_PONG));
            }
            stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PONG));
            fireLivenessTimers(runtime);
            releaseFirstReceive.countDown();
            assertTrue(sixtySixthReceive.await(4, TimeUnit.SECONDS));
            assertEquals(List.of(), stream.sessionClosingPeers);
            assertFalse(stream.received.isEmpty(), "the receive socket must remain nonempty");
            assertEquals(65, stream.successfulReceives.get());
            stream.emptyReceiveObserver = started -> emptyAfterHeartbeat.countDown();
            releaseSixtySixthReceive.countDown();
            assertTrue(emptyAfterHeartbeat.await(4, TimeUnit.SECONDS));
            // Both recv and waitForReadable report an empty result before expiry confirmation.
            stream.awaitReaderProgress();
            assertEquals(List.of(), stream.sessionClosingPeers);
            assertEquals(List.of(), closeReasons);
        } finally {
            releaseFirstReceive.countDown();
            releaseSixtySixthReceive.countDown();
            stream.receiveAttemptObserver = ignoredAttempt -> {};
        }
    }

    @Test
    void heartbeatExpiryClosesAtFrameOneHundredTwentyEightAndKeepsTheActiveSession()
            throws Exception {
        FakeStream stream = new FakeStream();
        stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
        stream.routes.put(PEER_B, ZLinkStreamRoute.BYTE_STREAM);
        var clock = new AtomicLong();
        ZLinkStreamRuntime runtime =
                startDeterministic(
                        stream,
                        clock,
                        builder -> builder.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(5)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
        assertEquals(2, runtime.sessionContextCount());
        clock.set(Duration.ofSeconds(5).toNanos() - 1);
        runLivenessTimers(runtime);

        CountDownLatch firstReceive = new CountDownLatch(1);
        CountDownLatch releaseFirstReceive = new CountDownLatch(1);
        CountDownLatch beforeLimit = new CountDownLatch(1);
        CountDownLatch releaseLimit = new CountDownLatch(1);
        CountDownLatch oneHundredTwentyNinthReceive = new CountDownLatch(1);
        CountDownLatch releaseOneHundredTwentyNinthReceive = new CountDownLatch(1);
        stream.receiveAttemptObserver =
                attempt -> {
                    if (attempt == 1) {
                        firstReceive.countDown();
                        awaitReceiveGate(releaseFirstReceive);
                    } else if (attempt == 128) {
                        beforeLimit.countDown();
                        awaitReceiveGate(releaseLimit);
                    } else if (attempt == 129) {
                        oneHundredTwentyNinthReceive.countDown();
                        awaitReceiveGate(releaseOneHundredTwentyNinthReceive);
                    }
                };
        List<String> closeReasons = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            clock.set(Duration.ofSeconds(5).toNanos());
            stream.enqueue(PEER_B, controlFrame(HEARTBEAT_PONG));
            assertTrue(firstReceive.await(4, TimeUnit.SECONDS));
            for (int index = 1; index < 129; index++) {
                stream.enqueue(PEER_B, controlFrame(HEARTBEAT_PONG));
            }
            fireLivenessTimers(runtime);
            releaseFirstReceive.countDown();
            assertTrue(beforeLimit.await(4, TimeUnit.SECONDS));
            assertEquals(127, stream.successfulReceives.get());
            assertEquals(List.of(), stream.sessionClosingPeers);
            assertEquals(List.of(), closeReasons);
            releaseLimit.countDown();
            assertTrue(oneHundredTwentyNinthReceive.await(4, TimeUnit.SECONDS));
            assertFalse(stream.received.isEmpty(), "the receive socket must remain nonempty");
            assertEquals(0L, closeReasonRecorded.getCount());
            assertEquals(List.of(PEER_A), stream.sessionClosingPeers);
            assertEquals(List.of("heartbeat_timeout"), closeReasons);
            assertEquals(128, stream.successfulReceives.get());
            assertEquals(1, stream.received.size(), "the 129th frame must remain unconsumed");
            assertEquals(1, stream.sessionClosingSends.get());
        } finally {
            releaseFirstReceive.countDown();
            releaseLimit.countDown();
            releaseOneHundredTwentyNinthReceive.countDown();
            stream.receiveAttemptObserver = ignoredAttempt -> {};
        }
    }

    @Test
    void heartbeatExpiryIsConfirmedByAnEmptyReceiveBeforeTheFrameLimit() throws Exception {
        FakeStream stream = new FakeStream();
        stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
        var clock = new AtomicLong();
        ZLinkStreamRuntime runtime =
                startDeterministic(
                        stream,
                        clock,
                        builder -> builder.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(5)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        assertEquals(1, runtime.sessionContextCount());
        long deadline = Duration.ofSeconds(5).toNanos();
        var emptyAfterExpiry = new AtomicBoolean();
        var emptyAtClose = new AtomicBoolean();
        stream.readinessClock = clock::get;
        stream.emptyReceiveObserver =
                started -> {
                    if (started >= deadline) emptyAfterExpiry.set(true);
                };

        List<String> closeReasons = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(
                        closeReasons,
                        () -> {
                            emptyAtClose.set(emptyAfterExpiry.get());
                            closeReasonRecorded.countDown();
                        })) {
            clock.set(deadline);
            runLivenessTimers(runtime);
            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertTrue(emptyAtClose.get(), "closure preceded the first empty poll after expiry");
            assertEquals(List.of(PEER_A), stream.sessionClosingPeers);
            assertEquals(List.of("heartbeat_timeout"), closeReasons);
            assertEquals(0, stream.successfulReceives.get());
        }
    }

    @Test
    void heartbeatTrafficDoesNotExtendApplicationIdleTimeout() throws Exception {
        FakeStream stream = new FakeStream();
        stream.routes.put(PEER_A, ZLinkStreamRoute.BYTE_STREAM);
        var clock = new AtomicLong();
        ZLinkStreamRuntime runtime =
                startDeterministic(
                        stream,
                        clock,
                        builder ->
                                builder.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(10))
                                        .idleTimeout(Duration.ofSeconds(5)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        assertEquals(1, runtime.sessionContextCount());

        for (int second = 1; second < 5; second++) {
            clock.set(Duration.ofSeconds(second).toNanos());
            dispatchDeterministic(runtime, HEARTBEAT_PONG, true);
            runLivenessTimers(runtime);
            assertEquals(0, stream.sessionClosingSends.get());
        }
        assertTrue(stream.heartbeatPingPeers.contains(PEER_A));
        clock.set(Duration.ofSeconds(5).toNanos());
        dispatchDeterministic(runtime, HEARTBEAT_PONG, true);

        List<String> closeReasons = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            runLivenessTimers(runtime);
            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("idle_timeout"), closeReasons);
            assertEquals(List.of(PEER_A), stream.sessionClosingPeers);
            assertTrue(stream.heartbeatPingPeers.size() >= 4);
        }
    }

    private static void awaitReceiveGate(CountDownLatch release) {
        try {
            if (!release.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("STREAM receive gate was not released");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("STREAM receive gate was interrupted", interrupted);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"application", "pong"})
    void heartbeatContractAnyInboundExtendsTimeout(String inbound) throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        dispatchDeterministic(runtime, "initial", false);
        for (int index = 1; index <= 3; index++) {
            clock.addAndGet(Duration.ofSeconds(5).toNanos() - 1);
            dispatchDeterministic(
                    runtime,
                    inbound.equals("pong") ? HEARTBEAT_PONG : "activity",
                    inbound.equals("pong"));
            clock.incrementAndGet();
            runLivenessTimers(runtime);
            assertEquals(0, stream.sessionClosingSends.get());
        }
        clock.addAndGet(Duration.ofSeconds(5).toNanos());
        List<String> reasons = new ArrayList<>();
        CountDownLatch closeMetricRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(reasons, closeMetricRecorded::countDown)) {
            runLivenessTimers(runtime);
            assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
            assertTrue(closeMetricRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(1, stream.sessionClosingSends.get());
            assertEquals(List.of("heartbeat_timeout"), reasons);
        }
    }

    @Test
    void heartbeatContractStaggeredConnectionsRetainTheirPhaseAfterLateExecution()
            throws Exception {
        var stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var runtime = startDeterministic(stream, clock);
        var late = RoutingId.fromHex("00000002");
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofMillis(400).toNanos());
        stream.errorHandler.handle(late, MonitorEventType.CONNECTION_READY, 0, "ready");

        clock.set(Duration.ofMillis(999).toNanos());
        runLivenessTimers(runtime);
        assertEquals(List.of(), stream.heartbeatPingPeers);
        clock.set(Duration.ofSeconds(1).toNanos());
        runLivenessTimers(runtime);
        assertEquals(List.of(PEER_A), stream.heartbeatPingPeers);
        clock.set(Duration.ofMillis(1400).toNanos());
        runLivenessTimers(runtime);
        assertEquals(List.of(PEER_A, late), stream.heartbeatPingPeers);

        clock.set(Duration.ofMillis(3250).toNanos());
        runLivenessTimers(runtime);
        runLivenessTimers(runtime);
        assertEquals(2, java.util.Collections.frequency(stream.heartbeatPingPeers, PEER_A));
        clock.set(Duration.ofSeconds(4).toNanos());
        runLivenessTimers(runtime);
        assertEquals(3, java.util.Collections.frequency(stream.heartbeatPingPeers, PEER_A));
    }

    @Test
    void heartbeatContractInboundTimeoutWinsWhenIdleDeadlineCoincides() throws Exception {
        var stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var runtime = startDeterministic(stream, clock, b -> b.idleTimeout(Duration.ofSeconds(5)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofMillis(4999).toNanos());
        runLivenessTimers(runtime);
        assertEquals(0, stream.sessionClosingSends.get());

        clock.set(Duration.ofSeconds(5).toNanos());
        List<String> reasons = new ArrayList<>();
        CountDownLatch coincidentTimeoutReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(reasons, coincidentTimeoutReasonRecorded::countDown)) {
            runLivenessTimers(runtime);
            assertTrue(coincidentTimeoutReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("heartbeat_timeout"), reasons);
        }
    }

    @Test
    void heartbeatContractDisabledActiveTimerStillRepliesToPing() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        stream.deferHeartbeatPongSend = true;
        dispatchDeterministic(runtime, HEARTBEAT_PING, true);
        assertEquals(0, stream.heartbeatPongAsyncAttempted.getCount());
        stream.deferredHeartbeatPong.complete(null);
    }

    @Test
    void heartbeatContractPingsRepeatWithoutPong() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        for (int second = 1; second <= 2; second++) {
            clock.set(Duration.ofSeconds(second).toNanos());
            runLivenessTimers(runtime);
        }
        assertEquals(0, stream.heartbeatPingAttempted.getCount());
        assertEquals(0, stream.sessionClosingSends.get());
    }

    @Test
    void ordinaryReceiveDoesNotPostAnAdditionalStateOwnerTask() throws Exception {
        FakeStream stream = new FakeStream();
        AtomicInteger postedTasks = new AtomicInteger();
        var lane =
                new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(
                        command -> {
                            postedTasks.incrementAndGet();
                            command.run();
                        });
        ZLinkStreamRuntime runtime =
                startDeterministic(
                        stream, new java.util.concurrent.atomic.AtomicLong(), ignored -> {}, lane);
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        postedTasks.set(0);

        dispatchDeterministic(runtime, "ordinary", false);

        assertEquals(
                0,
                postedTasks.get(),
                "an idle receive-state owner must not add a task before the handler queue");
    }

    @Test
    void heartbeatContractConstructionRunsOutsideStateLane() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        TestSession.constructionHook =
                () ->
                        assertNull(
                                systems.zlink.framework.runtime.internal.execution.ZLinkStateLane
                                        .current());
        stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
        dispatchDeterministic(runtime, "initial", false);
    }

    @Test
    void heartbeatContractReadyAndDataPublishOneSession() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        var ready =
                CompletableFuture.runAsync(
                        () ->
                                stream.errorHandler.handle(
                                        PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready"));
        dispatchDeterministic(runtime, "initial", false);
        ready.get(5, TimeUnit.SECONDS);
        TestSession original = TestSession.lastSession.get();
        clock.set(Duration.ofSeconds(4).toNanos());
        dispatchDeterministic(runtime, "activity", false);
        clock.set(Duration.ofSeconds(8).toNanos());
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        runLivenessTimers(runtime);
        assertSame(original, TestSession.lastSession.get());
        assertEquals(0, stream.sessionClosingSends.get());
        clock.set(Duration.ofSeconds(9).toNanos());
        runLivenessTimers(runtime);
        assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
        assertEquals(1, stream.sessionClosingSends.get());
    }

    @Test
    void concurrentSessionAdmissionSharesOneSession() throws Exception {
        assertConcurrentSessionAdmission(false);
    }

    @Test
    void packetCanOwnConcurrentSessionAdmission() throws Exception {
        assertConcurrentSessionAdmission(true);
    }

    private void assertConcurrentSessionAdmission(boolean packetFirst) throws Exception {
        FakeStream stream = new FakeStream();
        var runtime = startDeterministic(stream, new AtomicLong());
        TestSession.recordCreationCallbacks = true;
        raceSessionAdmission(runtime, stream, packetFirst, () -> {});
        var session = TestSession.created.getFirst();
        assertSame(session, TestSession.connected.get(5, TimeUnit.SECONDS));
        assertEquals(List.of("connected", "packet"), session.creationCallbacks);
        assertEquals(List.of("initial"), session.packetNames);
        assertEquals(1, runtime.sessionContextCount());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void concurrentSessionAdmissionSharesCreationFailure(boolean packetFirst) throws Exception {
        var failure = new IllegalStateException("factory failure while admission is pending");
        record Write(ZLinkStreamHeader header, byte[] body) {}
        var writes = new CopyOnWriteArrayList<Write>();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> sendAsync(
                            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
                        writes.add(new Write(header, parts.getFirst().toByteArray()));
                        return super.sendAsync(routingId, header, parts);
                    }

                    @Override
                    public CompletionStage<Void> replyAsync(
                            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
                        writes.add(new Write(header, parts.getFirst().toByteArray()));
                        return super.replyAsync(routingId, header, parts);
                    }
                };
        var runtime =
                startDeterministic(
                        stream,
                        new AtomicLong(),
                        ignored -> {},
                        new ZLinkStateLane(),
                        new HashMap<>(),
                        options ->
                                options.configureDispatch()
                                        .messageFlow(ZLinkMessageFlowLogMode.NORMAL));
        var logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        var failures = new CopyOnWriteArrayList<Throwable>();
        var failureTraces = new CopyOnWriteArrayList<String>();
        var flowLogger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        var logs =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getLevel() == Level.SEVERE
                                && record.getMessage()
                                        .startsWith("STREAM session creation failed")) {
                            failures.add(record.getThrown());
                        } else if (record.getMessage().contains("reason=session_creation_failed")) {
                            failureTraces.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(logs);
        flowLogger.addHandler(logs);
        try {
            raceSessionAdmission(
                    runtime,
                    stream,
                    packetFirst,
                    () -> {
                        throw failure;
                    },
                    () -> {});
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(1, stream.disconnectCalls.get());
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(List.of(failure), failures);
            assertEquals(2, writes.size());
            {
                assertEquals(1, failureTraces.size());
                String trace = failureTraces.getFirst();
                assertTrue(trace.contains("outcome=failed"), trace);
                assertTrue(trace.contains("event_id=zlink.dispatch_error"), trace);
                assertTrue(trace.contains("packet=initial"), trace);
                assertTrue(trace.contains("corr=17"), trace);
                assertTrue(trace.contains("error_type=java.lang.IllegalStateException"), trace);
                assertTrue(trace.contains(failure.getMessage()), trace);
                var reply = writes.getFirst();
                assertEquals(ZLinkStreamMessageKind.ERROR, reply.header().kind());
                assertEquals(Optional.of(17L), reply.header().requestSequence());
                assertEquals(
                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                        ZLinkStreamErrorPayload.decode(reply.body()).frameworkKind());
                assertEquals(
                        "STREAM session creation failed",
                        ZLinkStreamErrorPayload.decode(reply.body()).message());
            }
            var close = writes.getLast();
            assertEquals(ZLinkStreamMessageKind.CONTROL, close.header().kind());
            assertEquals(ZLinkSessionClosingControl.NAME, close.header().packetName());
            assertEquals(ZLinkSessionClosingControl.TRANSPORT_ERROR, close.body()[1]);
            assertFalse(TestSession.connected.isDone());
            assertTrue(TestSession.created.isEmpty());
            assertEquals(0, runtime.sessionContextCount());
            TestSession.constructionHook = null;
            stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
            assertEquals(1, runtime.sessionContextCount());
        } finally {
            logger.removeHandler(logs);
            flowLogger.removeHandler(logs);
        }
    }

    @Test
    void disconnectDuringConcurrentSessionAdmissionDiscardsTheResult() throws Exception {
        FakeStream stream = new FakeStream();
        var runtime = startDeterministic(stream, new AtomicLong());
        raceSessionAdmission(
                runtime,
                stream,
                false,
                () ->
                        stream.errorHandler.handle(
                                PEER_A, MonitorEventType.DISCONNECTED, 0, "closed"));
        assertUnpublishedSession(runtime);
    }

    @Test
    void drainDuringConcurrentSessionAdmissionDiscardsTheResult() throws Exception {
        FakeStream stream = new FakeStream();
        var runtime = startDeterministic(stream, new AtomicLong());
        raceSessionAdmission(runtime, stream, false, runtime::beginDrain);
        assertUnpublishedSession(runtime);
    }

    private static void assertUnpublishedSession(ZLinkStreamRuntime runtime) {
        assertFalse(TestSession.connected.isDone());
        assertEquals(1, TestSession.created.size());
        assertTrue(TestSession.created.getFirst().packetNames.isEmpty());
        assertEquals(0, runtime.sessionContextCount());
    }

    private void raceSessionAdmission(
            ZLinkStreamRuntime runtime, FakeStream stream, boolean packetFirst, Runnable overlap)
            throws Exception {
        raceSessionAdmission(runtime, stream, packetFirst, () -> {}, overlap);
    }

    private void raceSessionAdmission(
            ZLinkStreamRuntime runtime,
            FakeStream stream,
            boolean packetFirst,
            Runnable finishFactory,
            Runnable overlap)
            throws Exception {
        var factoryEntered = new CountDownLatch(1);
        var releaseFactory = new CountDownLatch(1);
        var factoryCalls = new AtomicInteger();
        TestSession.constructionHook =
                () -> {
                    if (factoryCalls.incrementAndGet() == 1) {
                        factoryEntered.countDown();
                        try {
                            assertTrue(releaseFactory.await(5, TimeUnit.SECONDS));
                        } catch (InterruptedException failure) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(failure);
                        }
                    }
                    finishFactory.run();
                };
        var ready =
                new FutureTask<Void>(
                        () ->
                                stream.errorHandler.handle(
                                        PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready"),
                        null);
        var queued = new CountDownLatch(1);
        var packet =
                new FutureTask<Void>(
                        () -> {
                            var header =
                                    new ZLinkStreamHeader(
                                                    ZLinkStreamMessageKind.REQUEST,
                                                    ZLinkStreamCodec.JSON,
                                                    EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                                    Optional.of(17L),
                                                    "initial",
                                                    Map.of())
                                            .withCorrelationId("17");
                            try (var payload =
                                    Message.from("{}".getBytes(StandardCharsets.UTF_8))) {
                                var result =
                                        runtime.dispatchToSession(
                                                lastRegistration.streamNodes().getFirst(),
                                                PEER_A,
                                                header,
                                                payload);
                                queued.countDown();
                                result.toCompletableFuture().get(5, TimeUnit.SECONDS);
                            }
                            return null;
                        });
        try {
            if (packetFirst) {
                Thread.startVirtualThread(packet);
                assertTrue(queued.await(5, TimeUnit.SECONDS));
            }
            Thread.startVirtualThread(ready);
            assertTrue(factoryEntered.await(5, TimeUnit.SECONDS));
            if (!packetFirst) {
                Thread.startVirtualThread(packet);
                assertTrue(queued.await(5, TimeUnit.SECONDS));
            }
            overlap.run();
        } finally {
            releaseFactory.countDown();
        }
        ready.get(5, TimeUnit.SECONDS);
        packet.get(5, TimeUnit.SECONDS);
        assertEquals(1, factoryCalls.get(), "factory calls for the same connection");
    }

    @ParameterizedTest
    @ValueSource(strings = {"ready", "empty", "failure", "turn", "resume"})
    void streamAdmissionDeadline(String result) throws Exception {
        boolean ready = result.equals("ready") || result.equals("resume");
        var stream = new FakeStream();
        stream.manualReady = true;
        var clock = new AtomicLong();
        var runtime =
                startDeterministic(
                        stream,
                        clock,
                        b -> b.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(3)),
                        new ZLinkStateLane(),
                        new HashMap<>(),
                        options ->
                                options.configureInboundDispatch().setMaxQueuedApplicationJobs(2));
        var closes = new AtomicInteger();
        stream.enqueueTracked(PEER_A, frame("one", "{}"), closes);
        stream.enqueueTracked(PEER_A, frame("two", "{}"), closes);
        awaitCondition(
                () ->
                        lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs()
                                == 2);
        assertEquals(2, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        if (ready)
            stream.monitorDrain =
                    () ->
                            stream.errorHandler.handle(
                                    PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        if (result.equals("turn"))
            stream.monitorTurn = () -> clock.addAndGet(Duration.ofSeconds(3).toNanos());
        if (result.equals("failure") || result.equals("resume"))
            stream.monitorDrain =
                    () -> {
                        throw new IllegalStateException("monitor");
                    };
        clock.set(Duration.ofSeconds(8).toNanos());
        runLivenessTimers(runtime);
        if (result.equals("resume")) {
            assertEquals(0, closes.get());
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        }
        if (result.equals("failure")) {
            assertEquals(0, closes.get());
            clock.set(Duration.ofSeconds(11).toNanos() - 1);
            fireLivenessTimers(runtime);
            assertEquals(0, closes.get());
            clock.incrementAndGet();
            fireLivenessTimers(runtime);
        }
        awaitCondition(() -> closes.get() == 2);
        assertEquals(0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        if (ready) {
            assertEquals(1, TestSession.created.size());
            assertEquals(List.of("one", "two"), TestSession.created.getFirst().packetNames);
            assertEquals(0, stream.disconnectCalls.get());
        } else {
            assertEquals(1, stream.disconnectCalls.get());
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            assertTrue(TestSession.created.isEmpty());
        }
    }

    @Test
    void streamAdmissionMonitorProgress() throws Exception {
        record Turn(java.util.function.BooleanSupplier waiting, CompletableFuture<Void> end) {}
        var turns = new java.util.concurrent.ConcurrentHashMap<RoutingId, Turn>();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> drainMonitor(
                            RoutingId id, java.util.function.BooleanSupplier waiting) {
                        var turn = new Turn(waiting, new CompletableFuture<>());
                        turns.put(id, turn);
                        return turn.end();
                    }
                };
        stream.manualReady = true;
        var clock = new AtomicLong();
        var runtime =
                startDeterministic(
                        stream,
                        clock,
                        b -> b.heartbeat(Duration.ofSeconds(1), Duration.ofSeconds(5)));
        var closes = new AtomicInteger();
        stream.enqueueTracked(PEER_A, frame("first", "{}"), closes);
        stream.awaitReaderProgress();
        clock.set(TimeUnit.MILLISECONDS.toNanos(1));
        stream.enqueueTracked(PEER_B, frame("second", "{}"), closes);
        stream.awaitReaderProgress();
        clock.set(TimeUnit.MILLISECONDS.toNanos(5000));
        fireLivenessTimers(runtime);
        assertEquals(java.util.Set.of(PEER_A), turns.keySet());
        clock.set(TimeUnit.MILLISECONDS.toNanos(5001));
        fireLivenessTimers(runtime);
        var a = turns.get(PEER_A);
        var b = turns.get(PEER_B);
        assertTrue(a.waiting().getAsBoolean());
        assertTrue(b.waiting().getAsBoolean());
        var live = RoutingId.from("live");
        stream.errorHandler.handle(live, MonitorEventType.CONNECTION_READY, 0, "ready");
        stream.enqueue(live, frame("other", "{}"));
        stream.enqueue(live, controlFrame(HEARTBEAT_PING));
        assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
        awaitCondition(() -> TestSession.created.getFirst().packetNames.contains("other"));
        clock.set(TimeUnit.MILLISECONDS.toNanos(10000));
        assertFalse(a.waiting().getAsBoolean());
        assertTrue(b.waiting().getAsBoolean());
        a.end().complete(null);
        assertEquals(1, closes.get());
        assertEquals(1, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        clock.set(TimeUnit.MILLISECONDS.toNanos(10001));
        assertFalse(b.waiting().getAsBoolean());
        b.end().complete(null);
        assertEquals(2, closes.get());
        assertEquals(0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        assertEquals(2, stream.disconnectCalls.get());
    }

    @Test
    void streamAdmissionAccounting() throws Exception {
        var stream = new FakeStream();
        stream.manualReady = true;
        startDeterministic(
                stream,
                new AtomicLong(),
                b -> b.authenticationPacketName("Login").maxConcurrentAuthentications(1));
        var closes = new AtomicInteger();
        try (var metrics = ZLinkRuntimeMetricProbe.install()) {
            TestSession.constructionHook =
                    () -> {
                        assertEquals(0, metrics.observable(AUTHENTICATION_IN_FLIGHT, Map.of()));
                        throw new IllegalStateException("construction");
                    };
            for (int n = 1; n <= 2; n++)
                stream.enqueueTracked(
                        PEER_A,
                        authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", n),
                        closes);
            stream.awaitReaderProgress();
            assertEquals(
                    2, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            assertEquals(2, closes.get());
            assertEquals(
                    0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
            assertEquals(0, metrics.observable(AUTHENTICATION_IN_FLIGHT, Map.of()));
            assertEquals(1, stream.sessionClosingSends.get());
            assertEquals(1, stream.disconnectCalls.get());
        }
    }

    @Test
    void streamAdmissionDrain() throws Exception {
        var stream = new FakeStream();
        stream.manualReady = true;
        var runtime = startDeterministic(stream, new AtomicLong());
        stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "closed");
        stream.advanceRetirementWindow();
        var closes = new AtomicInteger();
        stream.enqueueTracked(PEER_A, frame("one", "{}"), closes);
        stream.awaitReaderProgress();
        assertTrue(TestSession.created.isEmpty());
        assertEquals(1, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        runtime.beginDrain();
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        assertEquals(1, closes.get());
        assertEquals(0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
        assertTrue(TestSession.created.isEmpty());
    }

    @Test
    void configuredHeartbeatAndIdleControlLiveness() throws Exception {
        FakeStream heartbeat = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var runtime =
                startDeterministic(
                        heartbeat,
                        clock,
                        b -> b.heartbeat(Duration.ofSeconds(2), Duration.ofSeconds(6)));
        heartbeat.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofSeconds(1).toNanos());
        runLivenessTimers(runtime);
        assertEquals(2, heartbeat.heartbeatPingAttempted.getCount());
        clock.set(Duration.ofSeconds(2).toNanos());
        runLivenessTimers(runtime);
        assertEquals(1, heartbeat.heartbeatPingAttempted.getCount());
        clock.set(Duration.ofMillis(5999).toNanos());
        runLivenessTimers(runtime);
        assertEquals(0, heartbeat.sessionClosingSends.get());
        clock.set(Duration.ofSeconds(6).toNanos());
        List<String> heartbeatReasons = new ArrayList<>();
        CountDownLatch heartbeatReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(heartbeatReasons, heartbeatReasonRecorded::countDown)) {
            runLivenessTimers(runtime);
            assertTrue(heartbeatReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("heartbeat_timeout"), heartbeatReasons);
        }
        FakeStream idle = new FakeStream();
        clock.set(0);
        var idleRuntime =
                startDeterministic(idle, clock, b -> b.idleTimeout(Duration.ofSeconds(3)));
        idle.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofMillis(2999).toNanos());
        dispatchDeterministic(idleRuntime, HEARTBEAT_PONG, true);
        runLivenessTimers(idleRuntime);
        assertEquals(0, idle.sessionClosingSends.get());
        clock.set(Duration.ofSeconds(3).toNanos());
        List<String> idleReasons = new ArrayList<>();
        CountDownLatch idleReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(idleReasons, idleReasonRecorded::countDown)) {
            runLivenessTimers(idleRuntime);
            assertTrue(idleReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("idle_timeout"), idleReasons);
            assertTrue(idle.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void invalidLivenessSettingsAreConfigurationErrorsBeforeStart() {
        var builder = new DefaultZLinkFrameworkOptions().addStreamNode("validation");
        for (long[] pair :
                new long[][] {
                    {0, 5000}, {-1, 5000}, {1000, 0}, {1000, -1}, {1000, 1000}, {1000, 999}
                }) {
            String expected =
                    pair[0] <= 0
                            ? "STREAM heartbeat interval must be positive."
                            : pair[1] <= 0
                                    ? "STREAM heartbeat timeout must be positive."
                                    : "STREAM heartbeat timeout must be greater than interval.";
            var error =
                    assertThrows(
                            systems.zlink.framework.errors.ZLinkConfigurationException.class,
                            () ->
                                    builder.heartbeat(
                                            Duration.ofMillis(pair[0]),
                                            Duration.ofMillis(pair[1])));
            assertEquals(expected, error.getMessage());
        }
        assertEquals(
                "STREAM idle timeout must not be negative.",
                assertThrows(
                                systems.zlink.framework.errors.ZLinkConfigurationException.class,
                                () -> builder.idleTimeout(Duration.ofMillis(-1)))
                        .getMessage());
        assertEquals(builder, builder.idleTimeout(Duration.ZERO));
    }

    @Test
    void largePositiveDurationsDoNotOverflowOrExpireEarly() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        var runtime =
                startDeterministic(
                        stream,
                        clock,
                        builder ->
                                builder.heartbeat(
                                                Duration.ofSeconds(Long.MAX_VALUE - 1),
                                                Duration.ofSeconds(Long.MAX_VALUE))
                                        .idleTimeout(Duration.ofSeconds(Long.MAX_VALUE)));
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        clock.set(Duration.ofSeconds(35).toNanos());
        runLivenessTimers(runtime);
        assertEquals(0, stream.sessionClosingSends.get());
        assertEquals(2, stream.heartbeatPingAttempted.getCount());
    }

    @Test
    void defaultIdleIsDisabledWithHeartbeatTraffic() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime = startDeterministic(stream, clock);
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        for (int second = 1; second <= 35; second++) {
            clock.set(Duration.ofSeconds(second).toNanos());
            dispatchDeterministic(runtime, HEARTBEAT_PONG, true);
            runLivenessTimers(runtime);
            assertEquals(0, stream.sessionClosingSends.get());
        }
    }

    @Test
    void heartbeatContractSlowConstructionPreservesApplicationIdleStart() throws Exception {
        FakeStream stream = new FakeStream();
        var clock = new java.util.concurrent.atomic.AtomicLong();
        ZLinkStreamRuntime runtime =
                startDeterministic(stream, clock, b -> b.idleTimeout(Duration.ofSeconds(30)));
        TestSession.constructionHook = () -> clock.set(Duration.ofSeconds(4).toNanos());
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        for (int second = 4; second <= 28; second += 4) {
            clock.set(Duration.ofSeconds(second).toNanos());
            dispatchDeterministic(runtime, HEARTBEAT_PONG, true);
            runLivenessTimers(runtime);
        }
        clock.set(Duration.ofSeconds(30).toNanos());
        dispatchDeterministic(runtime, HEARTBEAT_PONG, true);
        runLivenessTimers(runtime);
        assertEquals(0, stream.sessionClosingSends.get());
        clock.set(Duration.ofSeconds(34).toNanos());
        dispatchDeterministic(runtime, HEARTBEAT_PONG, true);
        List<String> reasons = new ArrayList<>();
        CountDownLatch applicationIdleReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(reasons, applicationIdleReasonRecorded::countDown)) {
            runLivenessTimers(runtime);
            assertTrue(applicationIdleReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("idle_timeout"), reasons);
        }
    }

    private record LivenessFixture(ManualScheduledExecutor scheduler, FakeStream stream) {}

    private final Map<ZLinkStreamRuntime, LivenessFixture> livenessFixtures = new HashMap<>();

    void fireLivenessTimers(ZLinkStreamRuntime runtime) {
        livenessFixtures.get(runtime).scheduler().runDueCommands();
    }

    private void runLivenessTimers(ZLinkStreamRuntime runtime) throws Exception {
        var stream = livenessFixtures.get(runtime).stream();
        int priorWakes = stream.livenessWakes.get();
        fireLivenessTimers(runtime);
        if (stream.livenessWakes.get() != priorWakes) {
            stream.awaitReaderProgress();
        }
    }

    ZLinkStreamRuntime startDeterministic(
            FakeStream stream, java.util.concurrent.atomic.AtomicLong clock) {
        return startDeterministic(stream, clock, ignored -> {});
    }

    ZLinkStreamRuntime startDeterministic(
            FakeStream stream,
            java.util.concurrent.atomic.AtomicLong clock,
            java.util.function.Consumer<
                            systems.zlink.framework.configuration.ZLinkStreamNodeBuilder>
                    configure) {
        return startDeterministic(
                stream,
                clock,
                configure,
                new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane());
    }

    private ZLinkStreamRuntime startDeterministic(
            FakeStream stream,
            java.util.concurrent.atomic.AtomicLong clock,
            java.util.function.Consumer<
                            systems.zlink.framework.configuration.ZLinkStreamNodeBuilder>
                    configure,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane) {
        return startDeterministic(stream, clock, configure, stateLane, new java.util.HashMap<>());
    }

    private ZLinkStreamRuntime startDeterministic(
            FakeStream stream,
            java.util.concurrent.atomic.AtomicLong clock,
            java.util.function.Consumer<
                            systems.zlink.framework.configuration.ZLinkStreamNodeBuilder>
                    configure,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane,
            Map<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>> sessions) {
        return startDeterministic(stream, clock, configure, stateLane, sessions, ignored -> {});
    }

    private ZLinkStreamRuntime startDeterministic(
            FakeStream stream,
            AtomicLong clock,
            Consumer<systems.zlink.framework.configuration.ZLinkStreamNodeBuilder> configure,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane,
            Map<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>> sessions,
            Consumer<DefaultZLinkFrameworkOptions> configureOptions) {
        var options = new DefaultZLinkFrameworkOptions();
        configureOptions.accept(options);
        var builder =
                options.addStreamNode("stream")
                        .bind("tcp://127.0.0.1:18081")
                        .registerSession(TestSession.class);
        configure.accept(builder);
        var registration = options.registration();
        lastRegistration = registration;
        var scheduler = new ManualScheduledExecutor(clock::get);
        var runtime =
                new ZLinkStreamRuntime(
                                new FakeProvider(stream),
                                new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                                registration,
                                Map.of(),
                                Map.of(),
                                new ZLinkJsonMessageSerializer(),
                                null,
                                ZLinkHandlerActivator.reflection(),
                                null,
                                null,
                                new FakeContext(),
                                false,
                                (ignoredBackend, ignoredKey) ->
                                        (ignoredReady, ignoredShutdown) ->
                                                CompletableFuture.completedFuture(null),
                                clock::get,
                                () -> scheduler,
                                stateLane,
                                sessions)
                        .start();
        livenessFixtures.put(runtime, new LivenessFixture(scheduler, stream));
        runtimes.add(runtime);
        return runtime;
    }

    private void dispatchDeterministic(ZLinkStreamRuntime runtime, String packet, boolean control)
            throws Exception {
        dispatchDeterministic(runtime, PEER_A, packet, control);
    }

    private void dispatchDeterministic(
            ZLinkStreamRuntime runtime, RoutingId peer, String packet, boolean control)
            throws Exception {
        var header =
                new ZLinkStreamHeader(
                        control ? ZLinkStreamMessageKind.CONTROL : ZLinkStreamMessageKind.SEND,
                        control ? ZLinkStreamCodec.RAW : ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packet,
                        Map.of());
        try (Message payload =
                Message.from(control ? new byte[0] : "{}".getBytes(StandardCharsets.UTF_8))) {
            var result =
                    runtime.dispatchToSession(
                            lastRegistration.streamNodes().getFirst(), peer, header, payload);
            if (!control)
                livenessFixtures.get(runtime).stream()
                        .errorHandler
                        .handle(peer, MonitorEventType.CONNECTION_READY, 0, "ready");
            result.toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void receiveThreadRejectsPublicBlockingSubmitAndLaterCompletionStillRuns() throws Exception {
        FakeStream stream = new FakeStream();
        CompletableFuture<Void> admission = new CompletableFuture<>();
        CompletableFuture<Void> checked = new CompletableFuture<>();
        AtomicInteger submissions = new AtomicInteger();
        ZLinkSendCall call =
                () -> {
                    submissions.incrementAndGet();
                    return admission;
                };
        stream.readabilityObserver =
                () -> {
                    try {
                        assertEquals(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                assertThrows(ZLinkFrameworkException.class, call::submit_sync)
                                        .kind());
                        assertEquals(0, submissions.get());
                        checked.complete(null);
                    } catch (Throwable failure) {
                        checked.completeExceptionally(failure);
                    }
                };
        runtimes.add(start(stream, 0));
        try (var completions = new ZLinkServiceOperationRegistry()) {
            try {
                checked.get(3, TimeUnit.SECONDS);
                CompletableFuture<Void> terminal = new CompletableFuture<>();
                ZLinkSendCall following =
                        () ->
                                completions.submit(
                                        UUID.randomUUID(),
                                        Duration.ofSeconds(3),
                                        () -> terminal,
                                        ignored -> {});
                var stage = following.submit().toCompletableFuture();
                terminal.complete(null);
                stage.get(3, TimeUnit.SECONDS);
            } finally {
                admission.complete(null);
            }
        }
    }

    private void closeRuntimes() {
        // Shutdown drains accepted work, including operations deliberately held by the fixture.
        heldOperations.forEach(
                operation ->
                        operation.completeExceptionally(
                                new IllegalStateException("test fixture closed")));
        heldOperations.clear();
        runtimes.forEach(runtime -> runtime.closeAsync().toCompletableFuture().join());
        runtimes.clear();
    }

    @AfterEach
    void resetSessionProbe() {
        closeRuntimes();
        TestSession.holdFirstDispatch = false;
        TestSession.failNextConstruction = false;
        TestSession.constructionHook = null;
        TestSession.onDisconnectedHook = null;
        TestSession.connectedGate = null;
        TestSession.connectedEntered = null;
        TestSession.connectionOrderProbe = null;
        TestSession.dispatchHook = null;
        TestSession.recordCreationCallbacks = false;
        TestSession.replacementMode = ReplacementMode.NONE;
        TestSession.decodeWirePayload = false;
        TestSession.replyOnDispatch = false;
        TestSession.authenticationWork = null;
        TestSession.decodedWirePayload.set(null);
        // Retiring callbacks finish before probes become visible to the next test.
        TestSession.created.clear();
        TestSession.createdCount.set(0);
        TestSession.lastSession.set(null);
        TestSession.connected = new CompletableFuture<>();
        lastRegistration = null;
    }

    @ParameterizedTest
    @ValueSource(strings = {"DISCONNECTED", "transport failure"})
    void reportsTransportCallbacksThroughPublicSessionMethods(String message) throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("initial", "{}"));
        runtimes.add(
                start(
                        stream,
                        0,
                        64 * 1024,
                        registration ->
                                registration
                                        .dispatchOptions()
                                        .messageFlow(ZLinkMessageFlowLogMode.NORMAL)));
        TestSession session = TestSession.connected.get(5, TimeUnit.SECONDS);
        stream.errorHandler.handle(
                PEER_A,
                MonitorEventType.DISCONNECTED.name().equals(message)
                        ? MonitorEventType.DISCONNECTED
                        : null,
                0,
                message);
        List<String> expected =
                Map.of(
                                "DISCONNECTED", List.of("error:DISCONNECTED", "disconnected"),
                                "transport failure",
                                        List.of("error:transport failure", "disconnected"))
                        .get(message);
        assertEquals(expected, session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 3, 4, 5})
    void disconnectedReportsRawReasonOnceWithoutChangingCloseMetrics(int reason) throws Exception {
        FakeStream stream = new FakeStream();
        List<String> closeReasons = new CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (var ignored = installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            runtimes.add(start(stream, 0));
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            TestSession session = TestSession.connected.get(5, TimeUnit.SECONDS);
            stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, reason, "closed");
            assertEquals(
                    List.of("error:closed", "disconnected"),
                    session.transportClosed.get(5, TimeUnit.SECONDS));
            assertEquals(1, session.transportErrors.size());
            ZLinkStreamError error = session.transportErrors.getFirst();
            assertEquals(
                    systems.zlink.framework.streams.ZLinkStreamSessionError.TRANSPORT_ERROR,
                    error.error());
            var observed = error.disconnectReason();
            assertTrue(observed.isPresent(), "UNKNOWN=0 is present too");
            assertEquals(reason, observed.orElseThrow().value());
            // A repeated monitor event must not create a second callback or closed metric.
            stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, reason, "closed");
            runtimes.getLast().closeAsync().toCompletableFuture().join();
            assertEquals(1, session.transportErrors.size());
            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("transport_error"), closeReasons);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {6, 999, -1})
    void disconnectedMapsUnknownReasonToUnknownAndCleansUpSessionOnce(int rawReason)
            throws Exception {
        FakeStream stream = new FakeStream();
        List<String> closeReasons = new CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (var ignored = installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            ZLinkStreamRuntime runtime = start(stream, 0);
            runtimes.add(runtime);
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            TestSession session = TestSession.connected.get(5, TimeUnit.SECONDS);
            stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, rawReason, "closed");
            assertEquals(
                    List.of("error:closed", "disconnected"),
                    session.transportClosed.get(5, TimeUnit.SECONDS));
            assertEquals(1, session.transportErrors.size());
            ZLinkStreamError error = session.transportErrors.getFirst();
            assertEquals(
                    systems.zlink.framework.streams.ZLinkStreamSessionError.TRANSPORT_ERROR,
                    error.error());
            assertTrue(error.disconnectReason().isPresent(), "UNKNOWN=0 is present too");
            assertEquals(
                    systems.zlink.framework.streams.ZLinkDisconnectReason.UNKNOWN,
                    error.disconnectReason().orElseThrow());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (runtime.sessions.values().stream().anyMatch(m -> m.containsKey(PEER_A))) {
                assertTrue(
                        System.nanoTime() < deadline,
                        "session must be unregistered after unknown disconnect reason");
                Thread.sleep(10);
            }
            // A repeated monitor event must not create a second callback or closed metric.
            stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, rawReason, "closed");
            runtime.closeAsync().toCompletableFuture().join();
            assertEquals(1, session.transportErrors.size());
            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("transport_error"), closeReasons);
        }
    }

    @Test
    void nonDisconnectedErrorHasNoDisconnectReason() throws Exception {
        FakeStream stream = new FakeStream();
        List<String> closeReasons = new CopyOnWriteArrayList<>();
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (var ignored = installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            runtimes.add(start(stream, 0));
            stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            TestSession session = TestSession.connected.get(5, TimeUnit.SECONDS);
            stream.errorHandler.handle(PEER_A, null, 4, "protocol failure");
            assertEquals(
                    List.of("error:protocol failure", "disconnected"),
                    session.transportClosed.get(5, TimeUnit.SECONDS));
            var error = session.transportErrors.getFirst();
            assertEquals(Optional.empty(), error.disconnectReason());
            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("protocol_error"), closeReasons);
        }
    }

    @Test
    void disconnectedWithoutSessionDoesNotCreateCallbackOrMetric() throws Exception {
        FakeStream stream = new FakeStream();
        List<String> closeReasons = new CopyOnWriteArrayList<>();
        try (var ignored = installClosedMetricSink(closeReasons)) {
            runtimes.add(start(stream, 0));
            stream.errorHandler.handle(
                    PEER_A, MonitorEventType.DISCONNECTED, 3, "handshake failed");
            runtimes.getLast().closeAsync().toCompletableFuture().join();
            assertEquals(0, TestSession.createdCount.get());
            assertTrue(closeReasons.isEmpty());
        }
    }

    @Test
    void cleanupKeepsSessionProbeUntilRuntimeCallbacksFinish() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("initial", "{}"));
        runtimes.add(start(stream, 0));
        CompletableFuture<TestSession> probe = TestSession.connected;
        TestSession session = probe.get(5, TimeUnit.SECONDS);
        var observed =
                session.transportClosed.thenRun(
                        () ->
                                assertSame(
                                        probe,
                                        TestSession.connected,
                                        "runtime callbacks must finish before the shared probe"
                                                + " resets"));

        resetSessionProbe();

        observed.join();
    }

    @Test
    void transportErrorMessageDoesNotOverrideTypedMonitorEvent() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("initial", "{}"));
        runtimes.add(start(stream, 0));
        TestSession session = TestSession.connected.get(5, TimeUnit.SECONDS);
        stream.errorHandler.handle(PEER_A, null, 0, "DISCONNECTED");
        assertEquals(
                List.of("error:DISCONNECTED", "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void missingRoutingIdWarningDoesNotDelayTheNextRead() throws Exception {
        var logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        var reader = new AtomicReference<Thread>();
        var nextRead = new CompletableFuture<Long>();
        var allowWarningFinish = new CountDownLatch(1);
        var warningThread = new CompletableFuture<Thread>();
        var warningFinished = new CompletableFuture<Long>();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public ZLinkBackendStreamReceived recv() {
                        var packet = super.recv();
                        if (packet != null && packet.routingId().isEmpty()) {
                            reader.set(Thread.currentThread());
                        } else if (packet != null && reader.get() == Thread.currentThread()) {
                            nextRead.complete(System.nanoTime());
                        }
                        return packet;
                    }
                };
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (!record.getMessage().startsWith("STREAM packet did not provide"))
                            return;
                        try {
                            allowWarningFinish.await(5, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        warningFinished.complete(System.nanoTime());
                        warningThread.complete(Thread.currentThread());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        stream.enqueueEmptyParts(null);
        stream.enqueue(PEER_A, frame("packet", "{}"));
        logger.addHandler(handler);
        try (var runtime = start(stream, 0)) {
            // AutoCloseable.close() initiates async shutdown; teardown must await completion.
            runtimes.add(runtime);
            long receivedAt = nextRead.get(5, TimeUnit.SECONDS);
            assertFalse(
                    warningFinished.isDone(),
                    "warning must still be blocked while the next read completes");
            allowWarningFinish.countDown();
            assertEquals(
                    "zlink-process-telemetry", warningThread.get(5, TimeUnit.SECONDS).getName());
            assertTrue(
                    receivedAt < warningFinished.get(5, TimeUnit.SECONDS),
                    "warning completed before the next read");
        } finally {
            allowWarningFinish.countDown();
            logger.removeHandler(handler);
        }
    }

    @Test
    void pullsOneCompletePacketAndPreservesTheSourceRoutingId() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("packet", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(PEER_A, session.context.routingId().orElseThrow());
        assertTrue(stream.successfulReceives.get() >= 1);
        assertTrue(stream.readinessWaits.get() >= 1);
        assertEquals(List.of("packet"), session.packetNames);
    }

    @Test
    void authenticationAdmissionRejectsAnotherSessionBeforeDispatchAndReturnsItsPermit()
            throws Exception {
        var replies = new CopyOnWriteArrayList<AuthenticationReply>();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> replyAsync(
                            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
                        replies.add(
                                new AuthenticationReply(
                                        routingId,
                                        header,
                                        new String(
                                                parts.getFirst().toByteArray(),
                                                StandardCharsets.UTF_8)));
                        return CompletableFuture.completedFuture(null);
                    }
                };
        TestSession.holdFirstDispatch = true;
        try (var metrics = ZLinkRuntimeMetricProbe.install();
                var work = new AuthenticationWork(PEER_B)) {
            TestSession.authenticationWork = work;
            startDeterministic(
                    stream,
                    new java.util.concurrent.atomic.AtomicLong(),
                    builder ->
                            builder.authenticationPacketName("Login")
                                    .maxConcurrentAuthentications(1)
                                    .authenticationRetryDelay(Duration.ofMillis(500)));
            stream.enqueue(PEER_A, authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", 1));
            TestSession first = awaitSession();
            try {
                assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
                AtomicInteger rejectedCloses = new AtomicInteger();
                stream.enqueueTracked(
                        PEER_B,
                        authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", 2),
                        rejectedCloses);
                awaitValue(rejectedCloses, 1);

                assertEquals(
                        1, replies.size(), "the second request must receive the admission error");
                AuthenticationReply reply = replies.getFirst();
                assertEquals(PEER_B, reply.peer());
                assertEquals(ZLinkStreamMessageKind.ERROR, reply.header().kind());
                assertEquals(Optional.of(2L), reply.header().requestSequence());
                assertEquals("500", reply.header().metadata().get("$zlink.admission.retryAfterMs"));
                assertEquals(
                        AUTHENTICATION_FIXTURE_JSON.readTree(
                                "{\"code\":\"unavailable\",\"message\":\"Authentication admission"
                                        + " is full.\"}"),
                        AUTHENTICATION_FIXTURE_JSON.readTree(reply.body()));
                assertEquals(2, TestSession.created.size());
                assertSame(first, TestSession.created.getFirst());
                assertEquals(0, TestSession.created.getLast().dispatchCount.get());
                assertEquals(1, first.dispatchCount.get());
                awaitCondition(
                        () ->
                                lastRegistration.applicationJobQueue().snapshot().permitsInUse()
                                        == 0);
                assertEquals(
                        0,
                        lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
                assertEquals(
                        1,
                        metrics.observable(
                                "zlink.host.authentication_admission.in_flight", Map.of()));
                assertEquals(
                        Map.of(),
                        metrics.only("zlink.host.authentication_admission.rejections").tags());
                assertEquals(0, work.actorLookups.get());
                assertEquals(0, work.actorCreates.get());
                assertEquals(0, work.storeReads.get());
                assertEquals(0, work.storeWrites.get());
                assertTrue(work.actors.localActor("authentication-probe").isEmpty());
                assertTrue(
                        work.store.read(work.key, () -> false).toCompletableFuture().get()
                                instanceof ZLinkStoreReadMissing);

                var responsePeer = RoutingId.from("response-peer");
                var responseCloses = new AtomicInteger();
                stream.enqueueTracked(
                        responsePeer,
                        authenticationFrame(ZLinkStreamMessageKind.RESPONSE, "", 3),
                        responseCloses);
                awaitValue(responseCloses, 1);
                awaitCondition(
                        () ->
                                lastRegistration.applicationJobQueue().snapshot().permitsInUse()
                                        == 0);
                assertEquals(1, replies.size());
                assertEquals(1, metrics.observable(AUTHENTICATION_IN_FLIGHT, Map.of()));
                assertEquals(1, metrics.count(AUTHENTICATION_REJECTIONS));

                first.firstDispatch.complete(null);
                awaitCondition(
                        () ->
                                metrics.observable(
                                                "zlink.host.authentication_admission.in_flight",
                                                Map.of())
                                        == 0);
                var acceptedCloses = new AtomicInteger();
                stream.enqueueTracked(
                        PEER_B,
                        authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", 3),
                        acceptedCloses);
                awaitValue(acceptedCloses, 1);
                assertEquals(1, work.actorLookups.get());
                assertEquals(1, work.actorCreates.get());
                assertEquals(1, work.storeReads.get());
                assertEquals(1, work.storeWrites.get());
                assertTrue(work.actors.localActor("authentication-probe").isPresent());
                assertTrue(
                        work.store.read(work.key, () -> false).toCompletableFuture().get()
                                instanceof ZLinkStoreReadFound);
            } finally {
                first.firstDispatch.complete(null);
            }
        }
    }

    @Test
    void authenticationAdmissionSharesOneLimitAcrossStreamRegistrations() throws Exception {
        var rejection = new CompletableFuture<ZLinkStreamHeader>();
        var first = new FakeStream();
        FakeStream second =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> replyAsync(
                            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
                        rejection.complete(header);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("first")
                .bind("tcp://127.0.0.1:18081")
                .registerSession(TestSession.class)
                .authenticationPacketName("Login")
                .maxConcurrentAuthentications(1);
        options.addStreamNode("second")
                .bind("tcp://127.0.0.1:18082")
                .registerSession(SecondarySession.class)
                .authenticationPacketName("Login")
                .maxConcurrentAuthentications(1);
        options.validate();
        var sockets = List.of(first, second).iterator();
        TestSession.holdFirstDispatch = true;
        runtimes.add(start(new FakeProvider(sockets::next), options.registration()));
        first.enqueue(PEER_A, authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", 1));
        TestSession held = awaitSession();
        try {
            assertTrue(held.dispatchLatch.await(5, TimeUnit.SECONDS));
            second.enqueue(PEER_B, authenticationFrame(ZLinkStreamMessageKind.REQUEST, "Login", 1));
            assertEquals(ZLinkStreamMessageKind.ERROR, rejection.get(5, TimeUnit.SECONDS).kind());
            assertEquals(2, TestSession.created.size());
            assertSame(held, TestSession.created.getFirst());
            assertEquals(0, TestSession.created.getLast().dispatchCount.get());
        } finally {
            TestSession.holdFirstDispatch = false;
            held.firstDispatch.complete(null);
            TestSession.created.forEach(session -> session.firstDispatch.complete(null));
        }
    }

    private static byte[] authenticationFrame(
            ZLinkStreamMessageKind kind, String packetName, long sequence) {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        kind,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        sequence == 0 ? Optional.empty() : Optional.of(sequence),
                        packetName,
                        Map.of());
        return ZLinkStreamFrameCodec.encode(
                ZLinkStreamHeaderCodec.encode(header), "{}".getBytes(StandardCharsets.UTF_8));
    }

    private record AuthenticationReply(RoutingId peer, ZLinkStreamHeader header, String body) {}

    private static final ObjectMapper AUTHENTICATION_FIXTURE_JSON = new ObjectMapper();
    private static final String AUTHENTICATION_IN_FLIGHT =
            "zlink.host.authentication_admission.in_flight";
    private static final String AUTHENTICATION_REJECTIONS =
            "zlink.host.authentication_admission.rejections";

    static Stream<org.junit.jupiter.params.provider.Arguments> authenticationAdmissionScenarios()
            throws Exception {
        JsonNode scenarios =
                AUTHENTICATION_FIXTURE_JSON
                        .readTree(ZLinkWireFiles.conformance("login-admission-v1.json").toFile())
                        .required("serverScenarios");
        // Version 1 contains only stage-one server scenarios. Queue and ticket cases
        // belong to stage two and are outside the scope of this test.
        return StreamSupport.stream(scenarios.spliterator(), false)
                .map(
                        scenario ->
                                org.junit.jupiter.params.provider.Arguments.of(
                                        scenario.required("name").asText(), scenario));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("authenticationAdmissionScenarios")
    void authenticationAdmissionConformsToFixture(String name, JsonNode scenario) throws Exception {
        TestSession.holdFirstDispatch = true;
        TestSession.recordCreationCallbacks = true;
        try (var metrics = ZLinkRuntimeMetricProbe.install()) {
            var driver = new AuthenticationFixtureDriver(scenario, metrics);
            try {
                if (name.equals("over-limit-rejected-before-handler")) {
                    TestSession.authenticationWork =
                            new AuthenticationWork(RoutingId.from("session-b"));
                }
                driver.start();
                for (JsonNode step : scenario.required("steps")) {
                    driver.run(step);
                }
            } finally {
                driver.finish();
                if (TestSession.authenticationWork != null) {
                    TestSession.authenticationWork.close();
                }
            }
        }
    }

    private final class AuthenticationFixtureDriver {
        private final JsonNode scenario;
        private final ZLinkRuntimeMetricProbe metrics;
        private final AtomicLong clock = new AtomicLong();
        private final BlockingAuthenticationExecutor executor =
                new BlockingAuthenticationExecutor();
        private final Map<String, CompletableFuture<Boolean>> applicationTurns = new HashMap<>();
        private final Map<String, TestSession> sessions = new HashMap<>();
        private final Map<RoutingId, Long> permitReservations =
                new java.util.concurrent.ConcurrentHashMap<>();
        private final List<AuthenticationReply> replies = new CopyOnWriteArrayList<>();
        private ZLinkStreamRuntime runtime;
        private FakeStream stream;
        private CompletableFuture<Void> replyAdmission;
        private CompletionStage<Void> shutdown;
        private long leaseReturns;

        AuthenticationFixtureDriver(JsonNode scenario, ZLinkRuntimeMetricProbe metrics) {
            this.scenario = scenario;
            this.metrics = metrics;
        }

        void start() throws Exception {
            JsonNode given = scenario.required("given");
            replyAdmission = new CompletableFuture<>();
            executor.open = true;
            stream =
                    new FakeStream() {
                        @Override
                        public ZLinkBackendStreamReceived recv() {
                            ZLinkBackendStreamReceived packet = super.recv();
                            if (packet != null) {
                                permitReservations.put(
                                        packet.routingId().orElseThrow(),
                                        lastRegistration
                                                .applicationJobQueue()
                                                .snapshot()
                                                .reservedSupplyPermits());
                            }
                            return packet;
                        }

                        @Override
                        public CompletionStage<Void> replyAsync(
                                RoutingId routingId,
                                ZLinkStreamHeader header,
                                List<Message> parts) {
                            var wireHeader =
                                    ZLinkStreamHeaderCodec.decodeOrPlain(
                                            ZLinkStreamHeaderCodec.encode(header));
                            replies.add(
                                    new AuthenticationReply(
                                            routingId,
                                            wireHeader,
                                            new String(
                                                    parts.getFirst().toByteArray(),
                                                    StandardCharsets.UTF_8)));
                            return scenario.required("name")
                                            .asText()
                                            .startsWith("terminal-releases-reply")
                                    ? replyAdmission
                                    : CompletableFuture.completedFuture(null);
                        }
                    };
            runtime =
                    startDeterministic(
                            stream,
                            clock,
                            builder -> {
                                if (!given.required("authenticationPacketName").isNull()) {
                                    builder.authenticationPacketName(
                                            given.required("authenticationPacketName").asText());
                                }
                                if (!given.required("maxConcurrentAuthentications").isNull()) {
                                    builder.maxConcurrentAuthentications(
                                            given.required("maxConcurrentAuthentications").asInt());
                                }
                                builder.authenticationRetryDelay(
                                        Duration.ofMillis(
                                                given.required("authenticationRetryDelayMs")
                                                        .asLong()));
                            },
                            new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(),
                            new HashMap<>(),
                            options -> options.useHandlerExecutor(executor::execute));
            var registration = lastRegistration.streamNodes().getFirst();
            assertEquals(
                    scenario.required("expectedEffectiveLimit").asInt(),
                    registration
                            .authenticationAdmission(given.required("effectiveCpuCores").asInt())
                            .limit());
            sessions.clear();
            for (JsonNode step : scenario.required("steps")) {
                if (!step.required("action").asText().equals("receive")) continue;
                String id = step.required("requestId").asText();
                RoutingId peer = RoutingId.from(step.required("sessionId").asText());
                stream.errorHandler.handle(peer, MonitorEventType.CONNECTION_READY, 0, "ready");
                var session = TestSession.lastSession.get();
                assertEquals(peer, session.context.routingId().orElseThrow());
                awaitCondition(() -> session.creationCallbacks.contains("connected"));
                sessions.put(id, session);
            }
            executor.open = false;
        }

        void run(JsonNode step) throws Exception {
            String id = step.required("requestId").asText();
            JsonNode expected = step.required("expect");
            switch (step.required("action").asText()) {
                case "receive" -> receive(step, id, expected);
                case "handlerStart" -> assertTrue(applicationTurns.get(id).complete(true));
                case "clientTimeout" -> clock.addAndGet(Duration.ofSeconds(1).toNanos());
                case "await" -> {
                    clock.addAndGet(Duration.ofMillis(1).toNanos());
                    runLivenessTimers(runtime);
                }
                case "terminal" -> terminal(step, id, expected);
                default -> throw new AssertionError(step);
            }
            awaitCondition(
                    () -> handlerCalls() == expected.required("handlerCalls").asInt(),
                    "handler call count for " + step);
            // Exclude reserved receive permit (04-session/03-authentication-admission.en.md:38,46).
            var permitSnapshot = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
            awaitCondition(
                    () -> {
                        var snapshot = lastRegistration.applicationJobQueue().snapshot();
                        permitSnapshot.set(snapshot);
                        return snapshot.permitsInUse() - snapshot.reservedSupplyPermits()
                                == expected.required("heldPermits").asInt();
                    },
                    "ingress permit count for " + step);
            // The single stream reader reserves at most one next-receive permit.
            long reserved = permitSnapshot.get().reservedSupplyPermits();
            assertTrue(reserved == 0 || reserved == 1, "reserved supply permits for " + step);
            assertEquals(expected.required("inFlight").asInt(), inFlight(), step::toString);
        }

        private void receive(JsonNode step, String id, JsonNode expected) throws Exception {
            if (shutdown != null) {
                // The fixture probes capacity after shutdown. A closed STREAM socket cannot
                // receive the probe, so submit it to the next runtime epoch.
                shutdown.toCompletableFuture().get(5, TimeUnit.SECONDS);
                runtimes.remove(runtime);
                shutdown = null;
                start();
            }
            RoutingId peer = sessions.get(id).context.routingId().orElseThrow();
            AtomicInteger ownershipReturns = new AtomicInteger();
            String kind = step.required("kind").asText();
            byte[] frame =
                    switch (kind) {
                        case "Request" ->
                                authenticationFrame(
                                        ZLinkStreamMessageKind.REQUEST,
                                        step.required("packetName").asText(),
                                        Long.parseUnsignedLong(
                                                step.required("requestSeq").asText()));
                        case "Send" ->
                                authenticationFrame(
                                        ZLinkStreamMessageKind.SEND,
                                        step.required("packetName").asText(),
                                        0);
                        case "Heartbeat" -> controlFrame(HEARTBEAT_PING);
                        default -> throw new AssertionError(kind);
                    };
            stream.enqueueTracked(peer, frame, ownershipReturns);
            String decision = expected.required("decision").asText();
            if (decision.equals("accepted")) {
                var turn = executor.turns.poll(5, TimeUnit.SECONDS);
                assertTrue(turn != null, "accepted request did not reach the application executor");
                applicationTurns.put(id, turn);
            } else {
                awaitValue(ownershipReturns, 1);
            }
            if (decision.equals("rejected")) {
                var reply = replies.getLast();
                JsonNode error = expected.required("error");
                assertEquals(peer, reply.peer());
                assertEquals(ZLinkStreamMessageKind.ERROR, reply.header().kind());
                assertEquals(error.required("packetName").asText(), reply.header().packetName());
                assertEquals(
                        error.required("requestSeq").asText(),
                        Long.toUnsignedString(reply.header().requestSequence().orElseThrow()));
                assertEquals(
                        error.required("body"), AUTHENTICATION_FIXTURE_JSON.readTree(reply.body()));
                assertEquals(
                        error.required("metadata"),
                        AUTHENTICATION_FIXTURE_JSON.valueToTree(reply.header().metadata()));
                assertEquals(
                        error.required("connectionClosed").asBoolean(),
                        stream.disconnectedPeers.contains(peer));
                assertEquals(
                        expected.required("permitReservations").asLong(),
                        permitReservations.get(peer));
                awaitCondition(
                        () ->
                                lastRegistration.applicationJobQueue().snapshot().permitsInUse()
                                        == 0);
                assertEquals(expected.required("permitReturns").asInt(), ownershipReturns.get());
                assertEquals(
                        expected.required("applicationQueuedJobs").asLong(),
                        lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
                assertEquals(
                        expected.required("handlerCallsForRequest").asInt(),
                        sessions.get(id).dispatchCount.get());
                assertEquals(
                        expected.required("actorCreates").asInt(),
                        TestSession.authenticationWork.actorCreates.get());
                assertEquals(0, TestSession.authenticationWork.actorLookups.get());
                assertEquals(
                        expected.required("storeWrites").asInt(),
                        TestSession.authenticationWork.storeWrites.get());
                assertEquals(0, TestSession.authenticationWork.storeReads.get());
                assertEquals(1, metrics.count(AUTHENTICATION_REJECTIONS));
            } else {
                assertTrue(expected.required("error").isNull());
                assertTrue(replies.stream().noneMatch(reply -> reply.peer().equals(peer)));
            }
        }

        private void terminal(JsonNode step, String id, JsonNode expected) throws Exception {
            TestSession session = sessions.get(id);
            long before = inFlight();
            if (before != 0) {
                switch (step.required("reason").asText()) {
                    case "replySuccess" -> finishReply(session, false);
                    case "replyFailure" -> finishReply(session, true);
                    case "handlerException" ->
                            assertTrue(
                                    session.firstDispatch.completeExceptionally(
                                            new IllegalStateException("test handler failure")));
                    case "cancellation" -> {
                        executor.open = true;
                        stream.errorHandler.handle(
                                session.context.routingId().orElseThrow(),
                                MonitorEventType.DISCONNECTED,
                                0,
                                "closed");
                        assertFalse(session.firstDispatch.isDone());
                    }
                    case "enqueueRejected" -> assertTrue(applicationTurns.get(id).complete(false));
                    case "callbackWithoutReply" -> assertTrue(session.firstDispatch.complete(null));
                    case "shutdown" -> {
                        executor.open = true;
                        runtime.beginDrain();
                        shutdown = runtime.closeAsync();
                    }
                    default -> throw new AssertionError(step);
                }
            } else {
                if (step.required("reason").asText().equals("enqueueRejected")) {
                    assertFalse(applicationTurns.get(id).complete(false));
                }
                session.firstDispatch.complete(null);
                if (step.required("reason").asText().equals("cancellation")) {
                    session.transportClosed.get(5, TimeUnit.SECONDS);
                    executor.open = false;
                }
            }
            awaitCondition(() -> inFlight() == expected.required("inFlight").asInt());
            leaseReturns += before - inFlight();
            assertEquals(expected.required("leaseReturns").asLong(), leaseReturns);
        }

        private void finishReply(TestSession session, boolean failure) throws Exception {
            var context = (ZLinkStreamSessionContextState) session.context;
            CompletionStage<Void> reply =
                    failure
                            ? context.sendErrorReply(
                                    context.currentDispatchHeader().orElseThrow(),
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE, "Test failure."))
                            : context.client().reply(Map.of("ok", true)).submit();
            assertEquals(1, inFlight());
            assertFalse(session.firstDispatch.isDone());
            var sent = replies.getLast();
            assertEquals(
                    failure ? ZLinkStreamMessageKind.ERROR : ZLinkStreamMessageKind.RESPONSE,
                    sent.header().kind());
            assertTrue(sent.header().metadata().isEmpty());
            replyAdmission.complete(null);
            reply.toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertFalse(session.firstDispatch.isDone());
        }

        private long inFlight() {
            return metrics.observable(AUTHENTICATION_IN_FLIGHT, Map.of());
        }

        private int handlerCalls() {
            return TestSession.created.stream()
                    .mapToInt(session -> session.dispatchCount.get())
                    .sum();
        }

        void finish() {
            executor.open = true;
            applicationTurns.values().forEach(turn -> turn.complete(true));
            executor.turns.forEach(turn -> turn.complete(true));
            TestSession.created.forEach(session -> session.firstDispatch.complete(null));
            if (replyAdmission != null) replyAdmission.complete(null);
            if (shutdown != null) shutdown.toCompletableFuture().join();
        }
    }

    private static final class AuthenticationWork implements AutoCloseable {
        private final RoutingId peer;
        private final AtomicInteger actorLookups = new AtomicInteger();
        private final AtomicInteger actorCreates = new AtomicInteger();
        private final AtomicInteger storeReads = new AtomicInteger();
        private final AtomicInteger storeWrites = new AtomicInteger();
        private final ZLinkStoreKey key = new ZLinkStoreKey("authentication-probe");
        private final ZLinkInMemoryLocationRepository store = new ZLinkInMemoryLocationRepository();
        private final ZLinkActorRuntime actors;

        AuthenticationWork(RoutingId peer) {
            this.peer = peer;
            var spot = newProbeSpotNode(actorCreates);
            actors =
                    new ZLinkActorRuntime(
                            spot,
                            Map.of("probe", ProbeFactory.class),
                            Duration.ofSeconds(1),
                            new ZLinkJsonMessageSerializer(),
                            ZLinkHandlerActivator.reflection());
            actors.setMeshName(MESH);
        }

        CompletionStage<Void> run() {
            actorLookups.incrementAndGet();
            return actors.getOrCreateLocalActor(key.value(), ProbeActor.class)
                    .thenCompose(
                            actor -> {
                                assertTrue(actor.isPresent());
                                storeReads.incrementAndGet();
                                return store.read(key, () -> false);
                            })
                    .thenCompose(
                            prior -> {
                                assertTrue(prior instanceof ZLinkStoreReadMissing);
                                storeWrites.incrementAndGet();
                                return store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                key, new byte[] {1}, null))),
                                        () -> false);
                            })
                    .thenAccept(result -> assertTrue(result instanceof ZLinkStoreWriteApplied));
        }

        @Override
        public void close() {
            actors.closeAsync().toCompletableFuture().join();
        }
    }

    private static final class BlockingAuthenticationExecutor {
        private final LinkedBlockingQueue<CompletableFuture<Boolean>> turns =
                new LinkedBlockingQueue<>();
        private volatile boolean open;

        void execute(Runnable command) {
            if (!open) {
                var turn = new CompletableFuture<Boolean>();
                turns.add(turn);
                if (open) turn.complete(true);
                if (!turn.join())
                    throw new RejectedExecutionException("test application enqueue rejection");
            }
            command.run();
        }
    }

    @Test
    void streamRequestFlowRecordsCarrySessionIdentity() throws Exception {
        TestSession.replyOnDispatch = true;
        FakeStream stream = new FakeStream();
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(17L),
                        "packet",
                        Map.of());
        stream.enqueue(
                PEER_A,
                ZLinkStreamFrameCodec.encode(
                        ZLinkStreamHeaderCodec.encode(request),
                        "{}".getBytes(StandardCharsets.UTF_8)));
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        List<String> lines = new CopyOnWriteArrayList<>();
        CountDownLatch replied = new CountDownLatch(1);
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        lines.add(record.getMessage());
                        if (record.getMessage().contains(" phase=replied")) {
                            replied.countDown();
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        boolean parentHandlers = logger.getUseParentHandlers();
        Level level = logger.getLevel();
        logger.addHandler(handler);
        logger.setUseParentHandlers(false);
        logger.setLevel(Level.ALL);
        try {
            ZLinkStreamRuntime runtime =
                    start(
                            stream,
                            0,
                            64 * 1024,
                            registration ->
                                    registration
                                            .dispatchOptions()
                                            .messageFlow(ZLinkMessageFlowLogMode.NORMAL));
            runtimes.add(runtime);
            TestSession session = awaitSession();
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertTrue(replied.await(5, TimeUnit.SECONDS));
            String identity = " session=" + session.context.routingId().orElseThrow().toHex();
            for (String phase : List.of("received", "admitted", "dispatched")) {
                assertTrue(
                        lines.stream()
                                .anyMatch(
                                        line ->
                                                line.contains(" phase=" + phase)
                                                        && line.contains(" surface=stream")
                                                        && line.contains(identity)),
                        () -> "missing session on " + phase + ": " + lines);
            }
            assertTrue(
                    lines.stream()
                            .anyMatch(
                                    line ->
                                            line.contains(" phase=replied")
                                                    && line.contains(" surface=stream")
                                                    && line.contains(identity)),
                    () -> "missing session on reply: " + lines);
        } finally {
            logger.removeHandler(handler);
            logger.setUseParentHandlers(parentHandlers);
            logger.setLevel(level);
        }
    }

    @Test
    void sessionPayloadDecodeUsesTheSerializerMappedByTheWireCodec() throws Exception {
        TestSession.decodeWirePayload = true;
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("custom", ZLinkStreamCodec.PROTOBUF, "wire"));

        ZLinkStreamRuntime runtime = startWithCustomReceiveCodec(stream);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(new WirePayload("CUSTOM"), TestSession.decodedWirePayload.get());
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "absent, $zlink.heartbeat.ping",
        "absent, $zlink.actor.bound",
        "absent, $zlink.actor.unbound",
        "absent, unknown.control",
        "pre-ready, $zlink.heartbeat.ping",
        "pre-ready, $zlink.actor.bound",
        "pre-ready, $zlink.actor.unbound",
        "pre-ready, unknown.control",
        "closing, $zlink.heartbeat.ping",
        "closing, $zlink.actor.bound",
        "closing, $zlink.actor.unbound",
        "closing, unknown.control"
    })
    void issue4345ControlDispatchIsIndependentOfSessionState(String state, String name)
            throws Exception {
        FakeStream stream = new FakeStream();
        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);
        CompletableFuture<Void> constructing = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletableFuture<Void> preparing = null;
        TestSession session = null;
        try {
            if (state.equals("pre-ready")) {
                TestSession.constructionHook =
                        () -> {
                            constructing.complete(null);
                            release.join();
                        };
                preparing =
                        CompletableFuture.runAsync(
                                () ->
                                        stream.errorHandler.handle(
                                                PEER_A,
                                                MonitorEventType.CONNECTION_READY,
                                                0,
                                                "ready"));
                constructing.get(5, TimeUnit.SECONDS);
            } else if (state.equals("closing")) {
                TestSession.holdFirstDispatch = true;
                stream.enqueue(PEER_A, frame("held", "{}"));
                session = awaitSession();
                assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
                stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "closed");
                assertFalse(session.transportClosed.isDone());
            }
            int created = TestSession.createdCount.get();
            stream.enqueue(PEER_A, controlFrame(name));
            if (name.equals(HEARTBEAT_PING)) {
                assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
                assertEquals(List.of(0), stream.heartbeatPongPayloadLengths);
                assertEquals(0, stream.disconnectCalls.get());
            } else {
                assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
                assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            }
            assertEquals(created, TestSession.createdCount.get());
            if (state.equals("absent")) assertNull(TestSession.lastSession.get());
            if (state.equals("pre-ready")) assertFalse(preparing.isDone());
            if (session != null) assertFalse(session.firstDispatch.isDone());
        } finally {
            release.complete(null);
            if (session != null) session.firstDispatch.complete(null);
            if (preparing != null) preparing.get(5, TimeUnit.SECONDS);
        }
        runtime.closeAsync().toCompletableFuture().join();
        runtimes.remove(runtime);
        awaitCondition(
                () ->
                        lastRegistration.applicationJobQueue().snapshot().reservedSupplyPermits()
                                == 0,
                "reserved supply permits remained after the receive loop stopped");
    }

    @Test
    void ownPacketCloseReturnsBeforeTerminalCallback() throws Exception {
        FakeStream stream = new FakeStream();
        stream.disconnectGate = new CompletableFuture<>();
        CompletableFuture<Void> returned = new CompletableFuture<>();
        TestSession.dispatchHook =
                (session, dispatch) ->
                        session.context().close().thenRun(() -> returned.complete(null));
        try {
            stream.enqueue(PEER_A, frame("close", "{}"));
            runtimes.add(start(stream, 0));
            TestSession session = awaitSession();
            returned.get(5, TimeUnit.SECONDS);
            stream.disconnectGate.complete(null);
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(List.of("disconnected"), session.transportClosed.get(5, TimeUnit.SECONDS));
        } finally {
            stream.disconnectGate.complete(null);
            TestSession.dispatchHook = null;
        }
    }

    @ParameterizedTest
    @EnumSource(
            value = ConnectResult.class,
            names = {"NOT_FOUND", "BUSY"})
    void externalClosePreservesTheTransportBoundary(ConnectResult result) throws Exception {
        var failure = new ZlinkConnectException(result);
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public void disconnectPeer(RoutingId routingId) {
                        super.disconnectPeer(routingId);
                        throw failure;
                    }
                };
        stream.enqueue(PEER_A, frame("held", "{}"));
        runtimes.add(start(stream, 0));
        TestSession session = awaitSession();
        var closing = session.context().close().toCompletableFuture();
        if (result == ConnectResult.NOT_FOUND) {
            closing.get(5, TimeUnit.SECONDS);
            session.context().close().toCompletableFuture().get(5, TimeUnit.SECONDS);
        } else {
            var error =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> closing.get(5, TimeUnit.SECONDS));
            assertSame(failure, error.getCause());
        }
        session.transportClosed.get(5, TimeUnit.SECONDS);
        closeRuntimes();
        assertEquals(List.of("disconnected"), session.transportCallbacks);
        assertEquals(List.of(PEER_A), stream.sessionClosingPeers);
        assertEquals(List.of(PEER_A), stream.disconnectedPeers);
        assertEquals(1, stream.disconnectCalls.get());
    }

    @Test
    void externalCloseDisconnectsBeforeHeldPacketReturns() throws Exception {
        TestSession.holdFirstDispatch = true;
        FakeStream stream = new FakeStream();
        stream.disconnectGate = new CompletableFuture<>();
        stream.enqueue(PEER_A, frame("held", "{}"));
        runtimes.add(start(stream, 0));
        TestSession session = awaitSession();
        try {
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            var closing = session.context().close().toCompletableFuture();
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertFalse(closing.isDone());
            stream.disconnectGate.complete(null);
            closing.get(5, TimeUnit.SECONDS);
            assertEquals(List.of(PEER_A), stream.disconnectedPeers);
            assertFalse(session.transportClosed.isDone());
        } finally {
            stream.disconnectGate.complete(null);
            session.firstDispatch.complete(null);
        }
        assertEquals(List.of("disconnected"), session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void controlReturnsItsPermitWhileTheSameSessionApplicationTurnAwaits() throws Exception {
        TestSession.holdFirstDispatch = true;
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("held", "{}"));
        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);
        TestSession session = awaitSession();
        try {
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            awaitCondition(
                    () ->
                            lastRegistration
                                            .applicationJobQueue()
                                            .snapshot()
                                            .reservedSupplyPermits()
                                    == 0);
            assertFalse(session.firstDispatch.isDone());
            stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PING));
            assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
            awaitCondition(
                    () ->
                            lastRegistration
                                            .applicationJobQueue()
                                            .snapshot()
                                            .reservedSupplyPermits()
                                    == 0);
            assertEquals(List.of(0), stream.heartbeatPongPayloadLengths);
            assertEquals(
                    0, lastRegistration.applicationJobQueue().snapshot().queuedApplicationJobs());
            assertFalse(session.firstDispatch.isDone());
            assertEquals(1, session.dispatchCount.get());
        } finally {
            session.firstDispatch.complete(null);
        }
    }

    @Test
    void continuesReceivingAcrossSerializedSessionDispatch() throws Exception {
        TestSession.holdFirstDispatch = true;
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("first", "a"));
        stream.enqueue(PEER_A, frame("second", "b"));

        ZLinkStreamRuntime runtime = start(stream, 1);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        try {
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(1, session.dispatchCount.get());
            assertFalse(session.firstDispatch.isDone());
            awaitValue(stream.successfulReceives, 2);
            assertEquals(0, stream.zeroReadinessWaits.get());
            assertFalse(session.secondDispatchLatch.await(100, TimeUnit.MILLISECONDS));
            assertEquals(1, session.dispatchCount.get());
        } finally {
            session.firstDispatch.complete(null);
        }
        assertTrue(session.secondDispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(2, session.dispatchCount.get());
        assertEquals(List.of("first", "second"), session.packetNames);
    }

    @Test
    void retainsEachPacketOwnerThroughItsHandlerTerminalAndThenProgresses() throws Exception {
        TestSession.holdFirstDispatch = true;
        AtomicInteger ownerCloses = new AtomicInteger();
        FakeStream stream = new FakeStream();
        stream.enqueueTracked(PEER_A, frame("first-retained", "a"), ownerCloses);
        stream.enqueueTracked(PEER_A, frame("second-retained", "b"), ownerCloses);

        ZLinkStreamRuntime runtime = start(stream, 1);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertFalse(session.firstDispatch.isDone());
        assertEquals(0, ownerCloses.get());

        session.firstDispatch.complete(null);
        assertTrue(session.secondDispatchLatch.await(5, TimeUnit.SECONDS));
        awaitValue(ownerCloses, 2);
        assertEquals(List.of("first-retained", "second-retained"), session.packetNames);

        stream.enqueue(PEER_A, frame("after-release", "c"));
        awaitValue(session.dispatchCount, 3);
        assertEquals(
                List.of("first-retained", "second-retained", "after-release"), session.packetNames);
    }

    @Test
    void isolatesMalformedPeerAndContinuesReceivingAnotherPeer() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, ZLinkStreamFrameCodec.encode(new byte[0], new byte[0]));
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("good"), session.packetNames);
        assertTrue(stream.sessionClosingSends.get() >= 1);
    }

    @Test
    void isolatesPeerWithNoMessagePartsAndContinuesReceivingAnotherPeer() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueueEmptyParts(PEER_A);
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(PEER_B, session.context.routingId().orElseThrow());
        assertEquals(List.of("good"), session.packetNames);
        assertTrue(stream.sessionClosingSends.get() >= 1);
    }

    @Test
    void oversizePacketRecordsEmsgsizeAndDisconnectsThePeer() throws Exception {
        FakeStream stream = new FakeStream();
        byte[] oversize = frame("oversize", "x".repeat(512));
        stream.enqueue(PEER_A, oversize);
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0, 256);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("good"), session.packetNames);
        assertEquals(PEER_A, stream.disconnectedPeer.getNow(null));
    }

    @Test
    void heartbeatBackpressureDoesNotIsolateThePeer() throws Exception {
        FakeStream stream = new FakeStream();
        stream.failHeartbeatPongSend = true;
        stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PING));
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(1, TestSession.createdCount.get());
        assertEquals(List.of("good"), session.packetNames);
        assertEquals(0, stream.sessionClosingSends.get());
    }

    @Test
    void ignoredControlsAtDefaultLogLevelDoNotEmitFlowOrLogs() throws Exception {
        RoutingId testPeer = RoutingId.from("ignored-controls-peer");
        FakeStream stream = new FakeStream();
        for (int index = 0; index < 1000; index++) {
            stream.enqueue(testPeer, controlFrame("$zlink.future.control", new byte[] {7, 8, 9}));
        }
        stream.enqueue(testPeer, controlFrame(HEARTBEAT_PING, new byte[] {2, 3}));

        Logger logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        List<String> runtimeLines = new CopyOnWriteArrayList<>();
        Handler runtimeHandler = capturingHandler(runtimeLines, testPeer);
        Level oldRuntimeLevel = logger.getLevel();
        boolean oldRuntimeParents = logger.getUseParentHandlers();
        Logger flowLogger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level oldFlowLevel = flowLogger.getLevel();
        boolean oldFlowParents = flowLogger.getUseParentHandlers();
        List<String> flowLines = new CopyOnWriteArrayList<>();
        Handler flowHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        if (!message.matches(".* session=[^ ]+.*")
                                || message.contains(" session=" + testPeer.toHex())) {
                            flowLines.add(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(runtimeHandler);
        logger.setLevel(Level.INFO);
        logger.setUseParentHandlers(false);
        flowLogger.addHandler(flowHandler);
        flowLogger.setLevel(Level.ALL);
        flowLogger.setUseParentHandlers(false);
        try {
            ZLinkStreamRuntime runtime =
                    start(
                            stream,
                            0,
                            64 * 1024,
                            registration ->
                                    registration
                                            .dispatchOptions()
                                            .messageFlow(ZLinkMessageFlowLogMode.NORMAL));
            runtimes.add(runtime);
            assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
            assertEquals(1001, stream.successfulReceives.get());

            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(List.of(), runtimeLines);
            assertEquals(List.of(), flowLines);
            assertEquals(List.of(0), stream.heartbeatPongPayloadLengths);
        } finally {
            logger.removeHandler(runtimeHandler);
            logger.setLevel(oldRuntimeLevel);
            logger.setUseParentHandlers(oldRuntimeParents);
            flowLogger.removeHandler(flowHandler);
            flowLogger.setLevel(oldFlowLevel);
            flowLogger.setUseParentHandlers(oldFlowParents);
        }
    }

    @Test
    void futureControlsAndUnknownHeartbeatVersionsAreIgnoredAndLogged() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, controlFrame("$zlink.future.control", new byte[] {7, 8, 9}));
        stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PING, new byte[] {2, 3}));
        stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PONG, new byte[] {2}));
        stream.enqueue(PEER_A, controlFrame(ZLinkStreamActorControl.BOUND));
        stream.enqueue(PEER_B, frame("good", "{}"));

        Logger logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        List<String> lines = new CopyOnWriteArrayList<>();
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        lines.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        Level oldLevel = logger.getLevel();
        boolean oldParentHandlers = logger.getUseParentHandlers();
        logger.addHandler(handler);
        logger.setLevel(Level.FINE);
        logger.setUseParentHandlers(false);
        try {
            ZLinkStreamRuntime runtime = start(stream, 0);
            runtimes.add(runtime);

            TestSession session = awaitSession();
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("good"), session.packetNames);
            assertEquals(1, stream.disconnectCalls.get());
            assertEquals(PEER_A, stream.disconnectedPeer.getNow(null));
            assertEquals(1, stream.sessionClosingSends.get());
            assertEquals(List.of(0), stream.heartbeatPongPayloadLengths);
            ZLinkTelemetryTestFence.awaitIdle();
            assertTrue(
                    lines.contains(
                            "Ignored STREAM control name=$zlink.future.control payloadBytes=3"
                                    + " peerSessionRid="
                                    + PEER_A));
            assertTrue(
                    lines.contains(
                            "Ignored STREAM control name="
                                    + HEARTBEAT_PING
                                    + " payloadBytes=2 peerSessionRid="
                                    + PEER_A));
            assertTrue(
                    lines.contains(
                            "Ignored STREAM control name="
                                    + HEARTBEAT_PONG
                                    + " payloadBytes=1 peerSessionRid="
                                    + PEER_A));
        } finally {
            logger.removeHandler(handler);
            logger.setLevel(oldLevel);
            logger.setUseParentHandlers(oldParentHandlers);
        }
    }

    @Test
    void unprefixedUnknownControlAndMalformedControlHeaderIsolateOnlyTheirPeer() throws Exception {
        FakeStream stream = new FakeStream();
        byte[] malformedHeader = controlFrame("$zlink.future.header");
        malformedHeader[6] = 0;
        stream.enqueue(PEER_A, controlFrame("future.control"));
        stream.enqueue(PEER_B, malformedHeader);
        stream.enqueue(RoutingId.from("peer-good"), frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("good"), session.packetNames);
        assertEquals(2, stream.sessionClosingSends.get());
    }

    @Test
    void pendingHeartbeatPongAdmissionDoesNotBlockTheReceiveOwner() throws Exception {
        FakeStream stream = new FakeStream();
        stream.deferHeartbeatPongSend = true;
        stream.enqueue(PEER_A, controlFrame(HEARTBEAT_PING));
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertTrue(stream.heartbeatPongAsyncAttempted.await(5, TimeUnit.SECONDS));
        assertEquals(List.of("good"), session.packetNames);
        assertEquals(0, stream.synchronousHeartbeatPongSends.get());
        assertFalse(stream.deferredHeartbeatPong.isDone());
        stream.deferredHeartbeatPong.complete(null);
    }

    @Test
    void heartbeatTransportFailureDoesNotStopLivenessChecks() throws Exception {
        FakeStream stream = new FakeStream();
        stream.failHeartbeatPingSend = true;
        stream.enqueue(PEER_A, frame("initial", "{}"));

        ZLinkStreamRuntime runtime =
                start(
                        stream,
                        0,
                        64 * 1024,
                        registration ->
                                registration
                                        .streamNodes()
                                        .getFirst()
                                        .heartbeat(Duration.ofMillis(50), Duration.ofSeconds(5)));
        runtimes.add(runtime);

        awaitSession();
        assertTrue(stream.heartbeatPingAttempted.await(5, TimeUnit.SECONDS));
    }

    private static final int DISCONNECT_SHUTDOWN_STRESS_ITERATIONS = 100;
    // Session creation and first dispatch are set-up, not the asserted race; they only need to
    // finish.
    private static final long SETUP_WAIT_SECONDS = 30;

    @org.junit.jupiter.api.RepeatedTest(DISCONNECT_SHUTDOWN_STRESS_ITERATIONS)
    void clientDisposeImmediatelyFollowedByDrainDoesNotSubmitActorUnbound() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(SETUP_WAIT_SECONDS, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();

        stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "DISCONNECTED");
        fixture.runtime().beginDrain();
        fixture.runtime().closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);

        assertEquals(
                List.of("error:DISCONNECTED", "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
        assertTrue(session.context().actors().bound().isEmpty());
        assertEquals(0, stream.actorUnboundSubmissions.get());
    }

    @Test
    void forcedStreamCloseIgnoresRemainingTime() {
        var stream = new FakeStream();
        var forced = new CompletableFuture<Throwable>();
        var runtime =
                start(
                        new FakeProvider(stream),
                        streamRegistration(new DefaultZLinkFrameworkOptions(), 65536),
                        null,
                        forced);
        runtime.beginDrain(ZLinkDrainDeadline.after(Duration.ofSeconds(10)));
        forced.complete(new IllegalStateException("forced"));
        runtime.closeAsync().toCompletableFuture().join();
        assertEquals(List.of(Duration.ZERO, Duration.ZERO), stream.lingers);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void forcedStopDuringSessionClosingSetsZeroLingerBeforeDisconnecting(boolean refused)
            throws Exception {
        var stream = new FakeStream();
        stream.completeClosingControlSend = false;
        var events = new CopyOnWriteArrayList<String>();
        var applied = new AtomicReference<Duration>();
        var appliedAtClose = new AtomicReference<Duration>();
        stream.onSetLingerHook =
                linger -> {
                    events.add("setLinger:" + linger);
                    if (refused && linger.isZero() && !events.contains("sessionClosed")) {
                        throw new IllegalStateException("linger refused");
                    }
                    applied.set(linger);
                };
        stream.onSessionClosingSendHook = () -> events.add("sendSessionClosing");
        stream.onCloseHook =
                () -> {
                    events.add("close");
                    appliedAtClose.set(applied.get());
                };
        stream.enqueue(PEER_A, frame("initial-a", "{}"));
        stream.enqueue(PEER_B, frame("initial-b", "{}"));

        var forced = new CompletableFuture<Throwable>();
        var runtime =
                start(
                        new FakeProvider(stream),
                        streamRegistration(new DefaultZLinkFrameworkOptions(), 65536),
                        null,
                        forced);
        try (AutoCloseable ignored =
                installClosedMetricSink(
                        Collections.synchronizedList(new ArrayList<>()),
                        () -> events.add("sessionClosed"))) {
            awaitValue(TestSession.createdCount, 2);
            for (TestSession session : List.copyOf(TestSession.created)) {
                assertTrue(session.dispatchLatch.await(SETUP_WAIT_SECONDS, TimeUnit.SECONDS));
            }
            runtime.beginDrain(ZLinkDrainDeadline.after(Duration.ofSeconds(10)));
            var closing = runtime.closeAsync().toCompletableFuture();
            awaitValue(stream.sessionClosingSends, 2);
            assertEquals(
                    List.of("setLinger:PT1S", "sendSessionClosing", "sendSessionClosing"), events);

            forced.complete(new IllegalStateException("forced"));
            closing.get(5, TimeUnit.SECONDS);

            assertEquals(
                    List.of(
                            "setLinger:PT1S",
                            "sendSessionClosing",
                            "sendSessionClosing",
                            "setLinger:PT0S",
                            "sessionClosed",
                            "sessionClosed",
                            "setLinger:PT0S",
                            "close"),
                    events);
            assertEquals(Duration.ZERO, appliedAtClose.get());
        } finally {
            stream.closingControlCompletion.complete(null);
            forced.complete(new IllegalStateException("cleanup"));
        }
    }

    @Test
    void streamCloseUsesHostDeadline() throws Exception {
        record Case(
                long deadlineMillis,
                long elapsedAtDisconnectMillis,
                Duration sessionLinger,
                Duration listenerLinger) {}
        for (Case testCase :
                List.of(
                        new Case(2000, 1750, Duration.ofSeconds(1), Duration.ofMillis(250)),
                        new Case(250, 300, Duration.ofMillis(250), Duration.ZERO),
                        new Case(0, 0, Duration.ZERO, Duration.ZERO),
                        new Case(-1, 0, Duration.ZERO, Duration.ZERO))) {
            var stream = new FakeStream();
            var events = new CopyOnWriteArrayList<String>();
            var nowNanos = new AtomicLong(0L);
            stream.onSetLingerHook = linger -> events.add("setLinger:" + linger);
            stream.onSessionClosingSendHook = () -> events.add("sendSessionClosing");
            stream.onCloseHook = () -> events.add("close");
            TestSession.onDisconnectedHook =
                    () -> {
                        events.add("onDisconnected");
                        nowNanos.set(
                                TimeUnit.MILLISECONDS.toNanos(
                                        testCase.elapsedAtDisconnectMillis()));
                    };
            stream.enqueue(PEER_A, frame("initial", "{}"));
            var runtime = start(stream, 0);
            try {
                TestSession session = awaitSession();
                assertTrue(session.dispatchLatch.await(SETUP_WAIT_SECONDS, TimeUnit.SECONDS));
                if (testCase.deadlineMillis() >= 0) {
                    runtime.beginDrain(
                            new ZLinkDrainDeadline(
                                    Instant.EPOCH,
                                    TimeUnit.MILLISECONDS.toNanos(testCase.deadlineMillis()),
                                    nowNanos::get));
                }
                runtime.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);

                List<String> expected = new ArrayList<>();
                expected.add("setLinger:" + testCase.sessionLinger());
                if (testCase.deadlineMillis() >= 0) {
                    expected.add("sendSessionClosing");
                }
                expected.add("onDisconnected");
                expected.add("setLinger:" + testCase.listenerLinger());
                expected.add("close");
                assertEquals(expected, events);
            } finally {
                TestSession.onDisconnectedHook = null;
                TestSession.created.clear();
                TestSession.createdCount.set(0);
                TestSession.lastSession.set(null);
                TestSession.connected = new CompletableFuture<>();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void setLingerFailureDoesNotSkipSessionSocketOrContextCleanup(int failOnCall) throws Exception {
        var firstStream = new FakeStream();
        var secondStream = new FakeStream();
        var attempts = new AtomicInteger();
        firstStream.onSetLingerHook =
                linger -> {
                    if (attempts.incrementAndGet() == failOnCall) {
                        throw new IllegalStateException("linger failure " + failOnCall);
                    }
                };
        firstStream.enqueue(PEER_A, frame("initial", "{}"));
        var queue = new ConcurrentLinkedQueue<>(List.of(firstStream, secondStream));
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("stream-a")
                .bind("tcp://127.0.0.1:18081")
                .registerSession(TestSession.class);
        options.addStreamNode("stream-b")
                .bind("tcp://127.0.0.1:18082")
                .registerSession(SecondaryTestSession.class);
        var context = new FakeContext();
        var runtime =
                new ZLinkStreamRuntime(
                                new FakeProvider(queue::remove),
                                new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                                options.registration(),
                                Map.of(),
                                Map.of(),
                                new ZLinkJsonMessageSerializer(),
                                null,
                                ZLinkHandlerActivator.reflection(),
                                null,
                                null,
                                context,
                                true,
                                (ignoredBackend, ignoredKey) ->
                                        (ignoredReady, ignoredShutdown) ->
                                                CompletableFuture.completedFuture(null))
                        .start(new CompletableFuture<>());
        var logger = java.util.logging.Logger.getLogger(ZLinkStreamRuntime.class.getName());
        var logged = new CompletableFuture<java.util.logging.LogRecord>();
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getThrown() instanceof IllegalStateException thrown
                                && ("linger failure " + failOnCall).equals(thrown.getMessage())) {
                            logged.complete(record);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(handler);
        try {
            TestSession session = awaitSession();
            assertTrue(session.dispatchLatch.await(SETUP_WAIT_SECONDS, TimeUnit.SECONDS));
            runtime.beginDrain(ZLinkDrainDeadline.after(Duration.ofSeconds(10)));
            runtime.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);

            java.util.logging.LogRecord record = logged.get(5, TimeUnit.SECONDS);
            assertEquals(java.util.logging.Level.WARNING, record.getLevel());
            assertTrue(session.transportClosed.get(5, TimeUnit.SECONDS).contains("disconnected"));
            assertEquals(0, runtime.sessionContextCount());
            assertEquals(1, firstStream.closeCalls.get());
            assertEquals(1, secondStream.closeCalls.get());
            assertEquals(
                    List.of(Duration.ofSeconds(1), Duration.ofSeconds(1)), secondStream.lingers);
            assertEquals(1, context.closeCalls.get());
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void drainedCloseUsesServerShutdownMetricReason() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("initial", "{}"));
        List<String> closeReasons = Collections.synchronizedList(new ArrayList<>());
        CountDownLatch closeReasonRecorded = new CountDownLatch(1);
        try (AutoCloseable ignored =
                installClosedMetricSink(closeReasons, closeReasonRecorded::countDown)) {
            ZLinkStreamRuntime runtime = start(stream, 0);
            runtimes.add(runtime);

            TestSession session = awaitSession();
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            runtime.beginDrain();
            runtime.closeAsync().toCompletableFuture().join();

            assertTrue(closeReasonRecorded.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("server_shutdown"), closeReasons);
        }
    }

    @Test
    void sessionConstructionFailureDoesNotStopAnotherPeer() throws Exception {
        TestSession.failNextConstruction = true;
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("first-construction", "{}"));
        stream.enqueue(PEER_B, frame("good", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertEquals(1, TestSession.createdCount.get());
        assertEquals(PEER_B, session.context.routingId().orElseThrow());
        assertEquals(List.of("good"), session.packetNames);
        assertEquals(1, runtime.sessionContextCount());
    }

    @Test
    void drainingDoesNotChargeTheApplicationBudgetForRejectedFrames() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("rejected", "{}"));
        stream.blockFirstReceive();

        ZLinkStreamRuntime runtime = start(stream, 1);
        runtimes.add(runtime);

        assertTrue(stream.firstReceiveEntered.await(5, TimeUnit.SECONDS));
        runtime.beginDrain();
        stream.firstReceiveRelease.countDown();

        assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
        assertEquals(1, stream.sessionClosingSends.get());
        assertNull(TestSession.lastSession.get());
    }

    private enum AdmissionLogPath {
        REPORT_COMPLETION,
        REPORT_TIMER,
        PUSH_COMPLETION
    }

    @ParameterizedTest
    @EnumSource(AdmissionLogPath.class)
    void admissionQueueLogDoesNotBlockProcessing(AdmissionLogPath path) throws Exception {
        var scheduler = new ScheduledThreadPoolExecutor(1);
        var reply = new CompletableFuture<ZLinkAdmissionQueueMessages.NodeReportReply>();
        var reportSubmitted = new CountDownLatch(1);
        var request = admissionReportCall(path, reply, reportSubmitted);
        ZLinkRouteClient route =
                proxy(
                        ZLinkRouteClient.class,
                        (instance, method, args) -> {
                            assertEquals("requestToSpot", method.getName());
                            return request;
                        });
        var options = new DefaultZLinkFrameworkOptions();
        options.addRouteMesh("queue").listen(0).objects().server();
        options.addStreamNode("stream")
                .bind(0)
                .registerSession(TestSession.class)
                .authenticationPacketName("Login")
                .admissionQueueEnabled(true)
                .admissionQueueKey(AdmissionQueueFixture.KEY);
        ZLinkInternalMeshNode mesh =
                proxy(
                        ZLinkInternalMeshNode.class,
                        (instance, method, args) -> {
                            assertEquals("status", method.getName());
                            return new MeshNodeStatus(
                                    MeshNodeState.READY,
                                    PEER_A,
                                    "queue",
                                    "",
                                    1,
                                    1,
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    0,
                                    0);
                        });
        var runtime = runtimeWithScheduler(options, Map.of("queue", mesh), scheduler);
        runtimes.add(runtime);
        String message =
                path == AdmissionLogPath.PUSH_COMPLETION
                        ? "STREAM admission queue push failed"
                        : "STREAM admission queue report failed";
        try (var location =
                        new ZLinkLocationRuntime(
                                ZLinkRegisteredLocationStores.fromUnified(
                                        new ZLinkInMemoryLocationRepository()),
                                Duration.ofSeconds(30),
                                Duration.ofSeconds(5));
                var log = new BlockingStreamLog(Level.FINE, message)) {
            runtime.attachAdmissionQueue(route, location);
            runtime.start();
            assertTrue(reportSubmitted.await(5, TimeUnit.SECONDS));

            CompletableFuture<?> processing;
            if (path == AdmissionLogPath.REPORT_TIMER) {
                var nextTimer = new CompletableFuture<Void>();
                scheduler.execute(() -> nextTimer.complete(null));
                processing = nextTimer;
            } else {
                scheduler.submit(() -> {}).get(5, TimeUnit.SECONDS);
                var deliveries =
                        path == AdmissionLogPath.REPORT_COMPLETION
                                ? Collections.<ZLinkAdmissionQueueMessages.Delivery>singletonList(
                                        null)
                                : List.of(
                                        new ZLinkAdmissionQueueMessages.Delivery(
                                                "stream", "!", "position", 1, 1, null, null));
                processing =
                        CompletableFuture.runAsync(
                                () ->
                                        reply.complete(
                                                new ZLinkAdmissionQueueMessages.NodeReportReply(
                                                        1L, deliveries)));
            }
            log.assertProcessingCompletes(processing);
        }
    }

    private static ZLinkSpotRequestCall admissionReportCall(
            AdmissionLogPath path,
            CompletableFuture<ZLinkAdmissionQueueMessages.NodeReportReply> reply,
            CountDownLatch reportSubmitted) {
        Object stage =
                path == AdmissionLogPath.REPORT_TIMER
                        ? proxy(
                                ZLinkRequestStage.class,
                                (instance, method, args) -> {
                                    assertEquals("handle", method.getName());
                                    throw new RejectedExecutionException("report continuation");
                                })
                        : ZLinkRequestStages.observe(reply, new CompletableFuture<>());
        return proxy(
                ZLinkSpotRequestCall.class,
                (instance, method, args) ->
                        switch (method.getName()) {
                            case "instanceSpot", "inMesh" -> instance;
                            case "submit" -> {
                                reportSubmitted.countDown();
                                yield stage;
                            }
                            default -> throw new AssertionError(method.getName());
                        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shutdownLogDoesNotBlockTeardown(boolean severe) throws Exception {
        var stalled = new AtomicBoolean(true);
        var scheduler =
                new ScheduledThreadPoolExecutor(1) {
                    @Override
                    public boolean isTerminated() {
                        return !stalled.get() && super.isTerminated();
                    }

                    @Override
                    public boolean awaitTermination(long timeout, TimeUnit unit)
                            throws InterruptedException {
                        return !stalled.get() && super.awaitTermination(timeout, unit);
                    }
                };
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("stream").bind(0).registerSession(TestSession.class);
        var runtime = runtimeWithScheduler(options, Map.of(), scheduler).start();
        runtimes.add(runtime);
        var level = severe ? Level.SEVERE : Level.WARNING;
        String message =
                severe
                        ? "STREAM runtime resources did not quiesce; native stream and context"
                                + " remain open"
                        : "STREAM liveness executor did not terminate within the close deadline";
        CompletableFuture<Void> closed;
        try (var log = new BlockingStreamLog(level, message)) {
            closed = runtime.closeAsync().toCompletableFuture();
            try {
                log.assertProcessingCompletes(closed);
            } finally {
                log.release.complete(null);
                try {
                    closed.get(5, TimeUnit.SECONDS);
                } finally {
                    stalled.set(false);
                }
            }
        }
    }

    private static ZLinkStreamRuntime runtimeWithScheduler(
            DefaultZLinkFrameworkOptions options,
            Map<String, ZLinkInternalMeshNode> meshes,
            ScheduledExecutorService scheduler) {
        return new ZLinkStreamRuntime(
                new FakeProvider(new FakeStream()),
                new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                options.registration(),
                Map.of(),
                meshes,
                new ZLinkJsonMessageSerializer(),
                null,
                ZLinkHandlerActivator.reflection(),
                null,
                null,
                new FakeContext(),
                false,
                (backend, key) -> (ready, shutdown) -> CompletableFuture.completedFuture(null),
                System::nanoTime,
                () -> scheduler);
    }

    private static <T> T proxy(Class<T> type, java.lang.reflect.InvocationHandler invocation) {
        return type.cast(
                Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type}, invocation));
    }

    private static final class BlockingStreamLog extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        private final Level previousLevel = logger.getLevel();
        private final Level level;
        private final String message;
        private final CompletableFuture<Thread> entered = new CompletableFuture<>();
        private final CompletableFuture<Void> release = new CompletableFuture<>();

        private BlockingStreamLog(Level level, String message) {
            this.level = level;
            this.message = message;
            logger.setLevel(Level.FINE);
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (level.equals(record.getLevel()) && message.equals(record.getMessage())) {
                entered.complete(Thread.currentThread());
                release.join();
            }
        }

        private void assertProcessingCompletes(CompletableFuture<?> processing) throws Exception {
            Thread publisher = entered.get(5, TimeUnit.SECONDS);
            try {
                processing.get(10, TimeUnit.SECONDS);
            } catch (java.util.concurrent.TimeoutException timeout) {
                throw new AssertionError(
                        "STREAM processing blocked by JUL on " + publisher, timeout);
            }
            assertEquals("zlink-process-telemetry", publisher.getName());
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            release.complete(null);
            logger.removeHandler(this);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void waitsForReceiveLoopQuiescenceBeforeClosingTheStream() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, new byte[0]);
        stream.blockFirstReceiveIgnoringInterrupt();
        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        assertTrue(stream.firstReceiveEntered.await(5, TimeUnit.SECONDS));
        CompletableFuture<Void> close =
                CompletableFuture.runAsync(() -> runtime.closeAsync().toCompletableFuture().join());
        assertThrows(
                java.util.concurrent.TimeoutException.class,
                () -> close.get(2_200, TimeUnit.MILLISECONDS));
        assertEquals(0, stream.closeCalls.get());

        stream.firstReceiveRelease.countDown();
        close.get(5, TimeUnit.SECONDS);
        assertEquals(1, stream.closeCalls.get());
    }

    @Test
    void permitWaitReleasesTheReceiveThreadAndTheGrantResumesReceive() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("after-grant", "{}"));
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureInboundDispatch().setMaxQueuedApplicationJobs(1);
        ZLinkApplicationJobQueue queue = null;
        ZLinkApplicationJobQueue.Permit held = null;
        try {
            ZLinkFrameworkRegistration registration = streamRegistration(options, 64 * 1024);
            queue = registration.applicationJobQueue();
            // Only sources that cannot be paused stop at the job count, so one of them holds it.
            held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                            .toCompletableFuture()
                            .join();
            ZLinkStreamRuntime runtime = start(stream, registration);
            runtimes.add(runtime);
            ZLinkApplicationJobQueue waiting = queue;
            awaitCondition(() -> waiting.snapshot().capacityWaiters() == 1);

            awaitCondition(
                    () -> !anyThreadRuns(ZLinkStreamRuntime.class.getName() + "$StreamReceiveLoop"),
                    "a thread still runs the STREAM receive loop while its permit is pending");
            assertEquals(0, stream.successfulReceives.get());

            held.close();
            held = null;
            TestSession session = awaitSession();
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("after-grant"), session.packetNames);
        } finally {
            if (held != null) {
                held.close();
            }
        }
    }

    @Test
    void closingStreamReceiveOwnerCancelsItsFifoWaitWithoutResuming() throws Exception {
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("after-close", "{}"));
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureInboundDispatch().setMaxQueuedApplicationJobs(1);
        ZLinkFrameworkRegistration registration = streamRegistration(options, 64 * 1024);
        ZLinkApplicationJobQueue queue = registration.applicationJobQueue();
        ZLinkApplicationJobQueue.Permit held =
                queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                        .toCompletableFuture()
                        .join();
        try {
            ZLinkStreamRuntime runtime = start(stream, registration);
            runtimes.add(runtime);
            awaitCondition(() -> queue.snapshot().capacityWaiters() == 1);
            runtime.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            awaitCondition(() -> queue.snapshot().capacityWaiters() == 0);
            held.close();
            try (var next =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS)) {
                assertEquals(0, stream.successfulReceives.get());
                assertEquals(1, queue.snapshot().permitsInUse());
            }
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(0, TestSession.createdCount.get());
        } finally {
            held.close();
        }
    }

    @Test
    void samePeerPacketsKeepOrderWhileAnotherPeerProgresses() throws Exception {
        TestSession.holdFirstDispatch = true;
        FakeStream stream = new FakeStream();
        stream.enqueue(PEER_A, frame("a-first", "{}"));
        stream.enqueue(PEER_A, frame("a-second", "{}"));
        stream.enqueue(PEER_B, frame("b-first", "{}"));

        ZLinkStreamRuntime runtime = start(stream, 0);
        runtimes.add(runtime);

        try {
            awaitCondition(() -> TestSession.created.size() == 2);
            TestSession first = TestSession.created.get(0);
            TestSession second = TestSession.created.get(1);
            assertEquals(PEER_A, first.context.routingId().orElseThrow());
            assertEquals(PEER_B, second.context.routingId().orElseThrow());
            assertTrue(second.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("b-first"), second.packetNames);
            assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("a-first"), first.packetNames);
            assertEquals(2, TestSession.createdCount.get(), "one Session per peer");

            first.firstDispatch.complete(null);
            assertTrue(first.secondDispatchLatch.await(5, TimeUnit.SECONDS));
            assertEquals(List.of("a-first", "a-second"), first.packetNames);
        } finally {
            // Held handlers would keep their Session queues from draining at close.
            TestSession.created.forEach(session -> session.firstDispatch.complete(null));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 10, 100})
    void boundPushDoesNotEnumerateActiveSessionOwners(int sessionCount) throws Exception {
        var visits = new AtomicInteger();
        var sessions =
                new HashMap<RoutingId, ZLinkStreamRuntime.SessionState>() {
                    @Override
                    public java.util.Collection<ZLinkStreamRuntime.SessionState> values() {
                        var values = super.values();
                        return new java.util.AbstractCollection<>() {
                            @Override
                            public java.util.Iterator<ZLinkStreamRuntime.SessionState> iterator() {
                                var iterator = values.iterator();
                                return new java.util.Iterator<>() {
                                    @Override
                                    public boolean hasNext() {
                                        return iterator.hasNext();
                                    }

                                    @Override
                                    public ZLinkStreamRuntime.SessionState next() {
                                        visits.incrementAndGet();
                                        return iterator.next();
                                    }
                                };
                            }

                            @Override
                            public int size() {
                                return values.size();
                            }
                        };
                    }
                };
        var delivered = new ArrayList<RoutingId>();
        var stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        delivered.add(peer);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var fixture =
                startReplacement(
                        stream,
                        new ZLinkStateLane(),
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        System::nanoTime,
                        new HashMap<>(Map.of("stream", sessions)));
        runtimes.add(fixture.runtime());
        var first = awaitSession();
        assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        first.context()
                .actors()
                .bind(new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid()))
                .toCompletableFuture()
                .join();
        for (int index = 1; index < sessionCount; index++) {
            stream.errorHandler.handle(
                    RoutingId.from("bound-push-peer-" + index),
                    MonitorEventType.CONNECTION_READY,
                    0,
                    "ready");
        }
        assertEquals(sessionCount, sessions.size());
        visits.set(0);

        var source = RoutingId.from("actor-node");
        var command =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(source, REPLACEMENT_ACTOR, 7), 2, 3, 4),
                        1);
        try (var part = Message.from("push")) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
            assertTrue(
                    fixture.runtime()
                            .handleBoundSessionSend(source, 2, command, payload, true)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS));
        }
        assertEquals(List.of(PEER_A), delivered);
        assertEquals(0, visits.get(), "command 36 should not visit the Session registry");
    }

    @Test
    void boundPushFollowsCurrentBindingAcrossRebindRelocationAndRetirement() throws Exception {
        var delivered = new ArrayList<RoutingId>();
        var stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        delivered.add(peer);
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var fixture = startReplacement(stream);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var first = awaitSession();
        assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor = bindLocalActor(fixture, first, REPLACEMENT_ACTOR);

        stream.errorHandler.handle(PEER_B, MonitorEventType.CONNECTION_READY, 0, "ready");
        awaitCondition(() -> TestSession.created.size() == 2);
        var second = TestSession.created.getLast();
        bindLocalActor(fixture, second, REPLACEMENT_ACTOR);

        var staleSeal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(6, 1), actor, PEER_A, 1);
        assertFalse(deliverBoundPush(runtime, staleSeal.actor(), 1));
        assertThrows(CompletionException.class, () -> sealResult(runtime, actor, staleSeal));
        assertTrue(deliverBoundPush(runtime, staleSeal.actor(), 2));

        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(6, 2), actor, PEER_B, 2);
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED,
                sealResult(runtime, actor, seal));
        var route =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        seal.relocation(),
                        seal.coordinator(),
                        ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                actor.actorId(), actor.generation()),
                        seal.session(),
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                        seal.actor().authorityOwnerGeneration(),
                        seal.actor().authorityOwnerGeneration() + 1,
                        seal.targetNodeRid(),
                        seal.targetNodeGeneration(),
                        12);
        runtime.handleSessionRelocationRoute(route.targetNodeRid(), route)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var movedRef =
                new ZLinkBackendActorRef(seal.targetNodeRid(), actor.actorId(), actor.generation());
        assertEquals(
                movedRef.nodeRid(),
                second.context().actors().find(actor.actorId()).orElseThrow().ref().nodeRid());
        assertTrue(
                deliverBoundPush(
                        runtime,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                movedRef,
                                seal.targetNodeGeneration(),
                                route.currentAuthorityOwnerGeneration(),
                                12),
                        2));
        assertFalse(deliverBoundPush(runtime, seal.actor(), 1));

        second.context()
                .actors()
                .find(actor.actorId())
                .orElseThrow()
                .notifyDisconnected()
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertFalse(deliverBoundPush(runtime, seal.actor(), 2));
        assertFalse(deliverBoundPush(runtime, seal.actor(), 1));
        var absentSeal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(6, 3), actor, PEER_B, 2);
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(runtime, actor, absentSeal));

        var disconnectActor = bindLocalActor(fixture, second, "disconnected-push");
        var disconnectSeal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(6, 4),
                        disconnectActor,
                        PEER_B,
                        3);
        assertTrue(deliverBoundPush(runtime, disconnectSeal.actor(), 3));
        stream.errorHandler.handle(PEER_B, MonitorEventType.DISCONNECTED, 0, "closed");
        assertTrue(second.transportClosed.get(5, TimeUnit.SECONDS).contains("disconnected"));
        assertFalse(deliverBoundPush(runtime, disconnectSeal.actor(), 3));
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(runtime, disconnectActor, disconnectSeal));
        assertEquals(List.of(PEER_B, PEER_B, PEER_B), delivered);
    }

    @Test
    void boundPushAlreadyOnStreamLaneSubmitsInline() throws Exception {
        var submitted = new AtomicInteger();
        var stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        submitted.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var lane = new ZLinkStateLane();
        var fixture = startReplacement(stream, lane);
        runtimes.add(fixture.runtime());
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor = bindLocalActor(fixture, session, REPLACEMENT_ACTOR);
        var command =
                new ZLinkServiceM6BWireCodec.BoundSessionSend(
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 3, 7, 11), 1);
        try (var part = Message.from("push")) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
            var terminal =
                    lane.awaitTurn(
                            () -> {
                                var sent =
                                        fixture.runtime()
                                                .handleBoundSessionSend(
                                                        actor.nodeRid(),
                                                        3,
                                                        command,
                                                        payload,
                                                        false);
                                assertEquals(1, submitted.get());
                                return sent;
                            });
            assertTrue(terminal.toCompletableFuture().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void boundPushDoesNotHoldStreamStateWhilePhysicalAdmissionIsPending() throws Exception {
        var submitted = new CompletableFuture<RoutingId>();
        var physicalAdmission = new CompletableFuture<Void>();
        var stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> sendBoundSessionPushAsync(
                            RoutingId peer, int actorSlot, List<Message> parts) {
                        submitted.complete(peer);
                        return physicalAdmission;
                    }
                };
        var fixture = startReplacement(stream);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var first = awaitSession();
        assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor = bindLocalActor(fixture, first, REPLACEMENT_ACTOR);
        var fence = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 3, 7, 11);
        var command = new ZLinkServiceM6BWireCodec.BoundSessionSend(fence, 1);

        try (var part = Message.from("push")) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
            var pending =
                    runtime.handleBoundSessionSend(actor.nodeRid(), 3, command, payload, true)
                            .toCompletableFuture();
            assertEquals(PEER_A, submitted.get(5, TimeUnit.SECONDS));
            assertFalse(pending.isDone());

            stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "closed");
            assertFalse(deliverBoundPush(runtime, fence, 1));
            physicalAdmission.complete(null);
            assertTrue(pending.get(5, TimeUnit.SECONDS));
        } finally {
            physicalAdmission.complete(null);
        }
    }

    private static boolean deliverBoundPush(
            ZLinkStreamRuntime runtime,
            ZLinkServiceM6BWireCodec.ActorRouteFence actor,
            long generation)
            throws Exception {
        try (var part = Message.from("push")) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
            return runtime.handleBoundSessionSend(
                            actor.actor().nodeRid(),
                            actor.targetNodeGeneration(),
                            new ZLinkServiceM6BWireCodec.BoundSessionSend(actor, generation),
                            payload,
                            true)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }
    }

    private static class PendingBindingStream extends FakeStream {
        final CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        final CompletableFuture<Void> installation = new CompletableFuture<>();
        final AtomicInteger publications = new AtomicInteger();
        final List<RoutingId> pushPeers = new CopyOnWriteArrayList<>();
        final List<String> submissions = new CopyOnWriteArrayList<>();

        @Override
        public long boundActorBindingGeneration(RoutingId sessionRid, String actorId) {
            return PEER_B.equals(sessionRid) ? 2 : 1;
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid, ZLinkBackendActorRef actor) {
            return new ZLinkBackendActorBindOperation.Prepared() {
                @Override
                public long generation() {
                    return boundActorBindingGeneration(sessionRid, actor.actorId());
                }

                @Override
                public CompletionStage<Void> submit(
                        Duration timeout,
                        Runnable validate,
                        Consumer<CompletionStage<?>> trackPending) {
                    validate.run();
                    if (PEER_B.equals(sessionRid)) return CompletableFuture.completedFuture(null);
                    trackPending.accept(installation);
                    acknowledged.complete(null);
                    return installation;
                }
            };
        }

        @Override
        public void publishBoundActor(RoutingId sessionRid, String actorId) {
            publications.incrementAndGet();
        }

        @Override
        public CompletionStage<Void> sendBoundSessionPushAsync(
                RoutingId peer, int actorSlot, List<Message> parts) {
            pushPeers.add(peer);
            submissions.add(parts.getFirst().toUtf8String());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> disconnectBoundSessionPeerAsync(
                RoutingId peer, int actorSlot) {
            submissions.add("close");
            return super.disconnectBoundSessionPeerAsync(peer, actorSlot);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void failedBindReturnsAndRecordsBindingAbsentRegardlessOfWaitDuration(boolean delayed)
            throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        var stream = new PendingBindingStream();
        heldOperations.add(stream.installation);
        var clock = new AtomicLong();
        var stateLane = new ZLinkStateLane();
        var fixture =
                startReplacement(
                        stream,
                        stateLane,
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        clock::get);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var binding =
                runtime.sessionActors("stream", PEER_A)
                        .bind(new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid()))
                        .toCompletableFuture();
        stream.acknowledged.get(5, TimeUnit.SECONDS);
        var seal =
                sessionSeal(new ZLinkServiceM6BWireCodec.RelocationIdentity(4, 2), ref, PEER_A, 1);
        var pending =
                runtime.handleSessionRelocationSeal(MESH, ref.nodeRid(), ref.nodeRid(), seal)
                        .toCompletableFuture();
        stateLane.runAsync(() -> null).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(pending.isDone());
        if (delayed) clock.addAndGet(Duration.ofDays(1).toNanos());
        stream.installation.completeExceptionally(new IllegalStateException("bind failed"));
        assertThrows(CompletionException.class, binding::join);
        var absent = ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT;
        var reply = pending.get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertNotNull(reply);
        assertEquals(absent, reply.result());
        assertEquals(absent, sealResult(runtime, ref, seal));
        var changed = sessionSeal(seal.relocation(), ref, PEER_A, 2);
        var failure =
                assertThrows(CompletionException.class, () -> sealResult(runtime, ref, changed));
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ((ZLinkFrameworkException) failure.getCause()).kind());
    }

    @Test
    void installedSealReconcilesImmediatelyAndRepliesSealedAfterLateIngressDrain()
            throws Exception {
        var inFlightStarted = new CountDownLatch(1);
        var inFlightRelay = new CompletableFuture<Void>();
        heldOperations.add(inFlightRelay);
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> relayBoundActorAsync(
                            RoutingId sessionRid,
                            String actorId,
                            long sourceSessionSequence,
                            ZLinkStreamHeader header,
                            List<Message> parts) {
                        if (actorId.equals("slow-drain-actor")
                                && header.packetName().equals("slow-relay")) {
                            inFlightStarted.countDown();
                            return inFlightRelay;
                        }
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var clock = new AtomicLong();
        var stateLane = new ZLinkStateLane();
        var fixture =
                startReplacement(
                        stream,
                        stateLane,
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        clock::get,
                        new HashMap<>(),
                        Duration.ofSeconds(30));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef ref = bindLocalActor(fixture, session, "slow-drain-actor");
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(ref.actorId()).orElseThrow();
        TestSession.dispatchHook =
                (current, dispatch) ->
                        dispatch.packetName().equals("slow-relay")
                                ? owner.find(ref.actorId())
                                        .orElseThrow()
                                        .relay(dispatch, ZLinkMessage.empty())
                                : null;
        stream.enqueue(PEER_A, frame("slow-relay", "{}"));
        assertTrue(inFlightStarted.await(5, TimeUnit.SECONDS));

        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(111, 112),
                        ref,
                        PEER_A,
                        bindingGeneration);
        try {
            var pending =
                    fixture.runtime()
                            .handleSessionRelocationSeal(
                                    MESH, seal.session().nodeRid(), ref.nodeRid(), seal)
                            .toCompletableFuture();
            assertTrue(
                    fixture.reconcileRequested().await(5, TimeUnit.SECONDS),
                    "seal installation must request peer reconcile before ingress drains");
            assertFalse(pending.isDone(), "command 43 must wait for accepted ingress to drain");
            assertEquals(
                    RoutingId.from("relocation-target"),
                    fixture.requestedPeer().get(),
                    "peer reconcile must start when the seal is installed");
            assertEquals(7L, fixture.requestedGeneration().get());

            clock.addAndGet(Duration.ofSeconds(31).toNanos());
            inFlightRelay.complete(null);
            var reply = pending.get(5, TimeUnit.SECONDS);
            org.junit.jupiter.api.Assertions.assertNotNull(
                    reply, "installed live seal must not drop command 43 after late drain");
            assertTrue(reply.sealed());
            assertEquals(0, stream.disconnectCalls.get());
        } finally {
            inFlightRelay.complete(null);
        }
    }

    @Test
    void expiredSealClosesSessionAndDoesNotReplySealedWhenIngressFinishesLate() throws Exception {
        var inFlightStarted = new CountDownLatch(1);
        var inFlightRelay = new CompletableFuture<Void>();
        heldOperations.add(inFlightRelay);
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> relayBoundActorAsync(
                            RoutingId sessionRid,
                            String actorId,
                            long sourceSessionSequence,
                            ZLinkStreamHeader header,
                            List<Message> parts) {
                        if (actorId.equals("expired-drain-actor")
                                && header.packetName().equals("slow-relay")) {
                            inFlightStarted.countDown();
                            return inFlightRelay;
                        }
                        return CompletableFuture.completedFuture(null);
                    }
                };
        var fixture = startReplacement(stream, Duration.ofMillis(40));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef ref = bindLocalActor(fixture, session, "expired-drain-actor");
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(ref.actorId()).orElseThrow();
        TestSession.dispatchHook =
                (current, dispatch) ->
                        dispatch.packetName().equals("slow-relay")
                                ? owner.find(ref.actorId())
                                        .orElseThrow()
                                        .relay(dispatch, ZLinkMessage.empty())
                                : null;
        stream.enqueue(PEER_A, frame("slow-relay", "{}"));
        assertTrue(inFlightStarted.await(5, TimeUnit.SECONDS));

        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(113, 114),
                        ref,
                        PEER_A,
                        bindingGeneration);
        var pending =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, seal.session().nodeRid(), ref.nodeRid(), seal)
                        .toCompletableFuture();
        try {
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> pending.get(5, TimeUnit.SECONDS));
            org.junit.jupiter.api.Assertions.assertInstanceOf(
                    ZLinkFrameworkException.class, failure.getCause());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
        } finally {
            inFlightRelay.complete(null);
        }
        assertEquals(
                List.of(
                        "error:Session relocation route update timed out: expired-drain-actor",
                        "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void pendingBindExceedingSealTimeoutStillInstallsSealAndArmsDeadlineFromInstall()
            throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        var stream = new PendingBindingStream();
        heldOperations.add(stream.installation);
        FakeStream transport = stream;
        var clock = new AtomicLong();
        var stateLane = new ZLinkStateLane();
        var fixture =
                startReplacement(
                        stream,
                        stateLane,
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        clock::get,
                        new HashMap<>(),
                        Duration.ofMillis(120));
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var binding =
                runtime.sessionActors("stream", PEER_A)
                        .bind(new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid()))
                        .toCompletableFuture();
        stream.acknowledged.get(5, TimeUnit.SECONDS);
        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(115, 116), ref, PEER_A, 1);
        var pending =
                runtime.handleSessionRelocationSeal(MESH, ref.nodeRid(), ref.nodeRid(), seal)
                        .toCompletableFuture();
        stateLane.runAsync(() -> null).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(pending.isDone());
        assertNull(fixture.requestedPeer().get());

        clock.addAndGet(Duration.ofDays(1).toNanos());
        Thread.sleep(180);
        assertFalse(pending.isDone());
        assertEquals(0, transport.disconnectCalls.get());

        stream.installation.complete(null);
        binding.get(5, TimeUnit.SECONDS);
        var reply = pending.get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertNotNull(reply);
        assertTrue(reply.sealed());
        assertEquals(RoutingId.from("relocation-target"), fixture.requestedPeer().get());
        assertEquals(
                List.of(
                        "error:Session relocation route update timed out: " + REPLACEMENT_ACTOR,
                        "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void sealSkipsSelfTargetReconcileAndIgnoresReconcileHookFailure() throws Exception {
        var stream = new FakeStream();
        var fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef ref = bindLocalActor(fixture, session, "self-target-actor");
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(ref.actorId()).orElseThrow();
        var selfTargetSeal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(117, 118),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                "actor-owner", 11, ref.nodeRid(), 3, "store-v1"),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(ref, 3, 7, 11),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                RoutingId.from("session-owner-node"),
                                3,
                                "session-owner",
                                5,
                                PEER_A,
                                bindingGeneration),
                        RoutingId.from("session-owner-node"),
                        3);
        var selfReply =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH,
                                selfTargetSeal.session().nodeRid(),
                                ref.nodeRid(),
                                selfTargetSeal)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertNotNull(selfReply);
        assertTrue(selfReply.sealed());
        assertNull(
                fixture.requestedPeer().get(),
                "peer reconcile must not be requested when target is the Session owner itself");

        ZLinkBackendActorRef hookRef = bindLocalActor(fixture, session, "hook-failure-actor");
        long hookBindingGeneration = owner.boundBindingGeneration(hookRef.actorId()).orElseThrow();
        var hookSeal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(119, 120),
                        hookRef,
                        PEER_A,
                        hookBindingGeneration);
        var hookReply =
                owner.applyRelocationSealCommand(
                                hookSeal,
                                () -> {
                                    throw new IllegalStateException("reconcile hook failed");
                                })
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        org.junit.jupiter.api.Assertions.assertNotNull(hookReply);
        assertTrue(hookReply.sealed());
    }

    @Test
    void abortWithdrawsPendingSealBeforeBindingPublishes() throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        var stream = new PendingBindingStream();
        heldOperations.add(stream.installation);
        FakeStream transport = stream;
        var fixture = startReplacement(stream);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var binding =
                runtime.sessionActors("stream", PEER_A)
                        .bind(new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid()))
                        .toCompletableFuture();
        stream.acknowledged.get(5, TimeUnit.SECONDS);
        var seal =
                sessionSeal(new ZLinkServiceM6BWireCodec.RelocationIdentity(4, 2), ref, PEER_A, 1);
        var pending =
                runtime.handleSessionRelocationSeal(MESH, ref.nodeRid(), ref.nodeRid(), seal)
                        .toCompletableFuture();
        assertFalse(pending.isDone());
        var abort = sessionAbort(seal);
        runtime.handleSessionRelocationRoute(abort.coordinator().nodeRid(), abort)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertNull(pending.get(5, TimeUnit.SECONDS));
        stream.installation.complete(null);
        binding.get(5, TimeUnit.SECONDS);
        assertEquals(1, stream.publications.get());
        assertEquals(0, transport.disconnectCalls.get());
    }

    @ParameterizedTest
    @ValueSource(strings = {"replacement", "shutdown", "activate"})
    void sessionQueuesEgressUntilBindingActivationOrRetirement(String outcome) throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        var stream = new PendingBindingStream();
        heldOperations.add(stream.installation);
        FakeStream transport = stream;
        var fixture = startReplacement(stream);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var notice = replacement(ref);
        var routes = runtime.sessionActors("stream", PEER_A);
        var target = new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid());
        var binding = routes.bind(target).toCompletableFuture();
        stream.acknowledged.get(5, TimeUnit.SECONDS);
        var drops = new AtomicInteger();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String line = record.getMessage();
                        if (line.contains("phase=dropped") && line.contains(REPLACEMENT_ACTOR)) {
                            drops.incrementAndGet();
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(handler);
        try (var first = Message.from("A");
                var second = Message.from("B")) {
            var route = notice.actorAuthority();
            var command = new ZLinkServiceM6BWireCodec.BoundSessionSend(route, 1);
            var pushes = new ArrayList<CompletableFuture<Boolean>>();
            for (var part : List.of(first, second)) {
                var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
                pushes.add(
                        runtime.handleBoundSessionSend(ref.nodeRid(), 3, command, payload, true)
                                .toCompletableFuture());
            }
            var close =
                    new ZLinkServiceM6BWireCodec.BoundSessionClose(
                            17, ref.actorId(), ref.generation(), notice.retiredSession());
            var owner = notice.retiredSession().sessionOwnerNodeRid();
            try (var probe =
                    new CloseProbe(
                            close,
                            (request, pending) ->
                                    runtime.handleBoundSessionClose(
                                            MESH, owner, request, pending))) {
                assertTrue(probe.replies().isEmpty());
                assertTrue(pushes.stream().noneMatch(CompletableFuture::isDone));
                assertTrue(routes.find(ref.actorId()).isEmpty());
                var repeated = routes.bind(target).toCompletableFuture();
                assertFalse(repeated.isDone());
                if (outcome.equals("activate")) {
                    stream.installation.complete(null);
                    assertSame(binding.get(5, TimeUnit.SECONDS), repeated.get(5, TimeUnit.SECONDS));
                    for (var push : pushes) assertTrue(push.get(5, TimeUnit.SECONDS));
                    awaitCondition(() -> !probe.replies().isEmpty());
                    assertEquals(1, probe.replies().size());
                    assertEquals(17, probe.replies().getFirst().correlation());
                    assertEquals(0, probe.replies().getFirst().failureCode());
                    assertEquals(1, stream.publications.get());
                    assertEquals(List.of("A", "B", "close"), stream.submissions);
                    assertEquals(PEER_A, transport.disconnectedPeer.get(5, TimeUnit.SECONDS));
                    return;
                }
                if (outcome.equals("replacement")) {
                    runtime.handleBoundSessionReplaced(MESH, ref.nodeRid(), notice);
                    assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
                    assertEquals(1, session.replacementCallbacks.get());
                    assertEquals(0, transport.disconnectCalls.get());
                    session.replacementCompletion.complete(System.nanoTime());
                    assertEquals(PEER_A, transport.disconnectedPeer.get(5, TimeUnit.SECONDS));
                    assertEquals(1, transport.disconnectCalls.get());
                } else {
                    runtime.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
                }
                for (var push : pushes) assertFalse(push.get(5, TimeUnit.SECONDS));
                stream.installation.complete(null);
                for (var pending : List.of(binding, repeated)) {
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> pending.get(5, TimeUnit.SECONDS));
                }
                ZLinkTelemetryTestFence.awaitIdle();
                assertEquals(2, drops.get());
                awaitCondition(() -> !probe.replies().isEmpty());
                var error =
                        ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.UNAVAILABLE);
                assertEquals(
                        List.of(new ZLinkServiceM6AWireCodec.Reply(17, error[0], error[1])),
                        probe.replies());
                assertEquals(0, stream.publications.get());
                assertTrue(stream.submissions.isEmpty());
                assertTrue(routes.find(ref.actorId()).isEmpty());
                if (outcome.equals("replacement")) assertFalse(deliverBoundPush(runtime, route, 1));
            }
        } finally {
            stream.installation.complete(null);
            session.replacementCompletion.complete(System.nanoTime());
            logger.removeHandler(handler);
        }
    }

    @Test
    void replacementAfterNewSessionPublishesClosesOnlyThePendingPeer() throws Exception {
        TestSession.replacementMode = ReplacementMode.SUCCESS;
        var stream = new PendingBindingStream();
        heldOperations.add(stream.installation);
        FakeStream transport = stream;
        var fixture = startReplacement(stream);
        var runtime = fixture.runtime();
        runtimes.add(runtime);
        var first = awaitSession();
        assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var target = new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid());
        var pending = runtime.sessionActors("stream", PEER_A).bind(target).toCompletableFuture();
        try {
            stream.acknowledged.get(5, TimeUnit.SECONDS);
            transport.enqueue(PEER_B, frame("replacement", "{}"));
            awaitCondition(() -> TestSession.created.size() == 2);
            var second =
                    TestSession.created.stream()
                            .filter(
                                    session ->
                                            session.context()
                                                    .routingId()
                                                    .orElseThrow()
                                                    .equals(PEER_B))
                            .findFirst()
                            .orElseThrow();
            assertTrue(second.dispatchLatch.await(5, TimeUnit.SECONDS));
            runtime.sessionActors("stream", PEER_B).bind(target).toCompletableFuture().join();
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> pending.get(5, TimeUnit.SECONDS));
            assertFalse(stream.installation.isDone());
            assertEquals(1, stream.publications.get());

            var notice = replacement(ref);
            runtime.handleBoundSessionReplaced(MESH, ref.nodeRid(), notice);
            runtime.handleBoundSessionReplaced(MESH, ref.nodeRid(), notice);
            assertEquals(PEER_A, transport.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(1, first.replacementCallbacks.get());
            assertEquals(0, second.replacementCallbacks.get());
            assertEquals(List.of(PEER_A), transport.disconnectedPeers);
            stream.installation.complete(null);
            assertTrue(deliverBoundPush(runtime, notice.actorAuthority(), 2));
            assertEquals(List.of(PEER_B), stream.pushPeers);
            assertEquals(List.of("push"), stream.submissions);
        } finally {
            stream.installation.complete(null);
        }
    }

    @Test
    void replacedSessionRejectsStaleCloseAndPreservesTheReplacementConnection() throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession first = awaitSession();
        assertTrue(first.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var ref = fixture.actors().currentRef(actor);
        var target = new ActorRef(ref.actorId(), ref.generation(), MESH, ref.nodeRid());
        first.context().actors().bind(target).toCompletableFuture().join();
        stream.enqueue(PEER_B, frame("replacement", "{}"));
        awaitCondition(() -> TestSession.created.size() == 2);
        TestSession second =
                TestSession.created.stream()
                        .filter(
                                session ->
                                        session.context().routingId().orElseThrow().equals(PEER_B))
                        .findFirst()
                        .orElseThrow();
        assertTrue(second.dispatchLatch.await(5, TimeUnit.SECONDS));
        second.context().actors().bind(target).toCompletableFuture().join();
        fixture.runtime().handleBoundSessionReplaced(MESH, ref.nodeRid(), replacement(ref));
        try {
            assertTrue(first.replacementEntered.await(5, TimeUnit.SECONDS));
            var stale =
                    new ZLinkServiceM6BWireCodec.BoundSessionClose(
                            17, ref.actorId(), ref.generation(), replacement(ref).retiredSession());
            var failure =
                    assertThrows(
                            CompletionException.class,
                            () ->
                                    fixture.runtime()
                                            .handleBoundSessionClose(
                                                    MESH,
                                                    RoutingId.from("session-owner-node"),
                                                    stale,
                                                    () -> true)
                                            .toCompletableFuture()
                                            .join());
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    org.junit.jupiter.api.Assertions.assertInstanceOf(
                                    ZLinkFrameworkException.class, failure.getCause())
                            .kind());
            first.replacementCompletion.complete(System.nanoTime());
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(1, stream.disconnectCalls.get());
            assertFalse(stream.disconnectedPeers.contains(PEER_B));
            assertTrue(second.context().actors().find(ref.actorId()).isPresent());
        } finally {
            first.replacementCompletion.complete(System.nanoTime());
        }
    }

    @Test
    void boundSessionReplacementRunsCallbackBeforeADeferredClose() throws Exception {
        TestSession.replacementMode = ReplacementMode.FAILURE;
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();

        fixture.runtime()
                .handleBoundSessionReplaced(MESH, actorRef.nodeRid(), replacement(actorRef));

        assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
        assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
        assertEquals(1, session.replacementCallbacks.get());
        assertEquals(1, stream.disconnectCalls.get());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void boundSessionReplacementDisconnectsAfterCallbackTerminal(boolean completeClosingControlSend)
            throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        FakeStream stream = new FakeStream();
        stream.completeClosingControlSend = completeClosingControlSend;
        ManualScheduledExecutor replyRetryExecutor = new ManualScheduledExecutor();
        ReplacementFixture fixture = startReplacement(stream, replyRetryExecutor);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();

        assertEquals(0, stream.disconnectCalls.get());
        fixture.runtime()
                .handleBoundSessionReplaced(MESH, actorRef.nodeRid(), replacement(actorRef));
        try {
            ManualScheduledExecutor.ScheduledCommand callbackDeadline =
                    replyRetryExecutor.takeScheduledCommand();
            assertEquals(TimeUnit.MILLISECONDS.toNanos(100), callbackDeadline.delayNanos());
            assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
            assertEquals(0, stream.disconnectCalls.get());
            stream.enqueue(PEER_A, frame("during-replacement", "{}"));
            assertFalse(session.replacementCompletion.isDone());
            stream.secondSuccessfulReceive.get(5, TimeUnit.SECONDS);
            assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
            assertEquals(1, stream.sessionClosingSends.get());
            assertTrue(session.replacementCompletion.complete(0L));
            ManualScheduledExecutor.ScheduledCommand delayedClose =
                    replyRetryExecutor.takeScheduledCommand();
            assertTrue(callbackDeadline.future().isCancelled());
            assertEquals(TimeUnit.MILLISECONDS.toNanos(100), delayedClose.delayNanos());
            assertEquals(0, stream.disconnectCalls.get());
            delayedClose.command().run();
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(1, session.replacementCallbacks.get());
            assertEquals(2, stream.successfulReceives.get());
            assertEquals(2, stream.sessionClosingSends.get());
            assertEquals(List.of("initial"), session.packetNames);
            assertEquals(1, stream.disconnectCalls.get());
        } finally {
            session.replacementCompletion.complete(System.nanoTime());
            stream.closingControlCompletion.complete(null);
        }
    }

    @Test
    void relocationHandlersFenceTheTransportSourceAndAcceptSourceAbort() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor("relocation-actor", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();
        var codec = new ZLinkServiceM6BWireCodec();
        var relocation = new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 4);
        var coordinator =
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "actor-owner", 11, actorRef.nodeRid(), 3, "store-v1");
        var owner =
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        RoutingId.from("session-owner-node"), 3, "session-owner", 5, PEER_A, 1);
        var seal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        relocation,
                        coordinator,
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(actorRef, 3, 7, 11),
                        owner,
                        RoutingId.from("relocation-target"),
                        7);

        assertThrows(
                CompletionException.class,
                () ->
                        fixture.runtime()
                                .handleSessionRelocationSeal(
                                        MESH, seal.session().nodeRid(), PEER_B, seal)
                                .toCompletableFuture()
                                .join());
        var sealed =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, seal.session().nodeRid(), actorRef.nodeRid(), seal)
                        .toCompletableFuture()
                        .join();
        assertEquals(seal.targetNodeRid(), fixture.requestedPeer().get());
        assertEquals(seal.targetNodeGeneration(), fixture.requestedGeneration().get());
        assertTrue(sealed.sealed(), "command 43 completes while target route is still unobserved");
        var abort =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        relocation,
                        coordinator,
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                actorRef.actorId(), actorRef.generation()),
                        owner,
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                        0,
                        7,
                        null,
                        0,
                        0);

        assertThrows(
                CompletionException.class,
                () ->
                        fixture.runtime()
                                .handleSessionRelocationRoute(PEER_B, abort)
                                .toCompletableFuture()
                                .join());
        fixture.runtime()
                .handleSessionRelocationRoute(actorRef.nodeRid(), abort)
                .toCompletableFuture()
                .join();
        assertEquals(relocation, sealed.relocation());
    }

    @Test
    void closedSessionCommand42AnswersBindingAbsentWithoutASeal() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        AtomicInteger disconnectCallbacks = new AtomicInteger();
        fixture.actors()
                .setDisconnectedNotifier(
                        ignored -> {
                            disconnectCallbacks.incrementAndGet();
                            return CompletableFuture.completedFuture(null);
                        });
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef actorRef = bindLocalActor(fixture, session, "closed-session-actor");
        var relocation = new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 5);
        var seal = sessionSeal(relocation, actorRef, PEER_A, 1);

        stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "DISCONNECTED");
        assertEquals(
                List.of("error:DISCONNECTED", "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
        awaitCondition(() -> disconnectCallbacks.get() == 1, "disconnect callback did not run");

        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), actorRef, seal));
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), actorRef, seal),
                "the same command 42 is answered from the bindingAbsent record");
        var changed =
                assertThrows(
                        CompletionException.class,
                        () ->
                                sealResult(
                                        fixture.runtime(),
                                        actorRef,
                                        sessionSeal(relocation, actorRef, PEER_A, 2)));
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ((ZLinkFrameworkException) changed.getCause()).kind());
        var logger = Logger.getLogger(ZLinkStreamRuntime.class.getName());
        var warning = new CompletableFuture<LogRecord>();
        var handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().startsWith("late_session_route_update ")) {
                            warning.complete(record);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(handler);
        try {
            fixture.runtime()
                    .handleSessionRelocationRoute(actorRef.nodeRid(), sessionAbort(seal))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(1, disconnectCallbacks.get(), "relocation never repeats the callback");
            var record = warning.get(5, TimeUnit.SECONDS);
            assertEquals(java.util.logging.Level.WARNING, record.getLevel());
            assertEquals(
                    "late_session_route_update actor="
                            + actorRef.actorId()
                            + " relocation="
                            + relocation,
                    record.getMessage());
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void concurrentAbsentSealsRejectChangedFieldsBeforePublishingTheFirstReply() throws Exception {
        var executor = new HandoffExecutor();
        var stateLane = new ZLinkStateLane(executor);
        ReplacementFixture fixture = startReplacement(new FakeStream(), stateLane);
        runtimes.add(fixture.runtime());
        var actor = new ZLinkBackendActorRef(RoutingId.from("actor-node"), "absent-actor", 7);
        var relocation = new ZLinkServiceM6BWireCodec.RelocationIdentity(19, 1);
        var first = sessionSeal(relocation, actor, PEER_A, 1);
        var changed = sessionSeal(relocation, actor, PEER_A, 2);
        var codec = new ZLinkServiceM6BWireCodec();
        var accepted =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, first.session().nodeRid(), actor.nodeRid(), first)
                        .toCompletableFuture();
        var rejected =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, changed.session().nodeRid(), actor.nodeRid(), changed)
                        .toCompletableFuture();
        executor.runPendingAndInline();

        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                accepted.get(5, TimeUnit.SECONDS).result());
        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> rejected.get(5, TimeUnit.SECONDS));
        assertEquals(
                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                ((ZLinkFrameworkException) failure.getCause()).kind());
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), actor, first));
    }

    private static final class HandoffExecutor implements java.util.concurrent.Executor {
        private final List<Runnable> pending = new ArrayList<>();
        private boolean inline;

        @Override
        public void execute(Runnable work) {
            synchronized (this) {
                if (!inline) {
                    pending.add(work);
                    return;
                }
            }
            work.run();
        }

        void runPendingAndInline() {
            List<Runnable> ready;
            synchronized (this) {
                inline = true;
                ready = new ArrayList<>(pending);
                pending.clear();
            }
            ready.forEach(Runnable::run);
        }
    }

    @RepeatTest(100)
    void previousSessionLeaseControlsKeepExactBindingAndLifecycleChecks() throws Exception {
        for (int command : new int[] {42, 51, 54}) {
            TestSession.connected = new CompletableFuture<>();
            TestSession.replacementMode = ReplacementMode.PENDING;
            var scheduler = new ManualScheduledExecutor();
            var stream = new FakeStream();
            var fixture =
                    startReplacement(
                            stream,
                            new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(
                                    Runnable::run),
                            () -> true,
                            () -> scheduler,
                            generation -> generation == 5 || generation == 3,
                            () -> 0L);
            runtimes.add(fixture.runtime());
            var session = TestSession.connected.orTimeout(5, TimeUnit.SECONDS).join();
            assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
            var actor = bindLocalActor(fixture, session, "previous-lease-actor");
            var publications = new AtomicInteger();
            java.util.function.BooleanSupplier publish =
                    () -> {
                        publications.incrementAndGet();
                        return true;
                    };
            var ownerRid = RoutingId.from("session-owner-node");
            fixture.runtime()
                    .refreshSessionActorFence(
                            MESH, ownerRid, new FakeStream(), PEER_A, actor, 1, 1, publish)
                    .toCompletableFuture()
                    .join();
            fixture.runtime()
                    .refreshSessionActorFence(MESH, ownerRid, stream, PEER_B, actor, 1, 1, publish)
                    .toCompletableFuture()
                    .join();
            fixture.runtime()
                    .refreshSessionActorFence(MESH, ownerRid, stream, PEER_A, actor, 2, 1, publish)
                    .toCompletableFuture()
                    .join();
            assertEquals(0, publications.get());
            fixture.runtime()
                    .refreshSessionActorFence(MESH, ownerRid, stream, PEER_A, actor, 1, 1, publish)
                    .toCompletableFuture()
                    .join();
            assertEquals(1, publications.get());
            var previous =
                    new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                            RoutingId.from("session-owner-node"), 3, "session-owner", 3, PEER_A, 1);
            var wrongBinding =
                    new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                            previous.sessionOwnerNodeRid(), 3, "session-owner", 3, PEER_A, 2);
            var wrongLifecycle =
                    new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                            previous.sessionOwnerNodeRid(), 4, "session-owner", 3, PEER_A, 1);
            var older =
                    new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                            previous.sessionOwnerNodeRid(), 3, "session-owner", 1, PEER_A, 1);
            for (var fence : List.of(wrongBinding, wrongLifecycle, older, previous)) {
                boolean accepted = fence == previous;
                if (command == 54) {
                    var close =
                            new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                    17, actor.actorId(), actor.generation(), fence);
                    if (accepted)
                        fixture.runtime()
                                .handleBoundSessionClose(
                                        MESH, previous.sessionOwnerNodeRid(), close, () -> true)
                                .toCompletableFuture()
                                .join();
                    else
                        assertThrows(
                                CompletionException.class,
                                () ->
                                        fixture.runtime()
                                                .handleBoundSessionClose(
                                                        MESH,
                                                        previous.sessionOwnerNodeRid(),
                                                        close,
                                                        () -> true)
                                                .toCompletableFuture()
                                                .join());
                } else if (command == 42) {
                    var seal =
                            sessionSeal(
                                    new ZLinkServiceM6BWireCodec.RelocationIdentity(
                                            19, fence == previous ? 1 : 2),
                                    actor,
                                    PEER_A,
                                    fence.retiredBindingGeneration());
                    seal =
                            new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                                    seal.relocation(),
                                    seal.coordinator(),
                                    seal.senderRole(),
                                    seal.actor(),
                                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                            fence.sessionOwnerNodeRid(),
                                            fence.sessionOwnerNodeGeneration(),
                                            fence.sessionOwnerId(),
                                            fence.sessionOwnerLeaseGeneration(),
                                            fence.sessionRid(),
                                            fence.retiredBindingGeneration()),
                                    seal.targetNodeRid(),
                                    seal.targetNodeGeneration());
                    var candidate = seal;
                    if (accepted)
                        assertEquals(
                                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED,
                                sealResult(fixture.runtime(), actor, candidate));
                    else
                        assertThrows(
                                CompletionException.class,
                                () -> sealResult(fixture.runtime(), actor, candidate));
                } else {
                    fixture.runtime()
                            .handleBoundSessionReplaced(
                                    MESH,
                                    actor.nodeRid(),
                                    new ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                                            replacement(actor).actorAuthority(), fence));
                }
            }
            if (command == 51) {
                assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
                session.replacementCompletion.complete(0L);
                // Callback completion schedules the existing close; wait for that signal before
                // counting.
                scheduler.takeScheduledCommand();
                var close = scheduler.takeScheduledCommand();
                close.command().run();
                assertTrue(stream.sessionClosingSendsLatch.await(5, TimeUnit.SECONDS));
                assertEquals(1, session.replacementCallbacks.get());
            }
            closeRuntimes();
        }
    }

    @Test
    void command42NamingAnotherSessionOwnerIdentityIsRejected() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("actor-node"), "identity-actor", 7);
        var exact =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(9, 1), actorRef, PEER_A, 1);
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), actorRef, exact));

        // Session-Actor binding §4: the Session owner compares the carried owner ID and owner
        // lease generation with its current values exactly.
        long low = 2;
        for (var owner :
                List.of(
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                RoutingId.from("session-owner-node"),
                                3,
                                "other-owner",
                                5,
                                PEER_A,
                                1),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                RoutingId.from("session-owner-node"),
                                3,
                                "session-owner",
                                3,
                                PEER_A,
                                1))) {
            var seal =
                    sessionSeal(
                            new ZLinkServiceM6BWireCodec.RelocationIdentity(9, low++),
                            actorRef,
                            PEER_A,
                            1);
            var other =
                    new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                            seal.relocation(),
                            seal.coordinator(),
                            seal.senderRole(),
                            seal.actor(),
                            owner,
                            seal.targetNodeRid(),
                            seal.targetNodeGeneration());
            assertThrows(
                    CompletionException.class,
                    () -> sealResult(fixture.runtime(), actorRef, other),
                    owner.toString());
        }
    }

    @Test
    void oneRelocationKeepsSeparateResultsForEachActorParticipant() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef bound = bindLocalActor(fixture, session, "bound-participant");
        ZLinkBackendActorRef absent =
                fixture.actors()
                        .currentRef(
                                fixture.actors()
                                        .getOrCreateLocalActor(
                                                "unbound-participant", ZLinkActor.class)
                                        .toCompletableFuture()
                                        .join()
                                        .orElseThrow());
        var relocation = new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 6);
        var absentSeal = sessionSeal(relocation, absent, PEER_A, 1);
        var boundSeal = sessionSeal(relocation, bound, PEER_A, 1);

        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), absent, absentSeal));
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_SEALED,
                sealResult(fixture.runtime(), bound, boundSeal));
        assertEquals(
                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                sealResult(fixture.runtime(), absent, absentSeal));
        fixture.runtime()
                .handleSessionRelocationRoute(bound.nodeRid(), sessionAbort(boundSeal))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertNull(
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, boundSeal.session().nodeRid(), bound.nodeRid(), boundSeal)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS),
                "the participant's closed sealed record is not answered");
    }

    @Test
    void command42ForAnotherBindingOfABoundActorIsAMismatch() throws Exception {
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef actorRef = bindLocalActor(fixture, session, "rebound-actor");
        //  A command 42 for the binding before a rebind names another Session.
        var stale =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 7), actorRef, PEER_B, 1);

        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> sealResult(fixture.runtime(), actorRef, stale));
        assertTrue(
                failure.getCause().getMessage().contains("current binding"),
                "a different current binding is a mismatch, not bindingAbsent: "
                        + failure.getCause().getMessage());
    }

    private static ZLinkBackendActorRef bindLocalActor(
            ReplacementFixture fixture, TestSession session, String actorId) {
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(actorId, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();
        return actorRef;
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationSeal sessionSeal(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation,
            ZLinkBackendActorRef actorRef,
            RoutingId sessionRid,
            long bindingGeneration) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                relocation,
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        "actor-owner", 11, actorRef.nodeRid(), 3, "store-v1"),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(actorRef, 3, 7, 11),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        RoutingId.from("session-owner-node"),
                        3,
                        "session-owner",
                        5,
                        sessionRid,
                        bindingGeneration),
                RoutingId.from("relocation-target"),
                7);
    }

    @Test
    void relocationTimeoutRunsNormalCloseWhenDisconnectPeerThrows() throws Exception {
        var disconnectAttempts = new AtomicInteger();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public void disconnectPeer(RoutingId routingId) {
                        disconnectAttempts.incrementAndGet();
                        throw new IllegalStateException("disconnect submission failed");
                    }
                };
        var fixture = startReplacement(stream, Duration.ofMillis(25));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor("relocation-close-actor", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(actorRef.actorId()).orElseThrow();
        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(71, 72),
                        actorRef,
                        PEER_A,
                        bindingGeneration);
        assertTrue(
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, seal.session().nodeRid(), actorRef.nodeRid(), seal)
                        .toCompletableFuture()
                        .join()
                        .sealed());

        assertEquals(
                List.of(
                        "error:Session relocation route update timed out: relocation-close-actor",
                        "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
        assertEquals(1, session.transportErrors.size());
        assertEquals(1, disconnectAttempts.get());
        stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "late close event");
        assertEquals(1, session.transportErrors.size());
        assertEquals(1, session.transportCallbacks.stream().filter("disconnected"::equals).count());
    }

    @Test
    void relocationRouteFailureFailsHeldRelayBeforeDisconnectNotificationCompletes()
            throws Exception {
        var notificationStarted = new CountDownLatch(1);
        var notification = new CompletableFuture<Void>();
        var heldRelay = new AtomicReference<CompletableFuture<Void>>();
        var heldRelayFailedBeforeNotification = new AtomicBoolean();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> relocateBoundActor(
                            RoutingId sessionRid,
                            String actorId,
                            long bindingGeneration,
                            ZLinkBackendActorRef targetActor,
                            ZLinkInternalSpotNode targetSpotNode,
                            Duration timeout) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException("route failed"));
                    }
                };
        var fixture = startReplacement(stream, Duration.ofSeconds(30));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkBackendActorRef actorRef = bindLocalActor(fixture, session, "relocation-held-actor");
        fixture.actors()
                .setDisconnectedNotifier(
                        ignored -> {
                            CompletableFuture<Void> pending = heldRelay.get();
                            heldRelayFailedBeforeNotification.set(
                                    pending != null && pending.isCompletedExceptionally());
                            notificationStarted.countDown();
                            return notification;
                        });
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(actorRef.actorId()).orElseThrow();
        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(91, 92),
                        actorRef,
                        PEER_A,
                        bindingGeneration);
        var sealed =
                fixture.runtime()
                        .handleSessionRelocationSeal(
                                MESH, seal.session().nodeRid(), actorRef.nodeRid(), seal)
                        .toCompletableFuture()
                        .join();
        assertTrue(sealed.sealed());
        var relayStarted = new CountDownLatch(1);
        TestSession.dispatchHook =
                (current, dispatch) -> {
                    if (!dispatch.packetName().equals("held-before-route-failure")) return null;
                    CompletableFuture<Void> pending =
                            owner.find(actorRef.actorId())
                                    .orElseThrow()
                                    .relay(dispatch, ZLinkMessage.empty())
                                    .toCompletableFuture();
                    heldRelay.set(pending);
                    relayStarted.countDown();
                    return pending;
                };
        stream.enqueue(PEER_A, frame("held-before-route-failure", "{}"));
        assertTrue(relayStarted.await(5, TimeUnit.SECONDS));
        CompletableFuture<Void> held = heldRelay.get();
        assertFalse(held.isDone());
        var route =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        seal.relocation(),
                        seal.coordinator(),
                        ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                actorRef.actorId(), actorRef.generation()),
                        seal.session(),
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                        seal.actor().authorityOwnerGeneration(),
                        seal.actor().authorityOwnerGeneration() + 1,
                        seal.targetNodeRid(),
                        seal.targetNodeGeneration(),
                        12);
        assertThrows(
                CompletionException.class,
                () ->
                        fixture.runtime()
                                .handleSessionRelocationRoute(route.targetNodeRid(), route)
                                .toCompletableFuture()
                                .join());

        assertTrue(notificationStarted.await(5, TimeUnit.SECONDS));
        assertTrue(held.isCompletedExceptionally());
        assertTrue(heldRelayFailedBeforeNotification.get());
        assertFalse(notification.isDone());
        assertTrue(owner.find(actorRef.actorId()).isPresent());
        notification.complete(null);
        assertEquals(
                List.of("error:route failed", "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
        assertTrue(owner.find(actorRef.actorId()).isEmpty());
    }

    @Test
    void acceptedSendToOtherBindingFinishesBeforeItsDisconnectCallback() throws Exception {
        var acceptedSendStarted = new CountDownLatch(1);
        var acceptedSend = new CompletableFuture<Void>();
        var otherActorDisconnected = new CountDownLatch(1);
        var disconnectPeerStarted = new CountDownLatch(1);
        var disconnectedActorCallbacks = new CopyOnWriteArrayList<String>();
        FakeStream stream =
                new FakeStream() {
                    @Override
                    public CompletionStage<Void> relayBoundActorAsync(
                            RoutingId sessionRid,
                            String actorId,
                            long sourceSessionSequence,
                            ZLinkStreamHeader header,
                            List<Message> parts) {
                        if (actorId.equals("other-actor")
                                && header.packetName().equals("accepted-other-actor-send")) {
                            acceptedSendStarted.countDown();
                            return acceptedSend;
                        }
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void disconnectPeer(RoutingId routingId) {
                        super.disconnectPeer(routingId);
                        disconnectPeerStarted.countDown();
                    }
                };
        var peerSessions =
                new java.util.concurrent.ConcurrentHashMap<
                        RoutingId, ZLinkStreamRuntime.SessionState>();
        var sessions = new HashMap<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>>();
        sessions.put("stream", peerSessions);
        var fixture =
                startReplacement(
                        stream,
                        new ZLinkStateLane(),
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        System::nanoTime,
                        sessions,
                        Duration.ofMillis(25));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        ZLinkStreamRuntime.SessionState sessionState = peerSessions.get(PEER_A);
        assertTrue(sessionState != null, "the Session was not registered");
        var probeAdmission =
                new ZLinkStreamAuthenticationAdmission(
                        new ZLinkStreamAuthenticationAdmission.Settings("close-probe", 1, 0, null));
        var probeLease = probeAdmission.tryAdmit();
        assertTrue(probeLease != null, "the close probe lease was not admitted");
        sessionState
                .context()
                .trackAuthenticationRequest(ZLinkStreamHeader.control("close-probe"), probeLease);
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        fixture.actors()
                .setDisconnectedNotifier(
                        actor -> {
                            if (actor.context().actorId().equals("other-actor")) {
                                disconnectedActorCallbacks.add(actor.context().actorId());
                                otherActorDisconnected.countDown();
                            }
                            return CompletableFuture.completedFuture(null);
                        });
        ZLinkBackendActorRef movingRef = bindLocalActor(fixture, session, "moving-actor");
        ZLinkBackendActorRef otherRef = bindLocalActor(fixture, session, "other-actor");
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        assertTrue(owner.boundBindingGeneration(otherRef.actorId()).isPresent());
        assertTrue(
                owner.bound().stream()
                        .anyMatch(actor -> actor.actorId().equals(otherRef.actorId())));
        TestSession.dispatchHook =
                (current, dispatch) ->
                        dispatch.packetName().equals("accepted-other-actor-send")
                                ? owner.find(otherRef.actorId())
                                        .orElseThrow()
                                        .relay(dispatch, ZLinkMessage.empty())
                                : null;
        stream.enqueue(PEER_A, frame("accepted-other-actor-send", "{}"));
        assertTrue(acceptedSendStarted.await(5, TimeUnit.SECONDS));

        long bindingGeneration = owner.boundBindingGeneration(movingRef.actorId()).orElseThrow();
        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(101, 102),
                        movingRef,
                        PEER_A,
                        bindingGeneration);
        fixture.runtime()
                .handleSessionRelocationSeal(
                        MESH, seal.session().nodeRid(), movingRef.nodeRid(), seal)
                .toCompletableFuture()
                .join();
        assertTrue(
                disconnectPeerStarted.await(5, TimeUnit.SECONDS),
                "the seal timeout must begin normal Session closure before the Send completes");
        try {
            awaitCondition(probeLease::isTerminal, "disconnect did not close its reply retries");
            Thread.sleep(50);
            assertEquals(
                    1L,
                    otherActorDisconnected.getCount(),
                    "the automatic disconnect waits for the accepted packet callback");
        } finally {
            acceptedSend.complete(null);
        }
        assertTrue(
                otherActorDisconnected.await(5, TimeUnit.SECONDS),
                "disconnect notifications: " + disconnectedActorCallbacks);
        assertEquals(
                List.of(
                        "error:Session relocation route update timed out: moving-actor",
                        "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
    }

    @Test
    void monitorDisconnectWinsBeforeSealTimeoutAndClosesTheExactSessionOnce() throws Exception {
        FakeStream stream = new FakeStream();
        var peerSessions =
                new java.util.concurrent.ConcurrentHashMap<
                        RoutingId, ZLinkStreamRuntime.SessionState>();
        var sessions = new HashMap<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>>();
        sessions.put("stream", peerSessions);
        var fixture =
                startReplacement(
                        stream,
                        new ZLinkStateLane(),
                        () -> true,
                        ZLinkStreamRuntime::newReplyRetryExecutor,
                        generation -> generation == 5,
                        System::nanoTime,
                        sessions,
                        Duration.ofSeconds(30));
        runtimes.add(fixture.runtime());
        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor("relocation-race-actor", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();
        ZLinkStreamRuntime.SessionState retiredSession = peerSessions.get(PEER_A);
        assertTrue(retiredSession != null);
        var owner = fixture.runtime().sessionActors("stream", PEER_A);
        long bindingGeneration = owner.boundBindingGeneration(actorRef.actorId()).orElseThrow();
        var seal =
                sessionSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(81, 82),
                        actorRef,
                        PEER_A,
                        bindingGeneration);
        fixture.runtime()
                .handleSessionRelocationSeal(
                        MESH, seal.session().nodeRid(), actorRef.nodeRid(), seal)
                .toCompletableFuture()
                .join();

        stream.errorHandler.handle(PEER_A, MonitorEventType.DISCONNECTED, 0, "monitor close");
        assertEquals(
                List.of("error:monitor close", "disconnected"),
                session.transportClosed.get(5, TimeUnit.SECONDS));
        assertEquals(1, session.transportErrors.size());
        assertEquals(1, session.transportCallbacks.stream().filter("disconnected"::equals).count());
        awaitCondition(
                () -> !peerSessions.containsKey(PEER_A), "the first Session was not removed");

        stream.advanceRetirementWindow();
        stream.errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
        stream.enqueue(PEER_A, frame("reconnected-session", "{}"));
        awaitCondition(() -> TestSession.created.size() == 2, "Session 2 did not reconnect");
        TestSession reconnectedSession = TestSession.created.get(1);
        assertTrue(reconnectedSession.dispatchLatch.await(5, TimeUnit.SECONDS));
        assertSame(reconnectedSession, TestSession.lastSession.get());
        assertNotSame(retiredSession, peerSessions.get(PEER_A));

        fixture.runtime()
                .closeSessionForTransportError(
                        retiredSession, "relocation", new IllegalStateException("late close"));
        assertEquals(
                0,
                stream.disconnectCalls.get(),
                "a delayed close for Session 1 must not disconnect Session 2");
        stream.enqueue(PEER_A, frame("session-two-still-open", "{}"));
        awaitCondition(
                () -> reconnectedSession.packetNames.contains("session-two-still-open"),
                "the delayed close retired Session 2");
        assertFalse(reconnectedSession.transportClosed.isDone());
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute sessionAbort(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal) {
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                seal.relocation(),
                seal.coordinator(),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorIdentity(
                        seal.actor().actor().actorId(), seal.actor().actor().generation()),
                seal.session(),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                0,
                seal.actor().authorityOwnerGeneration(),
                null,
                0,
                0);
    }

    private static ServiceWireV1.SessionSealResult sealResult(
            ZLinkStreamRuntime runtime,
            ZLinkBackendActorRef actorRef,
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal)
            throws Exception {
        var reply =
                runtime.handleSessionRelocationSeal(
                                MESH, seal.session().nodeRid(), actorRef.nodeRid(), seal)
                        .toCompletableFuture()
                        .join();
        return reply.result();
    }

    @Test
    void boundSessionReplacementIsIdempotentAndFencedByTheRetiredOwner() throws Exception {
        TestSession.replacementMode = ReplacementMode.SUCCESS;
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();

        var command = replacement(actorRef);
        fixture.runtime()
                .handleBoundSessionReplaced(
                        MESH,
                        actorRef.nodeRid(),
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                                command.actorAuthority(),
                                new systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                        command.retiredSession().sessionOwnerNodeRid(),
                                        command.retiredSession().sessionOwnerNodeGeneration(),
                                        "stale-owner",
                                        command.retiredSession().sessionOwnerLeaseGeneration(),
                                        command.retiredSession().sessionRid(),
                                        command.retiredSession().retiredBindingGeneration())));
        assertEquals(0, session.replacementCallbacks.get());

        fixture.runtime().handleBoundSessionReplaced(MESH, actorRef.nodeRid(), command);
        fixture.runtime().handleBoundSessionReplaced(MESH, actorRef.nodeRid(), command);
        fixture.runtime()
                .handleBoundSessionReplaced(
                        MESH,
                        actorRef.nodeRid(),
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                                command.actorAuthority(),
                                new systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                        command.retiredSession().sessionOwnerNodeRid(),
                                        command.retiredSession().sessionOwnerNodeGeneration() + 1,
                                        command.retiredSession().sessionOwnerId(),
                                        command.retiredSession().sessionOwnerLeaseGeneration(),
                                        command.retiredSession().sessionRid(),
                                        command.retiredSession().retiredBindingGeneration())));

        assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
        assertTrue(stream.sessionClosingSendsLatch.await(2, TimeUnit.SECONDS));
        assertEquals(1, session.replacementCallbacks.get());
        assertEquals(1, stream.sessionClosingSends.get());
    }

    @Test
    void actorReplacementRetainsSessionTurnUntilCallbackTerminal() throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor first =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkActor second =
                fixture.actors()
                        .getOrCreateLocalActor("second-replacement-actor", ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef firstRef = fixture.actors().currentRef(first);
        ZLinkBackendActorRef secondRef = fixture.actors().currentRef(second);
        for (ZLinkBackendActorRef actorRef : List.of(firstRef, secondRef)) {
            session.context()
                    .actors()
                    .bind(
                            new ActorRef(
                                    actorRef.actorId(),
                                    actorRef.generation(),
                                    MESH,
                                    actorRef.nodeRid()))
                    .toCompletableFuture()
                    .join();
        }

        var routes = fixture.runtime().sessionActors("stream", PEER_A);
        long firstGeneration = routes.boundBindingGeneration(firstRef.actorId()).orElseThrow();
        long secondGeneration = routes.boundBindingGeneration(secondRef.actorId()).orElseThrow();
        fixture.runtime()
                .handleBoundSessionReplaced(
                        MESH, firstRef.nodeRid(), replacement(firstRef, firstGeneration));
        assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
        fixture.runtime()
                .handleBoundSessionReplaced(
                        MESH, secondRef.nodeRid(), replacement(secondRef, secondGeneration));
        try {
            assertFalse(session.secondReplacementEntered.await(40, TimeUnit.MILLISECONDS));
            assertEquals(1, session.replacementCallbacks.get());
        } finally {
            session.replacementCompletion.complete(System.nanoTime());
        }
        assertTrue(session.secondReplacementEntered.await(5, TimeUnit.SECONDS));
        assertEquals(2, session.replacementCallbacks.get());
    }

    @Test
    void boundSessionReplacementDeadlineClosesAStalledCallback() throws Exception {
        TestSession.replacementMode = ReplacementMode.PENDING;
        FakeStream stream = new FakeStream();
        ReplacementFixture fixture = startReplacement(stream);
        runtimes.add(fixture.runtime());

        TestSession session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        ZLinkActor actor =
                fixture.actors()
                        .getOrCreateLocalActor(REPLACEMENT_ACTOR, ZLinkActor.class)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        ZLinkBackendActorRef actorRef = fixture.actors().currentRef(actor);
        session.context()
                .actors()
                .bind(
                        new ActorRef(
                                actorRef.actorId(),
                                actorRef.generation(),
                                MESH,
                                actorRef.nodeRid()))
                .toCompletableFuture()
                .join();

        long started = System.nanoTime();
        fixture.runtime()
                .handleBoundSessionReplaced(MESH, actorRef.nodeRid(), replacement(actorRef));

        try {
            assertTrue(session.replacementEntered.await(5, TimeUnit.SECONDS));
            assertEquals(PEER_A, stream.disconnectedPeer.get(5, TimeUnit.SECONDS));
            assertEquals(1, session.replacementCallbacks.get());
            assertFalse(session.replacementCompletion.isDone());
            assertTrue(
                    stream.disconnectStartedAt - started >= TimeUnit.MILLISECONDS.toNanos(100),
                    "a stalled callback must close after its deadline");
        } finally {
            session.replacementCompletion.complete(System.nanoTime());
        }
    }

    private static ReplacementFixture startReplacement(FakeStream stream) {
        return startReplacement(
                stream,
                new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(),
                () -> true,
                ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream, ManualScheduledExecutor replyRetryExecutor) {
        return startReplacement(
                stream,
                new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(),
                () -> true,
                () -> replyRetryExecutor);
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane) {
        return startReplacement(
                stream, stateLane, () -> true, ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    @Test
    void descriptorUnavailableAndMalformedCommandRecordDropOutcome() throws Exception {
        var available = new java.util.concurrent.atomic.AtomicBoolean(true);
        var fixture =
                startReplacement(
                        new FakeStream(),
                        new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane(),
                        available::get);
        runtimes.add(fixture.runtime());
        var session = awaitSession();
        assertTrue(session.dispatchLatch.await(5, TimeUnit.SECONDS));
        var actorRef = new ZLinkBackendActorRef(RoutingId.from("actor-node"), REPLACEMENT_ACTOR, 7);
        List<String> lines = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        lines.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(handler);
        try {
            available.set(false);
            fixture.runtime()
                    .handleBoundSessionReplaced(MESH, actorRef.nodeRid(), replacement(actorRef));
            var seal =
                    sessionSeal(
                            new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                            actorRef,
                            PEER_A,
                            1);
            assertThrows(
                    CompletionException.class,
                    () ->
                            fixture.runtime()
                                    .handleSessionRelocationSeal(
                                            MESH,
                                            seal.session().nodeRid(),
                                            actorRef.nodeRid(),
                                            seal)
                                    .toCompletableFuture()
                                    .join());
            ZLinkTelemetryTestFence.awaitIdle();
            var drops =
                    lines.stream()
                            .filter(line -> line.contains("reason=location_unavailable"))
                            .toList();
            assertEquals(2, drops.size());
            assertTrue(
                    drops.stream()
                            .allMatch(
                                    line ->
                                            line.contains("phase=dropped")
                                                    && line.contains("outcome=dropped")));
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(handler);
        }
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane,
            java.util.function.BooleanSupplier ownerAvailable) {
        return startReplacement(
                stream, stateLane, ownerAvailable, ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane,
            java.util.function.BooleanSupplier ownerAvailable,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory) {
        return startReplacement(
                stream,
                stateLane,
                ownerAvailable,
                replyRetryExecutorFactory,
                generation -> generation == 5,
                System::nanoTime);
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane stateLane,
            java.util.function.BooleanSupplier ownerAvailable,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory,
            java.util.function.LongPredicate acceptedLease,
            java.util.function.LongSupplier nanoTime) {
        return startReplacement(
                stream,
                stateLane,
                ownerAvailable,
                replyRetryExecutorFactory,
                acceptedLease,
                nanoTime,
                new HashMap<>());
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            ZLinkStateLane stateLane,
            java.util.function.BooleanSupplier ownerAvailable,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory,
            java.util.function.LongPredicate acceptedLease,
            java.util.function.LongSupplier nanoTime,
            Map<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>> sessions) {
        return startReplacement(
                stream,
                stateLane,
                ownerAvailable,
                replyRetryExecutorFactory,
                acceptedLease,
                nanoTime,
                sessions,
                Duration.ofSeconds(30));
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream, Duration sessionRelocationSealTimeout) {
        return startReplacement(
                stream,
                new ZLinkStateLane(),
                () -> true,
                ZLinkStreamRuntime::newReplyRetryExecutor,
                generation -> generation == 5,
                System::nanoTime,
                new HashMap<>(),
                sessionRelocationSealTimeout);
    }

    private static ReplacementFixture startReplacement(
            FakeStream stream,
            ZLinkStateLane stateLane,
            java.util.function.BooleanSupplier ownerAvailable,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory,
            java.util.function.LongPredicate acceptedLease,
            java.util.function.LongSupplier nanoTime,
            Map<String, Map<RoutingId, ZLinkStreamRuntime.SessionState>> sessions,
            Duration sessionRelocationSealTimeout) {
        stream.enqueue(PEER_A, frame("initial", "{}"));
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setSessionReplacementCallbackTimeout(Duration.ofMillis(100));
        options.configureLocations().setSessionRelocationSealTimeout(sessionRelocationSealTimeout);
        boolean nativeRelay = stream instanceof PendingBindingStream;
        if (nativeRelay) {
            options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        }
        options.addStreamNode("stream")
                .bind("tcp://127.0.0.1:18081")
                .registerSession(TestSession.class);
        ZLinkFrameworkRegistration registration = options.registration();
        ZLinkJsonMessageSerializer serializer = new ZLinkJsonMessageSerializer();
        var nodeRid = RoutingId.from("session-owner-node");
        var spotNode = newProbeSpotNode(new AtomicInteger(), nodeRid);
        ZLinkActorRuntime actors =
                new ZLinkActorRuntime(
                        spotNode,
                        Map.of("probe", ProbeFactory.class),
                        Duration.ofSeconds(1),
                        serializer,
                        ZLinkHandlerActivator.reflection());
        actors.setMeshName(MESH);
        var requestedPeer = new java.util.concurrent.atomic.AtomicReference<RoutingId>();
        var requestedGeneration = new java.util.concurrent.atomic.AtomicLong();
        var reconcileRequested = new CountDownLatch(1);
        ZLinkInternalMeshNode ownerNode =
                (ZLinkInternalMeshNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalMeshNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalMeshNode.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "routingId" ->
                                                    RoutingId.from("session-owner-node");
                                            case "lifecycleGeneration" -> 3L;
                                            case "localAuthorityLeaseGeneration" -> 5L;
                                            case "matchesLocalSessionOwner" ->
                                                    ownerAvailable.getAsBoolean()
                                                            && RoutingId.from("session-owner-node")
                                                                    .equals(arguments[0])
                                                            && (Long) arguments[1] == 3
                                                            && "session-owner".equals(arguments[2])
                                                            && acceptedLease.test(
                                                                    (Long) arguments[3]);
                                            case "localSessionOwner" ->
                                                    ownerAvailable.getAsBoolean()
                                                            ? java.util.Optional.of(
                                                                    new ZLinkInternalMeshNode
                                                                            .PeerAuthorityFence(
                                                                            RoutingId.from(
                                                                                    "session-owner-node"),
                                                                            3,
                                                                            "session-owner",
                                                                            5))
                                                            : java.util.Optional.empty();
                                            case "requestPeerReconcile" -> {
                                                requestedPeer.set((RoutingId) arguments[0]);
                                                requestedGeneration.set((Long) arguments[1]);
                                                reconcileRequested.countDown();
                                                yield null;
                                            }
                                            case "secureSessionOwnerRoute" ->
                                                    throw new AssertionError(
                                                            "Session seal must not wait for target"
                                                                    + " route readiness");
                                            default -> defaultValue(method.getReturnType());
                                        });
        ZLinkStreamRuntime runtime =
                new ZLinkStreamRuntime(
                                new FakeProvider(stream),
                                new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                                registration,
                                Map.of(MESH, spotNode),
                                Map.of(MESH, ownerNode),
                                serializer,
                                actors,
                                ZLinkHandlerActivator.reflection(),
                                null,
                                null,
                                new FakeContext(),
                                false,
                                (ignoredBackend, ignoredKey) ->
                                        (ignoredSubmission, ignoredCleanup) ->
                                                CompletableFuture.failedFuture(
                                                        new IllegalStateException(
                                                                "one-way admission factory is"
                                                                        + " required")),
                                nanoTime,
                                () ->
                                        java.util.concurrent.Executors
                                                .newSingleThreadScheduledExecutor(
                                                        task -> {
                                                            Thread thread =
                                                                    new Thread(
                                                                            task,
                                                                            "zlink-stream-liveness");
                                                            thread.setDaemon(true);
                                                            return thread;
                                                        }),
                                stateLane,
                                sessions,
                                replyRetryExecutorFactory)
                        .start();
        return new ReplacementFixture(
                runtime, actors, requestedPeer, requestedGeneration, reconcileRequested);
    }

    private static ZLinkInternalSpotNode newProbeSpotNode(AtomicInteger actorCreates) {
        return newProbeSpotNode(actorCreates, RoutingId.from("actor-node"));
    }

    private static ZLinkInternalSpotNode newProbeSpotNode(
            AtomicInteger actorCreates, RoutingId nodeRid) {
        return (ZLinkInternalSpotNode)
                Proxy.newProxyInstance(
                        ZLinkInternalSpotNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalSpotNode.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "routingId" -> nodeRid;
                                    case "createActor" -> {
                                        actorCreates.incrementAndGet();
                                        if (arguments[1] instanceof Message request) {
                                            request.close();
                                        }
                                        yield new ZLinkBackendActorRef(
                                                nodeRid, (String) arguments[0], 7);
                                    }
                                    case "localAuthorityLeaseGeneration" -> 11L;
                                    case "localNodeGeneration" -> 3L;
                                    case "boundSessionRoute" -> Optional.empty();
                                    case "rememberActorAuthority", "observeActorAuthority" -> null;
                                    default -> defaultValue(method.getReturnType());
                                });
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement(
            ZLinkBackendActorRef actorRef) {
        return replacement(actorRef, 1);
    }

    private static ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement(
            ZLinkBackendActorRef actorRef, long bindingGeneration) {
        return new ZLinkServiceM6BWireCodec.BoundSessionReplaced(
                new ZLinkServiceM6BWireCodec.ActorRouteFence(actorRef, 3, 7, 11),
                new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                        RoutingId.from("session-owner-node"),
                        3,
                        "session-owner",
                        5,
                        PEER_A,
                        bindingGeneration));
    }

    private record ReplacementFixture(
            ZLinkStreamRuntime runtime,
            ZLinkActorRuntime actors,
            java.util.concurrent.atomic.AtomicReference<RoutingId> requestedPeer,
            java.util.concurrent.atomic.AtomicLong requestedGeneration,
            CountDownLatch reconcileRequested) {}

    private enum ReplacementMode {
        NONE,
        SUCCESS,
        FAILURE,
        PENDING
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == char.class) {
            return '\0';
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == float.class) {
            return 0F;
        }
        if (type == double.class) {
            return 0D;
        }
        return null;
    }

    private ZLinkStreamRuntime start(FakeStream stream, long hwm) {
        return start(stream, hwm, 64 * 1024);
    }

    private ZLinkStreamRuntime start(FakeStream stream, long hwm, long maxMessageSize) {
        return start(stream, hwm, maxMessageSize, ignored -> {});
    }

    private ZLinkStreamRuntime start(
            FakeStream stream,
            long hwm,
            long maxMessageSize,
            java.util.function.Consumer<ZLinkFrameworkRegistration> configure) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        ZLinkFrameworkRegistration registration = streamRegistration(options, maxMessageSize);
        configure.accept(registration);
        return start(stream, registration);
    }

    private ZLinkFrameworkRegistration streamRegistration(
            DefaultZLinkFrameworkOptions options, long maxMessageSize) {
        var streamNode =
                options.addStreamNode("stream")
                        .bind("tcp://127.0.0.1:18081")
                        .registerSession(TestSession.class);
        streamNode.configureSocket().setMaxMessageSize(maxMessageSize);
        return options.registration();
    }

    private ZLinkStreamRuntime start(FakeStream stream, ZLinkFrameworkRegistration registration) {
        return start(new FakeProvider(stream), registration);
    }

    private ZLinkStreamRuntime start(
            FakeProvider provider, ZLinkFrameworkRegistration registration) {
        return start(provider, registration, null);
    }

    private ZLinkStreamRuntime start(
            FakeProvider provider,
            ZLinkFrameworkRegistration registration,
            ZLinkActorRuntime actors) {
        return start(provider, registration, actors, new CompletableFuture<>(), Map.of());
    }

    private ZLinkStreamRuntime start(
            FakeProvider provider,
            ZLinkFrameworkRegistration registration,
            ZLinkActorRuntime actors,
            Map<String, ZLinkInternalSpotNode> actorSpotNodes) {
        return start(provider, registration, actors, new CompletableFuture<>(), actorSpotNodes);
    }

    private ZLinkStreamRuntime start(
            FakeProvider provider,
            ZLinkFrameworkRegistration registration,
            ZLinkActorRuntime actors,
            CompletableFuture<Throwable> forced) {
        return start(provider, registration, actors, forced, Map.of());
    }

    private ZLinkStreamRuntime start(
            FakeProvider provider,
            ZLinkFrameworkRegistration registration,
            ZLinkActorRuntime actors,
            CompletableFuture<Throwable> forced,
            Map<String, ZLinkInternalSpotNode> actorSpotNodes) {
        lastRegistration = registration;
        return new ZLinkStreamRuntime(
                        provider,
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        registration,
                        actorSpotNodes,
                        Map.of(),
                        new ZLinkJsonMessageSerializer(),
                        actors,
                        ZLinkHandlerActivator.reflection(),
                        null,
                        null,
                        new FakeContext(),
                        false,
                        (ignoredBackend, ignoredKey) ->
                                (ignoredReady, ignoredShutdown) ->
                                        CompletableFuture.completedFuture(null))
                .start(forced);
    }

    private ZLinkStreamRuntime startWithCustomReceiveCodec(FakeStream stream) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("stream")
                .bind("tcp://127.0.0.1:18081")
                .registerSession(TestSession.class);
        ZLinkFrameworkRegistration registration = options.registration();
        ZLinkCodecRegistration codecs = registration.codecs();
        codecs.addSerializer(
                "application/x-wire", new WirePayloadSerializer(), WirePayload.class::equals);
        codecs.addStreamCodec("application/x-wire", ZLinkStreamCodec.PROTOBUF);
        codecs.freeze();
        ZLinkMessageSerializer serializer =
                codecs.serializerWithFallback(new ZLinkJsonMessageSerializer());
        lastRegistration = registration;
        return new ZLinkStreamRuntime(
                        new FakeProvider(stream),
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        registration,
                        Map.of(),
                        Map.of(),
                        serializer,
                        null,
                        ZLinkHandlerActivator.reflection(),
                        null,
                        null,
                        new FakeContext(),
                        false,
                        (ignoredBackend, ignoredKey) ->
                                (ignoredReady, ignoredShutdown) ->
                                        CompletableFuture.completedFuture(null))
                .start();
    }

    static AutoCloseable installClosedMetricSink(List<String> closeReasons) {
        return installClosedMetricSink(closeReasons, () -> {});
    }

    static AutoCloseable installClosedMetricSink(
            List<String> closeReasons, Runnable closeReasonRecorded) {
        return ZLinkRuntimeMetrics.install(
                new ZLinkRuntimeMetrics.Sink() {
                    @Override
                    public void increment(String name, Map<String, String> tags) {
                        if ("zlink.stream.connections.closed".equals(name)) {
                            closeReasons.add(tags.get("close_reason"));
                            closeReasonRecorded.run();
                        }
                    }
                });
    }

    private static TestSession awaitSession() throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(SETUP_WAIT_SECONDS);
        while (System.nanoTime() < deadline) {
            TestSession session = TestSession.lastSession.get();
            if (session != null) {
                return session;
            }
            Thread.sleep(1);
        }
        throw new AssertionError("STREAM session was not created");
    }

    private static Handler capturingHandler(List<String> messages) {
        return new Handler() {
            @Override
            public void publish(LogRecord record) {
                messages.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
    }

    private static Handler capturingHandler(List<String> messages, RoutingId peer) {
        String expectedPeer = peer.toString();
        return new Handler() {
            @Override
            public void publish(LogRecord record) {
                // Drop only other peers' records; keep this peer's and unattributed ones.
                String message = record.getMessage();
                if (message == null) {
                    messages.add(String.valueOf(message));
                    return;
                }
                for (String field : message.split(" ")) {
                    if (field.startsWith("peer=")
                            && !field.substring("peer=".length()).equals(expectedPeer)) {
                        return;
                    }
                }
                messages.add(message);
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
    }

    private static void awaitValue(AtomicInteger value, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (value.get() == expected) {
                return;
            }
            Thread.sleep(1);
        }
        assertEquals(expected, value.get());
    }

    private static byte[] frame(String packetName, String payload) {
        return frame(packetName, ZLinkStreamCodec.JSON, payload);
    }

    private static byte[] frame(String packetName, ZLinkStreamCodec codec, String payload) {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        codec,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        return ZLinkStreamFrameCodec.encode(
                ZLinkStreamHeaderCodec.encode(header), payload.getBytes(StandardCharsets.UTF_8));
    }

    private static byte[] controlFrame(String packetName) {
        return controlFrame(packetName, new byte[0]);
    }

    private static byte[] controlFrame(String packetName, byte[] payload) {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.CONTROL,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        return ZLinkStreamFrameCodec.encode(ZLinkStreamHeaderCodec.encode(header), payload);
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition)
            throws Exception {
        awaitCondition(condition, "condition was not reached");
    }

    private static void awaitCondition(java.util.function.BooleanSupplier condition, String message)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(condition.getAsBoolean(), message);
    }

    /** Whether any live thread currently executes code of the named class. */
    private static boolean anyThreadRuns(String className) {
        return Thread.getAllStackTraces().values().stream()
                .flatMap(Arrays::stream)
                .anyMatch(frame -> frame.getClassName().equals(className));
    }

    public static class TestSession implements ZLinkSession {
        private static final AtomicReference<TestSession> lastSession = new AtomicReference<>();
        private static CompletableFuture<TestSession> connected = new CompletableFuture<>();
        private final List<ZLinkStreamError> transportErrors = new CopyOnWriteArrayList<>();
        private final List<String> transportCallbacks = new ArrayList<>();
        private final CompletableFuture<List<String>> transportClosed = new CompletableFuture<>();
        private static final AtomicInteger createdCount = new AtomicInteger();
        private static volatile boolean holdFirstDispatch;
        private static volatile boolean failNextConstruction;
        private static volatile Runnable constructionHook;
        private static volatile CompletableFuture<Void> connectedGate;
        private static volatile CompletableFuture<Void> connectedEntered;
        private static volatile Consumer<String> connectionOrderProbe;
        static volatile Runnable onDisconnectedHook;
        static volatile BiFunction<TestSession, ZLinkSessionDispatchContext, CompletionStage<Void>>
                dispatchHook;
        private static volatile boolean recordCreationCallbacks;
        private final List<String> creationCallbacks = new CopyOnWriteArrayList<>();
        private static volatile ReplacementMode replacementMode = ReplacementMode.NONE;
        private static volatile boolean decodeWirePayload;
        private static volatile boolean replyOnDispatch;
        private static volatile AuthenticationWork authenticationWork;
        private static final List<TestSession> created = new CopyOnWriteArrayList<>();
        private static final AtomicReference<WirePayload> decodedWirePayload =
                new AtomicReference<>();
        private final ZLinkSessionContext context;
        private final CountDownLatch dispatchLatch = new CountDownLatch(1);
        private final CountDownLatch secondDispatchLatch = new CountDownLatch(1);
        private final CompletableFuture<Void> firstDispatch = new CompletableFuture<>();
        private final AtomicInteger dispatchCount = new AtomicInteger();
        private final AtomicInteger replacementCallbacks = new AtomicInteger();
        private final CountDownLatch replacementEntered = new CountDownLatch(1);
        private final CountDownLatch secondReplacementEntered = new CountDownLatch(1);
        private final CompletableFuture<Long> replacementCompletion = new CompletableFuture<>();
        private final List<String> packetNames = Collections.synchronizedList(new ArrayList<>());

        public TestSession(ZLinkSessionContext context) {
            if (constructionHook != null) {
                constructionHook.run();
            }
            if (failNextConstruction) {
                failNextConstruction = false;
                throw new IllegalStateException("test session construction failure");
            }
            this.context = context;
            created.add(this);
            createdCount.incrementAndGet();
            lastSession.set(this);
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            if (recordCreationCallbacks) {
                creationCallbacks.add("connected");
            }
            Consumer<String> orderProbe = connectionOrderProbe;
            if (orderProbe != null) orderProbe.accept("onConnected-enter");
            connected.complete(this);
            CompletableFuture<Void> entered = connectedEntered;
            if (entered != null) entered.complete(null);
            CompletableFuture<Void> gate = connectedGate;
            return gate == null
                    ? CompletableFuture.completedFuture(null)
                    : gate.thenRun(
                            () -> {
                                Consumer<String> probe = connectionOrderProbe;
                                if (probe != null) probe.accept("onConnected-complete");
                            });
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            Runnable hook = onDisconnectedHook;
            if (hook != null) {
                hook.run();
            }
            transportCallbacks.add("disconnected");
            transportClosed.complete(List.copyOf(transportCallbacks));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            transportErrors.add(error);
            transportCallbacks.add("error:" + error.message());
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onActorBindingReplaced(String actorId) {
            if (replacementCallbacks.incrementAndGet() == 2) {
                secondReplacementEntered.countDown();
            }
            replacementEntered.countDown();
            return switch (replacementMode) {
                case SUCCESS -> {
                    replacementCompletion.complete(System.nanoTime());
                    yield CompletableFuture.completedFuture(null);
                }
                case NONE -> CompletableFuture.completedFuture(null);
                case FAILURE ->
                        CompletableFuture.failedFuture(
                                new IllegalStateException("replacement callback failure"));
                case PENDING -> replacementCompletion.thenApply(ignored -> null);
            };
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            Consumer<String> orderProbe = connectionOrderProbe;
            if (orderProbe != null) orderProbe.accept("packet-handler");
            if (recordCreationCallbacks) {
                creationCallbacks.add("packet");
            }
            if (decodeWirePayload) {
                decodedWirePayload.set(payload.decode(WirePayload.class));
            }
            // Record the name before publishing the count: tests that wait for dispatchCount
            // then read packetNames from another thread.
            packetNames.add(dispatch.packetName());
            int count = dispatchCount.incrementAndGet();
            dispatchLatch.countDown();
            var hook = dispatchHook;
            if (hook != null) {
                CompletionStage<Void> hooked = hook.apply(this, dispatch);
                if (hooked != null) return hooked;
            }
            if (replyOnDispatch && dispatch.canReply()) {
                return context.client().reply(Map.of("ok", true)).submit();
            }
            var work = authenticationWork;
            if (work != null && context.routingId().orElseThrow().equals(work.peer)) {
                return work.run();
            }
            if (count == 1 && holdFirstDispatch) {
                return firstDispatch;
            }
            secondDispatchLatch.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final ActorRef TOKEN_ACTOR =
            new ActorRef("token-actor", 7, MESH, RoutingId.from("actor-node"));

    private record TokenLogin(String token) {}

    public static class TokenSession extends TestSession {
        private boolean verified;

        public TokenSession(ZLinkSessionContext context) {
            super(context);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            var login = payload.decode(TokenLogin.class);
            verified =
                    context()
                            .connectTokens()
                            .tryVerify(
                                    Base64.getDecoder().decode(login.token()),
                                    ConnectTokenFixture.CLIENT)
                            .isPresent();
            if (!verified) {
                return CompletableFuture.completedFuture(null);
            }
            return context().actors().bind(TOKEN_ACTOR).thenAccept(bound -> {});
        }
    }

    public static final class TlsTokenSession extends TokenSession {
        public TlsTokenSession(ZLinkSessionContext context) {
            super(context);
        }
    }

    public static final class SecondarySession extends TestSession {
        public SecondarySession(ZLinkSessionContext context) {
            super(context);
        }
    }

    private record WirePayload(String marker) {}

    private static final class WirePayloadSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            return ZLinkEncodedPayload.from("CUSTOM".getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            return type.cast(new WirePayload("CUSTOM"));
        }
    }

    public static final class ProbeFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new ProbeActor(context));
        }
    }

    private record ProbeActor(ZLinkActorContext context) implements ZLinkActor {}

    private static final class FakeProvider implements ZLinkBackendAdapterProvider {
        private final Supplier<FakeStream> streams;

        private FakeProvider(FakeStream stream) {
            this(() -> stream);
        }

        private FakeProvider(Supplier<FakeStream> streams) {
            this.streams = streams;
        }

        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            return (context, meshNode) -> streams.get();
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }
    }

    public static class SecondaryTestSession extends TestSession {
        public SecondaryTestSession(ZLinkSessionContext context) {
            super(context);
        }
    }

    private static final class FakeContext implements ZLinkBackendContext {
        private final AtomicInteger closeCalls = new AtomicInteger();

        @Override
        public String name() {
            return "fake-context";
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
        }

        @Override
        public void shutdown() {}
    }

    static class FakeStream implements ZLinkBackendStreamSocket {
        private final List<Duration> lingers = new CopyOnWriteArrayList<>();
        private volatile java.util.function.Consumer<Duration> onSetLingerHook = ignored -> {};
        private volatile Runnable onSessionClosingSendHook = () -> {};
        private volatile Runnable onCloseHook = () -> {};
        final java.util.Map<RoutingId, ZLinkStreamRoute> routes =
                new java.util.concurrent.ConcurrentHashMap<>();
        // Injected delay: a connection's route is known only once its gate completes.
        final java.util.Map<RoutingId, CompletableFuture<Void>> routeGates =
                new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public Optional<ZLinkStreamRoute> route(RoutingId rid) {
            CompletableFuture<Void> gate = routeGates.get(rid);
            if (gate != null && !gate.isDone()) {
                return Optional.empty();
            }
            return Optional.ofNullable(routes.get(rid));
        }

        @Override
        public CompletionStage<Boolean> routeReady(
                RoutingId rid, CompletionStage<Void> sessionClosing) {
            CompletableFuture<Void> gate = routeGates.get(rid);
            return gate == null
                    ? CompletableFuture.completedFuture(true)
                    : gate.thenApply(ignored -> true)
                            .applyToEither(
                                    sessionClosing.thenApply(ignored -> false),
                                    reported -> reported);
        }

        volatile Runnable readabilityObserver = () -> {};
        private final Queue<ZLinkBackendStreamReceived> received = new ConcurrentLinkedQueue<>();
        private final AtomicInteger successfulReceives = new AtomicInteger();
        private final AtomicInteger receiveAttempts = new AtomicInteger();
        private final CompletableFuture<Void> secondSuccessfulReceive = new CompletableFuture<>();
        private final AtomicInteger readinessWaits = new AtomicInteger();
        private volatile java.util.function.LongSupplier readinessClock = () -> 0L;
        private volatile java.util.function.LongConsumer emptyReceiveObserver = ignored -> {};
        private final List<RoutingId> sessionClosingPeers =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final AtomicInteger livenessWakes = new AtomicInteger();
        private final AtomicInteger zeroReadinessWaits = new AtomicInteger();
        private final AtomicBoolean receiveReady = new AtomicBoolean();
        final AtomicInteger sessionClosingSends = new AtomicInteger();
        private final List<Integer> heartbeatPongPayloadLengths = new CopyOnWriteArrayList<>();
        private final AtomicInteger actorUnboundSubmissions = new AtomicInteger();
        private final CountDownLatch sessionClosingSendsLatch = new CountDownLatch(1);
        private CompletableFuture<Void> disconnectGate = CompletableFuture.completedFuture(null);
        private final CompletableFuture<RoutingId> disconnectedPeer = new CompletableFuture<>();
        private final List<RoutingId> disconnectedPeers =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final AtomicInteger disconnectCalls = new AtomicInteger();
        private volatile long disconnectStartedAt;
        private boolean completeClosingControlSend = true;
        private final CompletableFuture<Void> closingControlCompletion = new CompletableFuture<>();
        private final CountDownLatch firstReceiveEntered = new CountDownLatch(1);
        private final CountDownLatch firstReceiveRelease = new CountDownLatch(1);
        private volatile java.util.function.IntConsumer receiveAttemptObserver = ignored -> {};
        private volatile boolean blockFirstReceive;
        private volatile boolean ignoreFirstReceiveInterrupt;
        private volatile boolean failHeartbeatPongSend;
        private volatile boolean failHeartbeatPingSend;
        private volatile boolean deferHeartbeatPongSend;
        private final List<RoutingId> heartbeatPingPeers =
                new java.util.concurrent.CopyOnWriteArrayList<>();
        private final CountDownLatch heartbeatPingAttempted = new CountDownLatch(2);
        final CountDownLatch heartbeatPongAsyncAttempted = new CountDownLatch(1);
        private final AtomicInteger synchronousHeartbeatPongSends = new AtomicInteger();
        private final CompletableFuture<Void> deferredHeartbeatPong = new CompletableFuture<>();
        private final AtomicInteger closeCalls = new AtomicInteger();
        ZLinkBackendStreamErrorHandler errorHandler;
        boolean manualReady;
        Runnable monitorDrain = () -> {};
        Runnable monitorTurn;
        final java.util.Set<RoutingId> announced =
                java.util.concurrent.ConcurrentHashMap.newKeySet();

        @Override
        public CompletionStage<Void> drainMonitor(
                RoutingId rid, java.util.function.BooleanSupplier waiting) {
            if (monitorTurn != null) {
                assertTrue(waiting.getAsBoolean());
                monitorTurn.run();
                if (waiting.getAsBoolean())
                    errorHandler.handle(PEER_A, MonitorEventType.CONNECTION_READY, 0, "ready");
            }
            monitorDrain.run();
            return CompletableFuture.completedFuture(null);
        }

        void enqueue(RoutingId routingId, byte[] bytes) {
            enqueuePacket(routingId, bytes, null);
        }

        private void enqueueTracked(RoutingId routingId, byte[] bytes, AtomicInteger ownerCloses) {
            enqueuePacket(routingId, bytes, ownerCloses);
        }

        void enqueueEmptyParts(RoutingId routingId) {
            Message header = Message.from(new byte[0]);
            Message body = Message.from(new byte[0]);
            received.add(
                    new ZLinkBackendStreamReceived(
                            Optional.ofNullable(routingId),
                            header,
                            body,
                            () -> {
                                header.close();
                                body.close();
                            }));
        }

        private void enqueuePacket(RoutingId routingId, byte[] bytes, AtomicInteger ownerCloses) {
            enqueuePacket(routingId, bytes, ownerCloses, null);
        }

        private void enqueuePacket(
                RoutingId routingId,
                byte[] bytes,
                AtomicInteger ownerCloses,
                systems.zlink.contracts.sockets.StreamSocket.UdpMessageInfo udpInfo) {
            ByteBuffer encoded = ByteBuffer.wrap(bytes);
            int headerSize =
                    bytes.length >= 6 ? Short.toUnsignedInt(encoded.getShort()) : bytes.length;
            int bodySize = bytes.length >= 6 ? encoded.getInt() : 0;
            boolean complete =
                    headerSize >= 0 && bodySize >= 0 && bytes.length == 6L + headerSize + bodySize;
            byte[] headerBytes;
            byte[] bodyBytes;
            if (complete) {
                headerBytes = new byte[headerSize];
                bodyBytes = new byte[bodySize];
                encoded.get(headerBytes);
                encoded.get(bodyBytes);
            } else {
                headerBytes = bytes.clone();
                bodyBytes = new byte[0];
            }
            Message header = Message.from(headerBytes);
            Message body = Message.from(bodyBytes);
            received.add(
                    new ZLinkBackendStreamReceived(
                            Optional.of(routingId),
                            header,
                            body,
                            () -> {
                                header.close();
                                body.close();
                                if (ownerCloses != null) {
                                    ownerCloses.incrementAndGet();
                                }
                            },
                            udpInfo));
        }

        private void blockFirstReceive() {
            blockFirstReceive = true;
        }

        private void blockFirstReceiveIgnoringInterrupt() {
            blockFirstReceive = true;
            ignoreFirstReceiveInterrupt = true;
        }

        @Override
        public String name() {
            return "fake-stream";
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
            onCloseHook.run();
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void setTlsServer(
                String certificatePath, String keyPath, boolean requireClientCertificate) {}

        @Override
        public void setLinger(java.time.Duration linger) {
            lingers.add(linger);
            onSetLingerHook.accept(linger);
        }

        @Override
        public void setMaxMessageSize(long value) {
            maxMessageSize = value;
        }

        private long maxMessageSize;

        void advanceRetirementWindow() {
            for (int n = 0; n < 4096; ++n)
                errorHandler.handle(
                        RoutingId.from("retired-" + n), MonitorEventType.DISCONNECTED, 0, "closed");
        }

        private boolean announceFor(ZLinkBackendStreamReceived frame) {
            if (manualReady
                    || frame.header().size() == 0
                    || (maxMessageSize > 0
                            && frame.header().size() + frame.body().size() > maxMessageSize))
                return false;
            try {
                return ZLinkStreamHeaderCodec.decodeOrPlain(frame.header().toByteArray()).kind()
                        != ZLinkStreamMessageKind.CONTROL;
            } catch (RuntimeException malformed) {
                return false;
            }
        }

        void awaitReaderProgress() throws Exception {
            int startingWaits = readinessWaits.get();
            awaitCondition(() -> readinessWaits.get() >= startingWaits + 2);
        }

        boolean awaitSessionClosingSendAttempt(long timeout, TimeUnit unit)
                throws InterruptedException {
            return sessionClosingSendsLatch.await(timeout, unit);
        }

        @Override
        public void wakeReceive() {
            livenessWakes.incrementAndGet();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            Runnable observer = readabilityObserver;
            readabilityObserver = () -> {};
            observer.run();
            readinessWaits.incrementAndGet();
            if (timeout.isZero()) {
                zeroReadinessWaits.incrementAndGet();
            }
            long started = readinessClock.getAsLong();
            boolean readable = !received.isEmpty();
            if (!readable) {
                emptyReceiveObserver.accept(started);
            }
            receiveReady.set(readable);
            return readable;
        }

        @Override
        public ZLinkBackendStreamReceived recv() {
            if (!receiveReady.get()) {
                throw new AssertionError("STREAM recv was called before readiness");
            }
            if (blockFirstReceive) {
                blockFirstReceive = false;
                firstReceiveEntered.countDown();
                try {
                    if (ignoreFirstReceiveInterrupt) {
                        while (true) {
                            try {
                                firstReceiveRelease.await();
                                break;
                            } catch (InterruptedException ignored) {
                                // The fake backend models a native receive that
                                // cannot be cancelled by an executor interrupt.
                            }
                        }
                    } else if (!firstReceiveRelease.await(5, TimeUnit.SECONDS)) {
                        throw new AssertionError("first STREAM receive was not released");
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("first STREAM receive was interrupted", interrupted);
                }
            }
            receiveAttemptObserver.accept(receiveAttempts.incrementAndGet());
            ZLinkBackendStreamReceived next = received.poll();
            if (next == null) {
                receiveReady.set(false);
                emptyReceiveObserver.accept(readinessClock.getAsLong());
            }
            if (next != null) {
                if (announceFor(next))
                    next.routingId()
                            .ifPresent(
                                    rid -> {
                                        if (announced.add(rid))
                                            errorHandler.handle(
                                                    rid,
                                                    MonitorEventType.CONNECTION_READY,
                                                    0,
                                                    "ready");
                                    });
                if (successfulReceives.incrementAndGet() == 2) {
                    secondSuccessfulReceive.complete(null);
                }
            }
            return next;
        }

        @Override
        public void disconnectPeer(RoutingId routingId) {
            disconnectedPeers.add(routingId);
            disconnectStartedAt = System.nanoTime();
            disconnectCalls.incrementAndGet();
            disconnectedPeer.complete(routingId);
            disconnectGate.join();
        }

        @Override
        public void onTransportError(ZLinkBackendStreamErrorHandler handler) {
            errorHandler = handler;
        }

        @Override
        public void startSessionService() {}

        @Override
        public boolean send(RoutingId routingId, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public boolean send(
                RoutingId routingId, String packetName, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public boolean send(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            if (ZLinkStreamActorControl.UNBOUND.equals(header.packetName())) {
                actorUnboundSubmissions.incrementAndGet();
            }
            if (HEARTBEAT_PING.equals(header.packetName())) {
                heartbeatPingPeers.add(routingId);
                heartbeatPingAttempted.countDown();
                if (failHeartbeatPingSend) {
                    throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                }
            }
            if (failHeartbeatPongSend && HEARTBEAT_PONG.equals(header.packetName())) {
                return false;
            }
            if (deferHeartbeatPongSend && HEARTBEAT_PONG.equals(header.packetName())) {
                synchronousHeartbeatPongSends.incrementAndGet();
                return true;
            }
            if (ZLinkSessionClosingControl.NAME.equals(header.packetName())) {
                sessionClosingPeers.add(routingId);
                sessionClosingSends.incrementAndGet();
                sessionClosingSendsLatch.countDown();
            }
            return true;
        }

        @Override
        public CompletionStage<Void> sendAsync(
                RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
            if (HEARTBEAT_PONG.equals(header.packetName())) {
                heartbeatPongPayloadLengths.add(parts.stream().mapToInt(Message::size).sum());
                heartbeatPongAsyncAttempted.countDown();
            }
            if (ZLinkSessionClosingControl.NAME.equals(header.packetName())) {
                sessionClosingPeers.add(routingId);
                sessionClosingSends.incrementAndGet();
                onSessionClosingSendHook.run();
                sessionClosingSendsLatch.countDown();
                return completeClosingControlSend
                        ? CompletableFuture.completedFuture(null)
                        : closingControlCompletion;
            }
            if (deferHeartbeatPongSend && HEARTBEAT_PONG.equals(header.packetName())) {
                heartbeatPongAsyncAttempted.countDown();
                return deferredHeartbeatPong;
            }
            return ZLinkBackendStreamSocket.super.sendAsync(routingId, header, parts);
        }

        @Override
        public CompletionStage<List<Message>> requestExactActor(
                ZLinkBackendActorRef actor,
                ZLinkStreamHeader header,
                List<Message> parts,
                Duration timeout) {
            Message.closeAll(parts);
            var responseHeader =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.RESPONSE,
                            ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.of(header.requestSequence().orElse(1L)),
                            header.packetName(),
                            Map.of());
            return CompletableFuture.completedFuture(
                    List.of(
                            Message.from(
                                    ZLinkStreamFrameCodec.encode(
                                            ZLinkStreamHeaderCodec.encode(responseHeader),
                                            new byte[0]))));
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                long requestSeq,
                String packetName,
                List<Message> parts,
                SendFlags flags) {
            return true;
        }

        @Override
        public boolean reply(
                RoutingId routingId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            return true;
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                int actorSlot,
                int udpGeneration) {
            return bindActor(sessionRid, actor);
        }

        @Override
        public ZLinkBackendActorBindOperation bindActor(
                RoutingId sessionRid, ZLinkBackendActorRef actor) {
            return timeout -> CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> releaseDisconnectedActor(
                RoutingId sessionRid, String actorId, long generation, Duration timeout) {
            return unbindActor(sessionRid, actorId).submit(timeout);
        }

        @Override
        public ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId) {
            return timeout -> CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean sendBoundActor(
                RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags) {
            return true;
        }

        @Override
        public boolean relayBoundActor(
                RoutingId sessionRid,
                String actorId,
                ZLinkStreamHeader header,
                List<Message> parts,
                SendFlags flags) {
            return true;
        }
    }
}
