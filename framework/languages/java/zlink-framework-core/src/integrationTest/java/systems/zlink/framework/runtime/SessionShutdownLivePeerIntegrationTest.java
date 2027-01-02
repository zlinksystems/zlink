package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorCallbackCancellation;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkSessionBindingIdentity;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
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

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class SessionShutdownLivePeerIntegrationTest {
    private static final String MESH_NAME = "live-peer-game";
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration SHUTDOWN_DEADLINE = Duration.ofSeconds(5);
    private static final Duration FAST_SHUTDOWN_BOUND = Duration.ofMillis(2500);
    private static final Duration MAX_CLOSE_LINGER = Duration.ofMillis(1000);
    private static final Duration FORCED_SHUTDOWN_DEADLINE = Duration.ofMillis(200);
    private static final CompletionStage<Void> DONE = CompletableFuture.completedFuture(null);
    private static final AtomicInteger SEQUENCE = new AtomicInteger();
    private static final AtomicReference<SessionObservations> ACTIVE_SESSION =
            new AtomicReference<>();
    private static final AtomicReference<ActorObservations> ACTIVE_ACTOR = new AtomicReference<>();

    @AfterEach
    void clearStaticObservations() {
        ACTIVE_SESSION.set(null);
        ACTIVE_ACTOR.set(null);
    }

    @ZLinkPacket("LivePeerRelay")
    public record LivePeerRelayMessage(String value) {}

    @ZLinkPacket("LivePeerNotifyDisconnect")
    public record LivePeerNotifyDisconnectMessage() {}

    private static final class SessionObservations {
        final CompletableFuture<ZLinkSessionContext> connected = new CompletableFuture<>();
        final CompletableFuture<Void> relayEntered = new CompletableFuture<>();
        final CompletableFuture<Void> releaseRelay = new CompletableFuture<>();
        final CompletableFuture<Void> relaySubmitted = new CompletableFuture<>();
        final CompletableFuture<Void> notifyEntered = new CompletableFuture<>();
        volatile boolean holdNextRelay;

        SessionObservations(boolean holdNextRelay) {
            this.holdNextRelay = holdNextRelay;
        }
    }

    private static final class ActorObservations {
        final List<String> events = new CopyOnWriteArrayList<>();
        final AtomicInteger disconnectCount = new AtomicInteger();
        final AtomicInteger duplicateBindCount = new AtomicInteger();
        final CompletableFuture<Void> warmupReceived = new CompletableFuture<>();
        final CompletableFuture<Void> firstDisconnect = new CompletableFuture<>();
        final CompletableFuture<Void> disconnectRelease = new CompletableFuture<>();
        final CompletableFuture<Void> disconnectCompleted = new CompletableFuture<>();
        final CompletableFuture<Void> sessionBound = new CompletableFuture<>();

        ActorObservations(boolean blockDisconnect) {
            if (!blockDisconnect) {
                disconnectRelease.complete(null);
            }
        }
    }

    private static final class CloseLingerSpy {
        final AtomicReference<Duration> observedAtClose = new AtomicReference<>();

        ZLinkBackendAdapterProvider wrap(ZLinkBackendAdapterProvider delegate) {
            return ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                    delegate,
                    node -> {
                        var supplierRef = new AtomicReference<Supplier<Duration>>();
                        return (ZLinkInternalMeshNode)
                                Proxy.newProxyInstance(
                                        ZLinkInternalMeshNode.class.getClassLoader(),
                                        new Class<?>[] {ZLinkInternalMeshNode.class},
                                        (proxy, method, args) -> {
                                            try {
                                                if ("setCloseLingerSupplier"
                                                        .equals(method.getName())) {
                                                    @SuppressWarnings("unchecked")
                                                    Supplier<Duration> supplier =
                                                            (Supplier<Duration>) args[0];
                                                    supplierRef.set(supplier);
                                                    return method.invoke(node, args);
                                                }
                                                if ("close".equals(method.getName())) {
                                                    Supplier<Duration> supplier = supplierRef.get();
                                                    if (supplier != null) {
                                                        observedAtClose.set(supplier.get());
                                                    }
                                                    return method.invoke(node, args);
                                                }
                                                return method.invoke(node, args);
                                            } catch (InvocationTargetException e) {
                                                throw e.getTargetException();
                                            }
                                        });
                    });
        }
    }

    public static final class LivePeerActor implements ZLinkActor {
        private final ActorObservations observed = ACTIVE_ACTOR.get();
        private final ZLinkActorContext context;

        public LivePeerActor(ZLinkActorContext context) {
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        @Override
        public CompletionStage<Optional<String>> onDuplicateBind(
                ZLinkSessionBindingIdentity current,
                ZLinkSessionBindingIdentity incoming,
                ZLinkActorCallbackCancellation cancellation) {
            observed.duplicateBindCount.incrementAndGet();
            return CompletableFuture.completedFuture(Optional.empty());
        }

        @Override
        public CompletionStage<Void> onSessionBound(
                ZLinkSessionBindingIdentity incoming, ZLinkActorCallbackCancellation cancellation) {
            observed.sessionBound.complete(null);
            return DONE;
        }

        public static final class RelayHandler {
            @ZLinkSpotActorSend
            public CompletionStage<Void> handle(LivePeerActor actor, LivePeerRelayMessage message) {
                actor.observed.events.add("relay:" + message.value());
                if ("warmup".equals(message.value())) {
                    actor.observed.warmupReceived.complete(null);
                }
                return DONE;
            }
        }
    }

    public static final class LivePeerActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new LivePeerActor(context));
        }
    }

    public static final class LivePeerEntrySpot implements ZLinkEntrySpot<LivePeerActor> {
        private final ZLinkEntrySpotContext context;

        public LivePeerEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(LivePeerActor.RelayHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(LivePeerActor actor) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(LivePeerActor actor) {
            actor.observed.disconnectCount.incrementAndGet();
            actor.observed.events.add("disconnect");
            actor.observed.firstDisconnect.complete(null);
            return actor.observed.disconnectRelease.thenRun(
                    () -> actor.observed.disconnectCompleted.complete(null));
        }

        @Override
        public CompletionStage<Void> onLeaveActor(LivePeerActor actor) {
            return DONE;
        }
    }

    public static final class LivePeerSession implements ZLinkSession {
        private final ZLinkSessionContext context;
        private final SessionObservations observed = ACTIVE_SESSION.get();

        public LivePeerSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            observed.connected.complete(context);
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
            if ("LivePeerNotifyDisconnect".equals(dispatch.packetName())) {
                var actor = context.actors().bound().getFirst();
                observed.notifyEntered.complete(null);
                return actor.notifyDisconnected();
            }
            if (!"LivePeerRelay".equals(dispatch.packetName())) {
                return DONE;
            }
            var actor = context.actors().bound().getFirst();
            if (observed.holdNextRelay) {
                observed.holdNextRelay = false;
                observed.relayEntered.complete(null);
                return observed.releaseRelay
                        .thenCompose(ignored -> actor.relay(dispatch, payload))
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure == null) {
                                        observed.relaySubmitted.complete(null);
                                    } else {
                                        observed.relaySubmitted.completeExceptionally(failure);
                                    }
                                });
            }
            return actor.relay(dispatch, payload);
        }
    }

    @Test
    void blockedOnDisconnectActorStillStopsGracefullyAndDeliversSingleDisconnect()
            throws Exception {
        String id = uniqueId("blocked");
        var actorObs = new ActorObservations(true);
        var sessionObs = new SessionObservations(false);
        var lingerSpy = new CloseLingerSpy();
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", lingerSpy)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(connector.send("LivePeerRelay", new LivePeerRelayMessage("warmup")).submit());
                await(actorObs.warmupReceived);

                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        await(sessionHost.shutdown(SHUTDOWN_DEADLINE));
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < FAST_SHUTDOWN_BOUND.toMillis(),
                        "expected shutdown well before "
                                + SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                assertBoundedCloseLinger(lingerSpy.observedAtClose.get());

                await(actorObs.firstDisconnect);
                assertEquals(1, actorObs.disconnectCount.get());
                assertFalse(actorObs.disconnectRelease.isDone());

                actorObs.disconnectRelease.complete(null);
                assertTrue(await(actorHost.actorManager().find(id)).isPresent());
                assertEquals(1, actorObs.disconnectCount.get());
            } finally {
                actorObs.disconnectRelease.complete(null);
                ACTIVE_SESSION.set(null);
                ACTIVE_ACTOR.set(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void gracefulShutdownAppliesBoundedLingerAndDeliversAcceptedDisconnectAfterSocketClose()
            throws Exception {
        String id = uniqueId("linger-delivery");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(false);
        var lingerSpy = new CloseLingerSpy();
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s1", lingerSpy);
                var rebindHost = startSessionHost(locations, id + "-s2", new CloseLingerSpy())) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(connector.send("LivePeerRelay", new LivePeerRelayMessage("warmup")).submit());
                await(actorObs.warmupReceived);

                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        await(sessionHost.shutdown(SHUTDOWN_DEADLINE));
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < FAST_SHUTDOWN_BOUND.toMillis(),
                        "expected shutdown well before "
                                + SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                assertBoundedCloseLinger(lingerSpy.observedAtClose.get());

                await(actorObs.firstDisconnect);
                assertEquals(1, actorObs.disconnectCount.get());
                assertEquals(List.of("relay:warmup", "disconnect"), actorObs.events);

                var rebindObs = new SessionObservations(false);
                ACTIVE_SESSION.set(rebindObs);
                awaitPeersReady(rebindHost, actorHost);
                var rebindConnector = createConnector(rebindHost);
                try {
                    await(rebindConnector.connect().submit());
                    var secondSession = await(rebindObs.connected);
                    await(secondSession.actors().bindOrGet(actorRef));
                    assertEquals(0, actorObs.duplicateBindCount.get());
                } finally {
                    await(rebindConnector.close().submit());
                }
            } finally {
                ACTIVE_SESSION.set(null);
                ACTIVE_ACTOR.set(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void inFlightExplicitDisconnectCompletesBeforeDeadlineAndDeliversOnce() throws Exception {
        String id = uniqueId("explicit-inflight");
        var actorObs = new ActorObservations(true);
        var sessionObs = new SessionObservations(false);
        var lingerSpy = new CloseLingerSpy();
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", lingerSpy)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(
                        connector
                                .send(
                                        "LivePeerNotifyDisconnect",
                                        new LivePeerNotifyDisconnectMessage())
                                .submit());
                await(sessionObs.notifyEntered);
                await(actorObs.firstDisconnect);

                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        await(sessionHost.shutdown(SHUTDOWN_DEADLINE));
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < FAST_SHUTDOWN_BOUND.toMillis(),
                        "expected shutdown well before "
                                + SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                assertBoundedCloseLinger(lingerSpy.observedAtClose.get());
                assertEquals(1, actorObs.disconnectCount.get());
                assertFalse(actorObs.disconnectRelease.isDone());

                actorObs.disconnectRelease.complete(null);
                await(actorObs.disconnectCompleted);
                await(
                        actorHost
                                .actorClient()
                                .sendToActor(id, new LivePeerRelayMessage("post-release"))
                                .submit());
                awaitCondition(
                        () -> actorObs.events.contains("relay:post-release"),
                        "actor queue did not drain follow-up message after disconnect release");
                assertEquals(1, actorObs.disconnectCount.get());
            } finally {
                actorObs.disconnectRelease.complete(null);
                ACTIVE_SESSION.set(null);
                ACTIVE_ACTOR.set(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void inFlightRelayCompletesBeforeSingleDisconnectDuringGracefulShutdown() throws Exception {
        String id = uniqueId("relay-order");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(false);
        var lingerSpy = new CloseLingerSpy();
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", lingerSpy)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(connector.send("LivePeerRelay", new LivePeerRelayMessage("warmup")).submit());
                await(actorObs.warmupReceived);

                sessionObs.holdNextRelay = true;
                await(
                        connector
                                .send("LivePeerRelay", new LivePeerRelayMessage("inflight"))
                                .submit());
                await(sessionObs.relayEntered);

                long started = System.nanoTime();
                CompletableFuture<ZLinkFrameworkTerminationResult> shutdown =
                        sessionHost.shutdown(SHUTDOWN_DEADLINE).toCompletableFuture();
                awaitCondition(
                        () -> sessionHost.status().state() == ZLinkFrameworkRuntimeState.DRAINING,
                        "session host did not enter DRAINING while relay was held");
                assertFalse(actorObs.firstDisconnect.isDone());

                sessionObs.releaseRelay.complete(null);
                await(sessionObs.relaySubmitted);
                ZLinkFrameworkTerminationResult result = await(shutdown);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);

                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < FAST_SHUTDOWN_BOUND.toMillis(),
                        "expected shutdown well before "
                                + SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                assertBoundedCloseLinger(lingerSpy.observedAtClose.get());

                await(actorObs.firstDisconnect);
                assertEquals(
                        List.of("relay:warmup", "relay:inflight", "disconnect"), actorObs.events);
                assertEquals(1, actorObs.disconnectCount.get());
            } finally {
                sessionObs.releaseRelay.complete(null);
                ACTIVE_SESSION.set(null);
                ACTIVE_ACTOR.set(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void deadlineExpiredForcedShutdownSetsZeroMeshCloseLinger() throws Exception {
        String id = uniqueId("forced-linger");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(true);
        var lingerSpy = new CloseLingerSpy();
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", lingerSpy)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(connector.send("LivePeerRelay", new LivePeerRelayMessage("held")).submit());
                await(sessionObs.relayEntered);

                var stopping = sessionHost.shutdown(FORCED_SHUTDOWN_DEADLINE).toCompletableFuture();
                await(ZLinkFrameworkRuntimeTestAccess.forcedStopStarted(sessionHost));
                assertFalse(stopping.isDone());
                sessionObs.releaseRelay.complete(null);
                ZLinkFrameworkTerminationResult result = await(stopping);

                assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason());
                assertEquals(Duration.ZERO, lingerSpy.observedAtClose.get());
            } finally {
                sessionObs.releaseRelay.complete(null);
                ACTIVE_SESSION.set(null);
                ACTIVE_ACTOR.set(null);
                await(connector.close().submit());
            }
        }
    }

    private static void assertBoundedCloseLinger(Duration linger) {
        assertNotNull(linger, "expected RouteMesh close linger observation");
        assertTrue(
                linger.compareTo(Duration.ZERO) > 0 && linger.compareTo(MAX_CLOSE_LINGER) <= 0,
                "expected RouteMesh close linger in (0, "
                        + MAX_CLOSE_LINGER.toMillis()
                        + "] ms, got "
                        + linger);
    }

    private static ZLinkFrameworkRuntime startActorHost(
            ZLinkInMemoryLocationRepository locations, String suffix) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh(MESH_NAME);
        mesh.setRoutingId(RoutingId.from("actor-" + suffix));
        mesh.listen("tcp://127.0.0.1:0");
        mesh.objects()
                .server()
                .addEntrySpot(LivePeerEntrySpot.class)
                .addActorFactory(
                        "live-peer-actor",
                        LivePeerActor.class,
                        LivePeerActorFactory.class,
                        factory -> factory.disableRelocation());
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime startSessionHost(
            ZLinkInMemoryLocationRepository locations, String suffix, CloseLingerSpy lingerSpy) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh(MESH_NAME);
        mesh.setRoutingId(RoutingId.from("session-" + suffix));
        mesh.listen("tcp://127.0.0.1:0");
        mesh.objects().client();
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.enableActorDispatch();
        stream.registerSession(LivePeerSession.class);
        return RuntimeTestSupport.startFixedRidFramework(
                options, lingerSpy.wrap(new ZLinkJavaBackendAdapterFactory()));
    }

    private static ActorRef createActor(ZLinkFrameworkRuntime actorHost, String id)
            throws Exception {
        var created =
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(actorHost.actorManager().create(id, "live-peer-actor").submit()));
        return created.actor();
    }

    private static ZLinkStreamConnector createConnector(ZLinkFrameworkRuntime sessionHost) {
        var endpoint =
                URI.create(
                        sessionHost.listenerStatus(ZLinkListenerKind.STREAM, "gateway").endpoint());
        return ZLinkStreamConnectorFactory.create(
                new ZLinkStreamConnectorOptions(
                        endpoint,
                        ZLinkStreamDispatchMode.IMMEDIATE,
                        Duration.ofSeconds(30),
                        3,
                        WAIT,
                        false,
                        Duration.ofSeconds(1),
                        WAIT,
                        false,
                        Duration.ofMillis(250),
                        WAIT,
                        2.0));
    }

    private static void awaitPeersReady(
            ZLinkFrameworkRuntime sessionHost, ZLinkFrameworkRuntime actorHost) {
        RoutingId actorRid =
                ZLinkFrameworkRuntimeTestAccess.meshNode(actorHost, MESH_NAME).routingId();
        var node = ZLinkFrameworkRuntimeTestAccess.meshNode(sessionHost, MESH_NAME);
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            boolean ready =
                    node.peers().stream()
                            .anyMatch(
                                    peer ->
                                            peer.routingId().equals(actorRid)
                                                    && peer.state() == MeshPeerState.ADMITTED);
            if (ready) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("session host did not admit actor host peer in time");
    }

    private static void awaitCondition(
            java.util.function.BooleanSupplier condition, String failureMessage) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError(failureMessage);
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static String uniqueId(String label) {
        return "lp1291-" + label + "-" + SEQUENCE.incrementAndGet() + "-" + System.nanoTime();
    }
}
