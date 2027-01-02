package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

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
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class SessionShutdownNotifyIntegrationTest {
    private static final Duration WAIT = Duration.ofSeconds(5);
    private static final Duration SHORT_SHUTDOWN_DEADLINE = Duration.ofMillis(1500);
    private static final CompletionStage<Void> DONE = CompletableFuture.completedFuture(null);
    private static final AtomicInteger SEQUENCE = new AtomicInteger();
    private static final AtomicReference<SessionObservations> ACTIVE_SESSION =
            new AtomicReference<>();
    private static final AtomicReference<ActorObservations> ACTIVE_ACTOR = new AtomicReference<>();

    @ZLinkPacket("ShutdownNotify")
    public record ShutdownNotifyMessage(String value) {}

    private static final class SessionObservations {
        final CompletableFuture<ZLinkSessionContext> connected = new CompletableFuture<>();
        final CompletableFuture<Void> relayEntered = new CompletableFuture<>();
        final CompletableFuture<Void> releaseRelay = new CompletableFuture<>();
        final CompletableFuture<Void> relaySubmitted = new CompletableFuture<>();
        final CompletableFuture<Void> disconnected = new CompletableFuture<>();
        final AtomicInteger connectedCount = new AtomicInteger();
        volatile boolean holdRelay;

        SessionObservations(boolean holdRelay) {
            this.holdRelay = holdRelay;
            if (!holdRelay) {
                releaseRelay.complete(null);
            }
        }
    }

    private static final class ActorObservations {
        final List<String> events = new CopyOnWriteArrayList<>();
        final AtomicInteger disconnectCount = new AtomicInteger();
        final AtomicInteger duplicateBindCount = new AtomicInteger();
        final CompletableFuture<Void> firstDisconnect = new CompletableFuture<>();
        final CompletableFuture<Void> disconnectRelease = new CompletableFuture<>();
        final CompletableFuture<Void> relayReceived = new CompletableFuture<>();
        final CompletableFuture<Void> sessionBound = new CompletableFuture<>();

        ActorObservations(boolean blockDisconnect) {
            if (!blockDisconnect) {
                disconnectRelease.complete(null);
            }
        }
    }

    public static final class RemoteShutdownActor implements ZLinkActor {
        private final ActorObservations observed = ACTIVE_ACTOR.get();
        private final ZLinkActorContext context;

        public RemoteShutdownActor(ZLinkActorContext context) {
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

        public static final class NotifyHandler {
            @ZLinkSpotActorSend
            public CompletionStage<Void> handle(
                    RemoteShutdownActor actor, ShutdownNotifyMessage message) {
                actor.observed.events.add("relay:" + message.value());
                actor.observed.relayReceived.complete(null);
                return DONE;
            }
        }
    }

    public static final class RemoteShutdownActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(new RemoteShutdownActor(context));
        }
    }

    public static final class RemoteShutdownEntrySpot
            implements ZLinkEntrySpot<RemoteShutdownActor> {
        private final ZLinkEntrySpotContext context;

        public RemoteShutdownEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public void configure() {
            context.handlers().addHandler(RemoteShutdownActor.NotifyHandler.class);
        }

        @Override
        public CompletionStage<Void> onJoinedActor(RemoteShutdownActor actor) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(RemoteShutdownActor actor) {
            actor.observed.disconnectCount.incrementAndGet();
            actor.observed.events.add("disconnect");
            actor.observed.firstDisconnect.complete(null);
            return actor.observed.disconnectRelease;
        }

        @Override
        public CompletionStage<Void> onLeaveActor(RemoteShutdownActor actor) {
            return DONE;
        }
    }

    public static final class HostShutdownSession implements ZLinkSession {
        private final ZLinkSessionContext context;
        private final SessionObservations observed = ACTIVE_SESSION.get();

        public HostShutdownSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            observed.connectedCount.incrementAndGet();
            observed.connected.complete(context);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            observed.disconnected.complete(null);
            return DONE;
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return DONE;
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            if (!"ShutdownNotify".equals(dispatch.packetName())) {
                return DONE;
            }
            var actor = context.actors().bound().getFirst();
            if (!observed.holdRelay) {
                return actor.relay(dispatch, payload);
            }
            return actor.relay(dispatch, payload)
                    .thenCompose(ignored -> actor.relay(dispatch, payload))
                    .thenCompose(
                            ignored -> {
                                observed.relayEntered.complete(null);
                                return observed.releaseRelay;
                            })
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
    }

    @Test
    void livingRemoteActorReceivesSingleDisconnectNotificationAndClearsBinding() throws Exception {
        String id = uniqueId("living");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(false);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s1");
                var rebindHost = startSessionHost(locations, id + "-s2")) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 2);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                ZLinkFrameworkTerminationResult result = await(sessionHost.shutdown(WAIT));
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());

                await(actorObs.firstDisconnect);
                assertEquals(1, actorObs.disconnectCount.get());
                assertEquals(List.of("disconnect"), actorObs.events);

                // Rebind from a second session host without triggering duplicate-bind callback:
                // the previous binding must have been cleared by unbind sent at shutdown.
                var rebindObs = new SessionObservations(false);
                ACTIVE_SESSION.set(rebindObs);
                awaitPeersReady(rebindHost, actorHost, 1);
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
                await(connector.close().submit());
            }
        }
    }

    @Test
    void acceptedRelaysReachTheActorBeforeOneDisconnect() throws Exception {
        verifyRelayOrder(Retirement.CLIENT);
    }

    @Test
    void acceptedRelayArrivesBeforeDisconnectNotificationOnHostShutdown() throws Exception {
        verifyRelayOrder(Retirement.HOST);
    }

    @Test
    void disconnectDeadlineRejectsTheLateRelayWhileTheHandlerIsHeld() throws Exception {
        verifyRelayOrder(Retirement.DEADLINE);
    }

    private enum Retirement {
        CLIENT,
        HOST,
        DEADLINE
    }

    private void verifyRelayOrder(Retirement retirement) throws Exception {
        boolean expire = retirement == Retirement.DEADLINE;
        var dropped = new CompletableFuture<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Handler diagnostic =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        if (message != null
                                && message.contains("outcome=dropped")
                                && message.contains("packet=ShutdownNotify")) {
                            dropped.complete(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {
                        logger.removeHandler(this);
                    }
                };
        if (expire) {
            logger.addHandler(diagnostic);
        }
        try {
            exerciseRelayOrder(retirement, dropped);
        } finally {
            diagnostic.close();
        }
    }

    private void exerciseRelayOrder(Retirement retirement, CompletableFuture<String> dropped)
            throws Exception {
        boolean expire = retirement == Retirement.DEADLINE;
        String id = uniqueId("order");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(true);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", expire)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 1);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                await(
                        connector
                                .send("ShutdownNotify", new ShutdownNotifyMessage("first"))
                                .submit());
                await(sessionObs.relayEntered);

                CompletableFuture<ZLinkFrameworkTerminationResult> shutdown = null;
                if (retirement == Retirement.HOST) {
                    shutdown = sessionHost.shutdown(WAIT).toCompletableFuture();
                } else {
                    await(session.close());
                }
                assertFalse(actorObs.firstDisconnect.isDone());

                if (expire) {
                    await(actorObs.firstDisconnect);
                    assertFalse(sessionObs.releaseRelay.isDone());
                }
                sessionObs.releaseRelay.complete(null);
                if (expire) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> await(sessionObs.relaySubmitted));
                    var error = assertInstanceOf(ZLinkFrameworkException.class, failure.getCause());
                    assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
                    await(dropped);
                    assertEquals(
                            List.of("relay:first", "relay:first", "disconnect"), actorObs.events);
                    assertEquals(1, actorObs.disconnectCount.get());
                    return;
                }
                await(sessionObs.relaySubmitted);
                if (shutdown != null) {
                    ZLinkFrameworkTerminationResult result = await(shutdown);
                    assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                    assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                }

                await(actorObs.relayReceived);
                await(actorObs.firstDisconnect);
                assertEquals(
                        List.of("relay:first", "relay:first", "relay:first", "disconnect"),
                        actorObs.events);
                assertEquals(1, actorObs.disconnectCount.get());
            } finally {
                sessionObs.releaseRelay.complete(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void unresponsiveRemoteActorStillCompletesShutdownWithinDeadline() throws Exception {
        String id = uniqueId("unresponsive");
        var actorObs = new ActorObservations(true);
        var sessionObs = new SessionObservations(false);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s")) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 1);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                // The Actor host holds onDisconnectActor open (so neither the disconnect reply
                // nor an unbind reply queued behind the turn completes before shutdown deadline).
                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        sessionHost
                                .shutdown(SHORT_SHUTDOWN_DEADLINE)
                                .toCompletableFuture()
                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < SHORT_SHUTDOWN_DEADLINE.toMillis(),
                        "shutdown should complete within deadline "
                                + SHORT_SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                await(actorObs.firstDisconnect);
                assertEquals(1, actorObs.disconnectCount.get());
                assertFalse(actorObs.disconnectRelease.isDone());
            } finally {
                actorObs.disconnectRelease.complete(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void inFlightDisconnectNotificationEndsWhenHostShutdownStarts() throws Exception {
        String id = uniqueId("inflight");
        var actorObs = new ActorObservations(true);
        var sessionObs = new SessionObservations(false);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s")) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 1);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                // Client disconnects before shutdown starts; actor holds the disconnect reply.
                await(connector.close().submit());
                await(actorObs.firstDisconnect);
                assertFalse(sessionObs.disconnected.isDone());

                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        sessionHost
                                .shutdown(SHORT_SHUTDOWN_DEADLINE)
                                .toCompletableFuture()
                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < SHORT_SHUTDOWN_DEADLINE.toMillis(),
                        "shutdown should complete within deadline "
                                + SHORT_SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
                assertFalse(actorObs.disconnectRelease.isDone());
            } finally {
                actorObs.disconnectRelease.complete(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void directCloseDoesNotWaitForMeshCloseLinger() throws Exception {
        String id = uniqueId("direct-close");
        var actorObs = new ActorObservations(true);
        var sessionObs = new SessionObservations(false);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        var lingerSpy = new CloseLingerSpy();
        try (var actorHost = startActorHost(locations, id);
                var sessionHost = startSessionHost(locations, id + "-s", false, lingerSpy)) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 1);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                sessionHost.close();
                assertEquals(
                        Duration.ZERO,
                        lingerSpy.observedAtClose.get(),
                        "direct close must pass zero close linger to the mesh node");
            } finally {
                actorObs.disconnectRelease.complete(null);
                await(connector.close().submit());
            }
        }
    }

    @Test
    void alreadyDisconnectedRemoteActorAllowsCleanShutdown() throws Exception {
        String id = uniqueId("already-gone");
        var actorObs = new ActorObservations(false);
        var sessionObs = new SessionObservations(false);
        ACTIVE_ACTOR.set(actorObs);
        ACTIVE_SESSION.set(sessionObs);

        var locations = new ZLinkInMemoryLocationRepository();
        var actorHost = startActorHost(locations, id);
        try (var sessionHost = startSessionHost(locations, id + "-s")) {
            ActorRef actorRef = createActor(actorHost, id);
            awaitPeersReady(sessionHost, actorHost, 1);
            var connector = createConnector(sessionHost);
            try {
                await(connector.connect().submit());
                var session = await(sessionObs.connected);
                await(session.actors().bindOrGet(actorRef));
                await(actorObs.sessionBound);

                actorHost.close();
                awaitActorPeerGone(sessionHost, actorHost);

                long started = System.nanoTime();
                ZLinkFrameworkTerminationResult result =
                        sessionHost
                                .shutdown(SHORT_SHUTDOWN_DEADLINE)
                                .toCompletableFuture()
                                .get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                assertTrue(
                        elapsedMillis < SHORT_SHUTDOWN_DEADLINE.toMillis(),
                        "shutdown should complete within deadline "
                                + SHORT_SHUTDOWN_DEADLINE.toMillis()
                                + " ms, took "
                                + elapsedMillis
                                + " ms");
            } finally {
                await(connector.close().submit());
            }
        }
    }

    private static ZLinkFrameworkRuntime startActorHost(
            ZLinkInMemoryLocationRepository locations, String suffix) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh("game");
        mesh.setRoutingId(RoutingId.from("actor-" + suffix));
        mesh.listen("tcp://127.0.0.1:0");
        mesh.objects()
                .server()
                .addEntrySpot(RemoteShutdownEntrySpot.class)
                .addActorFactory(
                        "remote-actor",
                        RemoteShutdownActor.class,
                        RemoteShutdownActorFactory.class,
                        factory -> factory.disableRelocation());
        return RuntimeTestSupport.startFixedRidFramework(
                options, new ZLinkJavaBackendAdapterFactory());
    }

    private static ZLinkFrameworkRuntime startSessionHost(
            ZLinkInMemoryLocationRepository locations, String suffix) {
        return startSessionHost(locations, suffix, false);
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

    private static ZLinkFrameworkRuntime startSessionHost(
            ZLinkInMemoryLocationRepository locations, String suffix, boolean shortDeadline) {
        return startSessionHost(locations, suffix, shortDeadline, null);
    }

    private static ZLinkFrameworkRuntime startSessionHost(
            ZLinkInMemoryLocationRepository locations,
            String suffix,
            boolean shortDeadline,
            CloseLingerSpy lingerSpy) {
        var options = new DefaultZLinkFrameworkOptions();
        if (shortDeadline) {
            options.setDefaultRequestTimeout(Duration.ofSeconds(2));
        }
        options.addLocationStore(locations);
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var mesh = options.addRouteMesh("game");
        mesh.setRoutingId(RoutingId.from("session-" + suffix));
        mesh.listen("tcp://127.0.0.1:0");
        mesh.objects().client();
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.enableActorDispatch();
        stream.registerSession(HostShutdownSession.class);
        ZLinkBackendAdapterProvider backend = new ZLinkJavaBackendAdapterFactory();
        if (lingerSpy != null) {
            backend = lingerSpy.wrap(backend);
        }
        return RuntimeTestSupport.startFixedRidFramework(options, backend);
    }

    private static ActorRef createActor(ZLinkFrameworkRuntime actorHost, String id)
            throws Exception {
        var created =
                assertInstanceOf(
                        ZLinkActorCreateResult.Created.class,
                        await(actorHost.actorManager().create(id, "remote-actor").submit()));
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
            ZLinkFrameworkRuntime sessionHost,
            ZLinkFrameworkRuntime actorHost,
            int ignoredExpectedCount)
            throws Exception {
        RoutingId actorRid =
                ZLinkFrameworkRuntimeTestAccess.meshNode(actorHost, "game").routingId();
        var node = ZLinkFrameworkRuntimeTestAccess.meshNode(sessionHost, "game");
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            boolean ready =
                    node.peers().stream()
                            .anyMatch(
                                    peer ->
                                            peer.routingId().equals(actorRid)
                                                    && peer.state()
                                                            == systems.zlink.framework.runtime
                                                                    .internal.binding.spot
                                                                    .MeshPeerState.ADMITTED);
            if (ready) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("session host did not admit actor host peer in time");
    }

    private static void awaitActorPeerGone(
            ZLinkFrameworkRuntime sessionHost, ZLinkFrameworkRuntime actorHost) {
        RoutingId actorRid =
                ZLinkFrameworkRuntimeTestAccess.meshNode(actorHost, "game").routingId();
        var node = ZLinkFrameworkRuntimeTestAccess.meshNode(sessionHost, "game");
        long deadline = System.nanoTime() + WAIT.toNanos();
        while (System.nanoTime() < deadline) {
            boolean ready =
                    node.peers().stream()
                            .anyMatch(
                                    peer ->
                                            peer.routingId().equals(actorRid)
                                                    && peer.state()
                                                            == systems.zlink.framework.runtime
                                                                    .internal.binding.spot
                                                                    .MeshPeerState.ADMITTED);
            if (!ready) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("session host still saw actor host peer as admitted");
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toMillis(), TimeUnit.MILLISECONDS);
    }

    private static String uniqueId(String label) {
        return "shut1291-" + label + "-" + SEQUENCE.incrementAndGet() + "-" + System.nanoTime();
    }
}
