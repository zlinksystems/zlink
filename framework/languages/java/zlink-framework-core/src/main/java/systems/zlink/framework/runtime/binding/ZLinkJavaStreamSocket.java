package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkSocketMonitorDrainLoop;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamRoute;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkJavaStreamSocket implements ZLinkBackendStreamSocket, ZLinkJavaSocketBacked {
    private static final long STREAM_LISTENER_MONITOR_HWM_BYTES = 128L * 1024L * 1024L;
    private static final Logger LOGGER = Logger.getLogger(ZLinkJavaStreamSocket.class.getName());
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final StreamSocket socket;
    private final FrameworkStreamOperations.Access streamAdmission;
    private final ZLinkJavaRawMeshNode meshNode;
    private final BoundSessionSink boundSessionSink;
    private volatile boolean udpEnabled;
    // The route of each connection, set once from the local endpoint Core reports in
    // ConnectionReady and dropped when the connection ends.
    private final Map<RoutingId, CompletableFuture<ZLinkStreamRoute>> routes =
            new ConcurrentHashMap<>();
    private final Map<RoutingId, CompletableFuture<Boolean>> routeWaiters = new HashMap<>();
    // Only disconnect reports advance this fence. A Ready report establishes its own route.
    private int disconnectedRouteId;
    private final BoundSessionLifecycle boundSessionLifecycle;
    private final Map<BindingKey, SessionBinding> bindings = new ConcurrentHashMap<>();
    private final RidEgress ridEgress;
    private final AtomicLong nextBoundSessionSequence = new AtomicLong(1);
    private final AtomicLong nextBoundSessionRequestSequence = new AtomicLong(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ZLinkJavaSocketReceivePoller receivePoller;
    final ZLinkStateLane stateLane;
    ZLinkJavaSocketMonitor monitor;
    private volatile MonitorReader monitorReader;
    private volatile boolean sessionServiceStarted;

    ZLinkJavaStreamSocket(StreamSocket socket, ZLinkJavaRawMeshNode meshNode) {
        this(socket, meshNode, null, null);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this(
                socket,
                meshNode,
                null,
                null,
                new ZLinkStateLane(),
                FrameworkStreamOperations::send,
                telemetryHost);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket, ZLinkJavaRawMeshNode meshNode, BoundSessionSink boundSessionSink) {
        this(socket, meshNode, boundSessionSink, null);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle) {
        this(socket, meshNode, boundSessionSink, boundSessionLifecycle, new ZLinkStateLane());
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket, ZLinkJavaRawMeshNode meshNode, ZLinkStateLane stateLane) {
        this(socket, meshNode, null, null, stateLane);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission) {
        this(socket, null, null, null, stateLane, streamAdmission);
    }

    /** Lets a test observe the binding egress registry; production sockets own a fresh map. */
    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            Map<RoutingId, RidEgress.Queue> bindingEgressRegistry) {
        this(socket, null, null, null, stateLane, streamAdmission, null, bindingEgressRegistry);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            Map<RoutingId, RidEgress.Queue> bindingEgressRegistry,
            Executor egressExecutor) {
        this(
                socket,
                null,
                null,
                null,
                stateLane,
                streamAdmission,
                null,
                bindingEgressRegistry,
                () -> ZLinkJavaSocketReceivePoller.wakeable(socket),
                egressExecutor);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            ZLinkJavaSocketReceivePoller receivePoller) {
        this(
                socket,
                null,
                null,
                null,
                stateLane,
                streamAdmission,
                null,
                new ConcurrentHashMap<>(),
                () -> receivePoller,
                ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle,
            ZLinkStateLane stateLane) {
        this(
                socket,
                meshNode,
                boundSessionSink,
                boundSessionLifecycle,
                stateLane,
                FrameworkStreamOperations::send);
    }

    ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission) {
        this(
                socket,
                meshNode,
                boundSessionSink,
                boundSessionLifecycle,
                stateLane,
                streamAdmission,
                meshNode == null ? null : meshNode.telemetryHost);
    }

    private ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this(
                socket,
                meshNode,
                boundSessionSink,
                boundSessionLifecycle,
                stateLane,
                streamAdmission,
                telemetryHost,
                new ConcurrentHashMap<>());
    }

    private ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            ZLinkTelemetryOwner.Host telemetryHost,
            Map<RoutingId, RidEgress.Queue> bindingEgressRegistry) {
        this(
                socket,
                meshNode,
                boundSessionSink,
                boundSessionLifecycle,
                stateLane,
                streamAdmission,
                telemetryHost,
                bindingEgressRegistry,
                () -> ZLinkJavaSocketReceivePoller.wakeable(socket),
                ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private ZLinkJavaStreamSocket(
            StreamSocket socket,
            ZLinkJavaRawMeshNode meshNode,
            BoundSessionSink boundSessionSink,
            BoundSessionLifecycle boundSessionLifecycle,
            ZLinkStateLane stateLane,
            FrameworkStreamOperations.Access streamAdmission,
            ZLinkTelemetryOwner.Host telemetryHost,
            Map<RoutingId, RidEgress.Queue> bindingEgressRegistry,
            Supplier<ZLinkJavaSocketReceivePoller> receivePoller,
            Executor egressExecutor) {
        this.telemetryHost = telemetryHost;
        this.socket = socket;
        this.streamAdmission = Objects.requireNonNull(streamAdmission, "streamAdmission");
        this.socket.options().recvMode(StreamRecvMode.PACKET);
        this.meshNode = meshNode;
        this.boundSessionSink = boundSessionSink;
        this.boundSessionLifecycle = boundSessionLifecycle;
        this.receivePoller = Objects.requireNonNull(receivePoller.get(), "receivePoller");
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
        this.ridEgress =
                new RidEgress(
                        stateLane,
                        routeWaiters,
                        routes,
                        closed,
                        Objects.requireNonNull(bindingEgressRegistry, "bindingEgressRegistry"),
                        egressExecutor);
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitTurn(work);
    }

    @Override
    public Socket nativeSocket() {
        return inStateLane(() -> socket);
    }

    @Override
    public String name() {
        return "stream";
    }

    @Override
    public String lastEndpoint() {
        return inStateLane(() -> socket.options().lastEndpoint());
    }

    @Override
    public void setTlsServer(
            String certificatePath, String keyPath, boolean requireClientCertificate) {
        inStateLane(
                () -> {
                    socket.setTlsServer(certificatePath, keyPath, requireClientCertificate);
                    return null;
                });
    }

    @Override
    public void setLinger(Duration linger) {
        inStateLane(
                () -> {
                    socket.options().linger(linger);
                    return null;
                });
    }

    @Override
    public void setMaxMessageSize(long value) {
        inStateLane(
                () -> {
                    socket.options().maxMessageSize(value == 0 ? -1 : value);
                    return null;
                });
    }

    @Override
    public void configureUdp(
            byte[] key, byte[] previousKey, long protocolId, String publicAddress) {
        inStateLane(
                () -> {
                    socket.configureUdp(key, previousKey, protocolId, publicAddress);
                    udpEnabled = true;
                    return null;
                });
    }

    @Override
    public void bind(String endpoint) {
        inStateLane(
                () -> {
                    socket.bind(endpoint);
                    receivePoller.ensureRegistered();
                    return null;
                });
    }

    @Override
    public boolean waitForReadable(Duration timeout) {
        int ready = receivePoller.waitForOwnerReady(timeout);
        if ((ready & ZLinkJavaSocketReceivePoller.OWNER_WAKE) != 0) {
            inStateLane(
                    () -> {
                        if (!closed.get()) {
                            receivePoller.consumeOwnerWake();
                        }
                        return null;
                    });
        }
        return (ready & ZLinkJavaSocketReceivePoller.READABLE) != 0;
    }

    @Override
    public boolean waitForReceive() {
        return waitForReadable(ZLinkBackendSocketMonitor.WAIT_UNTIL_EVENT);
    }

    @Override
    public void wakeReceive() {
        inStateLane(
                () -> {
                    if (!closed.get()) {
                        receivePoller.signal();
                    }
                    return null;
                });
    }

    @Override
    public ZLinkBackendStreamReceived recv() {
        StreamPacket received = new StreamPacket();
        boolean transferred = false;
        try {
            if (!socket.recvPacket(received, RecvFlags.DONT_WAIT)) {
                return null;
            }
            ZLinkBackendStreamReceived result =
                    new ZLinkBackendStreamReceived(
                            received.routingId(),
                            received.header(),
                            received.body(),
                            received::close,
                            udpEnabled ? socket.udpMessageInfo(received.header()) : null);
            transferred = true;
            return result;
        } finally {
            if (!transferred) {
                received.close();
            }
        }
    }

    @Override
    public void disconnectPeer(RoutingId routingId) {
        inStateLane(
                () -> {
                    ridEgress.retire(routingId);
                    // Route removal completes this peer's pending sends.
                    socket.disconnectRid(routingId);
                    return null;
                });
    }

    @Override
    public CompletionStage<Void> disconnectBoundSessionPeerAsync(
            RoutingId routingId, int actorSlot) {
        return disconnectBoundSessionPeerAsync(routingId, actorSlot, () -> true);
    }

    @Override
    public CompletionStage<Void> disconnectBoundSessionPeerAsync(
            RoutingId routingId, int actorSlot, BooleanSupplier requestPending) {
        return ridEgress.disconnect(
                routingId,
                actorSlot,
                requestPending,
                () -> {
                    try {
                        socket.disconnectRid(routingId);
                    } catch (ZlinkConnectException failure) {
                        if (failure.getResult() != ConnectResult.NOT_FOUND) throw failure;
                    }
                });
    }

    @Override
    public void onTransportError(ZLinkBackendStreamErrorHandler handler) {
        inStateLane(
                () -> {
                    closeMonitor();
                    monitor =
                            new ZLinkJavaSocketMonitor(
                                    socket.monitorOpen(
                                            STREAM_LISTENER_MONITOR_HWM_BYTES,
                                            MonitorEventType.CONNECTION_READY,
                                            MonitorEventType.DISCONNECTED));
                    var reader = prepareMonitor(monitor, handler);
                    ZLinkSocketMonitorDrainLoop.start("zlink-stream-monitor", reader::run);
                    return null;
                });
    }

    /**
     * Sets the connection's route from the local endpoint of its ConnectionReady event. Returns the
     * error for an endpoint with no known transport or a route that differs from the one already
     * set.
     */
    private RuntimeException setRoute(RoutingId routingId, String localEndpoint) {
        CompletableFuture<ZLinkStreamRoute> reported;
        RuntimeException failure = null;
        try {
            reported =
                    CompletableFuture.completedFuture(
                            ZLinkStreamRoute.fromLocalEndpoint(localEndpoint));
        } catch (IllegalStateException unknownTransport) {
            failure = unknownTransport;
            reported = CompletableFuture.failedFuture(failure);
        }
        CompletableFuture<Boolean> waiting;
        synchronized (routeWaiters) {
            if (closed.get()) return null;
            var previous = routes.putIfAbsent(routingId, reported);
            if (previous != null
                    && failure == null
                    && (previous.isCompletedExceptionally()
                            || previous.getNow(null) != reported.getNow(null))) {
                return new IllegalStateException(
                        "STREAM connection "
                                + routingId
                                + " reported a different transport in '"
                                + localEndpoint
                                + "'.");
            }
            waiting = routeWaiters.remove(routingId);
        }
        if (waiting != null) {
            if (failure == null) waiting.complete(true);
            else waiting.completeExceptionally(failure);
        }
        return failure;
    }

    @Override
    public Optional<ZLinkStreamRoute> route(RoutingId routingId) {
        CompletableFuture<ZLinkStreamRoute> slot = routes.get(routingId);
        return slot != null && !slot.isCompletedExceptionally()
                ? Optional.of(slot.join())
                : Optional.empty();
    }

    @Override
    public CompletionStage<Boolean> routeReady(
            RoutingId routingId, CompletionStage<Void> sessionClosing) {
        var closing = sessionClosing.toCompletableFuture();
        CompletableFuture<Boolean> waiting;
        synchronized (routeWaiters) {
            if (closing.isDone()) return closing.thenApply(ignored -> false);
            if (closed.get()) return CompletableFuture.failedFuture(routeDisconnected(routingId));
            var reported = routes.get(routingId);
            if (reported != null) return reported.thenApply(route -> true);
            if (disconnectedRouteId != 0
                    && routingId.size() == Integer.BYTES
                    && streamRouteId(routingId) - disconnectedRouteId <= 0) {
                return CompletableFuture.failedFuture(routeDisconnected(routingId));
            }
            waiting = routeWaiters.computeIfAbsent(routingId, ignored -> new CompletableFuture<>());
        }
        closing.whenComplete(
                (ignored, failure) -> {
                    synchronized (routeWaiters) {
                        routeWaiters.remove(routingId, waiting);
                    }
                    waiting.complete(false);
                });
        return waiting;
    }

    private CompletableFuture<Boolean> detachRoute(RoutingId routingId) {
        synchronized (routeWaiters) {
            observeDisconnectedRouteId(routingId);
            ridEgress.retire(routingId);
            routes.remove(routingId);
            return routeWaiters.remove(routingId);
        }
    }

    private void observeDisconnectedRouteId(RoutingId routingId) {
        if (routingId.size() != Integer.BYTES) return;
        int observed = streamRouteId(routingId);
        // Core increments uint32 IDs and skips zero (stream.cpp:30–36). Signed distance
        // keeps nearby RIDs ordered across wrap and ignores older disconnect callbacks.
        if (disconnectedRouteId == 0 || observed - disconnectedRouteId > 0) {
            disconnectedRouteId = observed;
        }
    }

    private static int streamRouteId(RoutingId routingId) {
        return ByteBuffer.wrap(routingId.toBytes()).getInt();
    }

    private static IllegalStateException routeDisconnected(RoutingId routingId) {
        return new IllegalStateException(
                "STREAM connection " + routingId + " disconnected before route readiness");
    }

    /**
     * Publishes routes on the native monitor reader and delivers callbacks in FIFO order per
     * connection. Core emits the Ready edge and disconnect for each physical connection. A blocked
     * Session factory only keeps that connection's callbacks pending.
     */
    CompletionStage<Void> receiveMonitorEvents(
            ZLinkBackendSocketMonitor eventMonitor, ZLinkBackendStreamErrorHandler handler) {
        return prepareMonitor(eventMonitor, handler).run();
    }

    private MonitorReader prepareMonitor(
            ZLinkBackendSocketMonitor eventMonitor, ZLinkBackendStreamErrorHandler handler) {
        var reader = new MonitorReader(eventMonitor, handler);
        monitorReader = reader;
        return reader;
    }

    @Override
    public CompletionStage<Void> drainMonitor(
            RoutingId rid, java.util.function.BooleanSupplier waiting) {
        var reader = monitorReader;
        if (reader == null) return CompletableFuture.completedFuture(null);
        return CompletableFuture.supplyAsync(
                        () -> reader.drain(rid, waiting),
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .thenCompose(tail -> tail);
    }

    @Override
    public boolean disconnectPending(RoutingId rid) {
        var reader = monitorReader;
        return reader != null && reader.disconnects.contains(rid);
    }

    private final class MonitorReader {
        private final CountDownLatch stopped = new CountDownLatch(1);
        private final ZLinkBackendSocketMonitor eventMonitor;
        private final ZLinkBackendStreamErrorHandler handler;
        private final ConcurrentHashMap<RoutingId, CompletableFuture<Void>> deliveries =
                new ConcurrentHashMap<>();
        private final java.util.Set<RoutingId> disconnects = ConcurrentHashMap.newKeySet();

        MonitorReader(
                ZLinkBackendSocketMonitor eventMonitor, ZLinkBackendStreamErrorHandler handler) {
            this.eventMonitor = eventMonitor;
            this.handler = handler;
        }

        CompletionStage<Void> run() {
            boolean failed = false;
            while (!Thread.currentThread().isInterrupted()
                    && stopped.getCount() != 0
                    && !closed.get()
                    && !eventMonitor.isClosed()) {
                try {
                    if (failed
                            || eventMonitor.waitForReadable(
                                    ZLinkBackendSocketMonitor.WAIT_UNTIL_EVENT)) {
                        synchronized (this) {
                            readOne();
                        }
                        failed = false;
                    }
                } catch (RuntimeException failure) {
                    if (closed.get() || eventMonitor.isClosed()) break;
                    if (!failed)
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () -> "STREAM monitor receive failed",
                                failure);
                    failed = true;
                    // Keep the monitor lock free for pending admission decisions.
                    try {
                        if (stopped.await(100, TimeUnit.MILLISECONDS)) break;
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
            return CompletableFuture.allOf(deliveries.values().toArray(CompletableFuture[]::new));
        }

        // A deadline must neither occupy the heartbeat scheduler nor wait for other peers.
        // Share one read at a time with the normal reader and stop at this peer's delivery.
        CompletionStage<Void> drain(RoutingId rid, java.util.function.BooleanSupplier waiting) {
            boolean first = true;
            while (!closed.get()) {
                synchronized (this) {
                    var tail = deliveries.get(rid);
                    if (tail != null) return tail;
                    if ((!first && !waiting.getAsBoolean())
                            || eventMonitor.isClosed()
                            || !readOne()) break;
                    first = false;
                }
            }
            return CompletableFuture.completedFuture(null);
        }

        private boolean readOne() {
            var event = eventMonitor.recvDontWait();
            if (event == null) return false;
            var eventType = MonitorEventType.valueOf(event.event());
            if (event.routingId().isEmpty()
                    || (eventType == MonitorEventType.CONNECTION_READY && !event.isReadyEdge()))
                return true;
            if (eventType == MonitorEventType.DISCONNECTED)
                disconnects.add(event.routingId().get());
            RoutingId routingId = event.routingId().get();
            RuntimeException routeFailure =
                    eventType == MonitorEventType.CONNECTION_READY
                            ? setRoute(routingId, event.localAddress())
                            : null;
            var executor = ZLinkExecutionSubmission.infrastructureExecutor();
            var tail =
                    deliveries.compute(
                            routingId,
                            (rid, previous) -> {
                                Runnable deliver =
                                        () ->
                                                deliverMonitorEvent(
                                                        handler,
                                                        rid,
                                                        eventType,
                                                        event,
                                                        routeFailure);
                                return previous == null
                                        ? CompletableFuture.runAsync(deliver, executor)
                                        : previous.thenRunAsync(deliver, executor);
                            });
            tail.whenComplete(
                    (ignored, failure) -> {
                        if (eventType == MonitorEventType.DISCONNECTED)
                            disconnects.remove(routingId);
                        deliveries.remove(routingId, tail);
                    });
            return true;
        }
    }

    private void deliverMonitorEvent(
            ZLinkBackendStreamErrorHandler handler,
            RoutingId routingId,
            MonitorEventType eventType,
            ZLinkBackendSocketMonitorEvent event,
            RuntimeException routeFailure) {
        var waiting = eventType == MonitorEventType.DISCONNECTED ? detachRoute(routingId) : null;
        try {
            handler.handle(routingId, eventType, (int) event.value(), event.event());
            // The session exists now; an unusable route closes it as a transport error through
            // the disconnect below.
            if (routeFailure != null) {
                throw routeFailure;
            }
        } catch (Throwable failure) {
            if (failure instanceof VirtualMachineError fatal) {
                throw fatal;
            }
            // Any other Throwable is logged and the next event is still delivered.
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "STREAM monitor callback failed for peer " + routingId,
                    failure);
            try {
                disconnectPeer(routingId);
            } catch (Throwable disconnectFailure) {
                if (disconnectFailure instanceof VirtualMachineError fatal) {
                    throw fatal;
                }
                if (!closed.get()) {
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () -> "STREAM monitor failed to disconnect peer " + routingId,
                            disconnectFailure);
                }
            }
        } finally {
            // Give the Session close path the first chance to release its own gate.
            if (waiting != null) waiting.completeExceptionally(routeDisconnected(routingId));
        }
    }

    @Override
    public void startSessionService() {
        inStateLane(
                () -> {
                    if (meshNode != null && !sessionServiceStarted) {
                        sessionServiceStarted = true;
                    }
                    return null;
                });
    }

    @Override
    public boolean send(RoutingId routingId, List<Message> parts, SendFlags flags) {
        return submitSyncEgress(
                routingId,
                () ->
                        ZLinkJavaStreamFraming.submit(
                                socket.send(routingId), 1, null, null, parts, flags));
    }

    @Override
    public boolean sendBoundSessionPush(RoutingId routingId, List<Message> parts, SendFlags flags) {
        return submitSyncEgress(
                routingId, 0, () -> sendBoundSessionPushNow(routingId, parts, flags));
    }

    @Override
    public boolean sendBoundSessionPush(
            RoutingId routingId, int actorSlot, List<Message> parts, SendFlags flags) {
        try (Message frame = ZLinkJavaStreamFraming.withActorSlot(parts, actorSlot)) {
            return submitSyncEgress(
                    routingId,
                    actorSlot,
                    () -> sendBoundSessionPushNow(routingId, List.of(frame), flags));
        }
    }

    private boolean sendBoundSessionPushNow(
            RoutingId routingId, List<Message> parts, SendFlags flags) {
        if (boundSessionSink != null) {
            return boundSessionSink.send(routingId, parts, flags);
        }
        if (parts == null || parts.size() != 1) {
            throw new IllegalArgumentException(
                    "bound Session push requires one encoded STREAM frame");
        }
        return ZLinkJavaSocketSupport.submit(socket.send(routingId), parts, flags);
    }

    @Override
    public CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId routingId, List<Message> parts) {
        if (boundSessionSink != null) {
            return boundSessionSink.sendAsync(routingId, parts);
        }
        if (parts == null || parts.size() != 1) {
            throw new IllegalArgumentException(
                    "bound Session push requires one encoded STREAM frame");
        }
        Message frame;
        try {
            frame = Message.from(parts.getFirst());
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submitOwnedStreamFrameAsync(routingId, 0, frame);
    }

    @Override
    public CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId routingId, int actorSlot, List<Message> parts) {
        Message frame = ZLinkJavaStreamFraming.withActorSlot(parts, actorSlot);
        if (boundSessionSink != null) {
            try {
                return sendBoundSessionPushAsync(routingId, List.of(frame));
            } finally {
                frame.close();
            }
        }
        return submitOwnedStreamFrameAsync(routingId, actorSlot, frame);
    }

    @Override
    public CompletionStage<Void> sendBoundSessionPushAsync(
            RoutingId rid, int actorSlot, List<Message> parts, int channel, int udpGeneration) {
        if (channel < 0) {
            return sendBoundSessionPushAsync(rid, actorSlot, parts);
        }
        Message frame;
        try {
            // The frame is the bound Actor's Send frame; it takes this session's slot and, on a
            // byte-stream connection, the kind 6 header in the same pass.
            frame =
                    ZLinkJavaStreamFraming.withActorSlot(
                            parts,
                            actorSlot,
                            boundPushRoute(rid) == ZLinkStreamRoute.BYTE_STREAM
                                    ? new ZLinkStreamHeader.Unreliable(channel, udpGeneration)
                                    : null);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submitUnreliable(rid, channel, udpGeneration, frame);
    }

    @Override
    public boolean send(
            RoutingId routingId, String packetName, List<Message> parts, SendFlags flags) {
        return submitSyncEgress(
                routingId,
                () ->
                        ZLinkJavaStreamFraming.submit(
                                socket.send(routingId), 1, null, packetName, parts, flags));
    }

    @Override
    public boolean send(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts, SendFlags flags) {
        return submitSyncEgress(
                routingId,
                () -> ZLinkJavaStreamFraming.submit(socket.send(routingId), header, parts, flags));
    }

    @Override
    public CompletionStage<Void> sendAsync(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
        return submitStreamFrameAsync(routingId, header, parts);
    }

    @Override
    public CompletionStage<Void> sendUnreliableAsync(
            RoutingId routingId,
            ZLinkStreamHeader header,
            List<Message> parts,
            int channel,
            int bindingGeneration) {
        Message frame;
        try {
            // The header is built once for this connection's route and encoded once.
            var route =
                    header.actorSlot().isPresent()
                            ? boundPushRoute(routingId)
                            : route(routingId)
                                    .orElseThrow(
                                            () ->
                                                    new IllegalStateException(
                                                            "STREAM unreliable send before Core"
                                                                    + " reported the connection; its"
                                                                    + " route is not known."));
            frame =
                    ZLinkJavaStreamFraming.frame(
                            route == ZLinkStreamRoute.BYTE_STREAM
                                    ? header.asUnreliable(channel, bindingGeneration)
                                    : header,
                            parts);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submitUnreliable(routingId, channel, bindingGeneration, frame);
    }

    private ZLinkStreamRoute boundPushRoute(RoutingId rid) {
        return route(rid).orElseThrow(() -> new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
    }

    private CompletionStage<Void> submitUnreliable(
            RoutingId rid, int channel, int generation, Message frame) {
        try {
            if (closed.get()) {
                throw new ZlinkSubmitException(SubmitResult.TERMINATED);
            }
            ByteBuffer bytes = frame.dataBuffer();
            if (streamAdmission.sendUnreliable(
                    socket,
                    rid,
                    channel,
                    generation,
                    ZLinkStreamFrameCodec.requireHeaderLength(bytes),
                    ZLinkStreamFrameCodec.packetBody(bytes))) {
                frame.close();
                return CompletableFuture.completedFuture(null);
            }
        } catch (RuntimeException | Error failure) {
            frame.close();
            if (failure instanceof Error error) throw error;
            return CompletableFuture.failedFuture(failure);
        }
        // Core accepts unreliable sends on every STREAM route it can queue for; there is no
        // reliable fallback. A refusal is the caller's failure.
        frame.close();
        return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_SUPPORTED));
    }

    @Override
    public CompletionStage<Void> admitActorBound(
            RoutingId rid,
            ZLinkStreamHeader bound,
            Message boundPayload,
            ZLinkStreamHeader generation,
            Message generationPayload) {
        Message boundFrame = ZLinkJavaStreamFraming.frame(bound, List.of(boundPayload));
        Message generationFrame;
        try {
            generationFrame = ZLinkJavaStreamFraming.frame(generation, List.of(generationPayload));
        } catch (RuntimeException | Error failure) {
            boundFrame.close();
            throw failure;
        }
        return ridEgress.submitPair(
                rid,
                () -> sendFrame(rid, boundFrame),
                boundFrame::close,
                () -> sendFrame(rid, generationFrame),
                generationFrame::close,
                () -> Message.closeAll(List.of(boundFrame, generationFrame)));
    }

    @Override
    public boolean reply(
            RoutingId routingId,
            long requestSeq,
            String packetName,
            List<Message> parts,
            SendFlags flags) {
        return submitSyncEgress(
                routingId,
                () ->
                        ZLinkJavaStreamFraming.submit(
                                socket.send(routingId),
                                ZLinkStreamMessageKind.RESPONSE.value(),
                                requestSeq,
                                packetName,
                                parts,
                                flags));
    }

    @Override
    public boolean reply(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts, SendFlags flags) {
        return submitSyncEgress(
                routingId,
                () -> ZLinkJavaStreamFraming.submit(socket.send(routingId), header, parts, flags));
    }

    @Override
    public CompletionStage<Void> replyAsync(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
        return submitStreamFrameAsync(routingId, header, parts);
    }

    private CompletionStage<Void> submitStreamFrameAsync(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts) {
        Message frame;
        try {
            frame = ZLinkJavaStreamFraming.frame(header, parts);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submitOwnedStreamFrameAsync(routingId, null, frame);
    }

    private CompletionStage<Void> submitOwnedStreamFrameAsync(
            RoutingId rid, Integer pushSlot, Message frame) {
        return ridEgress.submit(rid, pushSlot, () -> sendFrame(rid, frame), frame::close);
    }

    private CompletionStage<Void> sendFrame(RoutingId rid, Message frame) {
        return streamAdmission.send(socket, rid, List.of(frame), null);
    }

    private boolean submitSyncEgress(RoutingId rid, Supplier<Boolean> operation) {
        return submitSyncEgress(rid, null, operation);
    }

    private boolean submitSyncEgress(RoutingId rid, Integer pushSlot, Supplier<Boolean> operation) {
        return ridEgress.submitSync(rid, pushSlot, operation);
    }

    @Override
    public ZLinkBackendActorBindOperation bindActor(
            RoutingId sessionRid, ZLinkBackendActorRef actor) {
        return timeout ->
                CompletableFuture.failedFuture(
                        new IllegalArgumentException("bound Session Actor slot is required"));
    }

    @Override
    public ZLinkBackendActorBindOperation bindActor(
            RoutingId sessionRid, ZLinkBackendActorRef actor, int actorSlot, int udpGeneration) {
        return bindActor(sessionRid, actor, actorSlot, udpGeneration, rawSpotNode());
    }

    @Override
    public ZLinkBackendActorBindOperation bindActor(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            int actorSlot,
            int udpGeneration,
            ZLinkInternalSpotNode actorSpotNode) {
        requireSessionRuntime();
        BindingKey key = new BindingKey(sessionRid, actor.actorId());
        ZLinkJavaRawSpotNode targetSpotNode = (ZLinkJavaRawSpotNode) actorSpotNode;
        long generation = rawSpotNode().allocateStreamBindingGeneration();
        return new ZLinkBackendActorBindOperation.Prepared() {
            @Override
            public long generation() {
                return generation;
            }

            @Override
            public CompletionStage<Void> submit(
                    Duration timeout,
                    Runnable validate,
                    Consumer<CompletionStage<?>> trackPending) {
                var pending =
                        bindExactSessionRoute(
                                sessionRid,
                                actor,
                                generation,
                                actorSlot,
                                udpGeneration,
                                targetSpotNode,
                                timeout);
                trackPending.accept(pending);
                return pending.thenCompose(
                        candidate -> {
                            try {
                                SessionBinding winner =
                                        bindings.compute(
                                                key,
                                                (ignored, current) -> {
                                                    validate.run();
                                                    if (current == null
                                                            || current.generation() < generation) {
                                                        return candidate;
                                                    }
                                                    return current;
                                                });
                                if (winner != candidate) {
                                    throw new IllegalStateException("Binding was superseded");
                                }
                                return CompletableFuture.completedFuture(null);
                            } catch (RuntimeException failure) {
                                return unbindBinding(sessionRid, candidate, timeout, null)
                                        .thenCompose(
                                                ignored -> CompletableFuture.failedFuture(failure));
                            }
                        });
            }
        };
    }

    @Override
    public CompletionStage<Void> releaseDisconnectedActor(
            RoutingId sessionRid, String actorId, long generation, Duration timeout) {
        var key = new BindingKey(sessionRid, actorId);
        var binding = bindings.get(key);
        if (binding == null
                || binding.generation() != generation
                || !bindings.remove(key, binding)) {
            return CompletableFuture.completedFuture(null);
        }
        if (boundSessionLifecycle != null) {
            return boundSessionLifecycle.unbind(sessionRid, binding.actor(), generation, timeout);
        }
        return binding.spotNode()
                .removeStreamBinding(sessionRid, binding.actor(), generation, this);
    }

    @Override
    public ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId) {
        return unbindActor(sessionRid, actorId, 0);
    }

    @Override
    public ZLinkBackendActorUnbindOperation unbindActor(
            RoutingId sessionRid, String actorId, long expectedBindingGeneration) {
        return new ZLinkBackendActorUnbindOperation() {
            @Override
            public CompletionStage<Void> submit(Duration timeout) {
                return submit(timeout, null);
            }

            @Override
            public CompletionStage<Void> submit(
                    Duration timeout, CompletableFuture<Void> requestAdmission) {
                BindingKey key = new BindingKey(sessionRid, actorId);
                SessionBinding binding = bindings.get(key);
                if (binding == null) {
                    if (requestAdmission != null) requestAdmission.complete(null);
                    return CompletableFuture.completedFuture(null);
                }
                if (expectedBindingGeneration > 0
                        && binding.generation() != expectedBindingGeneration) {
                    if (requestAdmission != null) requestAdmission.complete(null);
                    return CompletableFuture.completedFuture(null);
                }
                if (!bindings.remove(key, binding)) {
                    if (requestAdmission != null) requestAdmission.complete(null);
                    return CompletableFuture.completedFuture(null);
                }
                CompletableFuture<Void> unbound =
                        unbindBinding(sessionRid, binding, timeout, requestAdmission)
                                .toCompletableFuture();
                CompletableFuture<Void> result =
                        new CompletableFuture<>() {
                            @Override
                            public boolean cancel(boolean mayInterruptIfRunning) {
                                boolean cancelled = super.cancel(mayInterruptIfRunning);
                                if (cancelled) {
                                    unbound.cancel(false);
                                }
                                return cancelled;
                            }
                        };
                unbound.whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                result.complete(null);
                            } else {
                                result.completeExceptionally(failure);
                            }
                        });
                return result;
            }
        };
    }

    @Override
    public boolean sendBoundActor(
            RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags) {
        SessionBinding binding = requireBinding(sessionRid, actorId);
        return binding.spotNode()
                .forwardBoundStreamSession(
                        binding.actor(),
                        sessionRid,
                        binding.generation(),
                        allocateBoundSessionSequence(),
                        this,
                        parts);
    }

    @Override
    public boolean relayBoundActor(
            RoutingId sessionRid,
            String actorId,
            ZLinkStreamHeader streamHeader,
            List<Message> parts,
            SendFlags flags) {
        return relayBoundActor(
                sessionRid, actorId, allocateBoundSessionSequence(), streamHeader, parts, flags);
    }

    @Override
    public CompletionStage<Void> relayBoundActorAsync(
            RoutingId sessionRid,
            String actorId,
            ZLinkStreamHeader streamHeader,
            List<Message> parts) {
        return relayBoundActorAsync(
                sessionRid, actorId, allocateBoundSessionSequence(), streamHeader, parts);
    }

    @Override
    public CompletionStage<Void> relayBoundActorAsync(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader streamHeader,
            List<Message> parts) {
        if (sourceSessionSequence <= 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "bound Session ingress sequence must be positive"));
        }
        Message header = Message.from(ZLinkStreamHeaderCodec.encode(streamHeader));
        CompletionStage<Void> submission;
        try {
            SessionBinding binding = requireBinding(sessionRid, actorId);
            submission =
                    binding.spotNode()
                            .forwardBoundStreamSessionAsync(
                                    binding.actor(),
                                    sessionRid,
                                    binding.generation(),
                                    sourceSessionSequence,
                                    this,
                                    streamHeader,
                                    prepend(header, parts));
        } catch (RuntimeException failure) {
            header.close();
            return CompletableFuture.failedFuture(failure);
        }
        submission.whenComplete((ignored, failure) -> header.close());
        return submission;
    }

    @Override
    public boolean relayBoundActor(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader streamHeader,
            List<Message> parts,
            SendFlags flags) {
        if (sourceSessionSequence <= 0) {
            throw new IllegalArgumentException("bound Session ingress sequence must be positive");
        }
        Message header = Message.from(ZLinkStreamHeaderCodec.encode(streamHeader));
        try {
            SessionBinding binding = requireBinding(sessionRid, actorId);
            return binding.spotNode()
                    .forwardBoundStreamSession(
                            binding.actor(),
                            sessionRid,
                            binding.generation(),
                            sourceSessionSequence,
                            this,
                            streamHeader,
                            prepend(header, parts));
        } finally {
            header.close();
        }
    }

    @Override
    public CompletionStage<List<Message>> requestBoundActor(
            RoutingId sessionRid,
            String actorId,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        return requestBoundActor(
                sessionRid, actorId, allocateBoundSessionSequence(), header, parts, timeout);
    }

    @Override
    public CompletionStage<List<Message>> requestBoundActor(
            RoutingId sessionRid,
            String actorId,
            long sourceSessionSequence,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        if (sourceSessionSequence <= 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "bound Session ingress sequence must be positive"));
        }
        Message encodedHeader = null;
        try {
            SessionBinding binding = requireBinding(sessionRid, actorId);
            long requestSequence =
                    header.requestSequence().orElseGet(this::allocateBoundSessionRequestSequence);
            ZLinkStreamHeader requestHeader =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            header.codec(),
                            header.flags(),
                            Optional.of(requestSequence),
                            header.name(),
                            header.metadata(),
                            header.correlationId(),
                            header.flowId(),
                            header.flowOrigin());
            encodedHeader = Message.from(ZLinkStreamHeaderCodec.encode(requestHeader));
            return binding.spotNode()
                    .requestBoundStreamSession(
                            binding.actor(),
                            sessionRid,
                            binding.generation(),
                            sourceSessionSequence,
                            this,
                            requestHeader,
                            prepend(encodedHeader, parts),
                            timeout);
        } finally {
            if (encodedHeader != null) {
                encodedHeader.close();
            }
        }
    }

    @Override
    public CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout) {
        return requestExactActor(actor, header, parts, timeout, null);
    }

    @Override
    public CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        return requestExactActor(actor, header, parts, timeout, rawSpotNode(), requestAdmission);
    }

    @Override
    public CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            ZLinkStreamHeader header,
            List<Message> parts,
            Duration timeout,
            ZLinkInternalSpotNode actorSpotNode,
            CompletableFuture<Void> requestAdmission) {
        Message encodedHeader = null;
        try {
            long requestSequence = allocateBoundSessionRequestSequence();
            ZLinkStreamHeader requestHeader =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.REQUEST,
                            header.codec(),
                            header.flags(),
                            Optional.of(requestSequence),
                            header.name(),
                            header.metadata(),
                            header.correlationId(),
                            header.flowId(),
                            header.flowOrigin());
            encodedHeader = Message.from(ZLinkStreamHeaderCodec.encode(requestHeader));
            return ((ZLinkJavaRawSpotNode) Objects.requireNonNull(actorSpotNode, "actorSpotNode"))
                    .requestExactActor(
                            actor,
                            prepend(encodedHeader, parts),
                            SendFlags.DONT_WAIT,
                            timeout,
                            requestAdmission);
        } finally {
            if (encodedHeader != null) {
                encodedHeader.close();
            }
        }
    }

    @Override
    public void close() {
        var completion =
                ridEgress.beginClose(
                        () -> stateLane.submitTurn(this::closeAfterEgressReturns, false));
        ZLinkCompletionBridge.await(completion);
    }

    private CompletionStage<Void> closeAfterEgressReturns() {
        // Keep the socket claim while the already-permitted first calls return independently.
        var settled =
                CompletableFuture.allOf(
                        ridEgress.startedReturns().toArray(CompletableFuture[]::new));
        if (settled.isDone()) {
            closeOnLane();
            return CompletableFuture.completedFuture(null);
        }
        var result = new CompletableFuture<Void>();
        var resume =
                ZLinkStateLane.propagateCurrent(
                        command ->
                                settled.whenComplete(
                                        (ignored, failure) -> {
                                            try {
                                                ZLinkExecutionSubmission.infrastructureExecutor()
                                                        .execute(command);
                                            } catch (RuntimeException rejected) {
                                                result.completeExceptionally(rejected);
                                            }
                                        }));
        resume.execute(
                () -> {
                    try {
                        closeOnLane();
                        result.complete(null);
                    } catch (RuntimeException | Error failure) {
                        result.completeExceptionally(failure);
                    }
                });
        return result;
    }

    private void closeOnLane() {
        if (closed.get()) {
            return;
        }
        // Binding close completes pending sends while their RID queues are still draining.
        socket.close();
        closed.set(true);
        Map<RoutingId, CompletableFuture<Boolean>> waiting;
        synchronized (routeWaiters) {
            routes.clear();
            ridEgress.clear();
            waiting = new HashMap<>(routeWaiters);
            routeWaiters.clear();
        }
        waiting.forEach((rid, ready) -> ready.completeExceptionally(routeDisconnected(rid)));
        receivePoller.close();
        closeMonitor();
    }

    private void closeMonitor() {
        var reader = monitorReader;
        monitorReader = null;
        if (reader != null) reader.stopped.countDown();
        if (monitor != null) {
            monitor.close();
            monitor = null;
        }
    }

    private static List<Message> prepend(Message first, List<Message> rest) {
        ArrayList<Message> result = new ArrayList<>(rest.size() + 1);
        result.add(first);
        result.addAll(rest);
        return result;
    }

    private SessionBinding requireBinding(RoutingId sessionRid, String actorId) {
        requireSessionRuntime();
        SessionBinding binding = bindings.get(new BindingKey(sessionRid, actorId));
        if (binding == null) {
            throw new IllegalStateException("STREAM session is not bound to actor: " + actorId);
        }
        return binding;
    }

    private ZLinkJavaRawSpotNode rawSpotNode() {
        return (ZLinkJavaRawSpotNode) meshNode.spotNode();
    }

    @Override
    public long allocateBoundSessionIngressSequence() {
        return allocateBoundSessionSequence();
    }

    @Override
    public long boundActorBindingGeneration(RoutingId sessionRid, String actorId) {
        requireSessionRuntime();
        SessionBinding binding = bindings.get(new BindingKey(sessionRid, actorId));
        return binding == null ? 0 : binding.generation();
    }

    @Override
    public void publishBoundActor(RoutingId sessionRid, String actorId) {
        SessionBinding binding = requireBinding(sessionRid, actorId);
        binding.spotNode()
                .publishStreamSession(
                        sessionRid,
                        binding.actor(),
                        binding.generation(),
                        binding.actorSlot(),
                        binding.udpGeneration(),
                        this,
                        binding.authorityOwnerGeneration());
    }

    private CompletionStage<Void> publishBoundActorAsync(RoutingId sessionRid, String actorId) {
        SessionBinding binding = requireBinding(sessionRid, actorId);
        return binding.spotNode()
                .publishStreamSessionAsync(
                        sessionRid,
                        binding.actor(),
                        binding.generation(),
                        binding.actorSlot(),
                        binding.udpGeneration(),
                        this,
                        binding.authorityOwnerGeneration());
    }

    @Override
    public CompletionStage<Void> relocateBoundActor(
            RoutingId sessionRid,
            String actorId,
            long bindingGeneration,
            ZLinkBackendActorRef targetActor,
            ZLinkInternalSpotNode targetSpotNode,
            Duration timeout) {
        if (targetActor == null
                || !actorId.equals(targetActor.actorId())
                || bindingGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "exact bound Session relocation fence is required"));
        }
        BindingKey key = new BindingKey(sessionRid, actorId);
        final SessionBinding source;
        try {
            source = requireBinding(sessionRid, actorId);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        if (source.generation() != bindingGeneration) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "bound Session relocation binding generation is stale"));
        }
        // Relocation preserves the binding identity (spec 20 section 8.2). The source
        // may already have retired; only the target route needs preparation.
        return bindExactSessionRoute(
                        sessionRid,
                        targetActor,
                        bindingGeneration,
                        source.actorSlot(),
                        source.udpGeneration(),
                        (ZLinkJavaRawSpotNode) targetSpotNode,
                        timeout)
                .thenCompose(
                        accepted -> {
                            if (!bindings.replace(key, source, accepted)) {
                                throw new IllegalStateException(
                                        "bound Session route changed during relocation");
                            }
                            return publishBoundActorAsync(sessionRid, actorId);
                        });
    }

    private CompletionStage<SessionBinding> bindExactSessionRoute(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            int actorSlot,
            int udpGeneration,
            ZLinkJavaRawSpotNode actorSpotNode,
            Duration timeout) {
        CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> accepted =
                boundSessionLifecycle == null
                        ? actorSpotNode.bindStreamSession(
                                sessionRid, actor, bindingGeneration, actorSlot, this, timeout)
                        : boundSessionLifecycle.bind(sessionRid, actor, bindingGeneration, timeout);
        return accepted.thenApply(
                reply -> {
                    if (reply.bindingGeneration() != bindingGeneration) {
                        throw new IllegalStateException("Unexpected binding generation");
                    }
                    return new SessionBinding(
                            actor,
                            bindingGeneration,
                            actorSlot,
                            udpGeneration,
                            reply.authorityOwnerGeneration(),
                            actorSpotNode);
                });
    }

    private long allocateBoundSessionSequence() {
        long sequence =
                nextBoundSessionSequence.getAndUpdate(
                        current -> current >= Long.MAX_VALUE - 1 ? Long.MAX_VALUE : current + 1);
        if (sequence <= 0 || sequence == Long.MAX_VALUE) {
            throw new IllegalStateException("bound Session ingress sequence is exhausted");
        }
        return sequence;
    }

    private long allocateBoundSessionRequestSequence() {
        return nextBoundSessionRequestSequence.getAndUpdate(
                current -> current == Long.MAX_VALUE ? 1 : current + 1);
    }

    private CompletionStage<Void> unbindBinding(
            RoutingId sessionRid,
            SessionBinding binding,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        if (boundSessionLifecycle == null) {
            return binding.spotNode()
                    .unbindStreamSession(
                            sessionRid,
                            binding.actor(),
                            binding.generation(),
                            this,
                            timeout,
                            requestAdmission);
        }
        CompletionStage<Void> unbound =
                boundSessionLifecycle.unbind(
                        sessionRid, binding.actor(), binding.generation(), timeout);
        if (requestAdmission != null) {
            unbound.whenComplete(
                    (ignored, failure) -> {
                        if (failure == null) {
                            requestAdmission.complete(null);
                        } else {
                            requestAdmission.completeExceptionally(failure);
                        }
                    });
        }
        return unbound;
    }

    private void requireSessionRuntime() {
        if (meshNode == null || !sessionServiceStarted) {
            throw new IllegalStateException(
                    "STREAM actor dispatch is not enabled for this stream node");
        }
    }

    private record BindingKey(RoutingId sessionRid, String actorId) {}

    private record SessionBinding(
            ZLinkBackendActorRef actor,
            long generation,
            int actorSlot,
            int udpGeneration,
            long authorityOwnerGeneration,
            ZLinkJavaRawSpotNode spotNode) {}

    @FunctionalInterface
    interface BoundSessionSink {
        boolean send(RoutingId sessionRid, List<Message> parts, SendFlags flags);

        default CompletionStage<Void> sendAsync(RoutingId sessionRid, List<Message> parts) {
            try {
                return send(sessionRid, parts, SendFlags.DONT_WAIT)
                        ? CompletableFuture.completedFuture(null)
                        : CompletableFuture.failedFuture(
                                new ZlinkSubmitException(SubmitResult.BACKPRESSURED));
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
    }

    interface BoundSessionLifecycle {
        CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bind(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                long bindingGeneration,
                Duration timeout);

        CompletionStage<Void> unbind(
                RoutingId sessionRid,
                ZLinkBackendActorRef actor,
                long bindingGeneration,
                Duration timeout);
    }
}
