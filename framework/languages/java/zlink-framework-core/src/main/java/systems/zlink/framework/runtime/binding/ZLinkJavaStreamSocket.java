package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventFlags;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.StreamPacket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.StreamRecvMode;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorBindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorUnbindOperation;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkSocketMonitorDrainLoop;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkJavaStreamSocket implements ZLinkBackendStreamSocket, ZLinkJavaSocketBacked {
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
    // Core assigns canonical STREAM RIDs in attach order and emits READY in that same socket
    // turn (stream.cpp:245–257, 1303–1322). Once the reader has reached a RID, a missing
    // route at or behind that point cannot still be waiting for its original READY.
    private int observedRouteId;
    private final BoundSessionLifecycle boundSessionLifecycle;
    private final Map<BindingKey, SessionBinding> bindings = new ConcurrentHashMap<>();
    // Core admission waits belong to the affected Session/Actor binding, not this socket owner.
    private final Map<BindingEgressKey, BindingEgressLane> bindingEgressLanes =
            new ConcurrentHashMap<>();
    private final AtomicLong nextBoundSessionSequence = new AtomicLong(1);
    private final AtomicLong nextBoundSessionRequestSequence = new AtomicLong(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ZLinkJavaSocketReceivePoller receivePoller;
    final ZLinkStateLane stateLane;
    ZLinkJavaSocketMonitor monitor;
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

    private ZLinkJavaStreamSocket(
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
        this.telemetryHost = telemetryHost;
        this.socket = socket;
        this.streamAdmission = Objects.requireNonNull(streamAdmission, "streamAdmission");
        this.socket.options().recvMode(StreamRecvMode.PACKET);
        this.meshNode = meshNode;
        this.boundSessionSink = boundSessionSink;
        this.boundSessionLifecycle = boundSessionLifecycle;
        this.receivePoller = ZLinkJavaSocketReceivePoller.wakeable(socket);
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
    }

    private <T> T inStateLane(java.util.function.Supplier<T> work) {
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
                    retireBindingEgressLanes(routingId);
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
        var lane = bindingEgressLane(new BindingEgressKey(routingId, actorSlot));
        return lane.closeAfterPending(
                turn -> stateLane.runAsync(
                        () -> lane.start(
                                turn,
                                () -> {
                                    if (requestPending.getAsBoolean()) {
                                        try {
                                            socket.disconnectRid(routingId);
                                        } catch (ZlinkConnectException failure) {
                                            if (failure.getResult() != ConnectResult.NOT_FOUND)
                                                throw failure;
                                        }
                                    }
                                    return CompletableFuture.completedFuture(null);
                                })));
    }

    BindingEgressLane bindingEgressLane(BindingEgressKey key) {
        return bindingEgressLanes.computeIfAbsent(key, BindingEgressLane::new);
    }

    @Override
    public void onTransportError(ZLinkBackendStreamErrorHandler handler) {
        inStateLane(
                () -> {
                    closeMonitor();
                    monitor =
                            new ZLinkJavaSocketMonitor(
                                    socket.monitorOpen(
                                            MonitorEventType.CONNECTION_READY,
                                            MonitorEventType.DISCONNECTED));
                    ZLinkJavaSocketMonitor eventMonitor = monitor;
                    ZLinkSocketMonitorDrainLoop.start(
                            "zlink-stream-monitor",
                            () -> receiveMonitorEvents(eventMonitor, handler));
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
            observeRouteId(routingId);
            var previous = routes.putIfAbsent(routingId, reported);
            if (previous != null
                    && failure == null
                    && (previous.isCompletedExceptionally()
                            || previous.join() != reported.join())) {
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
            if (observedRouteId != 0
                    && routingId.size() == Integer.BYTES
                    && streamRouteId(routingId) - observedRouteId <= 0) {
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
            observeRouteId(routingId);
            routes.remove(routingId);
            return routeWaiters.remove(routingId);
        }
    }

    private void observeRouteId(RoutingId routingId) {
        if (routingId.size() != Integer.BYTES) return;
        int observed = streamRouteId(routingId);
        // Core increments uint32 IDs and skips zero (stream.cpp:30–36). Signed distance
        // keeps nearby RIDs ordered across wrap and ignores older disconnect callbacks.
        if (observedRouteId == 0 || observed - observedRouteId > 0) observedRouteId = observed;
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
        var deliveries = new ConcurrentHashMap<RoutingId, CompletableFuture<Void>>();
        while (!Thread.currentThread().isInterrupted()
                && !closed.get()
                && !eventMonitor.isClosed()) {
            ZLinkBackendSocketMonitorEvent event;
            MonitorEventType eventType;
            try {
                if (!eventMonitor.waitForReadable(ZLinkBackendSocketMonitor.WAIT_UNTIL_EVENT)) {
                    continue;
                }
                event = eventMonitor.recvDontWait();
                if (event == null) continue;
                eventType = MonitorEventType.valueOf(event.event());
                if (eventType == MonitorEventType.CONNECTION_READY
                        && (event.flags() & MonitorEventFlags.CONNECTION_READY_EDGE.mask()) == 0) {
                    continue;
                }
            } catch (RuntimeException failure) {
                if (!closed.get() && !eventMonitor.isClosed()) {
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () -> "STREAM monitor receive failed",
                            failure);
                }
                break;
            }
            if (event.routingId().isEmpty()) continue;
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
            tail.whenComplete((ignored, failure) -> deliveries.remove(routingId, tail));
        }
        return CompletableFuture.allOf(deliveries.values().toArray(CompletableFuture[]::new));
    }

    private void deliverMonitorEvent(
            ZLinkBackendStreamErrorHandler handler,
            RoutingId routingId,
            MonitorEventType eventType,
            ZLinkBackendSocketMonitorEvent event,
            RuntimeException routeFailure) {
        var waiting = eventType == MonitorEventType.DISCONNECTED ? detachRoute(routingId) : null;
        try {
            if (eventType == MonitorEventType.DISCONNECTED) {
                retireBindingEgressLanes(routingId);
            }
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
        return inStateLane(
                () ->
                        ZLinkJavaStreamFraming.submit(
                                socket.send(routingId), 1, null, null, parts, flags));
    }

    @Override
    public boolean sendBoundSessionPush(RoutingId routingId, List<Message> parts, SendFlags flags) {
        return inStateLane(() -> sendBoundSessionPushOnLane(routingId, parts, flags));
    }

    @Override
    public boolean sendBoundSessionPush(
            RoutingId routingId, int actorSlot, List<Message> parts, SendFlags flags) {
        Message frame = ZLinkJavaStreamFraming.withActorSlot(parts, actorSlot);
        try {
            return inStateLane(() -> sendBoundSessionPushOnLane(routingId, List.of(frame), flags));
        } finally {
            frame.close();
        }
    }

    private boolean sendBoundSessionPushOnLane(
            RoutingId routingId, List<Message> parts, SendFlags flags) {
        if (boundSessionSink != null) {
            return boundSessionSink.send(routingId, parts, flags);
        }
        if (parts == null || parts.size() != 1) {
            throw new IllegalArgumentException(
                    "bound Session push requires one encoded STREAM frame");
        }
        return ZLinkJavaSocketSupport.submitSync(socket.send(routingId), parts);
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
        return submitOwnedStreamFrameAsync(routingId, frame);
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
                            onByteStream(rid, true)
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
        return inStateLane(
                () ->
                        ZLinkJavaStreamFraming.submit(
                                socket.send(routingId), 1, null, packetName, parts, flags));
    }

    @Override
    public boolean send(
            RoutingId routingId, ZLinkStreamHeader header, List<Message> parts, SendFlags flags) {
        return inStateLane(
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
            frame =
                    ZLinkJavaStreamFraming.frame(
                            onByteStream(routingId, header.actorSlot().isPresent())
                                    ? header.asUnreliable(channel, bindingGeneration)
                                    : header,
                            parts);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submitUnreliable(routingId, channel, bindingGeneration, frame);
    }

    /**
     * True when this connection carries unreliable sends as a kind 6 header (TCP, TLS, WS, WSS,
     * IPC, inproc); false on a datagram route (UDP, QUIC), where the Core prefix carries channel
     * and generation.
     */
    private boolean onByteStream(RoutingId rid, boolean boundSession) {
        return route(rid)
                        .orElseThrow(
                                () ->
                                        boundSession
                                                ? new ZlinkSubmitException(
                                                        SubmitResult.NOT_CONNECTED)
                                                : new IllegalStateException(
                                                        "STREAM unreliable send before Core reported the"
                                                                + " connection; its route is not known."))
                == ZLinkStreamRoute.BYTE_STREAM;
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
        BindingEgressKey key = boundEgressKey(rid, boundPayload.dataBuffer());
        Message boundFrame = ZLinkJavaStreamFraming.frame(bound, List.of(boundPayload));
        Message generationFrame;
        try {
            generationFrame = ZLinkJavaStreamFraming.frame(generation, List.of(generationPayload));
        } catch (RuntimeException | Error failure) {
            boundFrame.close();
            throw failure;
        }
        try {
            return inStateLane(
                    () -> {
                        var previous = previousBindingEgressLane(key);
                        var actorLane = bindingEgressLane(key);
                        CompletionStage<Void> drained =
                                previous == null
                                        ? CompletableFuture.completedFuture(null)
                                        : previous.replace();
                        CompletionStage<Void> controls =
                                drained.thenCompose(ignored -> admitControlFrame(rid, boundFrame))
                                        .thenCompose(
                                                ignored -> admitControlFrame(rid, generationFrame));
                        // Both egress lanes wait for the same control admission under backpressure.
                        if (!controls.toCompletableFuture().isDone()) {
                            var sessionLane = bindingEgressLane(new BindingEgressKey(rid, 0));
                            sessionLane.awaitControls(controls);
                            actorLane.awaitControls(controls);
                        }
                        return controls.whenComplete(
                                (ignored, failure) -> {
                                    boundFrame.close();
                                    generationFrame.close();
                                });
                    });
        } catch (RuntimeException | Error failure) {
            boundFrame.close();
            generationFrame.close();
            throw failure;
        }
    }

    private CompletionStage<Void> admitControlFrame(RoutingId rid, Message frame) {
        return stateLane.isOnLane()
                ? sendOnSocket(rid, frame)
                : stateLane
                        .runAsync(() -> sendOnSocket(rid, frame))
                        .thenCompose(submission -> submission);
    }

    private static BindingEgressKey boundEgressKey(RoutingId routingId, ByteBuffer payload) {
        return new BindingEgressKey(
                routingId,
                ZLinkStreamActorControl.actorSlot(payload),
                ZLinkStreamActorControl.boundActorId(payload));
    }

    private BindingEgressLane previousBindingEgressLane(BindingEgressKey binding) {
        int previousSlot = 0;
        BindingEgressLane previousLane = null;
        for (var entry : bindingEgressLanes.entrySet()) {
            BindingEgressKey candidate = entry.getKey();
            if (candidate.actorSlot() > previousSlot
                    && candidate.actorSlot() < binding.actorSlot()
                    && candidate.sessionRid().equals(binding.sessionRid())
                    && binding.actorId().equals(candidate.actorId())) {
                previousSlot = candidate.actorSlot();
                previousLane = entry.getValue();
            }
        }
        return previousLane;
    }

    @Override
    public boolean reply(
            RoutingId routingId,
            long requestSeq,
            String packetName,
            List<Message> parts,
            SendFlags flags) {
        return inStateLane(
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
        return inStateLane(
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
        int actorSlot;
        boolean unbound =
                header.kind() == ZLinkStreamMessageKind.CONTROL
                        && ZLinkStreamActorControl.UNBOUND.equals(header.name());
        try {
            actorSlot =
                    unbound
                            ? ZLinkStreamActorControl.actorSlot(parts.getFirst().dataBuffer())
                            : header.actorSlot().orElse(0);
            frame = ZLinkJavaStreamFraming.frame(header, parts);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        BindingEgressKey key = new BindingEgressKey(routingId, actorSlot);
        return submitOwnedStreamFrameAsync(key, frame, unbound);
    }

    private CompletionStage<Void> submitOwnedStreamFrameAsync(RoutingId routingId, Message frame) {
        return submitOwnedStreamFrameAsync(routingId, 0, frame);
    }

    private CompletionStage<Void> submitOwnedStreamFrameAsync(
            RoutingId routingId, int actorSlot, Message frame) {
        return submitOwnedStreamFrameAsync(
                new BindingEgressKey(routingId, actorSlot), frame, false);
    }

    private CompletionStage<Void> submitOwnedStreamFrameAsync(
            BindingEgressKey key, Message frame, boolean retire) {
        try {
            stateLane.throwIfReentrant();
        } catch (RuntimeException | Error failure) {
            frame.close();
            throw failure;
        }
        return bindingEgressLane(key)
                .submitFrame(frame, retire, new BindingEgressTurn(frame::close));
    }

    private CompletionStage<Void> submitOnSocket(RoutingId routingId, Message frame) {
        try {
            return sendOnSocket(routingId, frame);
        } finally {
            frame.close();
        }
    }

    private CompletionStage<Void> sendOnSocket(RoutingId routingId, Message frame) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.TERMINATED));
        }
        return streamAdmission.send(socket, routingId, List.of(frame), null);
    }

    private void retireBindingEgressLanes(RoutingId routingId) {
        retireBindingEgressLanes(
                key -> key.sessionRid().equals(routingId), BindingEgressEnd.RETIRED);
    }

    @Override
    public void shutdownBoundSessionEgress() {
        retireBindingEgressLanes(key -> key.actorSlot() != 0, BindingEgressEnd.SHUTDOWN);
    }

    private void retireBindingEgressLanes(
            Predicate<BindingEgressKey> matches, BindingEgressEnd end) {
        var retiring = bindingEgressLanes.values().stream()
                .filter(lane -> matches.test(lane.key))
                .toList();
        retiring.forEach(lane -> lane.retire(end));
    }

    private enum BindingEgressEnd {
        ORDERED_DISCONNECT,
        REPLACED,
        RETIRED,
        SHUTDOWN
    }

    record BindingEgressTurn(CompletableFuture<Void> result, Runnable release) {
        BindingEgressTurn(Runnable release) {
            this(new CompletableFuture<>(), release);
        }

        void discard(BindingEgressEnd end) {
            reject(new ZLinkFrameworkException(
                    end == BindingEgressEnd.SHUTDOWN
                            ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                            : ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "bound Session egress lane is closed"));
        }

        void reject(Throwable failure) {
            release.run();
            completeFrom(CompletableFuture.failedFuture(failure));
        }

        void completeFrom(CompletionStage<Void> submitted) {
            ZLinkStateLane.publishOutsideLane(
                    submitted.toCompletableFuture(),
                    (ignored, failure) -> {
                        if (failure == null) result.complete(null);
                        else result.completeExceptionally(failure);
                    });
        }
    }

    private static final class BindingEgressClosure {
        private final CompletionStage<Void> drained;
        private final BindingEgressTurn terminal;
        private BindingEgressEnd end;

        BindingEgressClosure(
                CompletionStage<Void> drained, BindingEgressTurn terminal, BindingEgressEnd end) {
            this.drained = drained;
            this.terminal = terminal;
            this.end = end;
        }
    }

    final class BindingEgressLane {
        private final BindingEgressKey key;
        private final ZLinkStateLane turns = stateLane.newSiblingLane();
        private final Set<BindingEgressTurn> waiting = new HashSet<>();
        private BindingEgressClosure closure;

        BindingEgressLane(BindingEgressKey key) {
            this.key = key;
        }

        CompletionStage<Void> submitFrame(
                Message frame, boolean retire, BindingEgressTurn turn) {
            Consumer<BindingEgressTurn> operation =
                    turn -> stateLane.runAsync(
                            () -> start(turn, () -> submitOnSocket(key.sessionRid(), frame)));
            return retire
                    ? finishWith(operation, turn, BindingEgressEnd.RETIRED)
                    : submit(operation, turn);
        }

        private boolean admissionOpen() {
            return closure == null && !closed.get();
        }

        private CompletionStage<Void> submit(
                Consumer<BindingEgressTurn> operation, BindingEgressTurn turn) {
            synchronized (this) {
                if (admissionOpen()) {
                    post(turn, operation);
                    return turn.result();
                }
            }
            discardRefused(turn);
            return turn.result();
        }

        void awaitControls(CompletionStage<Void> controls) {
            submit(turn -> start(turn, () -> controls), new BindingEgressTurn(() -> {}));
        }

        void start(BindingEgressTurn turn, Supplier<CompletionStage<Void>> operation) {
            // Frame sends claim ownership at the socket turn, immediately before Core admission.
            // Retirement owns the frame if it removed the turn first.
            if (!claim(turn)) return;
            try {
                turn.completeFrom(operation.get());
            } catch (RuntimeException | Error failure) {
                turn.completeFrom(CompletableFuture.failedFuture(failure));
            }
        }

        private synchronized boolean claim(BindingEgressTurn turn) {
            return waiting.remove(turn);
        }

        void retire(BindingEgressEnd end) {
            seal(null, null, end);
        }

        CompletionStage<Void> replace() {
            seal(null, null, BindingEgressEnd.REPLACED);
            return closure.drained;
        }

        CompletionStage<Void> closeAfterPending(Consumer<BindingEgressTurn> operation) {
            // A Session-initiated close is ordered after the sends it already queued.
            return finishWith(
                    operation, new BindingEgressTurn(() -> {}), BindingEgressEnd.ORDERED_DISCONNECT);
        }

        private CompletionStage<Void> finishWith(
                Consumer<BindingEgressTurn> operation,
                BindingEgressTurn terminal,
                BindingEgressEnd end) {
            if (!seal(terminal, operation, end)) discardRefused(terminal);
            return terminal.result();
        }

        private void discardRefused(BindingEgressTurn turn) {
            BindingEgressEnd end;
            synchronized (this) {
                // A lane created after the socket close snapshot has no drain callback.
                if (closure == null) {
                    bindingEgressLanes.remove(key, this);
                    end = BindingEgressEnd.SHUTDOWN;
                } else {
                    end = closed.get() ? BindingEgressEnd.SHUTDOWN : closure.end;
                }
            }
            turn.discard(end);
        }

        private boolean seal(
                BindingEgressTurn terminal,
                Consumer<BindingEgressTurn> operation,
                BindingEgressEnd end) {
            List<BindingEgressTurn> rejected = List.of();
            synchronized (this) {
                if (terminal != null && !admissionOpen()) return false;
                if (end != BindingEgressEnd.ORDERED_DISCONNECT && !waiting.isEmpty()) {
                    // Replacement BOUND follows any terminal control already posted by this lane.
                    var preserved =
                            end == BindingEgressEnd.REPLACED && closure != null
                                    ? closure.terminal
                                    : null;
                    rejected = waiting.stream().filter(turn -> turn != preserved).toList();
                    waiting.removeAll(rejected);
                }
                if (closure == null) {
                    if (terminal != null) post(terminal, operation);
                    closure = new BindingEgressClosure(turns.closeAsync(), terminal, end);
                    closure.drained.whenComplete(
                            (ignored, failure) -> bindingEgressLanes.remove(key, this));
                } else if (end == BindingEgressEnd.SHUTDOWN) {
                    closure.end = end;
                }
            }
            rejected.forEach(turn -> turn.discard(end));
            return true;
        }

        private void post(BindingEgressTurn turn, Consumer<BindingEgressTurn> operation) {
            waiting.add(turn);
            // Only this owner posts work or closes the underlying mailbox, under the same lock.
            try {
                turns.tryPost(
                        () -> {
                            if (!turn.result().isDone()) {
                                try {
                                    operation.accept(turn);
                                } catch (RuntimeException | Error failure) {
                                    if (claim(turn)) turn.reject(failure);
                                }
                            }
                            // Only this binding's FIFO waits for the Core submission terminal.
                            return turn.result();
                        });
            } catch (RuntimeException | Error failure) {
                if (claim(turn)) turn.reject(failure);
            }
        }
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
        return timeout -> {
            requireSessionRuntime();
            BindingKey key = new BindingKey(sessionRid, actor.actorId());
            long generation = rawSpotNode().allocateStreamBindingGeneration();
            CompletionStage<SessionBinding> bound =
                    bindExactSessionRoute(
                            sessionRid, actor, generation, actorSlot, udpGeneration, timeout);
            return bound.thenAccept(
                    candidate ->
                            bindings.compute(
                                    key,
                                    (ignored, current) ->
                                            current == null
                                                            || current.generation()
                                                                    < candidate.generation()
                                                    ? candidate
                                                    : current));
        };
    }

    @Override
    public ZLinkBackendActorUnbindOperation unbindActor(RoutingId sessionRid, String actorId) {
        return timeout -> {
            BindingKey key = new BindingKey(sessionRid, actorId);
            SessionBinding binding = requireBinding(sessionRid, actorId);
            CompletionStage<Void> unbound = unbindBinding(sessionRid, binding, timeout);
            return unbound.whenComplete((ignored, failure) -> bindings.remove(key, binding));
        };
    }

    @Override
    public boolean sendBoundActor(
            RoutingId sessionRid, String actorId, List<Message> parts, SendFlags flags) {
        SessionBinding binding = requireBinding(sessionRid, actorId);
        return rawSpotNode()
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
                    rawSpotNode()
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
            return rawSpotNode()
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
            return rawSpotNode()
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
            return rawSpotNode()
                    .requestExactActor(
                            actor,
                            prepend(encodedHeader, parts),
                            SendFlags.DONT_WAIT,
                            timeout,
                            null);
        } finally {
            if (encodedHeader != null) {
                encodedHeader.close();
            }
        }
    }

    @Override
    public void close() {
        inStateLane(
                () -> {
                    closeOnLane();
                    return null;
                });
    }

    private void closeOnLane() {
        if (closed.get()) {
            return;
        }
        // Native close completes the submissions that have already entered Core.
        socket.close();
        closed.set(true);
        var retiring = List.copyOf(bindingEgressLanes.values());
        retiring.forEach(lane -> lane.retire(BindingEgressEnd.SHUTDOWN));
        Map<RoutingId, CompletableFuture<Boolean>> waiting;
        synchronized (routeWaiters) {
            routes.clear();
            waiting = new HashMap<>(routeWaiters);
            routeWaiters.clear();
        }
        waiting.forEach((rid, ready) -> ready.completeExceptionally(routeDisconnected(rid)));
        receivePoller.close();
        closeMonitor();
    }

    private void closeMonitor() {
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
        return requireBinding(sessionRid, actorId).generation();
    }

    @Override
    public void publishBoundActor(RoutingId sessionRid, String actorId) {
        SessionBinding binding = requireBinding(sessionRid, actorId);
        rawSpotNode()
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
        return rawSpotNode()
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
            Duration timeout) {
        CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> accepted =
                boundSessionLifecycle == null
                        ? rawSpotNode()
                                .bindStreamSession(
                                        sessionRid,
                                        actor,
                                        bindingGeneration,
                                        actorSlot,
                                        this,
                                        timeout)
                        : boundSessionLifecycle.bind(sessionRid, actor, bindingGeneration, timeout);
        return accepted.thenApply(
                reply ->
                        new SessionBinding(
                                actor,
                                reply.bindingGeneration(),
                                actorSlot,
                                udpGeneration,
                                reply.authorityOwnerGeneration()));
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
            RoutingId sessionRid, SessionBinding binding, Duration timeout) {
        return boundSessionLifecycle == null
                ? rawSpotNode()
                        .unbindStreamSession(
                                sessionRid, binding.actor(), binding.generation(), this, timeout)
                : boundSessionLifecycle.unbind(
                        sessionRid, binding.actor(), binding.generation(), timeout);
    }

    private void requireSessionRuntime() {
        if (meshNode == null || !sessionServiceStarted) {
            throw new IllegalStateException(
                    "STREAM actor dispatch is not enabled for this stream node");
        }
    }

    private record BindingKey(RoutingId sessionRid, String actorId) {}

    record BindingEgressKey(RoutingId sessionRid, int actorSlot, String actorId) {
        BindingEgressKey(RoutingId sessionRid, int actorSlot) {
            this(sessionRid, actorSlot, null);
        }

        // ActorId identifies the predecessor during control admission. Data addresses the lane by
        // slot.
        @Override
        public boolean equals(Object other) {
            return other instanceof BindingEgressKey key
                    && sessionRid.equals(key.sessionRid)
                    && actorSlot == key.actorSlot;
        }

        @Override
        public int hashCode() {
            return 31 * sessionRid.hashCode() + actorSlot;
        }
    }

    private record SessionBinding(
            ZLinkBackendActorRef actor,
            long generation,
            int actorSlot,
            int udpGeneration,
            long authorityOwnerGeneration) {}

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
