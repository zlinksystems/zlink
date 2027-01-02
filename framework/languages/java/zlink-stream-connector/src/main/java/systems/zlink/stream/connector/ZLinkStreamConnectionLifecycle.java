package systems.zlink.stream.connector;

import java.security.cert.CertPathValidatorException;
import java.security.cert.CertificateException;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkStreamConnectionLifecycle {
    private final ZLinkStreamConnectorConfiguration configuration;
    private final Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> openTransport;
    private final ScheduledExecutorService timeouts;
    private final ZLinkStreamDispatchQueue dispatchQueue;
    private final ZLinkStreamPendingRequests pendingRequests;
    private final ZLinkStreamReceiveDispatcher receiveDispatcher;
    private final Consumer<ZLinkStreamError> errorPublisher;
    private final Runnable actorUnboundNotifier;
    private final Consumer<ZLinkStreamCloseReason> disconnectedNotifier;
    private final Runnable connectFailureRecorder;
    private final Function<String, CompletionStage<Void>> controlSender;
    private final Consumer<ZLinkStreamTransportConnection> resetWrites;
    private final List<ZLinkStreamConnectionStateHandler> stateHandlers =
            new CopyOnWriteArrayList<>();
    //  The connection field and the state field move together. Every
    //  transition of the pair is decided under this lock and every
    //  notification runs after it is released, so two threads cannot both
    //  claim the same ending and no user callback runs while it is held.
    final Object connectionAttemptLock = new Object();

    volatile ZLinkStreamConnectionState state = ZLinkStreamConnectionState.CREATED;
    volatile ZLinkStreamTransportConnection connection;
    private final AtomicReference<HeartbeatTask> heartbeatTask = new AtomicReference<>();
    private volatile long lastInboundNanos = System.nanoTime();
    volatile CompletableFuture<Void> connectionAttempt;
    //  Guarded by connectionAttemptLock. Set once by the first close; every
    //  later close returns it.
    private CompletableFuture<Void> closeResult;
    private ScheduledFuture<?> reconnectTimer;
    private CompletableFuture<ZLinkStreamTransportConnection> reconnectOpening;

    ZLinkStreamConnectionLifecycle(
            ZLinkStreamConnectorConfiguration configuration,
            ScheduledExecutorService timeouts,
            ZLinkStreamDispatchQueue dispatchQueue,
            ZLinkStreamPendingRequests pendingRequests,
            ZLinkStreamReceiveDispatcher receiveDispatcher,
            Consumer<ZLinkStreamError> errorPublisher,
            Runnable actorUnboundNotifier,
            Consumer<ZLinkStreamCloseReason> disconnectedNotifier,
            Runnable connectFailureRecorder,
            Function<String, CompletionStage<Void>> controlSender,
            Consumer<ZLinkStreamTransportConnection> resetWrites,
            Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> openTransport) {
        this.configuration = configuration;
        this.openTransport =
                openTransport != null
                        ? openTransport
                        : switch (configuration.transport().kind()) {
                            case WEB_SOCKET, WEB_SOCKET_SECURE -> this::connectWebSocketStage;
                            case TCP, TLS -> ZLinkNettyTransportConnection.opener(configuration);
                        };
        this.timeouts = timeouts;
        this.dispatchQueue = dispatchQueue;
        this.pendingRequests = pendingRequests;
        this.receiveDispatcher = receiveDispatcher;
        this.errorPublisher = errorPublisher;
        this.actorUnboundNotifier = actorUnboundNotifier;
        this.disconnectedNotifier = disconnectedNotifier;
        this.connectFailureRecorder = connectFailureRecorder;
        this.controlSender = controlSender;
        this.resetWrites = resetWrites;
    }

    boolean isConnected() {
        ZLinkStreamTransportConnection current = connection;
        return state == ZLinkStreamConnectionState.CONNECTED && current != null && current.isOpen();
    }

    ZLinkStreamConnectionState state() {
        return state;
    }

    CompletionStage<Void> connect() {
        return startConnectionAttempt(
                ZLinkStreamConnectionState.CONNECTING, this::connectOnceStage);
    }

    /**
     * Runs the close work once and returns its result to every caller.
     *
     * <p>Spec 32 7: the close work fails the operations whose frames were not yet written with
     * {@code Disconnected} instead of writing them, and closes the transport without waiting for
     * the peer. A frame write already in progress is ended by the transport close and its operation
     * fails the same way. A close called inside a callback of that work - an {@code Immediate}
     * state or disconnect handler - receives the same pending result, so it returns after the close
     * has started and never waits for the path that runs it; a close called outside waits for that
     * result.
     */
    CompletionStage<Void> close() {
        boolean stateChanged;
        ZLinkStreamTransportConnection current;
        CompletableFuture<Void> result;
        CompletableFuture<Void> attempt;
        CompletableFuture<ZLinkStreamTransportConnection> opening;
        synchronized (connectionAttemptLock) {
            if (closeResult != null) {
                return closeResult;
            }
            closeResult = result = new CompletableFuture<>();
            current = detachConnectionLocked();
            if (reconnectTimer != null) {
                reconnectTimer.cancel(false);
                reconnectTimer = null;
            }
            opening = reconnectOpening;
            reconnectOpening = null;
            attempt = connectionAttempt;
            connectionAttempt = null;
            stateChanged = setStateLocked(ZLinkStreamConnectionState.CLOSED);
        }
        if (opening != null) {
            opening.completeExceptionally(ZLinkStreamException.disconnected("connector is closed"));
        }
        if (attempt != null) {
            attempt.completeExceptionally(ZLinkStreamException.disconnected("connector is closed"));
        }
        try {
            Throwable closeFailure =
                    endConnection(
                            current, ZLinkStreamException.disconnected("connector closed"), true);
            if (stateChanged) {
                notifyStateHandlers(ZLinkStreamConnectionState.CLOSED);
            }
            if (current != null) {
                disconnectedNotifier.accept(ZLinkStreamCloseReason.CLIENT_CLOSE);
            }
            publishCloseFailure(closeFailure);
            result.complete(null);
        } catch (RuntimeException failure) {
            //  Every caller shares this result, so the failure is reported
            //  through it rather than only to the caller that ran the work.
            result.completeExceptionally(failure);
        }
        return result;
    }

    /** Ends the connection because the server sent {@code session-closing} with {@code reason}. */
    void serverClosing(ZLinkStreamCloseReason reason) {
        ZLinkStreamTransportConnection current;
        synchronized (connectionAttemptLock) {
            current = connection;
            if (current == null || state != ZLinkStreamConnectionState.CONNECTED) {
                return;
            }
            detachConnectionLocked();
        }
        Throwable closeFailure =
                endConnection(
                        current,
                        ZLinkStreamException.disconnected("server closed the session"),
                        false);
        reconnectOrDisconnect(reason);
        publishCloseFailure(closeFailure);
    }

    private ZLinkStreamTransportConnection detachConnectionLocked() {
        ZLinkStreamTransportConnection ended = connection;
        connection = null;
        stopHeartbeat();
        return ended;
    }

    /**
     * Ends a connection that the caller claimed under {@link #connectionAttemptLock}. Every ending
     * - close, a server {@code session-closing}, a receive failure and a heartbeat timeout - runs
     * this one sequence; {@code ended} is null when close finds no connection.
     *
     * <p>Spec 32 7: the transport closes first. The write queue is reset after it, so a frame the
     * pump starts in between reaches a closed transport and never the peer; that operation, and
     * every operation whose frame was not written, fails with {@code Disconnected}. Spec 32 10.1.1:
     * a wait is released when the connection it observed ends, here, and not when a reconnect that
     * may follow establishes the next one.
     */
    private Throwable endConnection(
            ZLinkStreamTransportConnection ended, Throwable cause, boolean closing) {
        Throwable closeFailure = closeQuietly(ended);
        ZLinkStreamTransportConnection owner = closing ? null : ended;
        resetWrites.accept(owner);
        pendingRequests.failAll(cause, owner);
        dispatchQueue.connectionEnded();
        if (ended != null) {
            actorUnboundNotifier.run();
        }
        return closeFailure;
    }

    /** Spec 32 6: after a connection loss the client did not ask for, the reconnect policy runs. */
    private void reconnectOrDisconnect(ZLinkStreamCloseReason reason) {
        if (configuration.reconnect().enabled()) {
            startAutomaticReconnect();
        } else {
            boolean stateChanged;
            synchronized (connectionAttemptLock) {
                stateChanged =
                        connection == null
                                && state == ZLinkStreamConnectionState.CONNECTED
                                && setStateLocked(ZLinkStreamConnectionState.DISCONNECTED);
            }
            if (stateChanged) {
                notifyStateHandlers(ZLinkStreamConnectionState.DISCONNECTED);
            }
        }
        disconnectedNotifier.accept(reason);
    }

    FrameEnqueue<Void> oneWayEnqueue(
            ZLinkStreamSendChain sendChain, ZLinkStreamWireProtocol.Unreliable unreliable) {
        return unreliable == null
                ? sendChain::enqueueDeferred
                : (owner, write, writeFailure) ->
                        sendChain.enqueueUnreliable(
                                owner, unreliable.channel(), write, writeFailure);
    }

    <T> CompletionStage<T> enqueueFrame(
            ZLinkStreamSendChain sendChain, byte[] frame, FrameEnqueue<T> enqueue) {
        CompletableFuture<T> publication;
        synchronized (connectionAttemptLock) {
            ZLinkStreamTransportConnection current = connection;
            if (state != ZLinkStreamConnectionState.CONNECTED || current == null) {
                throw ZLinkStreamException.disconnected("connector is not connected");
            }
            publication =
                    enqueue.add(
                            current,
                            () -> write(current, frame),
                            failure -> {
                                Throwable cause =
                                        failure instanceof CompletionException wrapped
                                                        && wrapped.getCause() != null
                                                ? wrapped.getCause()
                                                : failure;
                                if (cause instanceof ZLinkStreamException coded
                                        && coded.errorCode() == ZLinkStreamErrorCode.SEND_FAILED) {
                                    handleReceiveFailure(
                                            current, coded, ZLinkStreamCloseReason.TRANSPORT_ERROR);
                                }
                            });
        }
        sendChain.pump();
        return publication;
    }

    /**
     * Writes one frame and names its failure. Spec 32 9: a transport write failure is {@code
     * SendFailed}. A failure after the connection ended belongs to the ending, which claims the
     * connection before it closes the transport, so it is {@code Disconnected} (spec 32 7) - the
     * code the queue reset gives the operations the ending found.
     */
    private CompletionStage<Void> write(ZLinkStreamTransportConnection transport, byte[] frame) {
        if (connection != transport) {
            return CompletableFuture.failedFuture(
                    ZLinkStreamException.disconnected(
                            "connection ended before frame write started"));
        }
        CompletionStage<Void> written;
        try {
            written = transport.writeAsync(frame);
        } catch (RuntimeException failure) {
            written = CompletableFuture.failedFuture(failure);
        }
        return written.handle(
                (ignored, failure) -> {
                    if (failure == null) {
                        return null;
                    }
                    Throwable cause =
                            failure instanceof CompletionException && failure.getCause() != null
                                    ? failure.getCause()
                                    : failure;
                    if (connection != transport) {
                        throw ZLinkStreamException.of(
                                ZLinkStreamErrorCode.DISCONNECTED,
                                "connection ended before frame write completed",
                                cause);
                    }
                    throw ZLinkStreamException.of(
                            ZLinkStreamErrorCode.SEND_FAILED,
                            "frame write failed: "
                                    + (cause.getMessage() == null
                                            ? cause.getClass().getSimpleName()
                                            : cause.getMessage()),
                            cause);
                });
    }

    AutoCloseable onConnectionStateChanged(ZLinkStreamConnectionStateHandler handler) {
        Objects.requireNonNull(handler, "handler");
        stateHandlers.add(handler);
        return () -> stateHandlers.remove(handler);
    }

    private CompletionStage<Void> connectOnceStage() {
        return connectOnceStage(new CompletableFuture<>());
    }

    private CompletionStage<Void> connectOnceStage(
            CompletableFuture<ZLinkStreamTransportConnection> attempt) {
        var deadline =
                timeouts.schedule(
                        () ->
                                attempt.completeExceptionally(
                                        new TimeoutException("connect timed out")),
                        configuration.timeouts().connect().toMillis(),
                        TimeUnit.MILLISECONDS);
        attempt.whenComplete((transport, failure) -> deadline.cancel(false));
        try {
            CompletionStage<? extends ZLinkStreamTransportConnection> opening;
            synchronized (connectionAttemptLock) {
                if (attempt.isDone() || state == ZLinkStreamConnectionState.CLOSED) {
                    return CompletableFuture.failedFuture(
                            ZLinkStreamException.disconnected("connector is closed"));
                }
                opening = openTransport.get();
            }
            attempt.whenComplete(
                    (transport, failure) -> {
                        if (failure != null) opening.toCompletableFuture().cancel(true);
                    });
            opening.whenComplete(
                    (transport, failure) -> {
                        if (failure != null) {
                            attempt.completeExceptionally(failure);
                        } else if (!attempt.complete(transport)) {
                            publishCloseFailure(closeQuietly(transport));
                        }
                    });
        } catch (RuntimeException failure) {
            attempt.completeExceptionally(failure);
        }
        return attempt.handle(
                        (transport, failure) -> {
                            if (failure != null) throw connectFailure(failure);
                            return transport;
                        })
                .thenAccept(this::activateConnection);
    }

    private static ZLinkStreamException connectFailure(Throwable failure) {
        Throwable cause = failure;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof ZLinkStreamException coded) return coded;
        for (Throwable nested = cause; nested != null; nested = nested.getCause()) {
            if (nested instanceof CertificateException
                    || nested instanceof CertPathValidatorException) {
                return ZLinkStreamException.of(
                        ZLinkStreamErrorCode.TLS_VALIDATION_FAILED,
                        "TLS validation failed.",
                        cause);
            }
        }
        if (cause instanceof TimeoutException) {
            return ZLinkStreamException.of(
                    ZLinkStreamErrorCode.CONNECT_TIMEOUT, "Connect timed out.", cause);
        }
        return ZLinkStreamException.of(ZLinkStreamErrorCode.DISCONNECTED, "Connect failed.", cause);
    }

    private CompletionStage<ZLinkWebSocketTransportConnection> connectWebSocketStage() {
        return ZLinkWebSocketTransportConnection.connectStage(
                ZLinkStreamExecutionResources.webSocketClient(
                        configuration.transport().skipServerCertificateValidation()),
                configuration.endpoint());
    }

    void activateConnection(ZLinkStreamTransportConnection transport) {
        boolean closed;
        boolean stateChanged = false;
        synchronized (connectionAttemptLock) {
            closed = state == ZLinkStreamConnectionState.CLOSED;
            if (!closed) {
                //  Reading the state and publishing the connection in one
                //  step is what keeps a close that arrives in between from
                //  leaving a read loop on a closed connector.
                connection = transport;
                lastInboundNanos = System.nanoTime();
                stateChanged = setStateLocked(ZLinkStreamConnectionState.CONNECTED);
            }
        }
        if (closed) {
            //  Closing the transport stays outside the lock: it takes the
            //  transport monitor, and no lock of this class is held while
            //  another object's monitor is taken.
            publishCloseFailure(closeQuietly(transport));
            throw ZLinkStreamException.disconnected("connector is closed");
        }
        //  Spec 32 10: receivedCount is measured from the moment a
        //  connection is established, so every reconnect starts again at 0,
        //  and whatever the previous connection left unconsumed goes with
        //  it. Keeping the queue would let waitFor hand back a packet from
        //  before the drop as if it belonged to the new connection. The
        //  waits of the previous connection are not this call's concern:
        //  they ended with that connection (spec 32 10.1.1).
        dispatchQueue.resetForNewConnection();
        if (stateChanged) {
            notifyStateHandlers(ZLinkStreamConnectionState.CONNECTED);
        }
        readNextFrame(transport);
        synchronized (connectionAttemptLock) {
            if (connection == transport && configuration.heartbeat().enabled()) {
                scheduleHeartbeat(null);
            }
        }
    }

    private void readNextFrame(ZLinkStreamTransportConnection transport) {
        transport
                .readFrameAsync()
                .whenComplete(
                        (frame, ex) -> {
                            if (ex != null) {
                                ZLinkStreamException violation = protocolViolation(ex);
                                ZLinkStreamException failure =
                                        violation != null
                                                ? violation
                                                : ZLinkStreamException.of(
                                                        ZLinkStreamErrorCode.DISCONNECTED,
                                                        "Transport read failed.",
                                                        ex);
                                handleReceiveFailure(
                                        transport, failure, closeReasonFor(failure.errorCode()));
                                return;
                            }
                            try {
                                lastInboundNanos = System.nanoTime();
                                receiveDispatcher.dispatch(
                                        transport, frame.header(), frame.payload());
                                if (connection == transport
                                        && state == ZLinkStreamConnectionState.CONNECTED) {
                                    readNextFrame(transport);
                                }
                            } catch (RuntimeException dispatchEx) {
                                //  A frame the connector could not dispatch did not decode
                                //  - its header, a control packet or an Actor lifecycle
                                //  control - or decompressed over the receive limit, so it
                                //  is a protocol violation (spec 32 9).
                                ZLinkStreamException violation = protocolViolation(dispatchEx);
                                ZLinkStreamException error =
                                        violation != null
                                                ? violation
                                                : ZLinkStreamException.of(
                                                        ZLinkStreamErrorCode.FRAME_DECODE_FAILED,
                                                        "Receive frame dispatch failed.",
                                                        dispatchEx);
                                handleReceiveFailure(
                                        transport, error, closeReasonFor(error.errorCode()));
                            }
                        });
    }

    /**
     * A frame or header decode failure ends the connection with {@code ProtocolError} (spec 32,
     * section 9). {@link #handleReceiveFailure} publishes the error once the ending is claimed.
     * Returns null for a transport read failure.
     */
    private static ZLinkStreamException protocolViolation(Throwable failure) {
        Throwable cause =
                failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause()
                        : failure;
        if (cause instanceof ZLinkStreamException coded
                && closeReasonFor(coded.errorCode()) == ZLinkStreamCloseReason.PROTOCOL_ERROR) {
            return coded;
        }
        return null;
    }

    private static ZLinkStreamCloseReason closeReasonFor(ZLinkStreamErrorCode code) {
        return code == ZLinkStreamErrorCode.FRAME_DECODE_FAILED
                ? ZLinkStreamCloseReason.PROTOCOL_ERROR
                : ZLinkStreamCloseReason.TRANSPORT_ERROR;
    }

    /**
     * Ends {@code failed} because of {@code failure} when it is still the current connection, and
     * does nothing otherwise. The cause is published only after the connection is claimed, so an
     * {@code Immediate} error handler runs on a connector that is no longer connected, and a send
     * or request it makes fails with {@code Disconnected} (spec 32 9).
     */
    private void handleReceiveFailure(
            ZLinkStreamTransportConnection failed,
            ZLinkStreamException failure,
            ZLinkStreamCloseReason reason) {
        synchronized (connectionAttemptLock) {
            if (connection != failed || state != ZLinkStreamConnectionState.CONNECTED) {
                return;
            }
            //  The receive loop thread and the heartbeat thread both reach
            //  this for the same ending. Claiming the connection under the
            //  lock holds the notification below to one run: the loser reads
            //  null and returns. Spec 32 6 still expects the second run that
            //  reports exhausted reconnect attempts, which is a different
            //  event and happens elsewhere.
            detachConnectionLocked();
        }
        Throwable closeFailure;
        if (failure.getCause() instanceof ZLinkStreamAdmissionQueue.MalformedPush) {
            closeFailure = endConnection(failed, failure, false);
            errorPublisher.accept(failure.error());
        } else {
            errorPublisher.accept(failure.error());
            closeFailure = endConnection(failed, failure, false);
        }
        reconnectOrDisconnect(reason);
        publishCloseFailure(closeFailure);
    }

    private CompletionStage<Void> startConnectionAttempt(
            ZLinkStreamConnectionState targetState, Supplier<CompletionStage<Void>> starter) {
        CompletableFuture<Void> result;
        boolean notifyState;
        synchronized (connectionAttemptLock) {
            if (state == ZLinkStreamConnectionState.CLOSED) {
                return CompletableFuture.failedFuture(
                        ZLinkStreamException.disconnected("connector is closed"));
            }
            if (isConnected()) {
                return CompletableFuture.completedFuture(null);
            }
            if (connectionAttempt != null
                    && (state == ZLinkStreamConnectionState.CONNECTING
                            || state == ZLinkStreamConnectionState.RECONNECTING)) {
                return connectionAttempt;
            }
            connectionAttempt = result = new CompletableFuture<>();
            notifyState = setStateLocked(targetState);
        }
        if (notifyState) {
            notifyStateHandlers(targetState);
        }
        try {
            starter.get()
                    .whenComplete(
                            (ignored, error) -> {
                                boolean transition = false;
                                boolean attemptFailed = false;
                                synchronized (connectionAttemptLock) {
                                    if (connectionAttempt == result) {
                                        connectionAttempt = null;
                                    }
                                    if (error != null
                                            && state != ZLinkStreamConnectionState.CLOSED) {
                                        attemptFailed = true;
                                        transition =
                                                setStateLocked(
                                                        ZLinkStreamConnectionState.DISCONNECTED);
                                    }
                                }
                                if (transition) {
                                    notifyStateHandlers(ZLinkStreamConnectionState.DISCONNECTED);
                                }
                                if (attemptFailed) {
                                    //  Spec 32 6.2: a connect attempt that never produced a
                                    //  connection still leaves a close reason behind. An
                                    //  attempt that close ended is not a failure of its own.
                                    connectFailureRecorder.run();
                                }
                                if (error == null) {
                                    result.complete(null);
                                } else {
                                    result.completeExceptionally(error);
                                }
                            });
        } catch (RuntimeException error) {
            boolean attemptFailed;
            boolean transition;
            synchronized (connectionAttemptLock) {
                if (connectionAttempt == result) {
                    connectionAttempt = null;
                }
                attemptFailed = state != ZLinkStreamConnectionState.CLOSED;
                transition =
                        attemptFailed && setStateLocked(ZLinkStreamConnectionState.DISCONNECTED);
            }
            if (transition) {
                notifyStateHandlers(ZLinkStreamConnectionState.DISCONNECTED);
            }
            if (attemptFailed) {
                connectFailureRecorder.run();
            }
            result.completeExceptionally(connectFailure(error));
        }
        return result;
    }

    private void startAutomaticReconnect() {
        CompletableFuture<Void> currentAttempt;
        boolean notifyReconnect = false;
        synchronized (connectionAttemptLock) {
            if (connection != null
                    || state == ZLinkStreamConnectionState.CONNECTING
                    || state == ZLinkStreamConnectionState.CLOSED) {
                return;
            }
            currentAttempt = connectionAttempt;
            if (currentAttempt != null) {
                notifyReconnect = setStateLocked(ZLinkStreamConnectionState.RECONNECTING);
            }
        }
        if (currentAttempt != null) {
            if (notifyReconnect) {
                notifyStateHandlers(ZLinkStreamConnectionState.RECONNECTING);
                currentAttempt.whenComplete((ignored, error) -> startAutomaticReconnect());
            }
            return;
        }
        startConnectionAttempt(
                ZLinkStreamConnectionState.RECONNECTING,
                () ->
                        reconnectAttemptStage(
                                1, ZLinkStreamReconnectDelay.firstBase(configuration.reconnect())));
    }

    /**
     * One reconnect attempt. {@code base} is the deterministic backoff delay for this attempt; the
     * time actually waited is a value between 50% and 100% of it, so clients that lost the same
     * server do not all return at once (spec 32 6).
     */
    private CompletableFuture<Void> reconnectAttemptStage(int attempt, Duration base) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        scheduleReconnect(attempt, base, result);
        return result;
    }

    private void scheduleReconnect(int attempt, Duration base, CompletableFuture<Void> result) {
        Duration delay = ZLinkStreamReconnectDelay.jittered(base);
        synchronized (connectionAttemptLock) {
            if (state != ZLinkStreamConnectionState.CLOSED) {
                reconnectTimer =
                        timeouts.schedule(
                                () -> runReconnect(attempt, base, result),
                                delay.toMillis(),
                                TimeUnit.MILLISECONDS);
                return;
            }
        }
        result.completeExceptionally(ZLinkStreamException.disconnected("connector is closed"));
    }

    private void runReconnect(int attempt, Duration base, CompletableFuture<Void> result) {
        CompletableFuture<ZLinkStreamTransportConnection> opening;
        synchronized (connectionAttemptLock) {
            reconnectTimer = null;
            opening = state == ZLinkStreamConnectionState.CLOSED ? null : new CompletableFuture<>();
            reconnectOpening = opening;
        }
        if (opening == null) {
            result.completeExceptionally(ZLinkStreamException.disconnected("connector is closed"));
            return;
        }
        connectOnceStage(opening)
                .whenComplete(
                        (ignored, failure) -> {
                            synchronized (connectionAttemptLock) {
                                if (reconnectOpening == opening) reconnectOpening = null;
                            }
                            if (failure == null) {
                                result.complete(null);
                            } else if (reconnectAttemptsExhausted(attempt)) {
                                // Only the attempt that committed the transition owns the notice.
                                if (transitionTo(ZLinkStreamConnectionState.DISCONNECTED)) {
                                    disconnectedNotifier.accept(
                                            ZLinkStreamCloseReason.TRANSPORT_ERROR);
                                }
                                result.completeExceptionally(failure);
                            } else {
                                scheduleReconnect(attempt + 1, nextReconnectDelay(base), result);
                            }
                        });
    }

    private Duration nextReconnectDelay(Duration currentBase) {
        return ZLinkStreamReconnectDelay.nextBase(currentBase, configuration.reconnect());
    }

    private boolean reconnectAttemptsExhausted(int attempt) {
        int maxAttempts = configuration.reconnect().maxAttempts();
        return maxAttempts != ZLinkStreamConnectorOptions.UNLIMITED_RECONNECT_ATTEMPTS
                && attempt >= maxAttempts;
    }

    private void scheduleHeartbeat(HeartbeatTask previous) {
        HeartbeatTask next = new HeartbeatTask();
        // The handle is the only authority for both stopping and advancing the chain.
        if (heartbeatTask.compareAndSet(previous, next)) {
            next.schedule();
        }
    }

    private void stopHeartbeat() {
        HeartbeatTask current = heartbeatTask.getAndSet(null);
        if (current != null) {
            current.cancel();
        }
    }

    private final class HeartbeatTask implements Runnable {
        private volatile ScheduledFuture<?> future;

        private void schedule() {
            ScheduledFuture<?> scheduled =
                    timeouts.schedule(
                            this,
                            configuration.heartbeat().interval().toMillis(),
                            TimeUnit.MILLISECONDS);
            future = scheduled;
            // Stop may win before schedule returns. The queued object is still the JDK future.
            if (heartbeatTask.get() != this) {
                scheduled.cancel(false);
            }
        }

        private void cancel() {
            ScheduledFuture<?> scheduled = future;
            if (scheduled != null) {
                scheduled.cancel(false);
            }
        }

        @Override
        public void run() {
            if (heartbeatTask.get() != this) {
                return;
            }
            if (heartbeatTick()) {
                scheduleHeartbeat(this);
            }
        }
    }

    private boolean heartbeatTick() {
        ZLinkStreamTransportConnection current = connection;
        if (current == null || state != ZLinkStreamConnectionState.CONNECTED) {
            return false;
        }
        long idleNanos = System.nanoTime() - lastInboundNanos;
        if (idleNanos > configuration.heartbeat().timeout().toNanos()) {
            //  The silence is detected here, so the close reason is decided
            //  here (spec 32 6.2); the operations in flight fail as
            //  Disconnected (spec 32 9).
            handleReceiveFailure(
                    current,
                    ZLinkStreamException.of(
                            ZLinkStreamErrorCode.DISCONNECTED,
                            "Heartbeat timed out",
                            new TimeoutException("Heartbeat timed out")),
                    ZLinkStreamCloseReason.HEARTBEAT_TIMEOUT);
            return false;
        }
        controlSender.apply(ZLinkStreamReceiveDispatcher.HEARTBEAT_PING_NAME);
        return true;
    }

    private boolean transitionTo(ZLinkStreamConnectionState next) {
        boolean changed;
        synchronized (connectionAttemptLock) {
            changed = setStateLocked(next);
        }
        if (changed) {
            notifyStateHandlers(next);
        }
        return changed;
    }

    private boolean setStateLocked(ZLinkStreamConnectionState next) {
        if (state == ZLinkStreamConnectionState.CLOSED || state == next) {
            return false;
        }
        state = next;
        return true;
    }

    private void notifyStateHandlers(ZLinkStreamConnectionState next) {
        //  stateHandlers is a CopyOnWriteArrayList, so its iterator is
        //  already the snapshot this loop needs.
        for (ZLinkStreamConnectionStateHandler handler : stateHandlers) {
            if (configuration.dispatchMode() == ZLinkStreamDispatchMode.IMMEDIATE) {
                invokeStateCallback(handler, next);
            } else {
                dispatchQueue.addAsync(() -> invokeStateCallback(handler, next));
            }
        }
    }

    private CompletionStage<Void> invokeStateCallback(
            ZLinkStreamConnectionStateHandler handler, ZLinkStreamConnectionState next) {
        try {
            return handler.handleAsync(next)
                    .exceptionally(
                            ex -> {
                                errorPublisher.accept(
                                        DefaultZLinkStreamConnector.userCallbackFailed(ex));
                                return null;
                            });
        } catch (Throwable ex) {
            errorPublisher.accept(DefaultZLinkStreamConnector.userCallbackFailed(ex));
            return CompletableFuture.completedFuture(null);
        }
    }

    @FunctionalInterface
    interface FrameEnqueue<T> {
        CompletableFuture<T> add(
                ZLinkStreamTransportConnection owner,
                Supplier<CompletionStage<Void>> write,
                Consumer<Throwable> writeFailure);
    }

    Throwable closeQuietly(AutoCloseable connection) {
        if (connection == null) return null;
        try {
            connection.close();
            return null;
        } catch (Exception failure) {
            return failure;
        }
    }

    void publishCloseFailure(Throwable failure) {
        if (failure != null)
            errorPublisher.accept(
                    new ZLinkStreamError(
                            ZLinkStreamErrorCode.DISCONNECTED,
                            "transport close failed: " + failure.getMessage(),
                            failure));
    }
}
