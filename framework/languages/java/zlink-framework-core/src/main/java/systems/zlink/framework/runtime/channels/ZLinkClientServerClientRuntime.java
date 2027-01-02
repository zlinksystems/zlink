package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.ConnectionAttemptState;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendConnectableSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkSentRequests;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Owns the single {@code DEALER} socket for one ClientServer client channel.
 *
 * <p>Core owns server selection, peer weights, backpressure bypass, reconnection, and TCP liveness.
 * This runtime owns only endpoint set reconciliation (manual + automatic + local server with
 * loopback deduplication), a lock-free submit/close gate, delayed deadline enforcement for {@link
 * SubmitResult#BACKPRESSURED} requests, unsolicited-data rejection, and Core-based monitoring
 * projection.
 */
final class ZLinkClientServerClientRuntime implements AutoCloseable {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkClientServerClientRuntime.class.getName());
    private static final Duration POLL_WAIT = Duration.ofMillis(100);
    private static final int MAX_UNSOLICITED_DRAIN_PER_TURN = 64;
    private static final long[] LOOP_FAILURE_BACKOFF_MILLIS = {10L, 20L, 50L, 100L};
    private static final int CLOSED_BIT = Integer.MIN_VALUE;
    private static final int COUNT_MASK = Integer.MAX_VALUE;
    private static final int DEFAULT_CORE_WEIGHT = 100;

    private static final VarHandle SUBMIT_STATE;

    static {
        try {
            SUBMIT_STATE =
                    MethodHandles.lookup()
                            .findVarHandle(
                                    ZLinkClientServerClientRuntime.class, "submitState", int.class);
        } catch (ReflectiveOperationException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    private record LocalServerEndpoint(String boundEndpoint, String connectEndpoint) {}

    private static final class PeerMonitorState {
        RoutingId nodeRid;
        long connectionId;
        long closedConnectionId;
        int weight = DEFAULT_CORE_WEIGHT;
        boolean hasWeight;
    }

    private static boolean isStaleConnectionId(PeerMonitorState state, long connectionId) {
        if (connectionId == 0L) {
            return false;
        }
        if (state.connectionId != 0L
                && Long.compareUnsigned(connectionId, state.connectionId) < 0) {
            return true;
        }
        return state.closedConnectionId != 0L
                && Long.compareUnsigned(connectionId, state.closedConnectionId) <= 0;
    }

    private final String channelName;
    private final ZLinkBackendDealerSocket dealer;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final ZLinkServiceOperationRegistry backpressuredDeadlines;
    private final AtomicLong backpressuredRegistrations = new AtomicLong();
    private final Runnable onTopologyChanged;
    private final BiConsumer<String, Throwable> onReceiveFailure;
    private final LongSupplier nanoTime;

    private final Set<String> manualEndpoints = new LinkedHashSet<>();
    private final Map<String, ZLinkClientServerServerDescriptor> automaticByEndpoint =
            new LinkedHashMap<>();
    private LocalServerEndpoint localServer;
    private final Set<String> connectedEndpoints = new LinkedHashSet<>();
    private final Map<String, ConnectionAttemptState> attemptStates = new LinkedHashMap<>();
    private final Map<String, PeerMonitorState> monitorByEndpoint = new LinkedHashMap<>();

    @SuppressWarnings("unused")
    private volatile int submitState;

    private final CompletableFuture<Void> submitsDrained = new CompletableFuture<>();
    private final ZLinkSentRequests sentRequests = new ZLinkSentRequests();
    private final AtomicBoolean closeClaimed = new AtomicBoolean(false);
    private volatile boolean receiveStopped;
    private volatile Thread receiveOwner;
    private final Object backoffMonitor = new Object();
    private final AtomicBoolean dealerClosed = new AtomicBoolean(false);
    private final Set<Runnable> drainWaiters = ConcurrentHashMap.newKeySet();
    private volatile boolean clientServerDraining;

    ZLinkClientServerClientRuntime(
            String channelName,
            ZLinkBackendDealerSocket dealer,
            Runnable onTopologyChanged,
            BiConsumer<String, Throwable> onReceiveFailure,
            LongSupplier nanoTime) {
        this(channelName, dealer, onTopologyChanged, onReceiveFailure, nanoTime, null);
    }

    ZLinkClientServerClientRuntime(
            String channelName,
            ZLinkBackendDealerSocket dealer,
            Runnable onTopologyChanged,
            BiConsumer<String, Throwable> onReceiveFailure,
            LongSupplier nanoTime,
            ZLinkMonitoringBackendAdapter monitoringBackend) {
        this.channelName = Objects.requireNonNull(channelName, "channelName");
        this.dealer = Objects.requireNonNull(dealer, "dealer");
        this.onTopologyChanged = onTopologyChanged == null ? () -> {} : onTopologyChanged;
        this.onReceiveFailure =
                onReceiveFailure == null
                        ? (ignoredChannel, ignoredFailure) -> {}
                        : onReceiveFailure;
        this.nanoTime = nanoTime == null ? System::nanoTime : nanoTime;
        this.backpressuredDeadlines =
                new ZLinkServiceOperationRegistry(
                        stateLane,
                        shuttingDownFailure(),
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "channel request deadline expired while waiting for capacity",
                                        new TimeoutException("channel request deadline expired")),
                        this.nanoTime,
                        null);
        this.dealer.setChannelName(channelName);
        this.dealer.configureClientServerOptions(RoutingId.from(UUID.randomUUID()));
        this.dealer.enableClientServerPoller(monitoringBackend);
        startPollerThread();
    }

    String channelName() {
        return channelName;
    }

    ZLinkBackendDealerSocket dealer() {
        return dealer;
    }

    CompletionStage<Void> awaitSentRequests() {
        return sentRequests.awaitAnswered();
    }

    int unansweredSentRequestsForTest() {
        return sentRequests.unansweredCount();
    }

    long backpressuredRegistrationCount() {
        return backpressuredRegistrations.get();
    }

    int connectedEndpointCount() {
        return stateLane.awaitResult(connectedEndpoints::size);
    }

    Set<String> connectedEndpointsSnapshot() {
        return stateLane.awaitResult(() -> Set.copyOf(connectedEndpoints));
    }

    ZLinkBackendConnectableSocket manualEndpointAdapter() {
        return new ZLinkBackendConnectableSocket() {
            @Override
            public String name() {
                return "client-server-manual:" + channelName;
            }

            @Override
            public void bind(String endpoint) {
                throw new UnsupportedOperationException("ClientServer client does not bind");
            }

            @Override
            public void connect(String endpoint) {
                addManualEndpoint(endpoint);
            }

            @Override
            public void disconnect(String endpoint) {
                removeManualEndpoint(endpoint);
            }

            @Override
            public void close() {}
        };
    }

    void addManualEndpoint(String rawEndpoint) {
        String normalized = ZLinkEndpointNotation.normalize(rawEndpoint);
        if (normalized == null || normalized.isBlank()) {
            return;
        }
        boolean changed =
                stateLane.awaitResult(
                        () -> {
                            if (receiveStopped) {
                                return false;
                            }
                            boolean added = manualEndpoints.add(normalized);
                            try {
                                return reconcileEndpointsCore();
                            } catch (RuntimeException | Error failure) {
                                if (added) {
                                    manualEndpoints.remove(normalized);
                                }
                                throw failure;
                            }
                        });
        if (changed) {
            notifyTopologyChangedSafely();
        }
    }

    void removeManualEndpoint(String rawEndpoint) {
        String normalized = ZLinkEndpointNotation.normalize(rawEndpoint);
        if (normalized == null || normalized.isBlank()) {
            return;
        }
        boolean changed =
                stateLane.awaitResult(
                        () -> {
                            if (receiveStopped) {
                                return false;
                            }
                            manualEndpoints.remove(normalized);
                            return reconcileEndpointsCore(Set.of(normalized));
                        });
        if (changed) {
            notifyTopologyChangedSafely();
        }
    }

    void setLocalServer(String boundEndpoint, String connectEndpoint) {
        String normalizedBound = ZLinkEndpointNotation.normalize(boundEndpoint);
        String normalizedConnect = ZLinkEndpointNotation.normalize(connectEndpoint);
        if (normalizedConnect == null || normalizedConnect.isBlank()) {
            return;
        }
        boolean changed =
                stateLane.awaitResult(
                        () -> {
                            if (receiveStopped) {
                                return false;
                            }
                            localServer =
                                    new LocalServerEndpoint(
                                            normalizedBound == null || normalizedBound.isBlank()
                                                    ? normalizedConnect
                                                    : normalizedBound,
                                            normalizedConnect);
                            return reconcileEndpointsCore();
                        });
        if (changed) {
            notifyTopologyChangedSafely();
        }
    }

    void replaceAutomaticDescriptors(List<ZLinkClientServerServerDescriptor> liveDescriptors) {
        Map<String, ZLinkClientServerServerDescriptor> next = new LinkedHashMap<>();
        if (liveDescriptors != null) {
            for (ZLinkClientServerServerDescriptor descriptor : liveDescriptors) {
                if (descriptor == null) {
                    continue;
                }
                String normalized = ZLinkEndpointNotation.normalize(descriptor.endpoint());
                if (normalized == null || normalized.isBlank()) {
                    continue;
                }
                next.put(normalized, descriptor);
            }
        }
        boolean changed =
                stateLane.awaitResult(
                        () -> {
                            if (receiveStopped) {
                                return false;
                            }
                            boolean metadataChanged = !automaticByEndpoint.equals(next);
                            automaticByEndpoint.clear();
                            automaticByEndpoint.putAll(next);
                            boolean endpointsChanged = reconcileEndpointsCore();
                            return metadataChanged || endpointsChanged;
                        });
        if (changed) {
            notifyTopologyChangedSafely();
        }
    }

    /** Hot-path one-way send: zero locks, zero stateLane turns. */
    CompletionStage<Void> sendRecord(Message record) {
        if (!tryEnterSubmit()) {
            record.close();
            return CompletableFuture.failedFuture(shuttingDownFailure());
        }
        CompletionStage<Void> admission;
        try {
            admission = dealer.sendDirect(record);
        } catch (RuntimeException | Error failure) {
            record.close();
            return CompletableFuture.failedFuture(mapClientServerFailure(failure));
        } finally {
            exitSubmit();
        }
        if (ZLinkOneWayCalls.isImmediateAdmission(admission)) {
            record.close();
            return admission;
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        var admissionFuture = admission.toCompletableFuture();
        AtomicBoolean drainRequested = new AtomicBoolean();
        Runnable drain =
                () -> {
                    drainRequested.set(true);
                    admissionFuture.cancel(false);
                };
        watchDrainWaiter(drain);
        admission.whenComplete(
                (ignored, error) -> {
                    drainWaiters.remove(drain);
                    record.close();
                    if (error == null) {
                        result.complete(null);
                    } else if (drainRequested.get() && admissionFuture.isCancelled()) {
                        result.completeExceptionally(shuttingDownFailure());
                    } else {
                        result.completeExceptionally(mapClientServerFailure(error));
                    }
                });
        return result;
    }

    /**
     * Hot-path ClientServer request: zero locks, zero stateLane turns, zero operation-registry
     * registration on immediate {@link SubmitResult#OK}. Delivers caller completion on {@link
     * ZLinkServiceCompletionDispatcher} so user callbacks never block the socket strand.
     */
    <TReply> ZLinkRequestStage<TReply> requestRecord(
            Message record,
            Duration timeout,
            Function<List<Message>, TReply> decoder,
            ZLinkRequestMetrics.Series metric,
            long startedNanos) {
        return requestRecord(record, timeout, decoder, metric, startedNanos, null, null);
    }

    <TReply> ZLinkRequestStage<TReply> requestRecord(
            Message record,
            Duration timeout,
            Function<List<Message>, TReply> decoder,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook) {
        return requestRecord(
                record, timeout, decoder, metric, startedNanos, ambientFlow, terminalHook, true);
    }

    <TReply> ZLinkRequestStage<TReply> requestRecord(
            Message record,
            Duration timeout,
            ZLinkChannelCallRuntime callRuntime,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
            boolean manage) {
        return requestRecordInternal(
                record,
                timeout,
                null,
                callRuntime,
                replyType,
                metric,
                startedNanos,
                ambientFlow,
                terminalHook,
                manage);
    }

    <TReply> ZLinkRequestStage<TReply> requestRecord(
            Message record,
            Duration timeout,
            Function<List<Message>, TReply> decoder,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
            boolean manage) {
        return requestRecordInternal(
                record,
                timeout,
                decoder,
                null,
                null,
                metric,
                startedNanos,
                ambientFlow,
                terminalHook,
                manage);
    }

    private <TReply> ZLinkRequestStage<TReply> requestRecordInternal(
            Message record,
            Duration timeout,
            Function<List<Message>, TReply> decoder,
            ZLinkChannelCallRuntime callRuntime,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
            boolean manage) {
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            record.close();
            ZLinkFrameworkException expired =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "channel request deadline expired",
                            new TimeoutException("channel request deadline expired"));
            recordRequestMetric(metric, startedNanos, expired);
            CompletableFuture<TReply> failed = CompletableFuture.failedFuture(expired);
            if (terminalHook != null) {
                terminalHook.accept(failed, expired);
            }
            return ZLinkRequestStages.observeImmediatelyAdmitted(failed);
        }
        if (!tryEnterSubmit()) {
            record.close();
            ZLinkFrameworkException closingFailure = shuttingDownFailure();
            recordRequestMetric(metric, startedNanos, closingFailure);
            CompletableFuture<TReply> failed = CompletableFuture.failedFuture(closingFailure);
            if (terminalHook != null) {
                terminalHook.accept(failed, closingFailure);
            }
            return ZLinkRequestStages.observeImmediatelyAdmitted(failed);
        }
        // Counted before the submit: a request is never out while Shutdown sees none waiting.
        sentRequests.begin();
        RequestSubmission submission;
        try {
            submission =
                    Objects.requireNonNull(
                            dealer.submitRequestDirect(record, timeout),
                            "dealer.submitRequestDirect returned null");
        } catch (RuntimeException | Error failure) {
            sentRequests.end();
            record.close();
            Throwable mapped = mapClientServerFailure(failure);
            recordRequestMetric(metric, startedNanos, mapped);
            CompletableFuture<TReply> failed = CompletableFuture.failedFuture(mapped);
            if (terminalHook != null) {
                terminalHook.accept(failed, mapped);
            }
            return ZLinkRequestStages.observeImmediatelyAdmitted(failed);
        } finally {
            exitSubmit();
        }
        SubmitResult submitResult = submission.result();
        if (submitResult == SubmitResult.OK) {
            record.close();
            return observeImmediateRequest(
                    submission,
                    decoder,
                    callRuntime,
                    replyType,
                    metric,
                    startedNanos,
                    ambientFlow,
                    terminalHook,
                    manage);
        }
        sentRequests.end();
        if (submitResult == SubmitResult.BACKPRESSURED) {
            Function<List<Message>, TReply> backpressuredDecoder =
                    decoder != null
                            ? decoder
                            : parts -> callRuntime.decodeClientServerReply(parts, replyType);
            return observeBackpressuredRequest(
                    record,
                    submission,
                    timeout,
                    backpressuredDecoder,
                    metric,
                    startedNanos,
                    ambientFlow,
                    terminalHook,
                    manage);
        }
        record.close();
        Throwable mapped = mapClientServerFailure(new ZlinkSubmitException(submitResult));
        recordRequestMetric(metric, startedNanos, mapped);
        CompletableFuture<TReply> failed = CompletableFuture.failedFuture(mapped);
        if (terminalHook != null) {
            terminalHook.accept(failed, mapped);
        }
        return ZLinkRequestStages.observeImmediatelyAdmitted(failed);
    }

    static <TReply> CompletableFuture<TReply> newImmediateCaller(
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            LongSupplier nanoTime,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook) {
        return new ImmediateRequestState<>(
                null, null, null, metric, startedNanos, nanoTime, ambientFlow, terminalHook, null);
    }

    private <TReply> ZLinkRequestStage<TReply> observeImmediateRequest(
            RequestSubmission submission,
            Function<List<Message>, TReply> decoder,
            ZLinkChannelCallRuntime callRuntime,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
            boolean manage) {
        CompletionStage<List<Message>> bindingReply = submission.reply();
        ImmediateRequestState<TReply> caller =
                new ImmediateRequestState<>(
                        decoder,
                        callRuntime,
                        replyType,
                        metric,
                        startedNanos,
                        nanoTime,
                        ambientFlow,
                        terminalHook,
                        sentRequests);
        caller.forwardBindingReply(bindingReply);
        bindingReply.whenComplete(caller);
        CompletionStage<TReply> managed =
                manage ? ZLinkSerialExecutionQueue.manageCurrent(caller) : caller;
        return managed == caller ? caller : ZLinkRequestStages.observeImmediatelyAdmitted(managed);
    }

    private static final class ImmediateRequestState<TReply>
            extends ZLinkCompletionBridge.CancellationFuture<TReply>
            implements ZLinkRequestStage<TReply>,
                    ZLinkServiceCompletionDispatcher.SelfDispatchedCompletion,
                    BiConsumer<List<Message>, Throwable>,
                    Runnable {
        private final Function<List<Message>, TReply> decoder;
        private final ZLinkChannelCallRuntime callRuntime;
        private final Class<TReply> replyType;
        private final ZLinkRequestMetrics.Series metric;
        private final long startedNanos;
        private final LongSupplier nanoTime;
        private final ZLinkFlowContext.State ambientFlow;
        private final BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook;
        private final ZLinkSentRequests sentRequests;
        private List<Message> replyParts;
        private Throwable replyError;

        private ImmediateRequestState(
                Function<List<Message>, TReply> decoder,
                ZLinkChannelCallRuntime callRuntime,
                Class<TReply> replyType,
                ZLinkRequestMetrics.Series metric,
                long startedNanos,
                LongSupplier nanoTime,
                ZLinkFlowContext.State ambientFlow,
                BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
                ZLinkSentRequests sentRequests) {
            super(null);
            this.decoder = decoder;
            this.callRuntime = callRuntime;
            this.replyType = replyType;
            this.metric = metric;
            this.startedNanos = startedNanos;
            this.nanoTime = nanoTime;
            this.ambientFlow = ambientFlow;
            this.terminalHook = terminalHook;
            this.sentRequests = sentRequests;
        }

        @Override
        public CompletionStage<Void> admitted() {
            return ZLinkRequestStages.completedAdmission();
        }

        private void forwardBindingReply(CompletionStage<?> bindingReply) {
            if (!(bindingReply instanceof CompletableFuture<?> future
                    && forwardOwnedWaiter(future))) {
                ZLinkCompletionBridge.forwardCancellation(this, bindingReply);
            }
        }

        @Override
        protected void beforeCompletion(Throwable failure) {
            if (sentRequests != null) sentRequests.end();
            recordRequestMetric(metric, startedNanos, nanoTime, failure);
            if (terminalHook == null) {
                return;
            }
            try (var ignored =
                    ambientFlow == null
                            ? ZLinkFlowContext.suppress()
                            : ZLinkFlowContext.enter(ambientFlow)) {
                terminalHook.accept(this, failure);
            } catch (RuntimeException hookFailure) {
                LOGGER.log(
                        Level.WARNING, "ClientServer immediate terminal hook failed", hookFailure);
            }
        }

        @Override
        public void accept(List<Message> replyParts, Throwable error) {
            if (isDone()) {
                if (replyParts != null) {
                    ZLinkFrameworkMultipartView.closeAll(replyParts);
                }
                return;
            }
            this.replyParts = replyParts;
            this.replyError = error;
            ZLinkServiceCompletionDispatcher.execute(this);
        }

        @Override
        public void run() {
            List<Message> parts = replyParts;
            Throwable error = replyError;
            replyParts = null;
            replyError = null;
            deliverImmediateReply(this, parts, error, decoder, callRuntime, replyType, ambientFlow);
        }
    }

    static <TReply> void deliverImmediateReply(
            CompletableFuture<TReply> caller,
            List<Message> replyParts,
            Throwable error,
            Function<List<Message>, TReply> decoder,
            ZLinkFlowContext.State ambientFlow) {
        deliverImmediateReply(caller, replyParts, error, decoder, null, null, ambientFlow);
    }

    private static <TReply> void deliverImmediateReply(
            CompletableFuture<TReply> caller,
            List<Message> replyParts,
            Throwable error,
            Function<List<Message>, TReply> decoder,
            ZLinkChannelCallRuntime callRuntime,
            Class<TReply> replyType,
            ZLinkFlowContext.State ambientFlow) {
        if (caller.isDone()) {
            if (replyParts != null) {
                ZLinkFrameworkMultipartView.closeAll(replyParts);
            }
            return;
        }
        if (error != null) {
            if (replyParts != null) {
                ZLinkFrameworkMultipartView.closeAll(replyParts);
            }
            Throwable mapped = mapClientServerFailure(error);
            completeImmediateTerminal(caller, null, mapped, ambientFlow);
            return;
        }
        TReply decoded;
        try {
            decoded =
                    decoder != null
                            ? decoder.apply(replyParts)
                            : callRuntime.decodeClientServerReply(replyParts, replyType);
        } catch (Throwable decodeFailure) {
            Throwable mapped = mapClientServerFailure(decodeFailure);
            completeImmediateTerminal(caller, null, mapped, ambientFlow);
            return;
        } finally {
            if (replyParts != null) {
                ZLinkFrameworkMultipartView.closeAll(replyParts);
            }
        }
        completeImmediateTerminal(caller, decoded, null, ambientFlow);
    }

    private static <TReply> void completeImmediateTerminal(
            CompletableFuture<TReply> caller,
            TReply value,
            Throwable error,
            ZLinkFlowContext.State ambientFlow) {
        try (var ignored =
                ambientFlow == null
                        ? ZLinkFlowContext.suppress()
                        : ZLinkFlowContext.enter(ambientFlow)) {
            if (error == null) {
                caller.complete(value);
            } else {
                caller.completeExceptionally(error);
            }
        }
    }

    private static final VarHandle BACKPRESSURED_RECORD_CLOSED;

    static {
        try {
            BACKPRESSURED_RECORD_CLOSED =
                    MethodHandles.lookup()
                            .findVarHandle(BackpressuredObserver.class, "recordClosed", int.class);
        } catch (ReflectiveOperationException failure) {
            throw new ExceptionInInitializerError(failure);
        }
    }

    /**
     * Single per-request observer combining record close, admission tracking, drain handling, and
     * reply forwarding for a backpressured ClientServer request.
     */
    private final class BackpressuredObserver<TReply>
            implements Runnable,
                    BiConsumer<Void, Throwable>,
                    Function<BiConsumer<List<Message>, Throwable>, CompletionStage<?>> {
        private final Message record;
        private final CompletionStage<Void> bindingAdmitted;
        private final CompletionStage<List<Message>> bindingReply;
        private final CompletableFuture<Void> requestAdmission;
        private final ZLinkRequestMetrics.Series metric;
        private final long startedNanos;
        private final ZLinkFlowContext.State ambientFlow;
        private final BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook;
        private ZLinkServiceOperationRegistry.Operation<TReply> operation;

        @SuppressWarnings("unused")
        private volatile int recordClosed;

        private volatile boolean admittedDone;

        BackpressuredObserver(
                Message record,
                CompletionStage<Void> bindingAdmitted,
                CompletionStage<List<Message>> bindingReply,
                CompletableFuture<Void> requestAdmission,
                ZLinkRequestMetrics.Series metric,
                long startedNanos,
                ZLinkFlowContext.State ambientFlow,
                BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook) {
            this.record = record;
            this.bindingAdmitted = bindingAdmitted;
            this.bindingReply = bindingReply;
            this.requestAdmission = requestAdmission;
            this.metric = metric;
            this.startedNanos = startedNanos;
            this.ambientFlow = ambientFlow;
            this.terminalHook = terminalHook;
        }

        void bindOperation(ZLinkServiceOperationRegistry.Operation<TReply> operation) {
            this.operation = operation;
        }

        void closeRecordOnce() {
            if (BACKPRESSURED_RECORD_CLOSED.compareAndSet(this, 0, 1)) {
                record.close();
            }
        }

        void onTerminal(CompletableFuture<TReply> value, Throwable error) {
            if (error != null) {
                bindingAdmitted.toCompletableFuture().cancel(false);
                bindingReply.toCompletableFuture().cancel(false);
                closeRecordOnce();
            }
            recordRequestMetric(metric, startedNanos, error);
            if (terminalHook != null) {
                try (var ignored =
                        ambientFlow == null
                                ? ZLinkFlowContext.suppress()
                                : ZLinkFlowContext.enter(ambientFlow)) {
                    terminalHook.accept(value, error);
                }
            }
        }

        @Override
        public void run() {
            if (operation.failBeforeSent(shuttingDownFailure())) {
                bindingAdmitted.toCompletableFuture().cancel(false);
            }
        }

        @Override
        public void accept(Void ignored, Throwable failure) {
            closeRecordOnce();
            if (failure == null) {
                // The request is out from here. It is counted before the caller hears so.
                operation.beginSent(sentRequests);
                requestAdmission.complete(null);
            }
            admittedDone = true;
            drainWaiters.remove(this);
        }

        @Override
        public CompletionStage<?> apply(BiConsumer<List<Message>, Throwable> terminal) {
            bindingReply.whenComplete(
                    (parts, failure) -> {
                        if (failure != null) {
                            if (parts != null) {
                                ZLinkFrameworkMultipartView.closeAll(parts);
                            }
                            terminal.accept(null, mapClientServerFailure(failure));
                        } else {
                            terminal.accept(parts, null);
                        }
                    });
            return null;
        }
    }

    private <TReply> ZLinkRequestStage<TReply> observeBackpressuredRequest(
            Message record,
            RequestSubmission submission,
            Duration timeout,
            Function<List<Message>, TReply> decoder,
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            ZLinkFlowContext.State ambientFlow,
            BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook,
            boolean manage) {
        backpressuredRegistrations.incrementAndGet();
        CompletableFuture<Void> requestAdmission = ZLinkCompletionBridge.newCancellationFuture();
        CompletionStage<Void> bindingAdmitted = submission.admitted();
        CompletionStage<List<Message>> bindingReply = submission.reply();
        UUID operationId = ZLinkServiceOperationIds.next();
        BackpressuredObserver<TReply> observer =
                new BackpressuredObserver<>(
                        record,
                        bindingAdmitted,
                        bindingReply,
                        requestAdmission,
                        metric,
                        startedNanos,
                        ambientFlow,
                        terminalHook);
        // Single terminal cleanup owner (Operation.beforeCompletion): handles normal completion,
        // cancellation, deadline expiry, and shutdown before completion becomes visible.
        ZLinkServiceOperationRegistry.Operation<TReply> operation =
                ZLinkServiceOperationRegistry.<List<Message>, TReply>prepareOperation(
                        operationId,
                        decoder,
                        null,
                        ZLinkClientServerClientRuntime::mapClientServerFailure,
                        observer::onTerminal);
        observer.bindOperation(operation);
        bindingAdmitted.whenComplete(observer);
        backpressuredDeadlines.<List<Message>>submitTerminal(
                operationId, timeout, observer, ZLinkFrameworkMultipartView::closeAll, operation);
        watchDrainWaiter(observer);
        return ZLinkRequestStages.observe(
                manage ? ZLinkSerialExecutionQueue.manageCurrent(operation) : operation,
                requestAdmission);
    }

    void beginClientServerDrain() {
        clientServerDraining = true;
        checkDrainWaiters();
    }

    int drainWaiterCount() {
        return drainWaiters.size();
    }

    private void watchDrainWaiter(Runnable waiter) {
        drainWaiters.add(waiter);
        checkDrainWaiters();
    }

    private void watchDrainWaiter(BackpressuredObserver<?> waiter) {
        if (waiter.admittedDone) return;
        drainWaiters.add(waiter);
        if (waiter.admittedDone) {
            drainWaiters.remove(waiter);
            return;
        }
        checkDrainWaiters();
    }

    private void checkDrainWaiters() {
        if (!clientServerDraining || drainWaiters.isEmpty()) return;
        List<Runnable> snapshot = List.copyOf(drainWaiters);
        if (snapshot.isEmpty()) return;
        List<ZLinkChannelSocketRegistry.ClientServerTargetSnapshot> targets = targetSnapshots();
        boolean hasReadyWeightedServer =
                targets.stream().anyMatch(target -> target.ready() && target.weight() > 0);
        if (hasReadyWeightedServer) return;
        for (Runnable waiter : snapshot) {
            if (drainWaiters.remove(waiter)) waiter.run();
        }
    }

    List<ZLinkChannelSocketRegistry.ClientServerTargetSnapshot> targetSnapshots() {
        return stateLane.awaitResult(this::targetSnapshotsCore);
    }

    private List<ZLinkChannelSocketRegistry.ClientServerTargetSnapshot> targetSnapshotsCore() {
        List<ZLinkChannelSocketRegistry.ClientServerTargetSnapshot> result = new ArrayList<>();
        for (String endpoint : connectedEndpoints) {
            ConnectionAttemptState attempt = attemptStates.get(endpoint);
            PeerMonitorState mon = monitorByEndpoint.get(endpoint);
            ZLinkClientServerServerDescriptor autoDesc = automaticByEndpoint.get(endpoint);
            boolean ready = attempt == ConnectionAttemptState.CONNECTED;
            // Spec 01-runtime-monitoring §5: when ready, prefer live monitor RID; when disconnected
            // automatic target, prefer descriptor RID over stale monitor RID; disconnected manual
            // target retains its last known RID while remaining in the connection set.
            RoutingId nodeRid =
                    ready
                            ? (mon != null && mon.nodeRid != null
                                    ? mon.nodeRid
                                    : autoDesc != null ? autoDesc.serverRid() : null)
                            : (autoDesc != null
                                    ? autoDesc.serverRid()
                                    : mon != null ? mon.nodeRid : null);
            if (nodeRid == null) {
                // Spec 01-runtime-monitoring §5: manual target that has never connected (RID not
                // yet known) is omitted from the target list. Never put the endpoint in the RID
                // slot.
                continue;
            }
            boolean connecting = attempt == ConnectionAttemptState.CONNECTING;
            int weight = mon != null && mon.hasWeight ? mon.weight : DEFAULT_CORE_WEIGHT;
            ZLinkFrameworkRuntimeState hostState =
                    autoDesc != null ? autoDesc.state() : ZLinkFrameworkRuntimeState.SERVING;
            result.add(
                    new ZLinkChannelSocketRegistry.ClientServerTargetSnapshot(
                            nodeRid, weight, hostState, ready, connecting));
        }
        return List.copyOf(result);
    }

    private boolean reconcileEndpointsCore() {
        return reconcileEndpointsCore(Set.of());
    }

    private boolean reconcileEndpointsCore(Set<String> explicitlyRemoved) {
        Set<String> desired = new LinkedHashSet<>();
        boolean localCoveredByManual = false;
        for (String manual : manualEndpoints) {
            if (localServer != null && matchesLocalServerCore(localServer, manual)) {
                if (!localCoveredByManual) {
                    desired.add(manual);
                    localCoveredByManual = true;
                }
            } else {
                desired.add(manual);
            }
        }
        if (localServer != null && !localCoveredByManual) {
            desired.add(localServer.connectEndpoint());
        }
        for (String autoEp : automaticByEndpoint.keySet()) {
            if (localServer != null
                    && localCoveredByManual
                    && matchesLocalServerCore(localServer, autoEp)) {
                continue;
            }
            desired.add(autoEp);
        }

        boolean changed = false;
        List<String> toDisconnect = new ArrayList<>();
        for (String existing : connectedEndpoints) {
            if (!desired.contains(existing)) {
                PeerMonitorState monitor = monitorByEndpoint.get(existing);
                boolean descriptorRemovedAtZero =
                        !explicitlyRemoved.contains(existing)
                                && !manualEndpoints.contains(existing)
                                && (localServer == null
                                        || !matchesLocalServerCore(localServer, existing))
                                && monitor != null
                                && monitor.hasWeight
                                && monitor.weight == 0;
                if (!descriptorRemovedAtZero) {
                    toDisconnect.add(existing);
                }
            }
        }
        for (String endpoint : toDisconnect) {
            try {
                dealer.disconnect(endpoint);
            } catch (RuntimeException failure) {
                LOGGER.log(
                        Level.FINE,
                        "ClientServer DEALER disconnect failed for " + channelName + " " + endpoint,
                        failure);
            }
            connectedEndpoints.remove(endpoint);
            attemptStates.remove(endpoint);
            monitorByEndpoint.remove(endpoint);
            changed = true;
        }
        for (String endpoint : desired) {
            if (connectedEndpoints.contains(endpoint)) {
                continue;
            }
            boolean isManualOrLocal =
                    manualEndpoints.contains(endpoint)
                            || (localServer != null
                                    && endpoint.equals(localServer.connectEndpoint()));
            if (isManualOrLocal) {
                dealer.connect(endpoint);
                connectedEndpoints.add(endpoint);
                changed = true;
            } else {
                // S8: isolate malformed automatic descriptor endpoints so other endpoints and
                // channels keep progressing.
                try {
                    dealer.connect(endpoint);
                    connectedEndpoints.add(endpoint);
                    changed = true;
                } catch (RuntimeException failure) {
                    LOGGER.log(
                            Level.WARNING,
                            "Ignoring invalid automatic ClientServer endpoint for channel '"
                                    + channelName
                                    + "': "
                                    + endpoint,
                            failure);
                    onReceiveFailure.accept(channelName, failure);
                }
            }
        }
        if (changed) {
            refreshAttemptsFromCoreOnLane();
        }
        return changed;
    }

    private boolean matchesLocalServerCore(LocalServerEndpoint local, String endpoint) {
        return endpoint.equals(local.connectEndpoint())
                || mergesSameProcessLoopback(local.boundEndpoint(), endpoint);
    }

    /**
     * Spec 03-client-server-channel §3.1: same-process loopback merge applies only when scheme,
     * port, and path/tail match, the local server bound a wildcard or loopback address, the manual
     * endpoint is loopback, and numeric loopback literals share the listener's IPv4/IPv6 family. No
     * DNS lookup is performed.
     */
    static boolean mergesSameProcessLoopback(String localBoundEndpoint, String manualEndpoint) {
        ParsedAuthority local = ParsedAuthority.parse(localBoundEndpoint);
        ParsedAuthority manual = ParsedAuthority.parse(manualEndpoint);
        if (local == null || manual == null) {
            return false;
        }
        if (!local.scheme.equals(manual.scheme)
                || !local.port.equals(manual.port)
                || local.port.isEmpty()
                || !local.tail.equals(manual.tail)) {
            return false;
        }
        HostKind localKind = classifyHost(local.host);
        HostKind manualKind = classifyHost(manual.host);
        if (localKind == HostKind.OTHER || manualKind == HostKind.OTHER) {
            return false;
        }
        if (!manualKind.isLoopback()) {
            return false;
        }
        if (manualKind == HostKind.LOCALHOST_NAME) {
            return true;
        }
        if (manualKind == HostKind.IPV4_LOOPBACK) {
            return localKind == HostKind.IPV4_WILDCARD
                    || localKind == HostKind.IPV4_LOOPBACK
                    || localKind == HostKind.STAR_WILDCARD
                    || localKind == HostKind.LOCALHOST_NAME;
        }
        if (manualKind == HostKind.IPV6_LOOPBACK) {
            return localKind == HostKind.IPV6_WILDCARD
                    || localKind == HostKind.IPV6_LOOPBACK
                    || localKind == HostKind.STAR_WILDCARD
                    || localKind == HostKind.LOCALHOST_NAME;
        }
        return false;
    }

    private enum HostKind {
        IPV4_WILDCARD,
        IPV6_WILDCARD,
        STAR_WILDCARD,
        IPV4_LOOPBACK,
        IPV6_LOOPBACK,
        LOCALHOST_NAME,
        OTHER;

        boolean isLoopback() {
            return this == IPV4_LOOPBACK || this == IPV6_LOOPBACK || this == LOCALHOST_NAME;
        }
    }

    private static HostKind classifyHost(String rawHost) {
        if (rawHost == null || rawHost.isEmpty()) {
            return HostKind.OTHER;
        }
        String host = rawHost.toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]") && host.length() >= 2) {
            host = host.substring(1, host.length() - 1);
        }
        int zone = host.indexOf('%');
        if (zone >= 0) {
            host = host.substring(0, zone);
        }
        if ("*".equals(host)) {
            return HostKind.STAR_WILDCARD;
        }
        if ("0.0.0.0".equals(host)) {
            return HostKind.IPV4_WILDCARD;
        }
        if ("::".equals(host) || "0:0:0:0:0:0:0:0".equals(host)) {
            return HostKind.IPV6_WILDCARD;
        }
        if ("localhost".equals(host)) {
            return HostKind.LOCALHOST_NAME;
        }
        if ("::1".equals(host) || "0:0:0:0:0:0:0:1".equals(host)) {
            return HostKind.IPV6_LOOPBACK;
        }
        if (isIpv4LoopbackLiteral(host)) {
            return HostKind.IPV4_LOOPBACK;
        }
        return HostKind.OTHER;
    }

    private static boolean isIpv4LoopbackLiteral(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length != 4) {
            return false;
        }
        for (int i = 0; i < 4; i++) {
            if (parts[i].isEmpty() || parts[i].length() > 3) {
                return false;
            }
            int value = 0;
            for (int j = 0; j < parts[i].length(); j++) {
                char c = parts[i].charAt(j);
                if (c < '0' || c > '9') {
                    return false;
                }
                value = value * 10 + (c - '0');
            }
            if (value > 255) {
                return false;
            }
            if (i == 0 && value != 127) {
                return false;
            }
        }
        return true;
    }

    private record ParsedAuthority(String scheme, String host, String port, String tail) {
        static ParsedAuthority parse(String endpoint) {
            String normalized = ZLinkEndpointNotation.normalize(endpoint);
            if (normalized == null) {
                return null;
            }
            int schemeEnd = normalized.indexOf("://");
            if (schemeEnd < 0) {
                return null;
            }
            String scheme = normalized.substring(0, schemeEnd);
            if (!("tcp".equals(scheme)
                    || "tls".equals(scheme)
                    || "ws".equals(scheme)
                    || "wss".equals(scheme))) {
                return null;
            }
            String rest = normalized.substring(schemeEnd + 3);
            int authorityEnd = rest.length();
            for (int i = 0; i < rest.length(); i++) {
                char c = rest.charAt(i);
                if (c == '/' || c == '?' || c == '#') {
                    authorityEnd = i;
                    break;
                }
            }
            String authority = rest.substring(0, authorityEnd);
            String tail = rest.substring(authorityEnd);
            int at = authority.lastIndexOf('@');
            if (at >= 0) {
                authority = authority.substring(at + 1);
            }
            String host;
            String port = "";
            if (authority.startsWith("[")) {
                int close = authority.indexOf(']');
                if (close < 0) {
                    return null;
                }
                host = authority.substring(1, close);
                if (close + 1 < authority.length()) {
                    if (authority.charAt(close + 1) != ':') {
                        return null;
                    }
                    port = authority.substring(close + 2);
                }
            } else {
                int colon = authority.lastIndexOf(':');
                if (colon >= 0) {
                    host = authority.substring(0, colon);
                    port = authority.substring(colon + 1);
                } else {
                    host = authority;
                }
            }
            return new ParsedAuthority(scheme, host, port, tail);
        }
    }

    private void startPollerThread() {
        Thread owner =
                new Thread(
                        ZLinkBlockingCalls.infrastructureTask(this::runPollerLoop),
                        "zlink-client-server-client-" + channelName);
        owner.setDaemon(true);
        this.receiveOwner = owner;
        owner.start();
    }

    private void runPollerLoop() {
        Received spare = new Received();
        int consecutiveFailures = 0;
        boolean drainMoreUnsolicited = false;
        try {
            while (!receiveStopped) {
                try {
                    boolean hadPendingUnsolicited = drainMoreUnsolicited;
                    Duration wait = hadPendingUnsolicited ? Duration.ZERO : POLL_WAIT;
                    drainMoreUnsolicited = false;
                    int ready = dealer.waitForClientServerEvents(wait);
                    if (receiveStopped) {
                        break;
                    }
                    boolean topologyDirty =
                            (ready & ZLinkBackendDealerSocket.EVENT_MONITOR_READY) != 0
                                    && drainMonitorEvents();
                    if ((ready & ZLinkBackendDealerSocket.EVENT_CONNECTION_CHANGED) != 0
                            || topologyDirty) {
                        if (refreshAttemptsSnapshot()) {
                            topologyDirty = true;
                        }
                    }
                    if (hadPendingUnsolicited
                            || (ready & ZLinkBackendDealerSocket.EVENT_READABLE) != 0) {
                        drainMoreUnsolicited = drainUnsolicitedData(spare);
                    }
                    if (topologyDirty) {
                        notifyTopologyChangedSafely();
                    }
                    consecutiveFailures = 0;
                } catch (RuntimeException failure) {
                    if (receiveStopped) {
                        break;
                    }
                    reportReceiveFailureSafely(failure);
                    consecutiveFailures =
                            Math.min(consecutiveFailures + 1, LOOP_FAILURE_BACKOFF_MILLIS.length);
                    backoffAfterLoopFailure(consecutiveFailures);
                }
            }
        } finally {
            spare.close();
            closeSubmitGate();
            // A lane turn that began before the stop can still be connecting this DEALER.
            stateLane.awaitResult(() -> null);
            closeDealerOnce();
        }
    }

    private void notifyTopologyChangedSafely() {
        try {
            checkDrainWaiters();
            onTopologyChanged.run();
        } catch (RuntimeException failure) {
            LOGGER.log(
                    Level.WARNING,
                    "ClientServer topology listener failed on channel '" + channelName + "'",
                    failure);
            reportReceiveFailureSafely(failure);
        }
    }

    private void reportReceiveFailureSafely(Throwable failure) {
        try {
            onReceiveFailure.accept(channelName, failure);
        } catch (RuntimeException secondary) {
            LOGGER.log(
                    Level.WARNING,
                    "ClientServer failure reporter threw on channel '" + channelName + "'",
                    secondary);
        }
    }

    private void backoffAfterLoopFailure(int consecutiveFailures) {
        long delayMs =
                LOOP_FAILURE_BACKOFF_MILLIS[
                        Math.min(consecutiveFailures - 1, LOOP_FAILURE_BACKOFF_MILLIS.length - 1)];
        synchronized (backoffMonitor) {
            if (receiveStopped) {
                return;
            }
            try {
                backoffMonitor.wait(delayMs);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private boolean drainMonitorEvents() {
        List<ZLinkBackendSocketMonitorEvent> events = null;
        ZLinkBackendSocketMonitorEvent ev;
        while ((ev = dealer.recvMonitorDontWait()) != null) {
            if (events == null) {
                events = new ArrayList<>(4);
            }
            events.add(ev);
        }
        if (events == null) {
            return false;
        }
        List<ZLinkBackendSocketMonitorEvent> batch = events;
        return stateLane.awaitResult(
                () -> {
                    boolean changed = false;
                    for (ZLinkBackendSocketMonitorEvent event : batch) {
                        if (applyMonitorEventCore(event)) {
                            changed = true;
                        }
                    }
                    return changed;
                });
    }

    private boolean applyMonitorEventCore(ZLinkBackendSocketMonitorEvent event) {
        if (event == null || event.eventType() == null) {
            return false;
        }
        String endpoint = resolveConnectedMonitorEndpointCore(event.remoteAddress());
        if (endpoint == null) {
            return false;
        }
        return switch (event.eventType()) {
            case CONNECTION_READY -> {
                PeerMonitorState state =
                        monitorByEndpoint.computeIfAbsent(
                                endpoint, ignored -> new PeerMonitorState());
                if (isStaleConnectionId(state, event.connectionId())) {
                    yield false;
                }
                boolean newConn =
                        event.connectionId() != 0L && state.connectionId != event.connectionId();
                if (event.connectionId() != 0L) {
                    state.connectionId = event.connectionId();
                }
                if (event.routingId().isPresent()) {
                    state.nodeRid = event.routingId().orElseThrow();
                }
                if (newConn) {
                    state.weight = DEFAULT_CORE_WEIGHT;
                    state.hasWeight = false;
                }
                yield true;
            }
            case PEER_WEIGHT_CHANGED -> {
                PeerMonitorState state =
                        monitorByEndpoint.computeIfAbsent(
                                endpoint, ignored -> new PeerMonitorState());
                if (isStaleConnectionId(state, event.connectionId())) {
                    yield false;
                }
                if (event.connectionId() != 0L && state.connectionId != event.connectionId()) {
                    state.connectionId = event.connectionId();
                    state.nodeRid = null;
                }
                if (event.routingId().isPresent()) {
                    state.nodeRid = event.routingId().orElseThrow();
                }
                state.weight = (int) event.value();
                state.hasWeight = true;
                yield true;
            }
            case DISCONNECTED,
                    CLOSED,
                    HANDSHAKE_FAILED_NO_DETAIL,
                    HANDSHAKE_FAILED_PROTOCOL,
                    HANDSHAKE_FAILED_AUTH -> {
                PeerMonitorState existing = monitorByEndpoint.get(endpoint);
                if (existing == null) {
                    yield true;
                }
                if (event.connectionId() != 0L
                        && (existing.closedConnectionId == 0L
                                || Long.compareUnsigned(
                                                event.connectionId(), existing.closedConnectionId)
                                        > 0)) {
                    existing.closedConnectionId = event.connectionId();
                }
                if (event.connectionId() != 0L
                        && existing.connectionId != 0L
                        && Long.compareUnsigned(event.connectionId(), existing.connectionId) < 0) {
                    // S3: stale disconnect for an earlier connectionId must not erase newer state.
                    yield false;
                }
                // Spec 01-runtime-monitoring §5: keep last known RID while endpoint remains in the
                // connection set; reset only connectionId and weight to initial values.
                existing.connectionId = 0L;
                existing.weight = DEFAULT_CORE_WEIGHT;
                existing.hasWeight = false;
                yield true;
            }
            default -> false;
        };
    }

    private boolean refreshAttemptsSnapshot() {
        List<ConnectionAttempt> snapshot;
        try {
            snapshot = dealer.connectionAttemptsSnapshot();
        } catch (RuntimeException failure) {
            return false;
        }
        return stateLane.awaitResult(() -> applyAttemptsCore(snapshot));
    }

    private void refreshAttemptsFromCoreOnLane() {
        try {
            applyAttemptsCore(dealer.connectionAttemptsSnapshot());
        } catch (RuntimeException ignored) {
        }
    }

    // Core 31723f7418이 배포되면 지운다.
    // Core 1.32.0 reports resolved numeric loopback (127.x.x.x / ::1) on reconnect monitor events
    // for a socket connected to localhost:<port>. Map numeric loopback back to an active localhost
    // connection on the same scheme/port/tail while continuing to ignore removed endpoints and
    // unrelated addresses.
    private String resolveConnectedMonitorEndpointCore(String rawAddress) {
        String endpoint = ZLinkEndpointNotation.normalize(rawAddress);
        if (endpoint == null || endpoint.isBlank()) {
            return null;
        }
        if (connectedEndpoints.contains(endpoint)) {
            return endpoint;
        }
        ParsedAuthority parsed = ParsedAuthority.parse(endpoint);
        if (parsed == null) {
            return null;
        }
        HostKind hostKind = classifyHost(parsed.host());
        if (hostKind != HostKind.IPV4_LOOPBACK && hostKind != HostKind.IPV6_LOOPBACK) {
            return null;
        }
        for (String connected : connectedEndpoints) {
            ParsedAuthority candidate = ParsedAuthority.parse(connected);
            if (candidate != null
                    && classifyHost(candidate.host()) == HostKind.LOCALHOST_NAME
                    && candidate.scheme().equals(parsed.scheme())
                    && candidate.port().equals(parsed.port())
                    && candidate.tail().equals(parsed.tail())) {
                return connected;
            }
        }
        return null;
    }

    private boolean applyAttemptsCore(List<ConnectionAttempt> snapshot) {
        Map<String, ConnectionAttemptState> next = new LinkedHashMap<>();
        if (snapshot != null) {
            for (ConnectionAttempt attempt : snapshot) {
                String endpoint = resolveConnectedMonitorEndpointCore(attempt.endpoint());
                if (endpoint == null) {
                    endpoint = ZLinkEndpointNotation.normalize(attempt.endpoint());
                    if (endpoint == null || endpoint.isBlank()) {
                        continue;
                    }
                }
                ConnectionAttemptState prev = next.get(endpoint);
                if (prev == ConnectionAttemptState.CONNECTED) {
                    continue;
                }
                next.put(endpoint, attempt.state());
            }
        }
        if (attemptStates.equals(next)) {
            return false;
        }
        attemptStates.clear();
        attemptStates.putAll(next);
        return true;
    }

    /**
     * Drains up to {@link #MAX_UNSOLICITED_DRAIN_PER_TURN} unsolicited non-reply DATA frames in one
     * poller turn so a flood from a misbehaving peer cannot starve monitor events or
     * connection-attempt updates. Every unsolicited message is still logged and reported.
     *
     * @return {@code true} when the per-turn cap was hit and more unsolicited data may remain
     */
    private boolean drainUnsolicitedData(Received spare) {
        int drained = 0;
        while (!receiveStopped && drained < MAX_UNSOLICITED_DRAIN_PER_TURN) {
            if (!dealer.recvDontWait(spare)) {
                return false;
            }
            spare.close();
            drained++;
            // S4: Client DEALER must drop unsolicited non-reply DATA and report ProtocolError while
            // keeping the connection open.
            ZLinkFrameworkException protocolError =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "unexpected non-reply data frame received on ClientServer DEALER"
                                    + " channel '"
                                    + channelName
                                    + "'");
            LOGGER.log(Level.WARNING, protocolError.getMessage());
            reportReceiveFailureSafely(protocolError);
        }
        return !receiveStopped && drained == MAX_UNSOLICITED_DRAIN_PER_TURN;
    }

    private boolean tryEnterSubmit() {
        while (true) {
            int current = submitState;
            if ((current & CLOSED_BIT) != 0) {
                return false;
            }
            if (SUBMIT_STATE.compareAndSet(this, current, current + 1)) {
                return true;
            }
        }
    }

    private void exitSubmit() {
        int remaining = (int) SUBMIT_STATE.getAndAdd(this, -1) - 1;
        if (remaining == CLOSED_BIT) {
            submitsDrained.complete(null);
        }
    }

    private void closeSubmitGate() {
        while (true) {
            int current = submitState;
            if ((current & CLOSED_BIT) != 0) {
                break;
            }
            int next = current | CLOSED_BIT;
            if (SUBMIT_STATE.compareAndSet(this, current, next)) {
                if ((current & COUNT_MASK) == 0) {
                    submitsDrained.complete(null);
                }
                break;
            }
        }
        submitsDrained.join();
    }

    private void closeDealerOnce() {
        if (dealerClosed.compareAndSet(false, true)) {
            try {
                dealer.close();
            } catch (RuntimeException failure) {
                LOGGER.log(Level.FINE, "ClientServer DEALER close failed", failure);
            }
        }
    }

    /**
     * Ends every pending send and request with {@code ShuttingDown}: the poller thread stops and
     * closes the DEALER that owns them. The forced stop calls this, so it does not wait for that
     * thread, for a lane turn or for a submission in progress.
     */
    void releaseWaits() {
        receiveStopped = true;
        synchronized (backoffMonitor) {
            backoffMonitor.notifyAll();
        }
        dealer.signalClientServerPoller();
    }

    @Override
    public void close() {
        if (!closeClaimed.compareAndSet(false, true)) {
            return;
        }
        closeSubmitGate();
        stateLane.awaitResult(
                () -> {
                    receiveStopped = true;
                    return null;
                });
        releaseWaits();
        Thread owner = receiveOwner;
        if (owner == null) {
            closeDealerOnce();
        } else if (owner != Thread.currentThread()) {
            boolean interrupted = false;
            while (owner.isAlive()) {
                try {
                    owner.join();
                } catch (InterruptedException interruption) {
                    interrupted = true;
                }
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            closeDealerOnce();
        }
        backpressuredDeadlines.close();
    }

    static Throwable mapClientServerFailure(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof ZLinkFrameworkException) {
            return cause;
        }
        if (cause instanceof ZlinkRequestException req) {
            if (req.getResult() == RequestResult.NOT_FOUND) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "ClientServer target server disconnected before replying",
                        req);
            }
            if (req.getResult() == RequestResult.TIMED_OUT) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "channel request timed out",
                        req);
            }
            if (req.getResult() == RequestResult.TERMINATED) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        "framework runtime is shutting down",
                        req);
            }
        }
        if (cause instanceof ZlinkSubmitException submit) {
            if (submit.isMessageTooLarge()) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.REJECTED,
                        "message exceeded peer maxMessageSize",
                        submit);
            }
            if (submit.getResult() == SubmitResult.NOT_FOUND
                    || submit.getResult() == SubmitResult.NOT_CONNECTED) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "ClientServer target is unavailable",
                        submit);
            }
            if (submit.getResult() == SubmitResult.TERMINATED) {
                return ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        "framework runtime is shutting down",
                        submit);
            }
        }
        return ZLinkJavaDurableRequest.requestFailure(cause);
    }

    private void recordRequestMetric(
            ZLinkRequestMetrics.Series metric, long startedNanos, Throwable failure) {
        recordRequestMetric(metric, startedNanos, nanoTime, failure);
    }

    private static void recordRequestMetric(
            ZLinkRequestMetrics.Series metric,
            long startedNanos,
            LongSupplier nanoTime,
            Throwable failure) {
        if (metric == null) {
            return;
        }
        ZLinkRequestMetrics.complete(
                metric,
                startedNanos == ZLinkRequestMetrics.NO_START
                        ? -1L
                        : ZLinkRequestMetrics.elapsed(startedNanos, nanoTime.getAsLong()),
                failure);
    }

    private static ZLinkFrameworkException shuttingDownFailure() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "framework runtime is shutting down");
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
