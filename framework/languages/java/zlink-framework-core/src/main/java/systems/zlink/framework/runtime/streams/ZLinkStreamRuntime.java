package systems.zlink.framework.runtime.streams;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkConnectException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.configuration.ZLinkMetadataPolicyRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkShutdownDrainSignal;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;
import systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntime;
import systems.zlink.framework.streams.ZLinkDisconnectReason;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionPacketDispatcher;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamCompressionCodec;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.streams.ZLinkStreamSessionError;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Stream;

public final class ZLinkStreamRuntime implements AutoCloseable {
    private static final Set<Class<?>> SESSION_SERVICES =
            Set.of(ZLinkSessionContext.class, ZLinkSessionPacketDispatcher.class);

    public static Set<Class<?>> prepareConstruction(
            ZLinkFrameworkRegistration registration, ZLinkHandlerActivator handlerFactory) {
        Set<Class<?>> prepared = new HashSet<>();
        for (var node : registration.streamNodes()) {
            for (Class<?> type : node.applicationTypes()) {
                handlerFactory.prepareConstruction(type, SESSION_SERVICES);
                prepared.add(type);
            }
        }
        return Set.copyOf(prepared);
    }

    private static final int EXECUTOR_TERMINATION_ATTEMPTS = 2;
    private static final int RETIRED_SESSION_ADMISSION_LIMIT = 4096;
    private static final long EXECUTOR_TERMINATION_WAIT_SECONDS = 5;
    private static final long REPORT_PERIOD_SECONDS = 1;
    private static final Logger LOGGER = Logger.getLogger(ZLinkStreamRuntime.class.getName());
    private static final ZLinkStreamHeader SESSION_CLOSING_HEADER =
            ZLinkStreamHeader.control(ZLinkSessionClosingControl.NAME);
    private static final String SESSION_CREATION_FAILED = "STREAM session creation failed";

    private final ZLinkBackendContext context;
    private final boolean ownsContext;
    private final ZLinkFrameworkRegistration registration;
    private final ZLinkApplicationJobQueue applicationJobQueue;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkActorRuntime actors;
    private final Map<String, ZLinkInternalMeshNode> meshNodes;
    private final Map<String, ZLinkInternalSpotNode> spotNodes;
    private final ZLinkStreamBackendAdapter streamAdapter;
    private final ZLinkHandlerActivator handlerFactory;
    private final Executor handlerExecutor;
    private final Executor serialExecutor;
    private final ZLinkMessageFlowTracer flow;
    private final List<ZLinkSuspendInvocationAdapter> suspendHandlerInvokers;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkStreamCompressionCodec compressionCodec;
    private final ZLinkSessionActorsRuntime.LocalActorDispatcher localActorDispatcher;
    private final ZLinkMetadataPolicyRegistration metadataPolicy;
    private final Duration sessionRelocationSealTimeout;
    private final Duration sessionReplacementCallbackTimeout;
    private final Map<String, StreamReceiveLoop> receiveLoops = new LinkedHashMap<>();
    private final Map<String, Boolean> streamSessionRelayAttached = new HashMap<>();
    // One binding generation counter for every Session this node owns when no
    // native Session relay allocates it (Session-Actor binding §4).
    private final AtomicLong sessionBindingGenerations = new AtomicLong();
    private final Map<String, ZLinkInternalSpotNode> streamSessionRelaySpotNodes = new HashMap<>();
    final Map<String, Map<RoutingId, SessionState>> sessions;
    private final Map<String, SessionAdmissionLedger> sessionAdmissions = new HashMap<>();
    private final Map<SealRecordKey, AbsentSealRecord> absentSealRecords = new HashMap<>();
    private final ZLinkStateLane stateLane;
    private final ZLinkStreamBindingIndex bindingIndex;
    private final ScheduledExecutorService livenessExecutor;
    private final LongSupplier nanoTime;
    private final ScheduledExecutorService replyRetryExecutor;
    private final ExecutorService receiveExecutor;
    private final ZLinkStreamAuthenticationAdmission authenticationAdmission;
    private volatile ZLinkRouteClient admissionRouteClient;
    private volatile systems.zlink.framework.runtime.locations.ZLinkLocationRuntime
            admissionLocationRuntime;
    private volatile ZLinkAdmissionQueueNode admissionQueue;
    private ZLinkRuntimeMetrics.Registration authenticationAdmissionMetric;
    private volatile boolean draining;
    private volatile CompletableFuture<Void> sessionShutdown;
    private final ZLinkShutdownDrainSignal drainSignal = new ZLinkShutdownDrainSignal();
    private CompletableFuture<Void> forcedStop = new CompletableFuture<>();

    int sessionContextCount() {
        return inStateLane(() -> registeredSessions().size());
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitTurn(work);
    }

    public ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                Map.of(),
                serializer,
                actors,
                handlerFactory,
                null,
                null,
                backendFactory.createChannelAdapter(adapterOptions).createContext(),
                true);
    }

    public ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                Map.of(),
                serializer,
                actors,
                handlerFactory,
                spots,
                null,
                backendFactory.createChannelAdapter(adapterOptions).createContext(),
                true);
    }

    public ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")));
    }

    public ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                admission,
                System::nanoTime,
                () -> {
                    var scheduler =
                            new ScheduledThreadPoolExecutor(
                                    1,
                                    task -> {
                                        Thread thread = new Thread(task, "zlink-stream-liveness");
                                        thread.setDaemon(true);
                                        return thread;
                                    });
                    scheduler.setRemoveOnCancelPolicy(true);
                    return scheduler;
                });
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                admission,
                nanoTime,
                livenessExecutorFactory,
                new ZLinkStateLane());
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory,
            ZLinkStateLane stateLane) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                admission,
                nanoTime,
                livenessExecutorFactory,
                stateLane,
                new HashMap<>(),
                ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory,
            ZLinkStateLane stateLane,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                admission,
                nanoTime,
                livenessExecutorFactory,
                stateLane,
                new HashMap<>(),
                replyRetryExecutorFactory);
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory,
            ZLinkStateLane stateLane,
            Map<String, Map<RoutingId, SessionState>> sessions) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                eventDispatcher,
                context,
                ownsContext,
                admission,
                nanoTime,
                livenessExecutorFactory,
                stateLane,
                sessions,
                ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory,
            ZLinkStateLane stateLane,
            Map<String, Map<RoutingId, SessionState>> sessions,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                spotNodes,
                meshNodes,
                serializer,
                actors,
                handlerFactory,
                spots,
                executor ->
                        new ZLinkMessageFlowTracer(
                                registration.dispatchOptions(),
                                handlerFactory,
                                executor,
                                eventDispatcher),
                context,
                ownsContext,
                admission,
                nanoTime,
                livenessExecutorFactory,
                new ZLinkStreamBindingIndex(Objects.requireNonNull(stateLane, "stateLane")),
                sessions,
                replyRetryExecutorFactory);
    }

    ZLinkStreamRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            Map<String, ZLinkInternalSpotNode> spotNodes,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ZLinkMessageSerializer serializer,
            ZLinkActorRuntime actors,
            ZLinkHandlerActivator handlerFactory,
            ZLinkSpotRuntime spots,
            Function<Executor, ZLinkMessageFlowTracer> flowFactory,
            ZLinkBackendContext context,
            boolean ownsContext,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            Supplier<ScheduledExecutorService> livenessExecutorFactory,
            ZLinkStreamBindingIndex bindingIndex,
            Map<String, Map<RoutingId, SessionState>> sessions,
            Supplier<ScheduledExecutorService> replyRetryExecutorFactory) {
        if (registration.streamNodes().isEmpty()) {
            throw new ZLinkConfigurationException("at least one stream node is required");
        }
        this.sessions = Objects.requireNonNull(sessions, "sessions");
        this.bindingIndex = bindingIndex;
        this.stateLane = bindingIndex.stateLane();
        this.registration = Objects.requireNonNull(registration, "registration");
        this.authenticationAdmission =
                new ZLinkStreamAuthenticationAdmission(
                        ZLinkStreamAuthenticationAdmission.settings(
                                registration.streamNodes(), registration.meshNodes()));
        this.sessionRelocationSealTimeout =
                registration.locations().options().sessionRelocationSealTimeout();
        this.sessionReplacementCallbackTimeout = registration.sessionReplacementCallbackTimeout();
        this.applicationJobQueue = registration.applicationJobQueue();
        this.serializer = serializer;
        this.actors = actors;
        this.meshNodes = Map.copyOf(meshNodes);
        this.handlerFactory = handlerFactory;
        if (!registration.streamNodes().isEmpty()) ZLinkTelemetryOwner.prepare();
        this.handlerExecutor =
                ZLinkFlowContext.propagating(
                        Objects.requireNonNull(registration.handlerExecutor(), "handlerExecutor"));
        this.serialExecutor = registration.serialExecutor();
        this.flow = flowFactory.apply(handlerExecutor);
        this.suspendHandlerInvokers = registration.suspendHandlerInvokers();
        this.defaultCodec = defaultCodec(registration);
        this.compressionCodec = registration.streamCompressionCodec();
        this.localActorDispatcher = spots == null ? null : spots::dispatchLocalSessionActor;
        this.metadataPolicy = registration.metadataPolicy();
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.livenessExecutor =
                Objects.requireNonNull(livenessExecutorFactory.get(), "livenessExecutor");
        this.replyRetryExecutor =
                Objects.requireNonNull(replyRetryExecutorFactory.get(), "replyRetryExecutor");
        this.receiveExecutor =
                Executors.newFixedThreadPool(
                        Math.max(1, registration.streamNodes().size()),
                        task -> {
                            Thread thread =
                                    new Thread(
                                            systems.zlink.framework.runtime.internal.calls
                                                    .ZLinkBlockingCalls.infrastructureTask(task),
                                            "zlink-stream-recv");
                            thread.setDaemon(true);
                            return thread;
                        });
        this.streamAdapter = backendFactory.createStreamAdapter(adapterOptions);
        this.spotNodes = spotNodes;
        this.context = Objects.requireNonNull(context, "context");
        this.ownsContext = ownsContext;
    }

    ZLinkApplicationJobQueue applicationJobQueue() {
        return applicationJobQueue;
    }

    ExecutorService receiveExecutor() {
        return receiveExecutor;
    }

    ScheduledExecutorService livenessExecutor() {
        return livenessExecutor;
    }

    static ScheduledExecutorService newReplyRetryExecutor() {
        return Executors.newSingleThreadScheduledExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-stream-reply-retry");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    /**
     * Opens each STREAM node and starts receiving.
     *
     * <p>The runtime is already recorded by its owner when this runs, and each socket is recorded
     * in {@code receiveLoops} the moment it exists. A failure here leaves a partial set of sockets
     * that the owner's close ({@link #closeAsync()}) releases like any other.
     */
    public ZLinkStreamRuntime start() {
        return start(new CompletableFuture<>());
    }

    public ZLinkStreamRuntime start(CompletableFuture<Throwable> hostForcedDrain) {
        forcedStop =
                hostForcedDrain.thenCompose(
                        cause -> {
                            beginDrain();
                            return CompletableFuture.failedFuture(shutdownFailure());
                        });
        var verifications = new ArrayList<ZLinkStreamConnectTokenVerification>();
        for (StreamNodeRegistration streamNode : registration.streamNodes()) {
            String actorMeshName =
                    streamNode.actorDispatchEnabled() ? resolveActorDispatchMeshName() : null;
            ZLinkInternalMeshNode meshNode =
                    actorMeshName == null ? null : meshNodes.get(actorMeshName);
            var options = streamNode.connectTokenVerification();
            ZLinkStreamConnectTokenVerification verification = null;
            if (options != null && options.enabled()) {
                ZLinkUdpConnectTokenOpener.ensureAvailable();
                verification =
                        new ZLinkStreamConnectTokenVerification(
                                options, streamNode.name(), Clock.systemUTC(), flow, verifications);
                verifications.add(verification);
            }
            ZLinkBackendStreamSocket stream = streamAdapter.createStreamSocket(context, meshNode);
            StreamReceiveLoop receiveLoop = new StreamReceiveLoop(streamNode, stream, verification);
            receiveLoops.put(streamNode.name(), receiveLoop);
            if (streamNode.tlsServer() != null) {
                stream.setTlsServer(
                        streamNode.tlsServer().certificatePath(),
                        streamNode.tlsServer().keyPath(),
                        streamNode.tlsServer().requireClientCertificate());
            }
            stream.setMaxMessageSize(streamNode.socketConfig().maxMessageSize());
            // Notification records must be enabled before bind. Framework
            // ingress below uses recv mode and never registers onPacket.
            ZLinkInternalSpotNode spotNode = resolveSessionRelayNode(spotNodes);
            streamSessionRelayAttached.put(streamNode.name(), spotNode != null);
            if (spotNode != null) {
                streamSessionRelaySpotNodes.put(streamNode.name(), spotNode);
            }
            stream.onTransportError(
                    (routingId, event, nativeCode, message) ->
                            reportTransportError(
                                    streamNode, routingId, event, nativeCode, message));
            if (streamNode.bindsUdp()) {
                byte[] key = options.key();
                byte[] previousKey = options.previousKey();
                try {
                    stream.configureUdp(
                            key,
                            previousKey,
                            options.protocolId().orElseThrow(),
                            options.spotAddress());
                } finally {
                    java.util.Arrays.fill(key, (byte) 0);
                    if (previousKey != null) java.util.Arrays.fill(previousKey, (byte) 0);
                }
            }
            for (String bindEndpoint : streamNode.bindEndpoints()) {
                stream.bind(bindEndpoint);
                if (StreamNodeRegistration.isUdpEndpoint(bindEndpoint)) {
                    receiveLoop.boundEndpoint = stream.lastEndpoint();
                }
            }
            if (streamNode.fallbackEndpoint() != null) {
                stream.bind(streamNode.fallbackEndpoint());
            }
            stream.startSessionService();
        }
        authenticationAdmissionMetric = authenticationAdmission.registerMetric();
        receiveLoops.values().forEach(StreamReceiveLoop::start);
        startAdmissionQueue();
        return this;
    }

    /**
     * Supplies the Framework services the login admission queue needs (§3.5.3): the Spot route
     * client and the Location runtime that owns this node's owner lease.
     */
    public void attachAdmissionQueue(
            ZLinkRouteClient routeClient,
            systems.zlink.framework.runtime.locations.ZLinkLocationRuntime locationRuntime) {
        this.admissionRouteClient = routeClient;
        this.admissionLocationRuntime = locationRuntime;
    }

    private void startAdmissionQueue() {
        var queue = authenticationAdmission.queue();
        if (queue == null) {
            return;
        }
        ZLinkInternalMeshNode mesh = meshNodes.get(queue.meshName());
        if (admissionRouteClient == null || admissionLocationRuntime == null || mesh == null) {
            throw new ZLinkConfigurationException(
                    "The STREAM admission queue requires the Framework host with a Location Store"
                            + " and the queue RouteMesh.");
        }
        var status = mesh.status();
        var node =
                new ZLinkAdmissionQueueNode(
                        new ZLinkAdmissionTickets(queue.key(), queue.previousKey()),
                        queue.globalLimit(),
                        new ZLinkAdmissionQueueNode.Identity(
                                status.routingId().toBytes(), status.lifecycleGeneration()),
                        () -> {
                            var token = admissionLocationRuntime.currentOwnerToken();
                            return new ZLinkAdmissionQueueNode.OwnerLease(
                                    token.ownerId(), token.leaseGeneration());
                        },
                        authenticationAdmission::limit,
                        authenticationAdmission::inFlight,
                        this::sendAdmissionPush,
                        ZLinkStreamAdmissionQueueSupport.link(
                                admissionRouteClient, queue.spotId(), queue.meshName()),
                        System::currentTimeMillis,
                        registration.defaultRequestTimeout(),
                        nanoTime,
                        (callback, delay) -> {
                            var task =
                                    livenessExecutor.schedule(
                                            callback, delay, TimeUnit.NANOSECONDS);
                            return () -> task.cancel(false);
                        });
        admissionQueue = node;
        // The report cadence rides the runtime's existing timer owner (§3.5.3).
        livenessExecutor.scheduleAtFixedRate(
                () -> {
                    try {
                        node.reportOnce()
                                .whenComplete(
                                        (ignored, failure) -> {
                                            if (failure != null) {
                                                ZLinkTelemetryOwner.log(
                                                        flow.telemetryHost(),
                                                        LOGGER,
                                                        Level.FINE,
                                                        () ->
                                                                "STREAM admission queue report"
                                                                        + " failed",
                                                        failure);
                                            }
                                        });
                    } catch (RuntimeException failure) {
                        ZLinkTelemetryOwner.log(
                                flow.telemetryHost(),
                                LOGGER,
                                Level.FINE,
                                () -> "STREAM admission queue report failed",
                                failure);
                    }
                },
                0,
                REPORT_PERIOD_SECONDS,
                TimeUnit.SECONDS);
    }

    private void sendAdmissionPush(ZLinkAdmissionQueueMessages.Delivery push) {
        StreamReceiveLoop loop = receiveLoops.get(push.streamName());
        if (loop == null) {
            return;
        }
        Message body = null;
        try {
            RoutingId session =
                    RoutingId.from(java.util.Base64.getUrlDecoder().decode(push.sessionRid()));
            body = Message.from(ZLinkStreamAdmissionQueueSupport.pushBody(push));
            Message sent = body;
            loop.stream
                    .sendAsync(
                            session,
                            ZLinkStreamAdmissionQueueSupport.pushHeader(push),
                            List.of(body))
                    .whenComplete((ignored, failure) -> sent.close());
        } catch (RuntimeException failure) {
            if (body != null) {
                body.close();
            }
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.FINE,
                    () -> "STREAM admission queue push failed",
                    failure);
        }
    }

    private String resolveActorDispatchMeshName() {
        if (actors == null || actors.meshName() == null || actors.meshName().isBlank()) {
            throw new ZLinkConfigurationException(
                    "stream actor dispatch requires a configured actor authority mesh");
        }
        if (!meshNodes.containsKey(actors.meshName())) {
            throw new ZLinkConfigurationException(
                    "stream actor dispatch authority mesh is not configured: " + actors.meshName());
        }
        return actors.meshName();
    }

    private static ZLinkInternalSpotNode resolveSessionRelayNode(
            Map<String, ZLinkInternalSpotNode> spotNodes) {
        return spotNodes.values().stream().findFirst().orElse(null);
    }

    public ZLinkSessionActorsRuntime sessionActors(String streamNodeName, RoutingId sessionRid) {
        StreamReceiveLoop reader = receiveLoops.get(streamNodeName);
        if (reader == null) {
            throw new ZLinkConfigurationException("stream node is not running: " + streamNodeName);
        }
        var state = inStateLane(() -> findSessionState(streamNodeName, sessionRid));
        if (state == null) {
            throw shutdownFailure();
        }
        if (state.actorRuntime() == null)
            throw new ZLinkConfigurationException(
                    "stream node has no Actor binding runtime: " + streamNodeName);
        return state.actorRuntime();
    }

    /** Returns the advertised endpoint of a bound STREAM listener, or null when it has none. */
    public String boundListenerEndpoint(StreamNodeRegistration registration) {
        StreamReceiveLoop reader = receiveLoops.get(registration.name());
        String actual =
                reader == null
                        ? null
                        : reader.boundEndpoint != null
                                ? reader.boundEndpoint
                                : reader.stream.lastEndpoint();
        if (actual == null || actual.isBlank()) {
            actual = registration.bindEndpoint();
        }
        if (actual == null || actual.isBlank() || actual.endsWith(":0")) {
            return null;
        }
        return registration.advertisedEndpoint(actual);
    }

    public CompletionStage<Void> handleSessionRelocationRoute(
            RoutingId transportSource, ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        return handleSessionRelocationRoute(
                actors == null ? null : actors.meshName(), transportSource, command);
    }

    public CompletionStage<Void> handleSessionRelocationRoute(
            String targetMeshName,
            RoutingId transportSource,
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        RoutingId expectedSource =
                command.action()
                                == systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.SessionRelocationRouteAction
                                        .COMMIT
                        ? command.targetNodeRid()
                        : command.coordinator().nodeRid();
        if (!expectedSource.equals(transportSource)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "command 44 transport source differs from its sender fence"));
        }
        SealRecordKey absentKey =
                new SealRecordKey(command.relocation(), command.actor().actorId());
        List<SessionState> matches =
                inStateLane(
                        () -> {
                            //  §8.3: a command 44 for a bindingAbsent record never touches a
                            //  binding created later or another relocation's seal.
                            expireAbsentSealRecords();
                            if (absentSealRecords.containsKey(absentKey)) {
                                ZLinkTelemetryOwner.log(
                                        flow.telemetryHost(),
                                        LOGGER,
                                        Level.WARNING,
                                        () ->
                                                "late_session_route_update actor="
                                                        + command.actor().actorId()
                                                        + " relocation="
                                                        + command.relocation(),
                                        null);
                                return null;
                            }
                            if (bindingIndex.withdrawSeal(command)) return null;
                            return sessions.values().stream()
                                    .map(
                                            streamSessions ->
                                                    streamSessions.get(
                                                            command.session().sessionRid()))
                                    .filter(Objects::nonNull)
                                    .filter(state -> !state.serials().admissionSealed())
                                    .toList();
                        });
        if (matches == null) return CompletableFuture.completedFuture(null);
        if (matches.size() != 1) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("command 44 requires one exact local Session"));
        }
        return matches.getFirst().context().applyRelocationRouteCommand(targetMeshName, command);
    }

    /**
     * Command 42 endpoint (Session-Actor binding §8.3). The relocation source addresses the seal to
     * this Session owner; the sender fence is the Actor owner node the binding still points at. The
     * Session owner judges the command once, by the ActorId's current binding across every Session
     * it owns: a recorded result first, then sealed, bindingAbsent or mismatch.
     *
     * <p>The stage completes with the encoded command 43, with {@code null} when the command
     * duplicates a closed record and is not answered, or exceptionally for a mismatch.
     */
    public CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
            handleSessionRelocationSeal(
                    String receivingMeshName,
                    RoutingId receivingNodeRid,
                    RoutingId transportSource,
                    ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        var traceEnabled = flow.begin(ZLinkMessageFlowOutcome.DROPPED) != null;
        var received =
                receiveSessionRelocationSeal(
                        receivingMeshName, receivingNodeRid, transportSource, command);
        if (!traceEnabled) return received;
        return received.whenComplete(
                (reply, failure) -> {
                    if (failure != null || reply == null) {
                        traceSessionRelocationSealDrop(
                                transportSource, command.actor().actor().actorId(), failure);
                    }
                });
    }

    private void traceSessionRelocationSealDrop(
            RoutingId transportSource, String actorId, Throwable failure) {
        Throwable cause =
                failure instanceof java.util.concurrent.CompletionException
                        ? failure.getCause()
                        : failure;
        flow.traceBindingControlDrop(
                transportSource,
                actorId,
                "sessionRelocationSeal",
                cause instanceof ZLinkFrameworkException error
                                && error.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE
                        ? ZLinkDispatchErrorReason.LOCATION_UNAVAILABLE
                        : ZLinkDispatchErrorReason.STALE_TARGET,
                cause);
    }

    private CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
            receiveSessionRelocationSeal(
                    String receivingMeshName,
                    RoutingId receivingNodeRid,
                    RoutingId transportSource,
                    ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        RoutingId expectedSource =
                command.senderRole()
                                == systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceM6BWireCodec.RelocationRole.SOURCE
                        ? command.actor().actor().nodeRid()
                        : command.coordinator().nodeRid();
        if (!expectedSource.equals(transportSource)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "command 42 transport source differs from the sender fence"));
        }
        var session = command.session();
        ZLinkInternalMeshNode receivingNode =
                localSessionOwnerNode(receivingMeshName, receivingNodeRid);
        // Session-Actor binding §4: without this host's own descriptor the seal is Unavailable.
        if (receivingNode == null || receivingNode.localSessionOwner().isEmpty()) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Session owner has no live MeshNode descriptor"));
        }
        if (!matchesLocalSessionOwner(receivingNode, session)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "command 42 names a different Session owner identity"));
        }
        SealRecordKey key =
                new SealRecordKey(command.relocation(), command.actor().actor().actorId());
        CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> decided =
                stateLane
                        .<CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>>
                                runAsync(() -> decideSessionRelocationSeal(key, command))
                        .thenCompose(Function.identity());
        return decided.thenApply(
                reply -> {
                    if (reply != null && reply.sealed()) {
                        receivingNode.requestPeerReconcile(
                                command.targetNodeRid(), command.targetNodeGeneration());
                    }
                    return reply;
                });
    }

    private ZLinkInternalMeshNode localSessionOwnerNode(String meshName, RoutingId nodeRid) {
        ZLinkInternalMeshNode node = meshNodes.get(meshName);
        return node != null && node.routingId().equals(nodeRid) ? node : null;
    }

    private boolean matchesLocalSessionOwner(
            ZLinkInternalMeshNode receivingNode,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .SessionOwnerFence
                    session) {
        return matchesLocalSessionOwner(
                receivingNode,
                session.nodeRid(),
                session.nodeGeneration(),
                session.ownerId(),
                session.ownerLeaseGeneration());
    }

    private boolean matchesLocalSessionOwner(
            ZLinkInternalMeshNode receivingNode,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .RetiredSessionRouteFence
                    session) {
        return matchesLocalSessionOwner(
                receivingNode,
                session.sessionOwnerNodeRid(),
                session.sessionOwnerNodeGeneration(),
                session.sessionOwnerId(),
                session.sessionOwnerLeaseGeneration());
    }

    private boolean matchesLocalSessionOwner(
            ZLinkInternalMeshNode receivingNode, ZLinkInternalSpotNode.BoundSessionRoute session) {
        return matchesLocalSessionOwner(
                receivingNode,
                session.sessionOwnerNodeRid(),
                session.sessionOwnerNodeGeneration(),
                session.sessionOwnerId(),
                session.sessionOwnerLeaseGeneration());
    }

    private boolean matchesLocalSessionOwner(
            ZLinkInternalMeshNode receivingNode,
            RoutingId nodeRid,
            long nodeGeneration,
            String ownerId,
            long ownerLeaseGeneration) {
        return receivingNode != null
                && receivingNode.routingId().equals(nodeRid)
                && receivingNode.matchesLocalSessionOwner(
                        nodeRid, nodeGeneration, ownerId, ownerLeaseGeneration);
    }

    private CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed>
            decideSessionRelocationSeal(
                    SealRecordKey key, ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        expireAbsentSealRecords();
        AbsentSealRecord absent = absentSealRecords.get(key);
        if (absent != null) {
            return CompletableFuture.completedFuture(recordBindingAbsent(key, command));
        }
        long received = nanoTime.getAsLong();
        return bindingIndex
                .deferSeal(
                        command,
                        () ->
                                nanoTime.getAsLong() - received
                                                >= sessionRelocationSealTimeout.toNanos()
                                        ? CompletableFuture.completedFuture(null)
                                        : sealPublishedBinding(key, command))
                .thenApply(
                        reply ->
                                nanoTime.getAsLong() - received
                                                >= sessionRelocationSealTimeout.toNanos()
                                        ? null
                                        : reply);
    }

    private CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> sealPublishedBinding(
            SealRecordKey key, ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        ZLinkSessionActorsRuntime current = bindingIndex.currentOwner(key.actorId());
        if (current == null) {
            return CompletableFuture.completedFuture(recordBindingAbsent(key, command));
        }
        return current.applyRelocationSealCommand(command)
                .thenCompose(
                        reply ->
                                reply == null || reply.sealed()
                                        ? CompletableFuture.completedFuture(reply)
                                        : stateLane.isOnLane()
                                                ? CompletableFuture.completedFuture(
                                                        recordBindingAbsent(key, command))
                                                : stateLane.runAsync(
                                                        () -> recordBindingAbsent(key, command)));
    }

    private void expireAbsentSealRecords() {
        long now = nanoTime.getAsLong();
        absentSealRecords.values().removeIf(record -> now - record.expiresAtNanos() >= 0);
    }

    private ZLinkServiceM6BWireCodec.SessionRelocationSealed recordBindingAbsent(
            SealRecordKey key, ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        AbsentSealRecord recorded = absentSealRecords.get(key);
        if (recorded != null && !recorded.command().equals(command)) {
            throw new ZLinkConfigurationException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "Session relocation seal changed fields of the recorded command 42: "
                            + key.actorId());
        }
        if (recorded == null) {
            absentSealRecords.put(
                    key,
                    new AbsentSealRecord(
                            command,
                            nanoTime.getAsLong() + sessionRelocationSealTimeout.toNanos()));
        }
        return ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                command, ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT);
    }

    private record SealRecordKey(
            ZLinkServiceM6BWireCodec.RelocationIdentity relocation, String actorId) {}

    //  A bindingAbsent result is not a binding or a seal; it only answers the same command 42
    //  for SessionRelocationSealTimeout (§8.3 result record lifetime).
    private record AbsentSealRecord(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command, long expiresAtNanos) {}

    // Complete the request in the same turn order as push admission. A pending physical
    // send already owns its position in the socket's per-session queue.
    public CompletionStage<Void> handleBoundSessionReply(Runnable reply) {
        if (stateLane.isOnLane()) {
            reply.run();
            return CompletableFuture.completedFuture(null);
        }
        var permit = ZLinkApplicationJobContext.transferToQueuedJob();
        try {
            return stateLane
                    .runAsync(
                            () -> {
                                if (permit != null) permit.close();
                                reply.run();
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null && permit != null) permit.close();
                            });
        } catch (RuntimeException | Error failure) {
            if (permit != null) permit.close();
            throw failure;
        }
    }

    /**
     * Routes command 36 to the one Session whose current binding it names. The transport boundary
     * has already authenticated the source peer; the STREAM binding index decides admission from
     * the binding identity alone (Session-Actor binding §3 item 3, §8.1).
     */
    public CompletionStage<Boolean> handleBoundSessionSend(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionSend command,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            boolean remoteIngress) {
        if (stateLane.isOnLane()) {
            return bindingIndex.submitOnLane(command, payload, flow, sourceNodeRid, remoteIngress);
        }
        // Keep the mesh receive reservation until the queued STREAM turn starts.
        var permit = ZLinkApplicationJobContext.transferToQueuedJob();
        CompletionStage<CompletionStage<Boolean>> ordered;
        try {
            ordered =
                    stateLane.runAsync(
                            () -> {
                                if (permit != null) permit.close();
                                return bindingIndex.submitOnLane(
                                        command, payload, flow, sourceNodeRid, remoteIngress);
                            });
        } catch (RuntimeException | Error failure) {
            if (permit != null) permit.close();
            throw failure;
        }
        return ordered.whenComplete(
                        (turn, failure) -> {
                            if (failure != null && permit != null) permit.close();
                        })
                .thenCompose(Function.identity());
    }

    public CompletionStage<java.util.OptionalLong> refreshSessionActorFence(
            String ownerMeshName,
            RoutingId ownerNodeRid,
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            long leaseGeneration,
            java.util.function.BooleanSupplier publishBinding) {
        return stateLane
                .<CompletionStage<java.util.OptionalLong>>runNowOrQueue(
                        () -> {
                            for (var entry : receiveLoops.entrySet()) {
                                if (entry.getValue().stream != stream) continue;
                                var session = findSessionState(entry.getKey(), sessionRid);
                                if (session != null
                                        && localSessionOwnerNode(ownerMeshName, ownerNodeRid)
                                                != null
                                        && session.actorRuntime() != null)
                                    return session.actorRuntime()
                                            .refreshActorLease(
                                                    actor,
                                                    bindingGeneration,
                                                    leaseGeneration,
                                                    publishBinding);
                            }
                            return CompletableFuture.completedFuture(
                                    java.util.OptionalLong.empty());
                        })
                .thenCompose(stage -> stage);
    }

    public CompletionStage<Void> handleBoundSessionClose(
            String receivingMeshName,
            RoutingId receivingNodeRid,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .BoundSessionClose
                    request,
            BooleanSupplier requestPending) {
        var ownerFence = request.session();
        ZLinkInternalMeshNode receivingNode =
                localSessionOwnerNode(receivingMeshName, receivingNodeRid);
        SessionState state =
                inStateLane(
                        () ->
                                registeredSessions().stream()
                                        .filter(
                                                candidate ->
                                                        candidate
                                                                .routingId()
                                                                .equals(ownerFence.sessionRid()))
                                        .findFirst()
                                        .orElse(null));
        if (state == null
                || state.actorRuntime() == null
                || receivingNode == null
                || !matchesLocalSessionOwner(receivingNode, ownerFence))
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Session owner is unavailable"));
        return state.actorRuntime()
                .closeCurrentBinding(
                        request,
                        () ->
                                matchesLocalSessionOwner(receivingNode, request.session())
                                        && !state.matchesReplacement(
                                                new ReplacementIdentity(
                                                        request.actorId(),
                                                        request.session().sessionRid(),
                                                        request.session()
                                                                .retiredBindingGeneration())),
                        requestPending,
                        (actorSlot, closePending) ->
                                state.stream()
                                        .disconnectBoundSessionPeerAsync(
                                                state.routingId(), actorSlot, closePending));
    }

    public CompletionStage<Void> handleBoundSessionUnbound(
            String receivingMeshName,
            RoutingId receivingNodeRid,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .BoundSessionUnbound
                    request) {
        var ownerFence = request.session();
        ZLinkInternalMeshNode receivingNode =
                localSessionOwnerNode(receivingMeshName, receivingNodeRid);
        SessionState state =
                inStateLane(
                        () ->
                                registeredSessions().stream()
                                        .filter(
                                                candidate ->
                                                        candidate
                                                                .routingId()
                                                                .equals(ownerFence.sessionRid()))
                                        .findFirst()
                                        .orElse(null));
        if (state == null
                || state.actorRuntime() == null
                || receivingNode == null
                || !matchesLocalSessionOwner(receivingNode, ownerFence)) {
            return CompletableFuture.completedFuture(null);
        }
        return state.actorRuntime()
                .unbindCurrentBinding(
                        request,
                        () ->
                                matchesLocalSessionOwner(receivingNode, request.session())
                                        && !state.matchesReplacement(
                                                new ReplacementIdentity(
                                                        request.actorId(),
                                                        request.session().sessionRid(),
                                                        request.session()
                                                                .retiredBindingGeneration())));
    }

    /**
     * Handles the one-way boundSessionReplaced notice without putting it in a user application
     * mailbox. The callback is started on the Session's serial lane, while its completion and both
     * close timers are observed by the runtime scheduler so the lane is returned immediately.
     */
    public void handleBoundSessionReplaced(
            String receivingMeshName,
            RoutingId transportSource,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .BoundSessionReplaced
                    replacement) {
        Objects.requireNonNull(transportSource, "transportSource");
        Objects.requireNonNull(replacement, "replacement");
        var actor = replacement.actorAuthority().actor();
        var retired = replacement.retiredSession();
        if (!transportSource.equals(actor.nodeRid())) {
            return;
        }
        SessionState state =
                inStateLane(
                        () -> replacementTarget(receivingMeshName, transportSource, replacement));
        if (state == null) return;
        ReplacementIdentity identity =
                new ReplacementIdentity(
                        actor.actorId(), retired.sessionRid(), retired.retiredBindingGeneration());
        if (!state.beginReplacement(identity)) {
            return;
        }
        try {
            // Replacement is lifecycle work, not application work.  A
            // barrier keeps it ahead of application turns that were already
            // admitted while still preserving the active turn's completion
            // boundary.  New application ingress is closed above, so this
            // is the only queued lifecycle callback for this exact identity.
            CompletionStage<Void> queued =
                    state.serials()
                            .executeLifecycleNext(
                                    () -> {
                                        ScheduledFuture<?> deadline =
                                                scheduleReplacementClose(
                                                        state,
                                                        identity,
                                                        sessionReplacementCallbackTimeout);
                                        CompletionStage<Void> callback;
                                        try {
                                            callback =
                                                    executeHandler(
                                                            () ->
                                                                    ZLinkHandlerStages
                                                                            .fromStageSupplier(
                                                                                    () ->
                                                                                            state.session()
                                                                                                    .onActorBindingReplaced(
                                                                                                            actor
                                                                                                                    .actorId())));
                                        } catch (RuntimeException failure) {
                                            callback = CompletableFuture.failedFuture(failure);
                                        }
                                        return callback.handle(
                                                (ignored, failure) -> {
                                                    if (deadline != null) {
                                                        deadline.cancel(false);
                                                    }
                                                    scheduleReplacementClose(
                                                            state,
                                                            identity,
                                                            ZLinkServiceRuntimeRules
                                                                    .BOUND_SESSION_REPLACEMENT_CLOSE_DELAY);
                                                    return null;
                                                });
                                    });
            queued.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) {
                            scheduleReplacementClose(
                                    state,
                                    identity,
                                    ZLinkServiceRuntimeRules.BOUND_SESSION_REPLACEMENT_CLOSE_DELAY);
                        }
                    });
        } catch (RuntimeException rejected) {
            scheduleReplacementClose(
                    state,
                    identity,
                    ZLinkServiceRuntimeRules.BOUND_SESSION_REPLACEMENT_CLOSE_DELAY);
        }
    }

    private SessionState replacementTarget(
            String receivingMeshName,
            RoutingId transportSource,
            ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement) {
        var actor = replacement.actorAuthority().actor();
        var retired = replacement.retiredSession();
        SessionState state =
                sessionStates()
                        .filter(candidate -> candidate.routingId().equals(retired.sessionRid()))
                        .findFirst()
                        .orElse(null);
        if (state == null) return null;
        ZLinkInternalMeshNode ownerNode =
                localSessionOwnerNode(receivingMeshName, retired.sessionOwnerNodeRid());
        var owner = ownerNode == null ? null : ownerNode.localSessionOwner().orElse(null);
        if (owner == null || !matchesLocalSessionOwner(ownerNode, retired)) {
            flow.traceBindingControlDrop(
                    transportSource,
                    actor.actorId(),
                    "boundSessionReplaced",
                    owner == null
                            ? ZLinkDispatchErrorReason.LOCATION_UNAVAILABLE
                            : ZLinkDispatchErrorReason.STALE_TARGET,
                    null);
            return null;
        }
        var runtime = state.actorRuntime();
        if (runtime == null) return null;
        if (bindingIndex.retirePending(runtime, actor, retired.retiredBindingGeneration())) {
            return state;
        }
        if (runtime.boundBindingGeneration(actor.actorId()).orElse(0)
                != retired.retiredBindingGeneration()) {
            flow.traceBindingControlDrop(
                    transportSource,
                    actor.actorId(),
                    "boundSessionReplaced",
                    ZLinkDispatchErrorReason.STALE_TARGET,
                    null);
            return null;
        }
        return runtime.find(actor.actorId())
                        .filter(
                                bound ->
                                        bound.ref().objectGeneration() == actor.generation()
                                                && bound.ref().nodeRid().equals(actor.nodeRid()))
                        .isPresent()
                ? state
                : null;
    }

    private ScheduledFuture<?> scheduleReplacementClose(
            SessionState state, ReplacementIdentity identity, Duration delay) {
        if (forcedStop.isDone()) return null;
        try {
            return replyRetryExecutor.schedule(
                    () -> {
                        closeReplacedSessionIfExact(state, identity);
                    },
                    delay.toNanos(),
                    TimeUnit.NANOSECONDS);
        } catch (RuntimeException rejected) {
            closeReplacedSessionIfExact(state, identity);
            return null;
        }
    }

    private void closeReplacedSessionIfExact(SessionState state, ReplacementIdentity identity) {
        if (forcedStop.isDone() || !inStateLane(() -> claimReplacementClose(state, identity))) {
            return;
        }
        logSessionEnd(state, "local", "bound_session_replaced");
        sendSessionClosing(state.stream(), state.routingId());
        try {
            state.stream().disconnectPeer(state.routingId());
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.FINE,
                    () ->
                            "bound Session replacement transport disconnect failed: "
                                    + state.routingId(),
                    failure);
        }
    }

    private boolean claimReplacementClose(SessionState state, ReplacementIdentity identity) {
        return findSessionState(state.streamNode.name(), state.routingId()) == state
                && !state.serials().admissionSealed()
                && state.matchesReplacement(identity)
                && !bindingIndex.hasNewerBinding(
                        state.actorRuntime(),
                        identity.actorId(),
                        identity.retiredBindingGeneration())
                && state.closeScheduled().compareAndSet(false, true);
    }

    private final class StreamReceiveLoop implements AutoCloseable {
        private static final long NO_PERMIT_WAIT = Long.MIN_VALUE;
        private static final long WAITING_FOR_PERMIT = Long.MAX_VALUE;

        private final StreamNodeRegistration streamNode;
        private final ZLinkBackendStreamSocket stream;
        private final ZLinkStreamConnectTokenVerification connectTokenVerification;
        private String boundEndpoint;
        private volatile boolean closed;
        private final TreeMap<Long, Set<SessionState>> deadlines = new TreeMap<>();
        private volatile long minNextDeadlineNanos = Long.MAX_VALUE;
        private long totalFramesRead;
        private long receiveStartNanos = Long.MAX_VALUE;
        private volatile long nextConfirmation;
        private int activeConnectionCount;
        private final TreeMap<Long, Set<PendingExpiry>> pendingExpiry = new TreeMap<>();
        private final java.util.concurrent.atomic.AtomicReference<
                        CompletableFuture<ZLinkApplicationJobQueue.Permit>>
                pendingAcquire = new java.util.concurrent.atomic.AtomicReference<>();
        // PACKET readiness has no routing id. One reader clock applies to this socket's sessions.
        // The receive turns update it on the same state lane that runs liveness checks.
        private long permitResumedNanos = NO_PERMIT_WAIT;
        // Counts queue grants so a wait recorded after its grant does not overwrite the resume.
        private final java.util.concurrent.atomic.AtomicLong permitGrants =
                new java.util.concurrent.atomic.AtomicLong();

        private StreamReceiveLoop(
                StreamNodeRegistration streamNode,
                ZLinkBackendStreamSocket stream,
                ZLinkStreamConnectTokenVerification connectTokenVerification) {
            this.streamNode = streamNode;
            this.stream = stream;
            this.connectTokenVerification = connectTokenVerification;
        }

        private void start() {
            receiveExecutor.execute(() -> runTurn(null));
        }

        @Override
        public void close() {
            closed = true;
            ZLinkApplicationJobQueue.cancelPendingAcquire(pendingAcquire);
            stream.wakeReceive();
        }

        /**
         * Runs one receive turn. A turn ends when no permit is free; the Application Job Queue
         * grant starts the next turn with that permit, so no receive thread waits for capacity.
         */
        private void runTurn(ZLinkApplicationJobQueue.Permit granted) {
            ZLinkApplicationJobQueue.Permit first = granted;
            while (!isClosed()) {
                try {
                    boolean probe = nextConfirmation != 0;
                    long attemptStartNanos = probe ? nanoTime.getAsLong() : 0;
                    boolean readable =
                            first != null
                                    || (probe
                                            ? stream.waitForReadable(Duration.ZERO)
                                            : stream.waitForReceive());
                    if (isClosed()) {
                        break;
                    }
                    if (!readable && !probe && nextConfirmation != 0) {
                        // A wake can race a poll result that contained only a completion.
                        attemptStartNanos = nanoTime.getAsLong();
                        readable = stream.waitForReadable(Duration.ZERO);
                        probe = true;
                    }
                    if (readable) {
                        var reserved = first;
                        first = null;
                        if (!receiveBatch(reserved)) {
                            return;
                        }
                    } else if (probe) {
                        confirmExpiry(attemptStartNanos);
                    }
                } catch (RuntimeException | Error failure) {
                    if (!isClosed()) {
                        ZLinkTelemetryOwner.log(
                                flow.telemetryHost(),
                                LOGGER,
                                Level.WARNING,
                                () -> "STREAM receive loop failed: " + streamNode.name(),
                                failure);
                        return;
                    }
                }
            }
            if (first != null) {
                first.abandonReservation();
            }
        }

        private boolean receiveBatch(ZLinkApplicationJobQueue.Permit first) {
            ZLinkReceiveBatchBudget batch = new ZLinkReceiveBatchBudget();
            while (batch.canReceiveNext()) {
                ZLinkApplicationJobQueue.Permit permit = first;
                first = null;
                if (permit == null) {
                    permit = acquirePermit();
                    if (isClosed()) {
                        ZLinkApplicationJobQueue.cancelPendingAcquire(pendingAcquire);
                        if (permit != null) {
                            permit.abandonReservation();
                        }
                        return false;
                    }
                    if (permit == null) {
                        return false;
                    }
                }
                ZLinkBackendStreamReceived received = null;
                boolean transferred = false;
                try {
                    long attemptStartNanos = beginReceive();
                    try {
                        if (attemptStartNanos >= minNextDeadlineNanos) {
                            inStateLane(() -> promoteDue(attemptStartNanos));
                        }
                        received = stream.recv();
                    } finally {
                        finishReceive(received != null);
                    }
                    if (received == null) {
                        if (nextConfirmation != 0) {
                            confirmExpiry(attemptStartNanos);
                        }
                        break;
                    }
                    transferred = processReceived(received, permit, batch, attemptStartNanos);
                    long target = nextConfirmation;
                    if (target != 0 && totalFramesRead >= target) {
                        confirmExpiry(null);
                    }
                } finally {
                    if (!transferred) {
                        if (received != null) {
                            received.close();
                        }
                        permit.abandonReservation();
                    }
                }
            }
            return true;
        }

        private synchronized long beginReceive() {
            receiveStartNanos = nanoTime.getAsLong();
            return receiveStartNanos;
        }

        private void finishReceive(boolean read) {
            synchronized (this) {
                if (read) totalFramesRead++;
                if (read || nextConfirmation == 0) {
                    receiveStartNanos = Long.MAX_VALUE;
                    return;
                }
            }
            inStateLane(
                    () -> {
                        long start = receiveStartNanos;
                        receiveStartNanos = Long.MAX_VALUE;
                        var deferred = new ArrayList<PendingExpiry>();
                        for (var group : pendingExpiry.values()) {
                            for (var pending : group) {
                                if (pending.deadlineNanos() > start) deferred.add(pending);
                            }
                        }
                        for (var pending : deferred) {
                            var state = pending.state();
                            long target = pending.targetFrameCount();
                            removePending(pending);
                            indexConfirmation(
                                    state,
                                    pending.heartbeat(),
                                    pending.deadlineNanos(),
                                    target - 1);
                        }
                        return null;
                    });
        }

        private synchronized long framesAtDeadline(long deadline) {
            return totalFramesRead + (receiveStartNanos < deadline ? 1 : 0);
        }

        private ZLinkApplicationJobQueue.Permit acquirePermit() {
            // A free permit takes no state-lane turn. Only a wait is recorded, and a grant that
            // already started the next turn keeps its later resume time.
            long grantsBefore = permitGrants.get();
            var permit =
                    applicationJobQueue.acquireOrResume(
                            receiveExecutor,
                            this::resumeTurn,
                            pendingAcquire,
                            ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            if (permit == null) {
                inStateLane(
                        () -> {
                            if (permitGrants.get() == grantsBefore) {
                                permitResumedNanos = WAITING_FOR_PERMIT;
                            }
                            return null;
                        });
            }
            return permit;
        }

        private void resumeTurn(ZLinkApplicationJobQueue.Permit granted) {
            try {
                inStateLane(
                        () -> {
                            permitGrants.incrementAndGet();
                            permitResumedNanos = nanoTime.getAsLong();
                            while (!pendingExpiry.isEmpty()) {
                                var group = pendingExpiry.firstEntry().getValue();
                                var state = group.iterator().next().state();
                                state.cancelLivenessTimer();
                                scheduleSessionLiveness(state, permitResumedNanos);
                            }
                            return null;
                        });
            } catch (RuntimeException | Error failure) {
                granted.abandonReservation();
                throw failure;
            }
            runTurn(granted);
        }

        private void indexDeadline(SessionState state, long deadline) {
            if (state.serials().admissionSealed() || state.deadlineNanos == deadline) return;
            removeDeadline(state);
            if (deadline != Long.MAX_VALUE) {
                state.deadlineNanos = deadline;
                deadlines.computeIfAbsent(deadline, ignored -> new HashSet<>()).add(state);
                minNextDeadlineNanos = Math.min(minNextDeadlineNanos, deadline);
            }
        }

        private void removeDeadline(SessionState state) {
            if (state.deadlineNanos == Long.MAX_VALUE) return;
            var group = deadlines.get(state.deadlineNanos);
            group.remove(state);
            if (group.isEmpty()) {
                deadlines.remove(state.deadlineNanos);
                minNextDeadlineNanos = deadlines.isEmpty() ? Long.MAX_VALUE : deadlines.firstKey();
            }
            state.deadlineNanos = Long.MAX_VALUE;
        }

        private boolean promoteDue(long now) {
            boolean wake = pendingExpiry.isEmpty();
            while (now >= minNextDeadlineNanos && !deadlines.isEmpty()) {
                var group = deadlines.pollFirstEntry();
                minNextDeadlineNanos = deadlines.isEmpty() ? Long.MAX_VALUE : deadlines.firstKey();
                for (var state : group.getValue()) {
                    state.deadlineNanos = Long.MAX_VALUE;
                    if (state.serials().admissionSealed()) continue;
                    long heartbeatRemaining = state.inboundRemainingNanos(now);
                    long idleRemaining = state.idleRemainingNanos(now);
                    if (heartbeatRemaining <= 0 && state.pendingHeartbeat == null) {
                        awaitConfirmation(state, true, now + heartbeatRemaining);
                    }
                    if (idleRemaining <= 0 && state.pendingIdle == null) {
                        awaitConfirmation(state, false, now + idleRemaining);
                    }
                    indexDeadline(state, state.nextDeadline(now));
                }
            }
            return wake && !pendingExpiry.isEmpty();
        }

        private void awaitConfirmation(SessionState state, boolean heartbeat, long deadline) {
            long budget = 64L * activeConnectionCount;
            indexConfirmation(state, heartbeat, deadline, framesAtDeadline(deadline) + budget);
        }

        private void indexConfirmation(
                SessionState state, boolean heartbeat, long deadline, long target) {
            var pending = new PendingExpiry(state, heartbeat, deadline, target);
            if (heartbeat) {
                state.pendingHeartbeat = pending;
            } else {
                state.pendingIdle = pending;
            }
            pendingExpiry.computeIfAbsent(target, ignored -> new HashSet<>()).add(pending);
            updateConfirmationTarget();
        }

        private void updateConfirmationTarget() {
            nextConfirmation = pendingExpiry.isEmpty() ? 0 : pendingExpiry.firstKey();
        }

        private void removePending(SessionState state) {
            removePending(state.pendingHeartbeat);
            removePending(state.pendingIdle);
            removeDeadline(state);
        }

        private void removePending(PendingExpiry pending) {
            if (pending == null) return;
            var group = pendingExpiry.get(pending.targetFrameCount());
            group.remove(pending);
            if (group.isEmpty()) pendingExpiry.remove(pending.targetFrameCount());
            pending.clear();
            updateConfirmationTarget();
        }

        private void resumeLiveness(SessionState state) {
            if (state.livenessTimer != null) {
                state.livenessTimer.cancel(false);
                state.livenessTimer = null;
            }
            scheduleSessionLiveness(state, nanoTime.getAsLong());
        }

        private void confirmExpiry(Long emptyAttemptStart) {
            inStateLane(() -> confirmExpiryOnLane(emptyAttemptStart)).forEach(Runnable::run);
        }

        private List<Runnable> confirmExpiryOnLane(Long emptyAttemptStart) {
            List<Runnable> actions = new ArrayList<>();
            List<SessionState> expired = new ArrayList<>();
            long now = nanoTime.getAsLong();
            var groups = pendingExpiry.entrySet().iterator();
            while (groups.hasNext()) {
                var group = groups.next();
                if (emptyAttemptStart == null && group.getKey() > totalFramesRead) {
                    break;
                }
                var pendingItems = group.getValue().iterator();
                while (pendingItems.hasNext()) {
                    PendingExpiry pending = pendingItems.next();
                    if (emptyAttemptStart != null && pending.deadlineNanos() > emptyAttemptStart) {
                        continue;
                    }
                    pendingItems.remove();
                    SessionState state = pending.state();
                    pending.clear();
                    expired.add(state);
                }
                if (group.getValue().isEmpty()) {
                    groups.remove();
                }
            }
            updateConfirmationTarget();
            for (SessionState state : expired) {
                int reason = state.expiryReason(now);
                if (reason != 0 && sealSessionOnLane(state, now)) {
                    state.cancelLivenessTimer();
                    actions.add(() -> closeExpiredSession(state, reason));
                }
            }
            return actions;
        }

        private long inboundRemainingNanos(long now, long lastActivity, long timeout) {
            if (timeout == 0 || permitResumedNanos == WAITING_FOR_PERMIT) {
                return Long.MAX_VALUE;
            }
            long elapsed = now - lastActivity;
            if (permitResumedNanos != NO_PERMIT_WAIT) {
                elapsed = Math.min(elapsed, now - permitResumedNanos);
            }
            return timeout - elapsed;
        }

        private boolean processReceived(
                ZLinkBackendStreamReceived received,
                ZLinkApplicationJobQueue.Permit permit,
                ZLinkReceiveBatchBudget batch,
                long readAt) {
            long messageBytes = received.header().size() + (long) received.body().size();
            permit.setPayloadBytes(messageBytes);
            batch.record(messageBytes);
            RoutingId routingId = received.routingId().orElse(null);
            if (routingId == null) {
                ZLinkTelemetryOwner.log(
                        flow.telemetryHost(),
                        LOGGER,
                        Level.WARNING,
                        () ->
                                "STREAM packet did not provide a source routing id: "
                                        + streamNode.name(),
                        null);
                return false;
            }
            if (isClosed()) {
                return false;
            }
            try {
                ZLinkStreamHeader header =
                        ZLinkStreamHeaderCodec.decodeOrPlain(received.header().toByteArray());
                var info = received.udpMessageInfo();
                boolean corePrefix = info != null && info.unreliable();
                // A kind 6 packet on a UDP connection is a decode error. With the Core prefix it
                // came
                // over UDP; without it the session judges it once its route is known (see
                // enqueueSessionPacket).
                if (corePrefix) {
                    ZLinkStreamHeaderCodec.rejectUnreliableOnDatagram(header);
                }
                // Binding generation of an unreliable packet: the Core prefix on UDP, the kind 6
                // header elsewhere. Both are judged the same way when the session dispatches.
                int udpGeneration =
                        corePrefix
                                ? info.bindingGeneration()
                                : header.unreliable()
                                        .map(ZLinkStreamHeader.Unreliable::bindingGeneration)
                                        .orElse(-1);
                if (udpGeneration >= 0
                        && (header.kind() != ZLinkStreamMessageKind.SEND
                                || ZLinkStreamAdmissionQueueSupport.ENQUEUE_PACKET.equals(
                                        header.packetName())
                                || authenticationAdmission.matchesPacketName(
                                        header.packetName()))) {
                    ZLinkRuntimeMetrics.recordUnreliableStreamDrop("invalid_kind");
                    return false;
                }
                long maxMessageSize = streamNode.socketConfig().maxMessageSize();
                if (maxMessageSize > 0 && messageBytes > maxMessageSize) {
                    throw new ZLinkStreamMessageTooLargeException(
                            "STREAM packet exceeds MaxMessageSize");
                }
                try (var ignored =
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                                .enter(permit)) {
                    dispatchToSession(
                                    streamNode,
                                    routingId,
                                    header,
                                    received.body(),
                                    udpGeneration,
                                    readAt)
                            .whenComplete((ignoredResult, error) -> received.close());
                } finally {
                    permit.abandonReservation();
                }
                return true;
            } catch (RuntimeException | Error failure) {
                isolatePeer(routingId, failure);
                return false;
            }
        }

        private void isolatePeer(RoutingId routingId, Throwable failure) {
            boolean messageTooLarge = failure instanceof ZLinkStreamMessageTooLargeException;
            String reason = messageTooLarge ? "EMSGSIZE" : "malformed STREAM frame";
            SessionState session = sealSessionAdmission(streamNode, routingId);
            if (session != null) logSessionEnd(session, "protocol", reason);
            try {
                sendSessionClosing(
                        stream, routingId, ZLinkSessionClosingControl.PROTOCOL_ERROR, reason);
            } catch (RuntimeException sendFailure) {
                ZLinkTelemetryOwner.log(
                        flow.telemetryHost(),
                        LOGGER,
                        Level.FINE,
                        () ->
                                "STREAM protocol-error notification send failed: "
                                        + streamNode.name()
                                        + ":"
                                        + routingId,
                        sendFailure);
            }
            try {
                stream.disconnectPeer(routingId);
            } catch (RuntimeException disconnectFailure) {
                ZLinkTelemetryOwner.log(
                        flow.telemetryHost(),
                        LOGGER,
                        Level.FINE,
                        () ->
                                "STREAM protocol-error disconnect failed: "
                                        + streamNode.name()
                                        + ":"
                                        + routingId,
                        disconnectFailure);
            }
            if (session != null) {
                recordSessionClosed(session, "protocol_error");
                try {
                    disconnectSession(
                            session,
                            () ->
                                    transportErrorDisconnectSessionStage(
                                            session,
                                            new ZLinkStreamError(
                                                    ZLinkStreamSessionError.TRANSPORT_ERROR,
                                                    reason)));
                } catch (RuntimeException enqueueFailure) {
                    ZLinkTelemetryOwner.log(
                            flow.telemetryHost(),
                            LOGGER,
                            Level.FINE,
                            () ->
                                    "STREAM protocol-error session cleanup failed: "
                                            + streamNode.name()
                                            + ":"
                                            + routingId,
                            enqueueFailure);
                }
            }
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () ->
                            "STREAM peer isolated after "
                                    + reason
                                    + ": "
                                    + streamNode.name()
                                    + ":"
                                    + routingId,
                    failure);
        }

        private boolean isClosed() {
            return closed;
        }
    }

    private record PendingExpiry(
            SessionState state, boolean heartbeat, long deadlineNanos, long targetFrameCount) {
        void clear() {
            if (heartbeat) {
                state.pendingHeartbeat = null;
            } else {
                state.pendingIdle = null;
            }
        }
    }

    CompletionStage<Void> dispatchToSession(
            StreamNodeRegistration streamNode,
            RoutingId routingId,
            ZLinkStreamHeader streamHeader,
            Message payload) {
        return dispatchToSession(
                streamNode, routingId, streamHeader, payload, -1, nanoTime.getAsLong());
    }

    private CompletionStage<Void> dispatchToSession(
            StreamNodeRegistration streamNode,
            RoutingId routingId,
            ZLinkStreamHeader streamHeader,
            Message payload,
            int udpGeneration,
            long readAt) {
        if (forcedStop.isDone()) return forcedStop;
        ZLinkBackendStreamSocket stream = receiveLoops.get(streamNode.name()).stream;
        //  Spec 27 §4: at Off the inbound flow pair is neither read into a flow
        //  context nor copied forward; at every other level the ingress installs
        //  the inbound pair or starts a new flow.
        ZLinkFlowContext.State capturedFlow = null;
        if (streamHeader.kind() != ZLinkStreamMessageKind.CONTROL) {
            if (flow.captureEnabled()) {
                if (streamHeader.flowId().isPresent()
                        && !ZLinkFlowContext.isValidFlowId(streamHeader.flowId().orElseThrow())) {
                    throw new IllegalArgumentException("STREAM header flow id must be UUIDv7");
                }
                ZLinkFlowContext.State receivedFlow =
                        streamHeader.flowId().isPresent()
                                ? new ZLinkFlowContext.State(
                                        streamHeader.flowId().orElseThrow(),
                                        streamHeader.flowOrigin().orElseThrow(),
                                        null)
                                : ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
                capturedFlow =
                        new ZLinkFlowContext.State(
                                receivedFlow.flowId(), receivedFlow.origin(), routingId.toHex());
                if (streamHeader.flowId().isEmpty()) {
                    streamHeader =
                            streamHeader.withFlow(capturedFlow.flowId(), capturedFlow.origin());
                }
            } else if (streamHeader.flowId().isPresent()) {
                //  Off drops the inbound pair so no downstream consumer
                //  (dispatch state, reply headers, relays) copies it forward.
                streamHeader = streamHeader.withFlow(null, null);
            }
        }
        final ZLinkStreamHeader dispatchHeader = streamHeader;
        final var dispatchFlow = capturedFlow;
        boolean control = dispatchHeader.kind() == ZLinkStreamMessageKind.CONTROL;
        if (!control && !draining)
            traceStreamPhase(
                    dispatchHeader, capturedFlow, routingId, ZLinkMessageFlowOutcome.RECEIVED);
        PacketAdmission target =
                inStateLane(
                        () -> {
                            var current = findSessionState(streamNode.name(), routingId);
                            if (current != null && (control || !current.flushingAdmission)) {
                                current.markInboundReceived(nanoTime.getAsLong(), !control);
                                return current;
                            }
                            if (control || draining || forcedStop.isDone()) return null;
                            return queueUntilReady(
                                    streamNode,
                                    stream,
                                    routingId,
                                    dispatchHeader,
                                    dispatchFlow,
                                    payload,
                                    udpGeneration,
                                    readAt);
                        });
        if (target instanceof WaitingPacket packet) return packet.completion;
        SessionState receivedState = (SessionState) target;
        if (dispatchHeader.kind() == ZLinkStreamMessageKind.CONTROL) {
            dispatchControl(streamNode, stream, routingId, dispatchHeader, payload);
            return CompletableFuture.completedFuture(null);
        }
        if (draining) {
            // Registered sessions are notified by the session drain.
            if (receivedState == null && sessionShutdown == null && !forcedStop.isDone()) {
                sendSessionClosing(stream, routingId);
            }
            return CompletableFuture.completedFuture(null);
        }
        if (receivedState != null && receivedState.replacementClosing()) {
            sendSessionClosing(stream, routingId);
            return CompletableFuture.completedFuture(null);
        }
        if (receivedState == null) return CompletableFuture.completedFuture(null);
        return deliverToSession(
                streamNode,
                stream,
                routingId,
                dispatchHeader,
                capturedFlow,
                payload,
                receivedState,
                udpGeneration);
    }

    // awaitTurn runs on the receiver. Only this packet can hand off its ambient permit.
    private WaitingPacket queueUntilReady(
            StreamNodeRegistration node,
            ZLinkBackendStreamSocket stream,
            RoutingId rid,
            ZLinkStreamHeader header,
            ZLinkFlowContext.State capturedFlow,
            Message payload,
            int generation,
            long readAt) {
        var admission = ledger(node).peers.computeIfAbsent(rid, ignored -> new SessionAdmission());
        if (admission.state == AdmissionState.RETIRED
                || admission.state == AdmissionState.REJECTING) return null;
        if (admission.state == AdmissionState.WAITING && admission.timer == null) {
            long timeout = TimeUnit.NANOSECONDS.convert(node.heartbeatTimeout());
            admission.timer =
                    livenessExecutor.schedule(
                            () -> confirmReady(node, stream, rid, admission),
                            Math.max(0, timeout - (nanoTime.getAsLong() - readAt)),
                            TimeUnit.NANOSECONDS);
        }
        if (admission.packets == null) admission.packets = new ArrayList<>();
        var packet =
                new WaitingPacket(
                        header,
                        capturedFlow,
                        payload,
                        generation,
                        ZLinkApplicationJobContext.transferToQueuedJob(),
                        new CompletableFuture<>());
        admission.packets.add(packet);
        return packet;
    }

    private CompletionStage<Void> deliverToSession(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader dispatchHeader,
            ZLinkFlowContext.State capturedFlow,
            Message payload,
            SessionState receivedState,
            int udpGeneration) {
        final ZLinkFlowContext.State dispatchFlow = capturedFlow;
        var queue = admissionQueue;
        if (queue != null
                && dispatchHeader.kind() == ZLinkStreamMessageKind.REQUEST
                && ZLinkStreamAdmissionQueueSupport.ENQUEUE_PACKET.equals(
                        dispatchHeader.packetName())) {
            return admitEnqueue(
                    queue,
                    stream,
                    streamNode,
                    routingId,
                    dispatchHeader,
                    capturedFlow,
                    receivedState);
        }
        ZLinkStreamAuthenticationAdmission.Lease lease = null;
        boolean ticketed = false;
        if (authenticationAdmission.appliesTo(dispatchHeader)) {
            if (queue != null) {
                // One ticket check before the stage-one decision and the handler (§3.5.2).
                if (!queue.ticketAccepted(
                        streamNode.name(),
                        routingId.toBytes(),
                        dispatchHeader
                                .metadata()
                                .get(ZLinkStreamAdmissionQueueSupport.TICKET_METADATA))) {
                    return rejectAuthentication(
                            stream,
                            routingId,
                            dispatchHeader,
                            capturedFlow,
                            ZLinkStreamAdmissionQueueSupport.QUEUE_REQUIRED,
                            "Admission queue ticket is required.");
                }
                ticketed = true;
            }
            lease = authenticationAdmission.tryAdmit();
            if (lease == null) {
                return rejectAuthenticationAdmission(
                        stream, routingId, dispatchHeader, capturedFlow);
            }
            if (queue != null && queue.hasGlobalLimit()) {
                var admitted = lease;
                var decision = queue.acquirePermit(streamNode.name(), routingId.toBytes());
                var ownership = ZLinkApplicationJobContext.transferToQueuedJob();
                return decision.thenCompose(
                                outcome -> {
                                    if (outcome
                                            instanceof ZLinkAdmissionQueueNode.Granted granted) {
                                        queue.ticketUsed(streamNode.name(), routingId.toBytes());
                                        try (var scope =
                                                ZLinkApplicationJobContext.enterQueued(ownership)) {
                                            return dispatchAdmitted(
                                                    streamNode,
                                                    stream,
                                                    routingId,
                                                    dispatchHeader,
                                                    dispatchFlow,
                                                    payload,
                                                    receivedState,
                                                    admitted,
                                                    granted.permitId(),
                                                    udpGeneration);
                                        }
                                    }
                                    admitted.finish(ZLinkTerminalWinner.Cause.CANCELLATION);
                                    boolean denied =
                                            outcome instanceof ZLinkAdmissionQueueNode.Denied;
                                    return rejectAuthentication(
                                            stream,
                                            routingId,
                                            dispatchHeader,
                                            dispatchFlow,
                                            denied
                                                    ? ZLinkStreamAdmissionQueueSupport
                                                            .QUEUE_REQUIRED
                                                    : Map.of(),
                                            denied
                                                    ? "Admission queue permit is required."
                                                    : "Admission queue is unavailable.");
                                })
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (ownership != null) ownership.close();
                                });
            }
        }
        if (ticketed) {
            queue.ticketUsed(streamNode.name(), routingId.toBytes());
        }
        return dispatchAdmitted(
                streamNode,
                stream,
                routingId,
                dispatchHeader,
                capturedFlow,
                payload,
                receivedState,
                lease,
                0,
                udpGeneration);
    }

    private CompletionStage<Void> dispatchAdmitted(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader dispatchHeader,
            ZLinkFlowContext.State capturedFlow,
            Message payload,
            SessionState receivedState,
            ZLinkStreamAuthenticationAdmission.Lease lease,
            long permitId,
            int udpGeneration) {
        var queue = admissionQueue;
        Runnable releasePermit = queue == null ? () -> {} : () -> queue.releasePermit(permitId);
        ZLinkStreamSessionContextState authenticationContext = null;
        try {
            var state = receivedState;
            var context = state.context();
            if (lease != null) {
                context.trackAuthenticationRequest(dispatchHeader, lease);
                authenticationContext = context;
            }
            var completion =
                    enqueueSessionPacket(
                            state, dispatchHeader, capturedFlow, payload, lease, udpGeneration);
            if (lease == null) {
                return completion;
            }
            return completion.whenComplete(
                    (ignored, error) -> {
                        context.finishAuthenticationRequest(
                                dispatchHeader,
                                error == null
                                        ? ZLinkTerminalWinner.Cause.RESPONSE
                                        : ZLinkTerminalWinner.Cause.FAILURE);
                        // The permit is held until the handler ends (§3.5.3).
                        releasePermit.run();
                    });
        } catch (RuntimeException | Error failure) {
            releasePermit.run();
            if (lease != null) {
                if (authenticationContext == null) {
                    lease.finish(ZLinkTerminalWinner.Cause.FAILURE);
                } else {
                    authenticationContext.finishAuthenticationRequest(
                            dispatchHeader, ZLinkTerminalWinner.Cause.FAILURE);
                }
            }
            throw failure;
        }
    }

    private CompletionStage<Void> rejectAuthenticationAdmission(
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader header,
            ZLinkFlowContext.State incomingFlow) {
        return rejectAuthentication(
                stream,
                routingId,
                header,
                incomingFlow,
                authenticationAdmission.retryMetadata(),
                "Authentication admission is full.");
    }

    /** Answers an authentication request with {@code unavailable} and the given metadata. */
    private CompletionStage<Void> rejectAuthentication(
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader header,
            ZLinkFlowContext.State incomingFlow,
            Map<String, String> metadata,
            String message) {
        var error = new ZLinkFrameworkException(ZLinkFrameworkErrorKind.UNAVAILABLE, message);
        ZLinkStreamSessionContextState.traceDispatchError(
                flow, routingId, header, error, ZLinkDispatchErrorReason.BACKPRESSURE);
        ZLinkStreamHeader reply = ZLinkStreamHeader.errorResponse(header, metadata);
        Message errorBody = Message.from(ZLinkStreamErrorPayload.encode(error));
        try (ZLinkFlowContext.Scope ignored =
                incomingFlow == null ? () -> {} : ZLinkFlowContext.enter(incomingFlow)) {
            return stream.replyAsync(routingId, reply, List.of(errorBody))
                    .whenComplete((result, failure) -> errorBody.close());
        } catch (RuntimeException failure) {
            errorBody.close();
            return CompletableFuture.failedFuture(failure);
        } catch (Error failure) {
            errorBody.close();
            throw failure;
        }
    }

    /** Handles the reserved {@code $zlink.admission.enqueue} request (§3.4). */
    private CompletionStage<Void> admitEnqueue(
            ZLinkAdmissionQueueNode queue,
            ZLinkBackendStreamSocket stream,
            StreamNodeRegistration streamNode,
            RoutingId routingId,
            ZLinkStreamHeader header,
            ZLinkFlowContext.State incomingFlow,
            SessionState session) {
        CompletionStage<ZLinkAdmissionQueueMessages.EnqueueReply> call;
        try {
            call =
                    queue.enqueue(
                            streamNode.name(), routingId.toBytes(), session.routeClosing::isDone);
        } catch (RuntimeException failure) {
            call = CompletableFuture.failedFuture(failure);
        }
        return call.handle(
                        (reply, failure) -> {
                            if (failure != null || reply == null) {
                                return rejectAuthentication(
                                        stream,
                                        routingId,
                                        header,
                                        incomingFlow,
                                        Map.of(),
                                        "Admission queue is unavailable.");
                            }
                            Message body =
                                    Message.from(
                                            ZLinkStreamAdmissionQueueSupport.enqueueResponseBody(
                                                    reply));
                            try (ZLinkFlowContext.Scope ignored =
                                    incomingFlow == null
                                            ? () -> {}
                                            : ZLinkFlowContext.enter(incomingFlow)) {
                                return stream.replyAsync(
                                                routingId,
                                                ZLinkStreamAdmissionQueueSupport
                                                        .enqueueResponseHeader(header),
                                                List.of(body))
                                        .whenComplete((result, error) -> body.close());
                            } catch (RuntimeException | Error error) {
                                body.close();
                                throw error;
                            }
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Void> enqueueSessionPacket(
            SessionState state,
            ZLinkStreamHeader dispatchHeader,
            ZLinkFlowContext.State incomingFlow,
            Message payload,
            ZLinkStreamAuthenticationAdmission.Lease lease,
            int udpGeneration) {
        RoutingId routingId = state.routingId();
        byte[] wirePayload = payload.toByteArray();
        Supplier<ZLinkMessage> sessionPayload;
        if (udpGeneration < 0) {
            ZLinkMessage decoded = decodeSessionPayload(dispatchHeader, wirePayload);
            sessionPayload = () -> decoded;
        } else {
            // A stale UDP packet must be discarded before its body is decoded.
            sessionPayload =
                    () -> {
                        try {
                            return decodeSessionPayload(dispatchHeader, wirePayload);
                        } catch (RuntimeException failure) {
                            throw new UnreliablePayloadDecodeFailure(failure);
                        }
                    };
        }
        CompletionStage<Void> completion =
                state.serials()
                        .executeApplication(
                                () -> {
                                    if (forcedStop.isDone()) return forcedStop;
                                    traceStreamPhase(
                                            dispatchHeader,
                                            incomingFlow,
                                            routingId,
                                            ZLinkMessageFlowOutcome.ADMITTED);
                                    try (ZLinkFlowContext.Scope ignored =
                                            incomingFlow == null
                                                    ? () -> {}
                                                    : ZLinkFlowContext.enter(incomingFlow)) {
                                        return executeHandler(
                                                () -> {
                                                    if (lease != null && lease.isTerminal()) {
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    }
                                                    if (dispatchHeader.unreliable().isPresent()
                                                            && state.reader
                                                                            .stream
                                                                            .route(routingId)
                                                                            .orElse(null)
                                                                    == ZLinkStreamRoute.DATAGRAM) {
                                                        // Kind 6 without the Core prefix on a UDP
                                                        // connection
                                                        // (spec 5.1): a decode error closing the
                                                        // connection.
                                                        try {
                                                            ZLinkStreamHeaderCodec
                                                                    .rejectUnreliableOnDatagram(
                                                                            dispatchHeader);
                                                        } catch (RuntimeException decodeError) {
                                                            state.reader.isolatePeer(
                                                                    routingId, decodeError);
                                                            return CompletableFuture
                                                                    .completedFuture(null);
                                                        }
                                                    }
                                                    traceStreamPhase(
                                                            dispatchHeader,
                                                            incomingFlow,
                                                            routingId,
                                                            ZLinkMessageFlowOutcome.DISPATCHED);
                                                    return state.context()
                                                            .dispatchStage(
                                                                    dispatchHeader,
                                                                    sessionPayload,
                                                                    state.session(),
                                                                    lease != null,
                                                                    udpGeneration);
                                                });
                                    }
                                });
        return completion.whenComplete(
                (ignored, failure) -> {
                    Throwable cause =
                            failure instanceof java.util.concurrent.CompletionException
                                    ? failure.getCause()
                                    : failure;
                    if (cause instanceof UnreliablePayloadDecodeFailure malformed) {
                        state.reader.isolatePeer(routingId, malformed.getCause());
                    }
                    if (failure != null && forcedStop.isDone()) {
                        state.context().traceShutdown(dispatchHeader, failure);
                    }
                });
    }

    private ZLinkMessage decodeSessionPayload(ZLinkStreamHeader header, byte[] wirePayload) {
        try (Message decoded =
                Message.from(
                        ZLinkStreamPayloadCodec.decode(header, wirePayload, compressionCodec))) {
            return ZLinkReceivedPayload.fromEncoded(
                    ZLinkMessagePayloads.encoded(decoded),
                    ZLinkCodecRegistration.serializerForReceivedStreamCodec(
                            serializer, header.codec()),
                    header.codec() == ZLinkStreamCodec.RAW
                            ? null
                            : registration
                                    .codecs()
                                    .contentTypeForReceivedStreamCodec(header.codec()));
        }
    }

    private static final class UnreliablePayloadDecodeFailure extends RuntimeException {
        private UnreliablePayloadDecodeFailure(RuntimeException cause) {
            super(cause);
        }
    }

    private void traceStreamPhase(
            ZLinkStreamHeader header,
            ZLinkFlowContext.State incomingFlow,
            RoutingId routingId,
            ZLinkMessageFlowOutcome phase) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(phase);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                                phase,
                                ZLinkDispatchErrorSurface.STREAM_SESSION,
                                header.requestSequence().isPresent()
                                        ? ZLinkDispatchMessageKind.REQUEST
                                        : ZLinkDispatchMessageKind.SEND,
                                header.packetName(),
                                null,
                                null,
                                ZLinkStreamCorrelations.forTrace(header),
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                incomingFlow == null ? null : incomingFlow.flowId(),
                                incomingFlow == null ? null : incomingFlow.origin())
                        .withStreamSessionId(routingId.toHex()));
    }

    private void dispatchControl(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader header,
            Message payload) {
        String packetName = header.packetName();
        if (ZLinkStreamHeader.HEARTBEAT_PING.packetName().equals(packetName)) {
            if (payload.size() != 0) {
                logIgnoredControl(packetName, payload.size(), routingId);
            }
            sendStreamFrameAsync(
                    stream,
                    routingId,
                    ZLinkStreamHeader.HEARTBEAT_PONG,
                    Message.allocate(0),
                    "STREAM heartbeat pong was not admitted by the transport: ");
            return;
        }
        if (ZLinkStreamHeader.HEARTBEAT_PONG.packetName().equals(packetName)) {
            if (payload.size() != 0) {
                logIgnoredControl(packetName, payload.size(), routingId);
            }
            return;
        }
        if (ZLinkStreamActorControl.BOUND.equals(packetName)
                || ZLinkStreamActorControl.UNBOUND.equals(packetName)
                || ZLinkStreamActorControl.GENERATION.equals(packetName)) {
            throw new IllegalArgumentException(
                    "unexpected STREAM actor control packet: " + packetName);
        }
        if (packetName.startsWith("$zlink.")) {
            logIgnoredControl(packetName, payload.size(), routingId);
            return;
        }
        throw new IllegalArgumentException("unknown STREAM control packet: " + packetName);
    }

    private void logIgnoredControl(String name, int payloadLength, RoutingId routingId) {
        ZLinkTelemetryOwner.log(
                flow.telemetryHost(),
                LOGGER,
                Level.FINE,
                () ->
                        "Ignored STREAM control name="
                                + name
                                + " payloadBytes="
                                + payloadLength
                                + " peerSessionRid="
                                + routingId,
                null);
    }

    private boolean sealSessionOnLane(SessionState state) {
        return sealSessionOnLane(state, nanoTime.getAsLong());
    }

    private boolean sealSessionOnLane(SessionState state, long now) {
        if (!state.serials().sealAdmission()) return false;
        boolean wake = state.reader.promoteDue(now);
        state.reader.removePending(state);
        state.reader.activeConnectionCount--;
        if (wake && state.reader.nextConfirmation != 0) state.stream().wakeReceive();
        if (state.actorRuntime() != null) state.actorRuntime().retireBoundSessionPushes();
        if (!state.routeEstablished) state.serials().discardPending();
        state.routeClosing.complete(null);
        return true;
    }

    private SessionState sealSessionAdmission(
            StreamNodeRegistration streamNode, RoutingId routingId) {
        var packets = new ArrayList<WaitingPacket>();
        var result =
                inStateLane(
                        () -> {
                            ledger(streamNode).disconnect(routingId, packets);
                            return sealSessionAdmissionOnLane(streamNode, routingId);
                        });
        packets.forEach(WaitingPacket::discard);
        return result;
    }

    private SessionState sealSessionAdmissionOnLane(
            StreamNodeRegistration streamNode, RoutingId routingId) {
        SessionState state = findSessionState(streamNode.name(), routingId);
        // Keep the Session registered while its terminal callback is pending. Packet receive
        // then observes this queue's closed admission instead of constructing a second Session.
        if (state == null || !sealSessionOnLane(state)) return null;
        state.cancelLivenessTimer();
        return state;
    }

    private void reportTransportError(
            StreamNodeRegistration streamNode,
            RoutingId routingId,
            MonitorEventType event,
            int nativeCode,
            String message) {
        if (forcedStop.isDone()) return;
        if (event == MonitorEventType.CONNECTION_READY) {
            connectionReady(streamNode, receiveLoops.get(streamNode.name()).stream, routingId);
            return;
        }
        SessionState state = sealSessionAdmission(streamNode, routingId);
        var endedQueue = admissionQueue;
        if (endedQueue != null) {
            endedQueue.sessionEnded(streamNode.name(), routingId.toBytes());
        }
        if (state == null) {
            return;
        }
        int observedCode = nativeCode;
        Optional<ZLinkDisconnectReason> disconnectReason = Optional.empty();
        if (event == MonitorEventType.DISCONNECTED) {
            disconnectReason = Optional.of(normalizeDisconnectReason(nativeCode));
            // DISCONNECTED carries a reason, not an errno. Preserve the existing close metric.
            nativeCode = 0;
        }
        logSessionEnd(
                state,
                "transport",
                event
                        + " code="
                        + observedCode
                        + " disconnectReason="
                        + disconnectReason.map(Enum::name).orElse("unknown")
                        + " message="
                        + message);
        recordSessionClosed(state, nativeCode == 0 ? "transport_error" : "protocol_error");
        ZLinkStreamError error =
                new ZLinkStreamError(
                        ZLinkStreamSessionError.TRANSPORT_ERROR, message, disconnectReason);
        disconnectSession(state, () -> transportErrorDisconnectSessionStage(state, error));
    }

    static ZLinkDisconnectReason normalizeDisconnectReason(int reasonValue) {
        for (ZLinkDisconnectReason reason : ZLinkDisconnectReason.values()) {
            if (reason.value() == reasonValue) {
                return reason;
            }
        }
        return ZLinkDisconnectReason.UNKNOWN;
    }

    private SessionAdmissionLedger ledger(StreamNodeRegistration node) {
        return sessionAdmissions.computeIfAbsent(
                node.name(), ignored -> new SessionAdmissionLedger());
    }

    private sealed interface PacketAdmission permits WaitingPacket, SessionState {}

    private record WaitingPacket(
            ZLinkStreamHeader header,
            ZLinkFlowContext.State flow,
            Message payload,
            int generation,
            ZLinkApplicationJobContext.QueuedOwnership ownership,
            CompletableFuture<Void> completion)
            implements PacketAdmission {
        void discard() {
            if (ownership != null) ownership.close();
            completion.complete(null);
        }
    }

    private void deliverPacket(
            StreamNodeRegistration node,
            ZLinkBackendStreamSocket stream,
            RoutingId rid,
            SessionState session,
            WaitingPacket packet) {
        try (var ownership = packet.ownership;
                var scope = ZLinkApplicationJobContext.enterQueued(ownership)) {
            deliverToSession(
                            node,
                            stream,
                            rid,
                            packet.header,
                            packet.flow,
                            packet.payload,
                            session,
                            packet.generation)
                    .whenComplete(
                            (ignored, error) -> {
                                if (error == null) packet.completion.complete(null);
                                else packet.completion.completeExceptionally(error);
                            });
        } catch (RuntimeException failure) {
            packet.completion.completeExceptionally(failure);
        }
    }

    private void confirmReady(
            StreamNodeRegistration node,
            ZLinkBackendStreamSocket stream,
            RoutingId rid,
            SessionAdmission admission) {
        long started = nanoTime.getAsLong();
        long limit = TimeUnit.NANOSECONDS.convert(node.heartbeatTimeout());
        CompletionStage<Void> confirmation;
        try {
            confirmation =
                    stream.drainMonitor(
                            rid,
                            () ->
                                    !draining
                                            && admission.state == AdmissionState.WAITING
                                            && nanoTime.getAsLong() - started < limit);
        } catch (RuntimeException failure) {
            confirmation = CompletableFuture.failedFuture(failure);
        }
        confirmation.whenComplete(
                (ignored, failure) -> {
                    if (draining || forcedStop.isDone()) return;
                    if (failure != null)
                        ZLinkTelemetryOwner.log(
                                flow.telemetryHost(),
                                LOGGER,
                                Level.WARNING,
                                () -> "STREAM monitor receive failed",
                                failure);
                    settleReady(
                            node, stream, rid, admission, failure == null ? null : started + limit);
                });
    }

    private void settleReady(
            StreamNodeRegistration node,
            ZLinkBackendStreamSocket stream,
            RoutingId rid,
            SessionAdmission admission,
            Long retryDeadline) {
        var packets =
                inStateLane(
                        () -> {
                            var ledger = ledger(node);
                            if (draining
                                    || ledger.peers.get(rid) != admission
                                    || admission.state != AdmissionState.WAITING) return null;
                            // The regular monitor can still deliver Ready after a read
                            // failure. Keep the original limit and cancel on admission.
                            long remaining =
                                    retryDeadline == null
                                            ? 0
                                            : retryDeadline - nanoTime.getAsLong();
                            if (remaining > 0) {
                                admission.timer =
                                        livenessExecutor.schedule(
                                                () ->
                                                        settleReady(
                                                                node, stream, rid, admission, null),
                                                remaining,
                                                TimeUnit.NANOSECONDS);
                                return null;
                            }
                            ledger.retain(rid, admission);
                            return admission.takePackets();
                        });
        if (packets == null) return;
        packets.forEach(WaitingPacket::discard);
        ZLinkRuntimeMetrics.increment(
                ZLinkRuntimeMetrics.Metric.STREAM_CONNECTIONS_CLOSED.metricName(),
                Map.of(
                        ZLinkRuntimeMetrics.Tag.TRANSPORT.wire(),
                        node.metricTags().get(ZLinkRuntimeMetrics.Tag.TRANSPORT.wire()),
                        ZLinkRuntimeMetrics.Tag.CLOSE_REASON.wire(),
                        "heartbeat_timeout"));
        try {
            stream.disconnectPeer(rid);
        } catch (RuntimeException error) {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.FINE,
                    () -> "STREAM disconnect failed: " + rid,
                    error);
        }
    }

    private void connectionReady(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId) {
        var admission =
                inStateLane(
                        () -> {
                            if (draining || findSessionState(streamNode.name(), routingId) != null)
                                return null;
                            return ledger(streamNode).begin(routingId);
                        });
        if (admission == null) return;
        SessionState state;
        try {
            state = createSessionState(streamNode, stream, routingId);
        } catch (RuntimeException | Error failure) {
            var packets =
                    inStateLane(
                            () -> {
                                if (draining || !ledger(streamNode).reject(routingId, admission))
                                    return null;
                                return admission.takePackets();
                            });
            if (packets == null
                    || admission.state == AdmissionState.RETIRED
                    || stream.disconnectPending(routingId)) {
                if (packets != null) packets.forEach(WaitingPacket::discard);
                reportFailedSessionCreation(streamNode, stream, routingId, null, failure);
            } else {
                var first = packets.isEmpty() ? null : packets.getFirst().header;
                packets.forEach(WaitingPacket::discard);
                closeFailedSessionCreation(
                        streamNode, stream, routingId, admission, first, failure);
            }
            return;
        }
        SessionState published =
                inStateLane(
                        () -> {
                            var ledger = sessionAdmissions.get(streamNode.name());
                            if (draining || !ledger.isCreating(routingId, admission)) return null;
                            state.flushingAdmission = admission.packets != null;
                            if (!state.flushingAdmission) ledger.peers.remove(routingId);
                            boolean wake = state.reader.promoteDue(nanoTime.getAsLong());
                            sessions.computeIfAbsent(streamNode.name(), ignored -> new HashMap<>())
                                    .put(routingId, state);
                            state.reader.activeConnectionCount++;
                            if (wake) state.stream().wakeReceive();
                            ZLinkRuntimeMetrics.add(
                                    ZLinkRuntimeMetrics.Metric.STREAM_CONNECTIONS_ACTIVE
                                            .metricName(),
                                    1,
                                    state.metricTags);
                            ZLinkRuntimeMetrics.increment(
                                    ZLinkRuntimeMetrics.Metric.STREAM_CONNECTIONS_OPENED
                                            .metricName(),
                                    state.metricTags);
                            dispatchConnected(state);
                            scheduleSessionLiveness(state, nanoTime.getAsLong());
                            return state;
                        });
        if (published == null) {
            state.context().closeReplyRetries();
        }
        if (published == null || !state.flushingAdmission) return;
        while (true) {
            var batch =
                    inStateLane(
                            () -> {
                                var ledger = ledger(streamNode);
                                if (draining || !ledger.isCreating(routingId, admission))
                                    return null;
                                if (admission.packets == null) {
                                    ledger.peers.remove(routingId);
                                    state.flushingAdmission = false;
                                    return null;
                                }
                                state.markInboundReceived(nanoTime.getAsLong(), true);
                                return admission.takePackets();
                            });
            if (batch == null) return;
            for (var packet : batch) {
                if (draining || admission.state == AdmissionState.RETIRED) packet.discard();
                else deliverPacket(streamNode, stream, routingId, state, packet);
            }
        }
    }

    private enum AdmissionState {
        WAITING,
        CREATING,
        REJECTING,
        RETIRED
    }

    private static final class SessionAdmission {
        volatile AdmissionState state = AdmissionState.WAITING;
        ScheduledFuture<?> timer;
        List<WaitingPacket> packets;

        List<WaitingPacket> takePackets() {
            var result = packets;
            packets = null;
            return result == null ? List.of() : result;
        }

        void cancelTimer() {
            if (timer != null) timer.cancel(false);
            timer = null;
        }
    }

    private static final class SessionAdmissionLedger {
        private final Map<RoutingId, SessionAdmission> peers = new HashMap<>();
        private final ArrayDeque<RoutingId> retired = new ArrayDeque<>();

        SessionAdmission begin(RoutingId routingId) {
            var admission = peers.computeIfAbsent(routingId, ignored -> new SessionAdmission());
            if (admission.state != AdmissionState.WAITING) return null;
            admission.cancelTimer();
            admission.state = AdmissionState.CREATING;
            return admission;
        }

        private boolean isCreating(RoutingId routingId, SessionAdmission admission) {
            return peers.get(routingId) == admission && admission.state == AdmissionState.CREATING;
        }

        boolean reject(RoutingId routingId, SessionAdmission admission) {
            if (!isCreating(routingId, admission)) return false;
            admission.state = AdmissionState.REJECTING;
            return true;
        }

        void disconnect(RoutingId routingId, List<WaitingPacket> packets) {
            var admission = peers.computeIfAbsent(routingId, ignored -> new SessionAdmission());
            if (admission.state == AdmissionState.RETIRED) return;
            admission.cancelTimer();
            packets.addAll(admission.takePackets());
            retain(routingId, admission);
        }

        void retireRejection(RoutingId routingId, SessionAdmission admission) {
            if (peers.get(routingId) == admission && admission.state == AdmissionState.REJECTING) {
                retain(routingId, admission);
            }
        }

        private void retain(RoutingId routingId, SessionAdmission admission) {
            // Complete packets already accepted by Core can arrive after the disconnect event.
            admission.state = AdmissionState.RETIRED;
            retired.addLast(routingId);
            if (retired.size() > RETIRED_SESSION_ADMISSION_LIMIT)
                peers.remove(retired.removeFirst());
        }
    }

    private void closeFailedSessionCreation(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            SessionAdmission admission,
            ZLinkStreamHeader packet,
            Throwable failure) {
        CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                reportFailedSessionCreation(
                                        streamNode, stream, routingId, packet, failure))
                .whenComplete(
                        (ignored, reportFailure) -> {
                            if (reportFailure != null) {
                                ZLinkTelemetryOwner.log(
                                        flow.telemetryHost(),
                                        LOGGER,
                                        Level.FINE,
                                        () -> "STREAM session creation reporting failed",
                                        reportFailure);
                            }
                        })
                .handle(
                        (ignored, reportFailure) ->
                                admission.state == AdmissionState.RETIRED
                                                || stream.disconnectPending(routingId)
                                        ? CompletableFuture.<Void>completedFuture(null)
                                        : sendSessionClosing(
                                                stream,
                                                routingId,
                                                ZLinkSessionClosingControl.TRANSPORT_ERROR,
                                                SESSION_CREATION_FAILED))
                .thenCompose(Function.identity())
                .whenComplete(
                        (ignored, closeFailure) -> {
                            if (admission.state == AdmissionState.RETIRED
                                    || stream.disconnectPending(routingId)) return;
                            try {
                                stream.disconnectPeer(routingId);
                            } catch (RuntimeException disconnectFailure) {
                                ZLinkTelemetryOwner.log(
                                        flow.telemetryHost(),
                                        LOGGER,
                                        Level.FINE,
                                        () ->
                                                "STREAM session creation disconnect failed: "
                                                        + routingId,
                                        disconnectFailure);
                            }
                            if (!forcedStop.isDone()) {
                                inStateLane(
                                        () -> {
                                            sessionAdmissions
                                                    .get(streamNode.name())
                                                    .retireRejection(routingId, admission);
                                            return null;
                                        });
                            }
                        });
    }

    private CompletionStage<Void> reportFailedSessionCreation(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader packet,
            Throwable failure) {
        Throwable applicationFailure = ZLinkHandlerActivator.constructionCause(failure);
        ZLinkTelemetryOwner.log(
                flow.telemetryHost(),
                LOGGER,
                Level.SEVERE,
                () ->
                        SESSION_CREATION_FAILED
                                + " node="
                                + streamNode.name()
                                + " type="
                                + streamNode.sessionType().getName()
                                + " peer="
                                + routingId
                                + " exception="
                                + applicationFailure,
                applicationFailure);

        if (packet == null) return CompletableFuture.completedFuture(null);
        ZLinkStreamSessionContextState.traceDispatchError(
                flow,
                routingId,
                packet,
                applicationFailure,
                ZLinkDispatchErrorReason.SESSION_CREATION_FAILED);
        if (packet.requestSequence().isEmpty()) return CompletableFuture.completedFuture(null);
        return sendStreamFrameAsync(
                stream,
                routingId,
                ZLinkStreamHeader.createErrorResponse(packet, packet.packetName()),
                Message.from(
                        ZLinkStreamErrorPayload.encode(
                                ZLinkFrameworkErrorOrigin.framework(
                                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                                        SESSION_CREATION_FAILED))),
                "STREAM session creation error reply failed: ");
    }

    private void logSessionEnd(SessionState state, String source, String reason) {
        try {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.FINE,
                    () ->
                            "STREAM end utc="
                                    + java.time.Instant.now()
                                    + " stream="
                                    + state.streamNode.name()
                                    + " sessionId="
                                    + state.context().sessionId()
                                    + " source="
                                    + source
                                    + " reason="
                                    + reason
                                    + " lastInboundMs="
                                    + TimeUnit.NANOSECONDS.toMillis(
                                            nanoTime.getAsLong() - state.lastInboundNanos),
                    null);
        } catch (RuntimeException ignored) {
            // Diagnostics must not prevent session cleanup.
        }
    }

    private static void recordSessionClosed(SessionState state, String reason) {
        if (!state.closeMetricRecorded().compareAndSet(false, true)) {
            return;
        }
        ZLinkRuntimeMetrics.add(
                ZLinkRuntimeMetrics.Metric.STREAM_CONNECTIONS_ACTIVE.metricName(),
                -1,
                state.metricTags);
        ZLinkRuntimeMetrics.increment(
                ZLinkRuntimeMetrics.Metric.STREAM_CONNECTIONS_CLOSED.metricName(),
                Map.of(
                        ZLinkRuntimeMetrics.Tag.TRANSPORT.wire(),
                        state.metricTags.get(ZLinkRuntimeMetrics.Tag.TRANSPORT.wire()),
                        ZLinkRuntimeMetrics.Tag.CLOSE_REASON.wire(),
                        reason));
    }

    private SessionState createSessionState(
            StreamNodeRegistration streamNode,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId) {
        long connectedNanos = nanoTime.getAsLong();
        ZLinkSessionSerialExecutor serials = new ZLinkSessionSerialExecutor(serialExecutor);
        AtomicReference<SessionState> sessionState = new AtomicReference<>();
        ZLinkSessionActorsRuntime sessionActors =
                actors == null && !streamSessionRelayAttached.getOrDefault(streamNode.name(), false)
                        ? null
                        : new ZLinkSessionActorsRuntime(
                                        streamSessionRelaySpotNodes.get(streamNode.name()),
                                        stream,
                                        routingId,
                                        actors,
                                        serializer,
                                        localActorDispatcher,
                                        streamSessionRelayAttached.getOrDefault(
                                                streamNode.name(), false),
                                        defaultCodec,
                                        flow,
                                        sessionRelocationSealTimeout,
                                        sessionBindingGenerations::incrementAndGet,
                                        bindingIndex,
                                        () -> !serials.admissionSealed(),
                                        spotNodes,
                                        failure ->
                                                closeSessionForTransportError(
                                                        Objects.requireNonNull(
                                                                sessionState.get(),
                                                                "relocation SessionState"),
                                                        "relocation",
                                                        failure))
                                .bindingTimeout(registration.defaultRequestTimeout())
                                .drainSignal(drainSignal)
                                .metadataPolicy(
                                        metadataPolicy.sessionToActorKeys(),
                                        metadataPolicy.actorToSessionKeys());
        ZLinkStreamSessionContextState context =
                new ZLinkStreamSessionContextState(
                        streamNode.name(),
                        stream,
                        routingId,
                        sessionActors,
                        serializer,
                        defaultCodec,
                        compressionCodec,
                        flow,
                        () -> {
                            SessionState current = sessionState.get();
                            return current == null
                                    ? CompletableFuture.completedFuture(null)
                                    : closeLocalSession(current);
                        },
                        forcedStop::isDone,
                        serials,
                        receiveLoops.get(streamNode.name()).connectTokenVerification);
        try {
            ZLinkHandlerActivator.MutableServices sessionFactory =
                    ZLinkHandlerActivator.services(handlerFactory);
            var dispatcher =
                    new ZLinkSessionPacketDispatcherRuntime<ZLinkSessionContext>(handlerExecutor);
            SESSION_SERVICES.forEach(
                    key ->
                            sessionFactory.add(
                                    key, key == ZLinkSessionContext.class ? context : dispatcher));
            dispatcher.initializeHandlers(
                    streamNode.sessionPacketHandlers(),
                    sessionFactory,
                    serializer,
                    suspendHandlerInvokers);
            Object createdSession = sessionFactory.create(streamNode.sessionType());
            if (!(createdSession instanceof ZLinkSession session)) {
                throw new ZLinkConfigurationException(
                        "stream session type must implement ZLinkSession: "
                                + streamNode.sessionType().getName());
            }
            if (session.context() != context) {
                throw new ZLinkConfigurationException(
                        "stream session must expose the context provided by the runtime: "
                                + streamNode.sessionType().getName());
            }
            SessionState state =
                    new SessionState(
                            streamNode,
                            session,
                            context,
                            receiveLoops.get(streamNode.name()),
                            routingId,
                            sessionActors,
                            connectedNanos,
                            nanoTime.getAsLong());
            sessionState.set(state);
            return state;
        } catch (RuntimeException | Error failure) {
            try {
                context.closeReplyRetries();
            } catch (RuntimeException | Error cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    /** The Session's first turn waits for Core readiness or the existing close path. */
    private void dispatchConnected(SessionState state) {
        var ready =
                state.stream()
                        .routeReady(state.routingId, state.routeClosing)
                        .toCompletableFuture();
        if (ready.isDone() && !ready.isCompletedExceptionally()) {
            establishRouteOnLane(state, ready.join());
        } else {
            state.serials()
                    .executeControl(
                            () ->
                                    ready.handleAsync(
                                            (reported, failure) -> {
                                                if (failure != null) {
                                                    closeSessionForTransportError(
                                                            state, "route", failure);
                                                } else {
                                                    inStateLane(
                                                            () -> {
                                                                establishRouteOnLane(
                                                                        state, reported);
                                                                return null;
                                                            });
                                                }
                                                return null;
                                            },
                                            ZLinkExecutionSubmission.infrastructureExecutor()));
        }
        state.serials()
                .executeControl(
                        () ->
                                state.routeEstablished
                                        ? executeHandler(
                                                () ->
                                                        ZLinkHandlerStages.fromStageSupplier(
                                                                state.session()::onConnected))
                                        : CompletableFuture.completedFuture(null));
    }

    private void establishRouteOnLane(SessionState state, boolean reported) {
        state.routeEstablished = reported && !state.serials().admissionSealed();
    }

    void closeSessionForTransportError(SessionState state, String source, Throwable failure) {
        boolean claimed =
                inStateLane(
                        () -> {
                            if (findSessionState(state.streamNode.name(), state.routingId())
                                            != state
                                    || !sealSessionOnLane(state)) {
                                return false;
                            }
                            state.cancelLivenessTimer();
                            return true;
                        });
        if (!claimed) return;
        recordSessionClosed(state, "transport_error");
        String message = failure.getMessage();
        ZLinkStreamError error =
                new ZLinkStreamError(
                        ZLinkStreamSessionError.TRANSPORT_ERROR, message, Optional.empty());
        logSessionEnd(
                state,
                source,
                failure.getClass().getName() + (message == null ? "" : ": " + message));
        disconnectPhysicalSession(state, error, failure);
    }

    private void disconnectPhysicalSession(
            SessionState state, ZLinkStreamError error, Throwable failure) {
        try {
            try {
                state.stream().disconnectPeer(state.routingId());
            } catch (RuntimeException disconnectFailure) {
                if (disconnectFailure != failure) {
                    try {
                        failure.addSuppressed(disconnectFailure);
                    } catch (RuntimeException ignored) {
                        // Diagnostics must not prevent the ordinary Session close.
                    }
                }
                try {
                    reportDisconnectPeerFailure(state.routingId(), disconnectFailure);
                } catch (RuntimeException ignored) {
                    // Diagnostics must not prevent the ordinary Session close.
                }
            }
        } finally {
            disconnectSession(state, () -> transportErrorDisconnectSessionStage(state, error));
        }
    }

    private void reportDisconnectPeerFailure(RoutingId routingId, RuntimeException failure) {
        if (flow != null) {
            flow.reportFailure(
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface
                            .STREAM_SESSION,
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind
                            .SEND,
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason
                            .TARGET_CLOSED,
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction
                            .DROP,
                    routingId.toString(),
                    failure);
        }
    }

    private SessionState findSessionState(String streamName, RoutingId routingId) {
        Map<RoutingId, SessionState> streamSessions = sessions.get(streamName);
        return streamSessions == null ? null : streamSessions.get(routingId);
    }

    private Stream<SessionState> sessionStates() {
        return sessions.values().stream()
                .flatMap(streamSessions -> streamSessions.values().stream())
                .filter(state -> !state.serials().admissionSealed());
    }

    @Override
    public void close() {
        closeAsync();
    }

    public CompletionStage<Void> closeAsync() {
        CompletionStage<Void> sessionClose = sessionShutdown;
        if (sessionClose == null) sessionClose = endSessions(draining);
        return sessionClose.whenCompleteAsync(
                (ignored, failure) -> finishClose(), ZLinkTeardownExecutor::execute);
    }

    public CompletionStage<Void> notifyServerDrain() {
        return endSessions(true);
    }

    public void collectRunning(List<String> items) {
        for (var state : inStateLane(this::registeredSessions)) {
            state.serials().collectRunning(items, "session " + state.routingId());
        }
    }

    private List<SessionState> registeredSessions() {
        return sessions.values().stream()
                .flatMap(streamSessions -> streamSessions.values().stream())
                .toList();
    }

    private CompletionStage<Void> endSessions(boolean notifyServer) {
        var completion = new CompletableFuture<Void>();
        List<SessionState> activeSessions =
                inStateLane(
                        () -> {
                            if (sessionShutdown != null) return null;
                            draining = true;
                            sessionShutdown = completion;
                            return registeredSessions();
                        });
        if (activeSessions == null) return sessionShutdown;
        discardAdmissions();
        ZLinkAdmissionQueueNode queue = admissionQueue;
        if (queue != null) queue.close();
        try {
            finishSessions(activeSessions, notifyServer)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    completion.complete(null);
                                } else {
                                    completion.completeExceptionally(failure);
                                }
                            });
        } catch (RuntimeException failure) {
            completion.completeExceptionally(failure);
        }
        return completion;
    }

    private Duration streamLinger() {
        var deadline = streamDeadline;
        if (deadline == null || forcedStop.isDone()) return Duration.ZERO;
        return ZLinkDrainDeadline.lingerMillis(
                Math.min(
                        deadline.remainingNanos(),
                        ZLinkBackendStreamSocket.DEFAULT_LINGER.toNanos()));
    }

    private void applyStreamLinger(ZLinkBackendStreamSocket stream) {
        try {
            stream.setLinger(streamLinger());
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () -> "STREAM socket linger update failed for " + stream.name(),
                    failure);
        }
    }

    private void applyStreamLinger() {
        receiveLoops.values().forEach(reader -> applyStreamLinger(reader.stream));
    }

    private CompletionStage<Void> finishSessions(
            List<SessionState> registered, boolean notifyServer) {
        List<SessionState> closing =
                inStateLane(
                        () ->
                                registered.stream()
                                        .filter(state -> sealSessionOnLane(state))
                                        .peek(SessionState::cancelLivenessTimer)
                                        .toList());

        var closed =
                CompletableFuture.allOf(
                        registered.stream()
                                .map(state -> state.closed)
                                .toArray(CompletableFuture[]::new));
        var turns =
                CompletableFuture.anyOf(closed, forcedStop)
                        .handle(
                                (ignored, failure) -> {
                                    if (forcedStop.isDone()) {
                                        registered.forEach(
                                                state -> state.serials().discardPending());
                                    }
                                    return null;
                                })
                        .thenCompose(ignored -> awaitSessionTurns(registered));

        if (!forcedStop.isDone()) applyStreamLinger();
        // A forced stop ends the wait for the client before it closes a session.
        var forced =
                forcedStop.handle(
                        (ignored, failure) -> {
                            applyStreamLinger();
                            return null;
                        });
        for (SessionState state : closing) {
            logSessionEnd(state, "local", notifyServer ? "server_shutdown" : "transport_teardown");
            CompletionStage<Void> notification =
                    notifyServer
                            ? sendSessionClosing(state.stream(), state.routingId())
                            : CompletableFuture.completedFuture(null);
            // The socket settles an in-flight closing control if the host deadline wins.
            CompletableFuture.anyOf(notification.toCompletableFuture(), forced)
                    .handle((ignored, failure) -> forcedStop.isDone())
                    .thenCompose(
                            stopped -> stopped ? forced : CompletableFuture.completedFuture(null))
                    .whenComplete(
                            (ignored, failure) -> {
                                recordSessionClosed(
                                        state,
                                        notifyServer ? "server_shutdown" : "transport_error");
                                disconnectSession(state, () -> disconnectSessionStage(state));
                            });
        }
        return CompletableFuture.allOf(closed, turns.toCompletableFuture());
    }

    private static CompletionStage<Void> awaitSessionTurns(List<SessionState> sessions) {
        return CompletableFuture.allOf(
                sessions.stream()
                        .map(state -> state.serials().awaitQuiescence().toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    private void finishClose() {
        if (authenticationAdmissionMetric != null) {
            authenticationAdmissionMetric.close();
        }
        replyRetryExecutor.shutdownNow();
        boolean replyRetriesStopped =
                awaitExecutorTermination(replyRetryExecutor, "STREAM error reply retry executor");
        livenessExecutor.shutdownNow();
        boolean livenessStopped =
                awaitExecutorTermination(livenessExecutor, "STREAM liveness executor");
        receiveLoops.values().forEach(StreamReceiveLoop::close);
        receiveExecutor.shutdownNow();
        boolean receiveStopped =
                awaitExecutorTermination(receiveExecutor, "STREAM receive executor");
        if (!replyRetriesStopped || !livenessStopped || !receiveStopped) {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.SEVERE,
                    () ->
                            "STREAM runtime resources did not quiesce; native stream and context"
                                    + " remain open",
                    null);
            return;
        }
        for (StreamReceiveLoop reader : receiveLoops.values()) {
            applyStreamLinger(reader.stream);
            reader.stream.close();
        }
        if (ownsContext) {
            context.close();
        }
    }

    private boolean awaitExecutorTermination(ExecutorService executor, String description) {
        boolean interrupted = false;
        for (int attempt = 0;
                attempt < EXECUTOR_TERMINATION_ATTEMPTS && !executor.isTerminated();
                attempt++) {
            try {
                if (executor.awaitTermination(
                        EXECUTOR_TERMINATION_WAIT_SECONDS, TimeUnit.SECONDS)) {
                    break;
                }
            } catch (InterruptedException interruption) {
                interrupted = true;
                executor.shutdownNow();
            }
            executor.shutdownNow();
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        if (!executor.isTerminated()) {
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () -> description + " did not terminate within the close deadline",
                    null);
        }
        return executor.isTerminated();
    }

    private volatile ZLinkDrainDeadline streamDeadline;

    public void beginDrain(ZLinkDrainDeadline deadline) {
        streamDeadline = deadline;
        beginDrain();
    }

    public void beginDrain() {
        draining = true;
        drainSignal.beginDrain();
        discardAdmissions();
    }

    private void discardAdmissions() {
        inStateLane(
                        () -> {
                            var packets = new ArrayList<WaitingPacket>();
                            for (var ledger : sessionAdmissions.values()) {
                                for (var admission : ledger.peers.values()) {
                                    admission.cancelTimer();
                                    packets.addAll(admission.takePackets());
                                }
                                ledger.peers.clear();
                                ledger.retired.clear();
                            }
                            return packets;
                        })
                .forEach(WaitingPacket::discard);
    }

    public CompletionStage<Void> awaitDrainBarrier() {
        return CompletableFuture.anyOf(
                        awaitSessionTurns(inStateLane(this::registeredSessions))
                                .toCompletableFuture(),
                        forcedStop)
                .thenApply(ignored -> null);
    }

    private CompletionStage<Void> closeLocalSession(SessionState state) {
        boolean ownTurn = state.serials().isCurrent();
        if (state.localCloseStarted.compareAndSet(false, true)) {
            try {
                ZLinkExecutionSubmission.infrastructureExecutor()
                        .execute(() -> startLocalClose(state));
            } catch (RuntimeException failure) {
                state.localClose.completeExceptionally(failure);
            }
        }
        return ownTurn ? CompletableFuture.completedFuture(null) : state.localClose;
    }

    private void startLocalClose(SessionState state) {
        try {
            if (!inStateLane(
                    () ->
                            findSessionState(state.streamNode.name(), state.routingId()) == state
                                    && sealSessionAdmissionOnLane(
                                                    state.streamNode, state.routingId())
                                            != null)) {
                state.localClose.complete(null);
                return;
            }
            logSessionEnd(state, "local", "session_close");
            try {
                sendSessionClosing(state.stream(), state.routingId())
                        .whenComplete((ignored, failure) -> submitLocalDisconnect(state));
            } catch (RuntimeException failure) {
                submitLocalDisconnect(state);
            }
        } catch (Throwable failure) {
            state.localClose.completeExceptionally(failure);
        }
    }

    private void submitLocalDisconnect(SessionState state) {
        try {
            state.stream().disconnectPeer(state.routingId());
            state.localClose.complete(null);
        } catch (ZlinkConnectException failure) {
            // The peer can retire its route while the closing control is in flight.
            if (failure.getResult() == ConnectResult.NOT_FOUND) {
                state.localClose.complete(null);
            } else {
                state.localClose.completeExceptionally(failure);
            }
        } catch (Throwable failure) {
            state.localClose.completeExceptionally(failure);
        } finally {
            recordSessionClosed(state, "client_close");
            disconnectSession(state, () -> disconnectSessionStage(state));
        }
    }

    private CompletionStage<Void> sendSessionClosing(
            ZLinkBackendStreamSocket stream, RoutingId routingId) {
        return sendSessionClosing(
                stream, routingId, ZLinkSessionClosingControl.SERVER_DRAIN, "server drain");
    }

    private CompletionStage<Void> sendSessionClosing(
            ZLinkBackendStreamSocket stream, RoutingId routingId, int reason, String diagnostic) {
        return sendStreamFrameAsync(
                stream,
                routingId,
                SESSION_CLOSING_HEADER,
                Message.from(ZLinkSessionClosingControl.encode(reason, diagnostic)),
                "STREAM session-closing control failed during transport teardown: ");
    }

    private void scheduleSessionLiveness(SessionState state, long now) {
        long pingDelay = state.pingRemainingNanos(now);
        long delay = pingDelay;
        long deadline = state.nextDeadline(now);
        state.reader.indexDeadline(state, deadline);
        if (deadline != Long.MAX_VALUE) {
            delay = Math.min(delay, deadline - now);
        }
        // A grant starts a full receive interval. Keep the next check within that interval.
        if (state.reader.permitResumedNanos == StreamReceiveLoop.WAITING_FOR_PERMIT) {
            if (state.heartbeatTimeoutNanos > 0) {
                delay = Math.min(delay, state.heartbeatTimeoutNanos);
            }
            if (state.idleTimeoutNanos > 0) {
                delay = Math.min(delay, state.idleTimeoutNanos);
            }
        }
        long generation = ++state.timerGeneration;
        state.livenessTimer =
                livenessExecutor.schedule(
                        () -> onSessionLivenessTimer(state, generation),
                        Math.max(0, delay),
                        TimeUnit.NANOSECONDS);
    }

    private void onSessionLivenessTimer(SessionState state, long generation) {
        Runnable action =
                inStateLane(
                        () -> {
                            if (findSessionState(state.streamNode.name(), state.routingId())
                                            != state
                                    || state.serials().admissionSealed()
                                    || state.timerGeneration != generation) {
                                return null;
                            }
                            state.livenessTimer = null;
                            long now = nanoTime.getAsLong();
                            boolean wake = state.reader.promoteDue(now);
                            boolean ping = scheduleNextLiveness(state, now);
                            boolean wakeReaderNow = wake;
                            return () -> {
                                if (wakeReaderNow) state.stream().wakeReceive();
                                if (ping) sendHeartbeatPing(state);
                            };
                        });
        if (action != null) {
            action.run();
        }
    }

    private boolean scheduleNextLiveness(SessionState state, long now) {
        boolean sendPing = state.pingRemainingNanos(now) <= 0;
        if (sendPing) {
            long elapsed = now - state.lastHeartbeatPhaseNanos;
            state.lastHeartbeatPhaseNanos = now - elapsed % state.heartbeatIntervalNanos;
        }
        scheduleSessionLiveness(state, now);
        return sendPing;
    }

    private void closeExpiredSession(SessionState state, int reason) {
        logSessionEnd(
                state,
                "local",
                reason == ZLinkSessionClosingControl.HEARTBEAT_TIMEOUT
                        ? "heartbeat_timeout"
                        : "idle_timeout");
        sendSessionClosing(
                state.stream(),
                state.routingId(),
                reason,
                reason == ZLinkSessionClosingControl.HEARTBEAT_TIMEOUT
                        ? "heartbeat timeout"
                        : "idle timeout");
        recordSessionClosed(
                state,
                reason == ZLinkSessionClosingControl.HEARTBEAT_TIMEOUT
                        ? "heartbeat_timeout"
                        : "idle_timeout");
        disconnectSession(state, () -> disconnectSessionStage(state));
    }

    private void sendHeartbeatPing(SessionState state) {
        sendStreamFrameAsync(
                state.stream(),
                state.routingId(),
                ZLinkStreamHeader.HEARTBEAT_PING,
                Message.allocate(0),
                "STREAM heartbeat ping failed during transport teardown: ");
    }

    private CompletionStage<Void> sendStreamFrameAsync(
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkStreamHeader header,
            Message payload,
            String failureMessage) {
        CompletionStage<Void> submission;
        try {
            submission =
                    header.kind() == ZLinkStreamMessageKind.ERROR
                            ? stream.replyAsync(routingId, header, List.of(payload))
                            : stream.sendAsync(routingId, header, List.of(payload));
        } catch (RuntimeException failure) {
            payload.close();
            ZLinkTelemetryOwner.log(
                    flow.telemetryHost(),
                    LOGGER,
                    Level.FINE,
                    () -> failureMessage + routingId,
                    failure);
            return CompletableFuture.completedFuture(null);
        }
        return submission.handle(
                (ignored, failure) -> {
                    payload.close();
                    if (failure != null) {
                        ZLinkTelemetryOwner.log(
                                flow.telemetryHost(),
                                LOGGER,
                                Level.FINE,
                                () -> failureMessage + routingId,
                                failure);
                    }
                    return null;
                });
    }

    private static ZLinkFrameworkException shutdownFailure() {
        return ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "STREAM runtime is shutting down");
    }

    private CompletionStage<Void> executeHandler(Supplier<CompletionStage<Void>> operation) {
        if (forcedStop.isDone()) return forcedStop;
        CompletableFuture<CompletionStage<Void>> entered = new CompletableFuture<>();
        var turn = ZLinkSuspendInvocationContext.currentSerialExecutionTurn();
        ZLinkFlowContext.State capturedFlow = ZLinkFlowContext.current();
        var applicationJob = ZLinkApplicationJobContext.transferToQueuedJob();
        try {
            handlerExecutor.execute(
                    () -> {
                        try (var serial =
                                        ZLinkSuspendInvocationContext.enterSerialExecutionTurn(
                                                turn);
                                ZLinkFlowContext.Scope ignored =
                                        capturedFlow == null
                                                ? () -> {}
                                                : ZLinkFlowContext.enter(capturedFlow);
                                var ignoredApplicationJob =
                                        ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                            entered.complete(
                                    forcedStop.isDone()
                                            ? forcedStop
                                            : Objects.requireNonNull(
                                                    operation.get(), "handler result"));
                        } catch (RuntimeException | Error ex) {
                            entered.completeExceptionally(ex);
                        } finally {
                            if (applicationJob != null) {
                                applicationJob.close();
                            }
                        }
                    });
        } catch (RuntimeException | Error ex) {
            if (applicationJob != null) {
                applicationJob.close();
            }
            entered.completeExceptionally(ex);
        }
        // Expiry refuses an unstarted callback. Once entered, its result owns the turn
        // through application cleanup, even when the host has cancelled its own waits.
        return entered.thenCompose(Function.identity());
    }

    private void disconnectSession(SessionState state, Supplier<CompletionStage<Void>> callback) {
        CompletableFuture.completedFuture(state.serials().acceptedPackets())
                .thenComposeAsync(
                        accepted -> {
                            state.context().closeReplyRetries();
                            return state.context()
                                    .notifyBoundActorsDisconnected(
                                            accepted,
                                            registration.defaultRequestTimeout(),
                                            forcedStop);
                        },
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .handle((ignored, error) -> (Void) null)
                .thenCompose(
                        ignored ->
                                forcedStop.isDone()
                                        ? state.serials().awaitQuiescence()
                                        : state.serials()
                                                .executeFinal(() -> executeHandler(callback)))
                .whenComplete(
                        (ignored, failure) -> {
                            removeClosedSession(state);
                            state.closed.complete(null);
                        });
    }

    private void removeClosedSession(SessionState state) {
        inStateLane(
                () -> {
                    Map<RoutingId, SessionState> streamSessions =
                            sessions.get(state.streamNode.name());
                    if (streamSessions != null) streamSessions.remove(state.routingId(), state);
                    state.cancelLivenessTimer();
                    return null;
                });
    }

    private CompletionStage<Void> disconnectSessionStage(SessionState state) {
        return ZLinkHandlerStages.fromStageSupplier(state.session()::onDisconnected);
    }

    private CompletionStage<Void> transportErrorDisconnectSessionStage(
            SessionState state, ZLinkStreamError error) {
        return ZLinkHandlerStages.fromStageSupplier(() -> state.session().onError(error))
                .thenCompose(
                        ignored ->
                                forcedStop.isDone()
                                        ? forcedStop
                                        : ZLinkHandlerStages.fromStageSupplier(
                                                state.session()::onDisconnected));
    }

    static final class SessionState implements PacketAdmission {
        private boolean flushingAdmission;
        private final StreamNodeRegistration streamNode;
        private final long heartbeatIntervalNanos;
        private final long heartbeatTimeoutNanos;
        private final long idleTimeoutNanos;
        private long lastHeartbeatPhaseNanos;
        private ScheduledFuture<?> livenessTimer;
        private long timerGeneration;
        private long deadlineNanos = Long.MAX_VALUE;
        private PendingExpiry pendingHeartbeat;
        private PendingExpiry pendingIdle;
        private final ZLinkSession session;
        private final ZLinkStreamSessionContextState context;
        private final StreamReceiveLoop reader;
        private final RoutingId routingId;
        private final ZLinkSessionActorsRuntime actorRuntime;
        private final Set<ReplacementIdentity> replacements = ConcurrentHashMap.newKeySet();
        private final AtomicBoolean localCloseStarted = new AtomicBoolean();
        private final CompletableFuture<Void> localClose = new CompletableFuture<>();
        private final AtomicBoolean closeScheduled = new AtomicBoolean();
        private final Map<String, String> metricTags;
        private final AtomicBoolean closeMetricRecorded = new AtomicBoolean();
        private final CompletableFuture<Void> closed = new CompletableFuture<>();
        private final CompletableFuture<Void> routeClosing = new CompletableFuture<>();
        private boolean routeEstablished;
        private long lastApplicationNanos;
        private volatile long lastInboundNanos;

        SessionState(
                StreamNodeRegistration streamNode,
                ZLinkSession session,
                ZLinkStreamSessionContextState context,
                StreamReceiveLoop reader,
                RoutingId routingId,
                ZLinkSessionActorsRuntime actorRuntime,
                long connectedNanos,
                long createdNanos) {
            this.streamNode = streamNode;
            this.metricTags = streamNode.metricTags();
            heartbeatIntervalNanos = TimeUnit.NANOSECONDS.convert(streamNode.heartbeatInterval());
            heartbeatTimeoutNanos = TimeUnit.NANOSECONDS.convert(streamNode.heartbeatTimeout());
            idleTimeoutNanos = TimeUnit.NANOSECONDS.convert(streamNode.idleTimeout());
            lastHeartbeatPhaseNanos = connectedNanos;
            this.session = session;
            this.context = context;
            this.reader = reader;
            this.routingId = routingId;
            this.actorRuntime = actorRuntime;
            lastInboundNanos = connectedNanos;
            lastApplicationNanos = createdNanos;
        }

        ZLinkSession session() {
            return session;
        }

        ZLinkSessionSerialExecutor serials() {
            return context.serials();
        }

        ZLinkStreamSessionContextState context() {
            return context;
        }

        ZLinkBackendStreamSocket stream() {
            return reader.stream;
        }

        RoutingId routingId() {
            return routingId;
        }

        ZLinkSessionActorsRuntime actorRuntime() {
            return actorRuntime;
        }

        boolean replacementClosing() {
            return !replacements.isEmpty();
        }

        AtomicBoolean closeScheduled() {
            return closeScheduled;
        }

        boolean beginReplacement(ReplacementIdentity identity) {
            return replacements.add(identity);
        }

        boolean matchesReplacement(ReplacementIdentity identity) {
            return replacements.contains(identity);
        }

        long pingRemainingNanos(long now) {
            return heartbeatIntervalNanos - (now - lastHeartbeatPhaseNanos);
        }

        long inboundRemainingNanos(long now) {
            return reader.inboundRemainingNanos(now, lastInboundNanos, heartbeatTimeoutNanos);
        }

        long idleRemainingNanos(long now) {
            return reader.inboundRemainingNanos(now, lastApplicationNanos, idleTimeoutNanos);
        }

        long nextDeadline(long now) {
            long heartbeatRemaining =
                    pendingHeartbeat == null ? inboundRemainingNanos(now) : Long.MAX_VALUE;
            long idleRemaining = pendingIdle == null ? idleRemainingNanos(now) : Long.MAX_VALUE;
            long remaining = Math.min(heartbeatRemaining, idleRemaining);
            return remaining == Long.MAX_VALUE ? Long.MAX_VALUE : now + remaining;
        }

        int expiryReason(long now) {
            if (inboundRemainingNanos(now) <= 0) {
                return ZLinkSessionClosingControl.HEARTBEAT_TIMEOUT;
            }
            return idleRemainingNanos(now) <= 0 ? ZLinkSessionClosingControl.IDLE_TIMEOUT : 0;
        }

        void cancelLivenessTimer() {
            reader.removePending(this);
            if (livenessTimer != null) {
                livenessTimer.cancel(false);
                livenessTimer = null;
            }
        }

        AtomicBoolean closeMetricRecorded() {
            return closeMetricRecorded;
        }

        void markInboundReceived(long receivedNanos, boolean application) {
            if (serials().admissionSealed()) return;
            lastInboundNanos = receivedNanos;
            if (application) lastApplicationNanos = receivedNanos;
            if (pendingHeartbeat != null || (application && pendingIdle != null)) {
                reader.removePending(pendingHeartbeat);
                if (application) reader.removePending(pendingIdle);
                reader.resumeLiveness(this);
            } else {
                reader.indexDeadline(this, nextDeadline(receivedNanos));
            }
        }
    }

    private record ReplacementIdentity(
            String actorId, RoutingId sessionRid, long retiredBindingGeneration) {}

    private static ZLinkStreamCodec defaultCodec(ZLinkFrameworkRegistration registration) {
        return registration.codecs().streamCodecForCustomSerializer().orElse(ZLinkStreamCodec.JSON);
    }
}
