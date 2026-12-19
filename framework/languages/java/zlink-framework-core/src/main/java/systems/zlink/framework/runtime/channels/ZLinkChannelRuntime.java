package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkClient;
import systems.zlink.framework.channels.ZLinkClientServerChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkFanoutClient;
import systems.zlink.framework.channels.ZLinkFanoutPublishCall;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkRouteMeshChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerScanner;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.channels.ZLinkClientServerRuntimeConfiguration;
import systems.zlink.framework.runtime.internal.channels.ZLinkFanoutRuntimeConfiguration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkClassicFanoutLiveness;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.spots.ZLinkSpotSendCall;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public final class ZLinkChannelRuntime
        implements ZLinkClient,
                ZLinkFanoutClient,
                ZLinkRouteClient,
                ZLinkChannelRuntimeOptions,
                AutoCloseable {
    private static final int DESCRIPTOR_SCAN_PAGE_SIZE = 1000;
    private static final long CLIENT_SERVER_LIVENESS_TICK_MILLIS = 100;
    private static final Logger LOGGER = Logger.getLogger(ZLinkChannelRuntime.class.getName());
    private static final String SPOT_ROUTE_BRIDGE_SEND_PACKET_NAME =
            "__zlink.routed_spot.egress.send";
    private static final String SPOT_ROUTE_BRIDGE_REQUEST_PACKET_NAME =
            "__zlink.routed_spot.egress.request";
    private final ZLinkBackendContext context;
    private final boolean ownsContext;
    final ZLinkChannelSocketRegistry sockets;
    final ZLinkChannelDispatchRegistry dispatchRegistry;
    private ZLinkChannelCalls callFactories;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkChannelReplyDecoder replyDecoder;
    private final ZLinkCodecRegistration codecs;
    private final ZLinkHandlerActivator handlerFactory;
    private final Executor handlerExecutor;
    private final List<Class<? extends ZLinkHandlerFilter>> filterTypes;
    private final ZLinkChannelHandlerInvoker channelHandlerInvoker;
    private final ZLinkChannelReceiveLoops receiveLoops;
    private final Duration defaultRequestTimeout;
    final ZLinkChannelCallRuntime callRuntime;
    final SpotTransportAddressResolver spotAddressResolver;
    private final ZLinkSpotRouteBridgeDrainer spotRouteBridgeDrainer;
    private final ZLinkBackendAdapterProvider backendFactory;
    private final ZLinkBackendAdapterOptions adapterOptions;
    private final ZLinkChannelBackendAdapter channelBackend;
    private final ZLinkMonitoringBackendAdapter clientServerMonitoringBackend;
    private final ZLinkMonitoringBackendAdapter fanoutMonitoringBackend;
    private final ZLinkDispatchErrorReporter dispatchErrors;
    private final ZLinkChannelDispatchReporter dispatchReporter;
    final ZLinkChannelMessageDispatcher messageDispatcher;
    private final ZLinkChannelRouteDispatcher routeDispatcher;
    private final Map<String, List<String>> fanoutApplicationTopics;
    private ZLinkFanoutLocationRuntime fanoutLocationRuntime;
    private ZLinkManualFanoutRuntime manualFanoutRuntime;
    ZLinkClientServerLocationRuntime clientServerLocationRuntime;
    private volatile Supplier<ZLinkFrameworkRuntimeState> hostState =
            () -> ZLinkFrameworkRuntimeState.SERVING;
    private Supplier<ZLinkInternalSpotNode> spotRouteBridgeOwner;
    private volatile Supplier<ZLinkInternalSpotNode> requestSourceMeshOwner;
    final ScheduledExecutorService timeoutExecutor;
    // Provider/backend work can block without occupying the deadline thread.
    // Each periodic source below owns one admission bit, so this shared
    // virtual-thread lane receives at most one queued or running task from
    // that source regardless of timer frequency.
    final ExecutorService infrastructureExecutor;
    private volatile AutoCloseable ownerAdmissionSubscription;
    private volatile boolean running = true;

    public record AutoConnectSurface(
            ZLinkAutoConnectType type,
            String meshName,
            ZLinkLocationRole role,
            RoutingId nodeRid,
            String endpoint,
            int weight,
            ZLinkBackendConnectableSocket socket,
            List<String> manualEndpoints) {}

    @Override
    public ZLinkClientServerChannelRuntimeOptions clientServerChannel(String channelName) {
        ChannelRegistration registration = requireChannel(channelName, ChannelKind.CLIENT_SERVER);
        return new DefaultClientServerChannelRuntimeOptions(this, registration.name());
    }

    @Override
    public ZLinkRouteMeshChannelRuntimeOptions routeMeshChannel(String channelName) {
        requireChannel(channelName, ChannelKind.ROUTE_MESH);
        return new DefaultRouteMeshChannelRuntimeOptions();
    }

    ZLinkFanoutLocationRuntime monitoringFanoutLocation() {
        return fanoutLocationRuntime;
    }

    ZLinkManualFanoutRuntime monitoringManualFanout() {
        return manualFanoutRuntime;
    }

    public String listenerEndpoint(ZLinkListenerKind kind, String name) {
        return sockets.listenerEndpoint(kind, name);
    }

    public void recordListener(ZLinkListenerKind kind, String name, String endpoint) {
        sockets.recordListener(kind, name, endpoint);
    }

    public void clearListenerRecords() {
        sockets.clearListenerRecords();
    }

    ZLinkChannelSocketRegistry channelSocketRegistry() {
        return sockets;
    }

    public void setHostStateSupplier(Supplier<ZLinkFrameworkRuntimeState> hostState) {
        this.hostState = Objects.requireNonNull(hostState, "hostState");
    }

    private ChannelRegistration requireChannel(String channelName, ChannelKind kind) {
        if (channelName == null || channelName.isBlank()) {
            throw new ZLinkConfigurationException("channel name is required");
        }
        ChannelRegistration registration = sockets.registration(channelName);
        if (registration == null) {
            throw new ZLinkConfigurationException("channel is not configured: " + channelName);
        }
        if (registration.kind() != kind) {
            throw new ZLinkConfigurationException("channel has incompatible kind: " + channelName);
        }
        return registration;
    }

    private static String requireRouterChannelId(String routerChannelId) {
        if (routerChannelId == null || routerChannelId.isBlank()) {
            throw new ZLinkConfigurationException("router channel id is required");
        }
        return routerChannelId;
    }

    ZLinkBackendRouterSocket serverSocket(String channelName) {
        ZLinkBackendRouterSocket socket = sockets.server(channelName);
        if (socket == null) {
            throw new ZLinkConfigurationException(
                    "client/server channel has no server socket: " + channelName);
        }
        return socket;
    }

    int clientServerServerWeight(String channelName) {
        return sockets.clientServerServerWeight(
                channelName, serverSocket(channelName).peerWeight());
    }

    void setClientServerServerWeight(String channelName, int value) {
        serverSocket(channelName);
        sockets.setClientServerServerWeight(channelName, value);
    }

    static void validatePeerWeight(int value) {
        if (value < 0 || value > 10_000) {
            throw new ZLinkConfigurationException("Weight must be in 0..10000.");
        }
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer) {
        this(backend, registration, serializer, ZLinkHandlerActivator.reflection());
    }

    ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkStateLane stateLane) {
        this(
                backend,
                backend.createContext(),
                true,
                null,
                null,
                registration,
                serializer,
                ZLinkHandlerActivator.reflection(),
                null,
                defaultAdmission(),
                stateLane);
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory) {
        this(backend, null, null, registration, serializer, handlerFactory);
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backend,
                backend.createContext(),
                true,
                null,
                null,
                registration,
                serializer,
                handlerFactory,
                null,
                admission);
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory) {
        this(
                backend,
                backend.createContext(),
                true,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                null);
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory) {
        this(
                backend,
                context,
                false,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                null);
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        this(
                backend,
                context,
                false,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")));
    }

    public ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backend,
                context,
                false,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                admission);
    }

    ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ExecutorService infrastructureExecutor) {
        this(
                backend,
                context,
                false,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                defaultAdmission(),
                null,
                null,
                null,
                infrastructureExecutor,
                null);
    }

    private ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        this(
                backend,
                context,
                ownsContext,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                defaultAdmission());
    }

    private static BiFunction<
                    ZLinkBackendObject,
                    ZLinkBackendAdmissionKey,
                    BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
            defaultAdmission() {
        return (ignoredBackend, ignoredKey) ->
                (ignoredSubmission, ignoredCleanup) ->
                        CompletableFuture.failedFuture(
                                new IllegalStateException("one-way admission factory is required"));
    }

    private static ScheduledExecutorService createTimeoutExecutor() {
        return Executors.newSingleThreadScheduledExecutor(
                task -> {
                    Thread thread = new Thread(task, "zlink-java-channel-timeout");
                    thread.setDaemon(true);
                    return thread;
                });
    }

    private ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backend,
                context,
                ownsContext,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                admission,
                null,
                null,
                null,
                null,
                null);
    }

    private ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            ZLinkStateLane stateLane) {
        this(
                backend,
                context,
                ownsContext,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                admission,
                null,
                null,
                null,
                null,
                stateLane);
    }

    ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            LongConsumer parkNanos,
            ScheduledExecutorService timeoutExecutor) {
        this(
                backend,
                context,
                ownsContext,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                admission,
                nanoTime,
                parkNanos,
                timeoutExecutor,
                null,
                null);
    }

    ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            LongConsumer parkNanos,
            ScheduledExecutorService timeoutExecutor,
            ExecutorService infrastructureExecutor) {
        this(
                backend,
                context,
                ownsContext,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                admission,
                nanoTime,
                parkNanos,
                timeoutExecutor,
                infrastructureExecutor,
                null);
    }

    ZLinkChannelRuntime(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            LongSupplier nanoTime,
            LongConsumer parkNanos,
            ScheduledExecutorService timeoutExecutor,
            ExecutorService infrastructureExecutor,
            ZLinkStateLane stateLane) {
        LongSupplier actualNanoTime = nanoTime == null ? System::nanoTime : nanoTime;
        this.timeoutExecutor = timeoutExecutor == null ? createTimeoutExecutor() : timeoutExecutor;
        this.infrastructureExecutor =
                infrastructureExecutor == null
                        ? createInfrastructureExecutor()
                        : infrastructureExecutor;
        ZLinkStateLane actualStateLane = stateLane == null ? new ZLinkStateLane() : stateLane;
        this.sockets =
                new ZLinkChannelSocketRegistry(
                        registration.applicationJobQueue(),
                        actualNanoTime,
                        () -> !running,
                        actualStateLane);
        this.serializer = Objects.requireNonNull(serializer, "serializer");
        this.callFactories = new ZLinkChannelCalls(registration, serializer, () -> this);
        this.replyDecoder = new ZLinkChannelReplyDecoder(this.serializer);
        this.codecs = Objects.requireNonNull(registration.codecs(), "codecs");
        this.handlerFactory = Objects.requireNonNull(handlerFactory, "handlerFactory");
        this.spotAddressResolver = resolveSpotAddressResolver(this.handlerFactory);
        this.handlerExecutor =
                ZLinkFlowContext.propagating(
                        Objects.requireNonNull(registration.handlerExecutor(), "handlerExecutor"));
        this.dispatchRegistry =
                new ZLinkChannelDispatchRegistry(
                        registration.serialExecutor(),
                        registration.handlerExecutor(),
                        registration.workers().maxThreads());
        this.filterTypes = List.copyOf(registration.filters());
        this.channelHandlerInvoker =
                new ZLinkChannelHandlerInvoker(
                        this.serializer,
                        codecs,
                        this.handlerFactory,
                        this.handlerExecutor,
                        filterTypes);
        this.receiveLoops = new ZLinkChannelReceiveLoops(registration.applicationJobQueue());
        this.defaultRequestTimeout = registration.defaultRequestTimeout();
        this.spotRouteBridgeDrainer = new ZLinkSpotRouteBridgeDrainer(sockets.spotRouteBridges());
        this.backendFactory = backendFactory;
        this.adapterOptions = adapterOptions;
        this.channelBackend = Objects.requireNonNull(backend, "backend");
        this.dispatchErrors =
                new ZLinkDispatchErrorReporter(
                        registration.dispatchOptions(),
                        handlerFactory,
                        this.handlerExecutor,
                        eventDispatcher);
        this.callRuntime =
                new ZLinkChannelCallRuntime(
                        dispatchErrors.flow(),
                        replyDecoder,
                        this::sendToSpotViaRouterChannel,
                        this::requestToSpotViaRouterChannel,
                        actualNanoTime,
                        sockets.operationLane());
        this.dispatchReporter = new ZLinkChannelDispatchReporter(dispatchErrors, codecs);
        this.messageDispatcher =
                new ZLinkChannelMessageDispatcher(
                        dispatchRegistry,
                        channelHandlerInvoker,
                        dispatchReporter,
                        dispatchErrors.flow(),
                        sockets::clientServerServerState,
                        eventDispatcher);
        this.routeDispatcher =
                new ZLinkChannelRouteDispatcher(
                        sockets,
                        dispatchRegistry,
                        channelHandlerInvoker,
                        dispatchReporter,
                        dispatchErrors.flow(),
                        spotRouteBridgeDrainer,
                        this::resolveSpotRouteBridgeForDispatch);
        this.context = Objects.requireNonNull(context, "context");
        this.ownsContext = ownsContext;
        this.clientServerMonitoringBackend =
                tryCreateClientServerMonitoringBackend(
                        backendFactory, adapterOptions, registration.channels());
        this.fanoutMonitoringBackend =
                tryCreateFanoutMonitoringBackend(
                        backendFactory, adapterOptions, registration.channels());
        this.fanoutApplicationTopics =
                registration.channels().stream()
                        .filter(channel -> channel.kind() == ChannelKind.FANOUT)
                        .collect(
                                Collectors.toUnmodifiableMap(
                                        ChannelRegistration::name,
                                        ChannelRegistration::fanoutApplicationTopics));
        try {
            startChannels(registration);
        } catch (RuntimeException | Error failure) {
            // Until construction returns, the host cannot close the channel runtime.
            try {
                close();
            } catch (RuntimeException | Error closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
    }

    private void startChannels(ZLinkFrameworkRegistration registration) {
        ZLinkScannedHandlerCatalog handlerCatalog =
                ZLinkHandlerScanner.scan(registration.handlerPackageMarkers());
        ZLinkChannelHandlerCatalog channelHandlers =
                new ZLinkChannelHandlerCatalog(
                        handlerCatalog,
                        registration.suspendHandlerInvokers(),
                        channelHandlerInvoker::prepare);
        ZLinkChannelRuntimeConfigurator configurator =
                new ZLinkChannelRuntimeConfigurator(
                        channelBackend,
                        context,
                        sockets,
                        dispatchRegistry,
                        channelHandlers,
                        this::startRequestLoop,
                        this::startRouteLoop,
                        this::startSubscribeLoop,
                        clientServerMonitoringBackend != null);
        for (ChannelRegistration channel : registration.channels()) {
            sockets.registerChannel(channel);
            configurator.configure(channel);
        }
        if (backendFactory == null || clientServerMonitoringBackend == null) {
            sockets.enableUnmanagedBackendClientMode();
            for (ChannelRegistration channel : registration.channels()) {
                ZLinkBackendDealerSocket client = sockets.client(channel.name());
                if (client != null) {
                    channel.clientConnections().attach(client);
                }
            }
        }
        if (backendFactory != null) {
            sockets.initializeClientServerServerDescriptors("runtime-" + UUID.randomUUID());
            if (clientServerMonitoringBackend != null) {
                attachManualClientServerAdmissions(registration.channels());
            }
            attachProcessLocalClientServerAdmissions(registration.channels());
            sockets.reportClientServerReceiveFailuresTo(
                    (channelName, failure) ->
                            reportReceiveFailure(
                                    ZLinkDispatchErrorSurface.CHANNEL,
                                    ZLinkDispatchMessageKind.REQUEST,
                                    channelName,
                                    failure));
            scheduleInfrastructureAtFixedRate(
                    () -> sockets.tickClientServerLiveness(System.nanoTime()),
                    CLIENT_SERVER_LIVENESS_TICK_MILLIS,
                    CLIENT_SERVER_LIVENESS_TICK_MILLIS,
                    TimeUnit.MILLISECONDS);
        }
        installClientServerLocationRuntime(handlerFactory);
        installManualFanoutRuntime(registration.channels());
        installFanoutLocationRuntime(handlerFactory);
        List<String> fanoutPublishers =
                registration.channels().stream()
                        .filter(
                                channel ->
                                        channel.kind() == ChannelKind.FANOUT
                                                && channel.publisherEnabled())
                        .map(ChannelRegistration::name)
                        .toList();
        if (!fanoutPublishers.isEmpty()) {
            scheduleInfrastructureAtFixedRate(
                    () -> publishFanoutBeacons(fanoutPublishers),
                    0,
                    ZLinkClassicFanoutLiveness.DEFAULT_BEACON_INTERVAL.toMillis(),
                    TimeUnit.MILLISECONDS);
        }
    }

    static ExecutorService createInfrastructureExecutor() {
        return Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("zlink-java-channel-infrastructure-", 0).factory());
    }

    public List<AutoConnectSurface> autoConnectSurfaces() {
        return sockets.autoConnectSurfaces();
    }

    private void installClientServerLocationRuntime(ZLinkHandlerActivator activator) {
        ZLinkClientServerRuntimeConfiguration configuration;
        try {
            configuration =
                    (ZLinkClientServerRuntimeConfiguration)
                            activator.create(ZLinkClientServerRuntimeConfiguration.class);
        } catch (RuntimeException unavailable) {
            return;
        }
        if (configuration == null || configuration.store() == null) {
            return;
        }
        if (backendFactory == null || adapterOptions == null) {
            throw new ZLinkConfigurationException(
                    "automatic ClientServer discovery requires a backend provider");
        }
        ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        configuration.store(),
                        configuration.liveRows(),
                        configuration.owner(),
                        backendFactory,
                        context,
                        adapterOptions,
                        sockets,
                        timeoutExecutor,
                        infrastructureExecutor,
                        configuration.options().pollingInterval(),
                        DESCRIPTOR_SCAN_PAGE_SIZE);
        clientServerLocationRuntime = runtime;
        List<AutoConnectSurface> surfaces = autoConnectSurfaces();
        configuration.install(
                new ZLinkClientServerRuntimeConfiguration.Lifecycle() {
                    @Override
                    public CompletionStage<Void> start() {
                        return runtime.start(surfaces);
                    }

                    @Override
                    public CompletionStage<Void> markDraining() {
                        return runtime.markDraining();
                    }

                    @Override
                    public CompletionStage<Void> stop() {
                        return runtime.stop();
                    }
                });
    }

    private static ZLinkMonitoringBackendAdapter tryCreateClientServerMonitoringBackend(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            List<ChannelRegistration> registrations) {
        if (backendFactory == null
                || registrations.stream()
                        .noneMatch(
                                channel ->
                                        channel.kind() == ChannelKind.CLIENT_SERVER
                                                && channel.clientEnabled())) {
            return null;
        }
        try {
            return backendFactory.createMonitoringAdapter(adapterOptions);
        } catch (UnsupportedOperationException unavailable) {
            return null;
        }
    }

    private void installFanoutLocationRuntime(ZLinkHandlerActivator activator) {
        ZLinkFanoutRuntimeConfiguration configuration;
        try {
            configuration =
                    (ZLinkFanoutRuntimeConfiguration)
                            activator.create(ZLinkFanoutRuntimeConfiguration.class);
        } catch (RuntimeException unavailable) {
            return;
        }
        if (configuration == null || configuration.store() == null) {
            return;
        }
        boolean hasAutomaticSubscriber =
                autoConnectSurfaces().stream()
                        .anyMatch(
                                surface ->
                                        surface.type() == ZLinkAutoConnectType.FANOUT
                                                && surface.role() == ZLinkLocationRole.SUB);
        if (hasAutomaticSubscriber
                && (backendFactory == null
                        || adapterOptions == null
                        || fanoutMonitoringBackend == null)) {
            throw new ZLinkConfigurationException(
                    "automatic classic fanout discovery requires " + "a monitoring backend");
        }
        ZLinkMonitoringBackendAdapter monitoring =
                fanoutMonitoringBackend == null
                        ? socket -> {
                            throw new UnsupportedOperationException(
                                    "fanout subscriber monitoring is unavailable");
                        }
                        : fanoutMonitoringBackend;
        ZLinkFanoutLocationRuntime runtime =
                new ZLinkFanoutLocationRuntime(
                        configuration.store(),
                        configuration.owner(),
                        channelBackend,
                        monitoring,
                        context,
                        sockets,
                        timeoutExecutor,
                        infrastructureExecutor,
                        configuration.options().pollingInterval(),
                        DESCRIPTOR_SCAN_PAGE_SIZE,
                        messageDispatcher::dispatchPublish,
                        fanoutApplicationTopics);
        fanoutLocationRuntime = runtime;
        List<AutoConnectSurface> surfaces = autoConnectSurfaces();
        configuration.install(
                new ZLinkFanoutRuntimeConfiguration.Lifecycle() {
                    @Override
                    public CompletionStage<Void> start() {
                        return runtime.start(surfaces);
                    }

                    @Override
                    public CompletionStage<Void> markDraining() {
                        return runtime.markDraining();
                    }

                    @Override
                    public CompletionStage<Void> stop() {
                        return runtime.stop();
                    }
                });
    }

    private static ZLinkMonitoringBackendAdapter tryCreateFanoutMonitoringBackend(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            List<ChannelRegistration> registrations) {
        if (backendFactory == null
                || registrations.stream()
                        .noneMatch(
                                channel ->
                                        channel.kind() == ChannelKind.FANOUT
                                                && channel.subscriberEnabled())) {
            return null;
        }
        try {
            return backendFactory.createMonitoringAdapter(adapterOptions);
        } catch (UnsupportedOperationException unavailable) {
            return null;
        }
    }

    private void installManualFanoutRuntime(List<ChannelRegistration> registrations) {
        List<ChannelRegistration> manualChannels =
                registrations.stream()
                        .filter(
                                channel ->
                                        channel.kind() == ChannelKind.FANOUT
                                                && channel.subscriberEnabled()
                                                && !channel.automaticSubscriberEnabled())
                        .toList();
        if (manualChannels.isEmpty()) return;
        ZLinkManualFanoutRuntime runtime =
                new ZLinkManualFanoutRuntime(
                        channelBackend,
                        fanoutMonitoringBackend,
                        context,
                        timeoutExecutor,
                        infrastructureExecutor,
                        messageDispatcher::dispatchPublish,
                        fanoutApplicationTopics,
                        sockets::signalTopologyChanged);
        manualFanoutRuntime = runtime;
        for (ChannelRegistration channel : manualChannels) {
            channel.subscriberConnections().attach(runtime.connections(channel.name()));
        }
        runtime.start();
    }

    private void publishFanoutBeacons(List<String> channelNames) {
        List<byte[]> record = ZLinkClassicFanoutLiveness.beaconRecord();
        String topic = new String(record.getFirst(), StandardCharsets.UTF_8);
        for (String channelName : channelNames) {
            ZLinkBackendPublisherSocket publisher = sockets.publisher(channelName);
            if (publisher == null) continue;
            try (Message payload = Message.from(record.get(1))) {
                publisher.publish(topic, List.of(payload), SendFlags.DONT_WAIT);
            } catch (RuntimeException failure) {
                LOGGER.log(
                        Level.WARNING,
                        "classic fanout liveness beacon publish failed for " + channelName,
                        failure);
            }
        }
    }

    private void attachManualClientServerAdmissions(List<ChannelRegistration> registrations) {
        for (ChannelRegistration registration : registrations) {
            if (registration.kind() != ChannelKind.CLIENT_SERVER || !registration.clientEnabled()) {
                continue;
            }
            String channelName = registration.name();
            registration
                    .clientConnections()
                    .attach(
                            new ZLinkBackendConnectableSocket() {
                                @Override
                                public String name() {
                                    return "clientServerAdmissionController";
                                }

                                @Override
                                public void bind(String endpoint) {
                                    throw new UnsupportedOperationException(
                                            "ClientServer client controller cannot bind");
                                }

                                @Override
                                public void connect(String endpoint) {
                                    openManualClientServerConnection(channelName, endpoint);
                                }

                                @Override
                                public void disconnect(String endpoint) {
                                    String connectionId = manualConnectionId(channelName, endpoint);
                                    sockets.removeClientServerConnection(connectionId);
                                }

                                @Override
                                public void close() {}
                            });
        }
    }

    private void attachProcessLocalClientServerAdmissions(List<ChannelRegistration> registrations) {
        for (ChannelRegistration registration : registrations) {
            if (registration.kind() != ChannelKind.CLIENT_SERVER
                    || !registration.clientEnabled()
                    || registration.serverBinds().isEmpty()) {
                continue;
            }
            ZLinkClientServerServerDescriptor local =
                    sockets.clientServerServerDescriptor(registration.name());
            if (local != null) {
                // Local selection still traverses DEALER -> ROUTER admission.
                openManualClientServerConnection(registration.name(), local.endpoint());
            }
        }
    }

    private void openManualClientServerConnection(String channelName, String endpoint) {
        String connectionId = manualConnectionId(channelName, endpoint);
        ZLinkBackendDealerSocket dealer = channelBackend.createDealerSocket(context);
        dealer.setChannelName(channelName);
        ZLinkClientServerServerDescriptor pending =
                new ZLinkClientServerServerDescriptor(
                        channelName,
                        RoutingId.from(UUID.randomUUID()),
                        1,
                        1,
                        endpoint,
                        0,
                        ZLinkFrameworkRuntimeState.PREPARING,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        "manual",
                        1,
                        Instant.EPOCH);
        try {
            sockets.addClientServerConnection(
                    connectionId,
                    pending,
                    dealer,
                    fence ->
                            infrastructureExecutor.execute(
                                    () ->
                                            requestManualClientServerAdmission(
                                                    connectionId,
                                                    channelName,
                                                    endpoint,
                                                    dealer,
                                                    fence)));
            ZLinkBackendSocketMonitor monitor =
                    clientServerMonitoringBackend.openSocketMonitor(dealer);
            sockets.registerClientServerMonitor(connectionId, monitor);
            ZLinkSocketMonitorDrainLoop.start(
                    "zlink-client-server-monitor",
                    monitor,
                    event -> {
                        if (isConnectionReady(event.event())) {
                            ZLinkChannelSocketRegistry.AdmissionFence fence =
                                    sockets.clientServerTransportReady(connectionId, dealer);
                            if (fence != null) {
                                requestManualClientServerAdmission(
                                        connectionId, channelName, endpoint, dealer, fence);
                            }
                        } else if (isConnectionTerminated(event.event())) {
                            sockets.clientServerTransportTerminated(connectionId, dealer);
                        }
                    });
            dealer.connect(endpoint);
            sockets.startClientServerControlReceive(connectionId);
        } catch (RuntimeException failure) {
            sockets.removeClientServerConnection(connectionId, dealer);
            throw failure;
        }
    }

    private void requestManualClientServerAdmission(
            String connectionId,
            String channelName,
            String endpoint,
            ZLinkBackendDealerSocket dealer,
            ZLinkChannelSocketRegistry.AdmissionFence fence) {
        if (!running) return;
        byte[] hello =
                ZLinkClientServerServiceWire.encodeHello(
                        new ZLinkClientServerServiceWire.Hello(
                                channelName,
                                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                                Integer.MAX_VALUE));
        try (Message message = Message.from(hello)) {
            dealer.request(
                            List.of(message),
                            defaultRequestTimeout(channelName),
                            dealer.receiveAdmission(),
                            null)
                    .whenComplete(
                            (reply, failure) -> {
                                if (failure != null) {
                                    if (sockets.retryTimedOutClientServerAdmission(
                                            connectionId,
                                            fence,
                                            failure,
                                            infrastructureExecutor,
                                            next ->
                                                    requestManualClientServerAdmission(
                                                            connectionId,
                                                            channelName,
                                                            endpoint,
                                                            dealer,
                                                            next))) {
                                        return;
                                    }
                                    sockets.clientServerTransportTerminated(connectionId, dealer);
                                    return;
                                }
                                completeManualClientServerAdmission(
                                        connectionId, channelName, endpoint, fence, reply);
                            });
        } catch (ZlinkSubmitException ignored) {
            // A monitor callback may race with draining or socket teardown.
            // Treat the failed admission request as a terminated candidate;
            // reconnect policy decides whether a later attempt is required.
            sockets.clientServerTransportTerminated(connectionId, dealer);
        }
    }

    private static String manualConnectionId(String channelName, String endpoint) {
        return "manual\0" + channelName + '\0' + endpoint;
    }

    private void completeManualClientServerAdmission(
            String connectionId,
            String channelName,
            String endpoint,
            ZLinkChannelSocketRegistry.AdmissionFence fence,
            ZLinkBackendReceived reply) {
        try (reply) {
            if (reply.result() != ZLinkBackendRequestResult.OK) {
                sockets.restartClientServerAdmission(connectionId, fence);
                return;
            }
            ZLinkClientServerServiceWire.Control control =
                    ZLinkClientServerServiceWire.decode(reply.parts());
            if (!(control instanceof ZLinkClientServerServiceWire.Admit admit)
                    || !admit.admission().channelName().equals(channelName)
                    || !admit.admission()
                            .securityIdentity()
                            .equals(ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY)) {
                sockets.restartClientServerAdmission(connectionId, fence);
                return;
            }
            ZLinkClientServerServiceWire.Admission value = admit.admission();
            ZLinkClientServerServerDescriptor descriptor =
                    new ZLinkClientServerServerDescriptor(
                            value.channelName(),
                            value.serverRid(),
                            value.lifecycleGeneration(),
                            value.descriptorRevision(),
                            value.advertisedEndpoint(),
                            value.weight(),
                            value.state(),
                            value.securityIdentity(),
                            "manual",
                            1,
                            Instant.EPOCH);
            sockets.admitClientServerConnection(connectionId, descriptor, fence);
        } catch (RuntimeException failure) {
            sockets.restartClientServerAdmission(connectionId, fence);
        }
    }

    private static boolean isConnectionReady(String event) {
        return "CONNECTION_READY".equals(event) || "ConnectionReady".equals(event);
    }

    private static boolean isConnectionTerminated(String event) {
        return "DISCONNECTED".equals(event)
                || "CLOSED".equals(event)
                || "HANDSHAKE_FAILED_NO_DETAIL".equals(event)
                || "HANDSHAKE_FAILED_PROTOCOL".equals(event)
                || "HANDSHAKE_FAILED_AUTH".equals(event)
                || "Disconnected".equals(event)
                || "Closed".equals(event);
    }

    @Override
    public ZLinkSendCall sendToChannel(String channelName, Object message) {
        return callFactories.sendToChannel(channelName, message);
    }

    @Override
    public ZLinkRequestCall requestToChannel(String channelName, Object message) {
        return callFactories.requestToChannel(channelName, message);
    }

    @Override
    public ZLinkFanoutPublishCall publish(String channelName, Object message) {
        return callFactories.publish(channelName, message);
    }

    @Override
    public ZLinkFanoutPublishCall publish(String channelName, String topic, Object message) {
        return callFactories.publish(channelName, topic, message);
    }

    @Override
    public ZLinkSendCall sendToNode(String meshName, RoutingId target, Object message) {
        return callFactories.sendToNode(meshName, target, message);
    }

    @Override
    public ZLinkSpotSendCall sendToSpot(String spotId, Object message) {
        return callFactories.sendToSpot(spotId, message);
    }

    @Override
    public ZLinkRequestCall requestToNode(String meshName, RoutingId target, Object message) {
        return callFactories.requestToNode(meshName, target, message);
    }

    @Override
    public ZLinkSpotRequestCall requestToSpot(String spotId, Object message) {
        return callFactories.requestToSpot(spotId, message);
    }

    static void requireApplicationFanoutTopic(String topic) {
        ZLinkChannelCalls.requireApplicationFanoutTopic(topic);
    }

    String requestSourceMeshName() {
        Supplier<ZLinkInternalSpotNode> source = requestSourceMeshOwner;
        ZLinkInternalSpotNode owner = source == null ? null : source.get();
        return owner == null ? null : owner.name();
    }

    private volatile systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime
            instanceSpotCallRuntime;

    public void setCallFactories(ZLinkChannelCalls value) {
        callFactories = Objects.requireNonNull(value, "value");
    }

    public ZLinkServiceOperationRegistry spotRequestOperations() {
        return callRuntime.operations;
    }

    ZLinkChannelCallRuntime callRuntimeForCalls() {
        return callRuntime;
    }

    SpotTransportAddressResolver spotAddressResolverForCalls() {
        return spotAddressResolver;
    }

    systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime
            instanceSpotsForCalls() {
        return instanceSpotCallRuntime;
    }

    public void registerInstanceSpotCallRuntime(
            systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime runtime) {
        instanceSpotCallRuntime = Objects.requireNonNull(runtime, "runtime");
    }

    private static SpotTransportAddressResolver resolveSpotAddressResolver(
            ZLinkHandlerActivator handlerFactory) {
        return (SpotTransportAddressResolver)
                handlerFactory.findService(SpotTransportAddressResolver.class);
    }

    public void registerSpotRouteBridgeOwner(Supplier<ZLinkInternalSpotNode> owner) {
        this.spotRouteBridgeOwner = Objects.requireNonNull(owner, "owner");
    }

    public void registerRequestSourceMeshOwner(Supplier<ZLinkInternalSpotNode> owner) {
        this.requestSourceMeshOwner = Objects.requireNonNull(owner, "owner");
    }

    public void registerSpotRouteBridgeDispatchDrainer(Runnable drainer) {
        spotRouteBridgeDrainer.setDispatchDrainer(Objects.requireNonNull(drainer, "drainer"));
    }

    public boolean attachSpotRouteBridgeToServer(String channelName, ZLinkInternalSpotNode node) {
        ZLinkBackendRouterSocket router = sockets.server(channelName);
        if (router == null) {
            router = sockets.routeRouter(channelName);
        }
        if (router == null) {
            return false;
        }
        ZLinkBackendSpotRouteBridge bridge = node.createRouteBridge();
        bridge.attachRouterChannel(channelName, router);
        sockets.registerSpotRouteBridge(channelName, bridge);
        return true;
    }

    public void registerSpotRouterNode(String routerChannelId, ZLinkInternalSpotNode node) {
        String channelId = requireRouterChannelId(routerChannelId);
        sockets.registerSpotRouterNode(channelId, Objects.requireNonNull(node, "node"));
    }

    private Duration defaultRequestTimeout(String channelName) {
        ChannelRegistration registration = sockets.registration(channelName);
        if (registration != null && registration.defaultRequestTimeout() != null) {
            return registration.defaultRequestTimeout();
        }
        return defaultRequestTimeout;
    }

    Duration effectiveRouteTimeout(Duration timeout) {
        return timeout == null || timeout.isZero() ? defaultRequestTimeout : timeout;
    }

    public void registerRouteInternalRequestHandler(
            String packetName, RouteInternalRequestHandler handler) {
        if (packetName == null || packetName.isBlank()) {
            throw new ZLinkConfigurationException("internal route packet name is required");
        }
        dispatchRegistry.registerInternalRequest(
                packetName, Objects.requireNonNull(handler, "handler"));
    }

    /** Sends one framework-internal request without exposing its packet as a public codec type. */
    public CompletionStage<Message> requestInternalToNode(
            String channelName,
            RoutingId target,
            String packetName,
            Message payload,
            Duration timeout) {
        Duration effectiveTimeout = effectiveRouteTimeout(timeout);
        List<Message> requestParts =
                ZLinkChannelCallRuntime.parts(
                        channelName,
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        Optional.of(packetName),
                        payload,
                        ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE);
        var result =
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        .<ZLinkBackendReceived, Message>prepareOperation(
                                systems.zlink.framework.runtime.internal.service
                                        .ZLinkServiceOperationIds.next(),
                                reply -> {
                                    if (reply.result() != ZLinkBackendRequestResult.OK) {
                                        throw systems.zlink.framework.runtime.internal.backend
                                                .ZLinkRequestFailureMapping.receivedFailure(
                                                reply.result()
                                                        .toFrameworkErrorKind(reply.failureCode()),
                                                "internal route request failed: " + reply.result(),
                                                reply.failureCode(),
                                                java.util.Map.of());
                                    }
                                    if (reply.parts().isEmpty())
                                        throw new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                                "internal route request reply was empty: "
                                                        + packetName);
                                    return Message.from(reply.parts().get(0));
                                },
                                Message::close,
                                ZLinkChannelCallRuntime::requestFailure,
                                (caller, failure) -> requestParts.forEach(Message::close));
        try {
            callRuntime.requestRoute(
                    result.id(),
                    requireRouteRouter(channelName),
                    target,
                    requestParts,
                    effectiveTimeout,
                    null,
                    result);
        } catch (RuntimeException | Error failure) {
            result.rejectSubmission(failure);
        }
        return ZLinkSerialExecutionQueue.manageCurrent(result);
    }

    /** Borrows the parts for callers that retain them through transport admission. */
    public CompletionStage<Void> sendToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            List<Message> spotParts) {
        return sendToSpotViaRouterChannel(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                0L,
                0L,
                spotParts);
    }

    /** Takes ownership of the parts until routed transport admission settles. */
    public CompletionStage<Void> sendOwnedPartsToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            List<Message> spotParts) {
        return sendToSpotViaRouterChannel(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                0L,
                0L,
                spotParts,
                () -> ZLinkFrameworkMultipartView.closeAll(spotParts));
    }

    private CompletionStage<Void> sendToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> spotParts) {
        return sendToSpotViaRouterChannel(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                spotParts,
                () -> {});
    }

    private CompletionStage<Void> sendToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> spotParts,
            Runnable release) {
        return callRuntime.submitSend(
                () ->
                        sockets.submitToSpot(
                                routerChannelId,
                                targetNodeRid,
                                spotRouteBridgeOwner,
                                bridge -> {
                                    CompletableFuture<Void> result = new CompletableFuture<>();
                                    ZLinkSpotRouteBridgeDispatcher.submitSend(
                                            bridge,
                                            routerChannelId,
                                            targetNodeRid,
                                            targetSpotId,
                                            copyMessages(spotParts),
                                            result);
                                    return result;
                                },
                                node ->
                                        ZLinkSpotRouterNodeDispatcher.send(
                                                routerChannelId,
                                                node,
                                                targetNodeRid,
                                                targetSpotId,
                                                targetSpotGeneration,
                                                targetNodeGeneration,
                                                authorityOwnerGeneration,
                                                ownerLeaseGeneration,
                                                spotParts)),
                release);
    }

    public CompletionStage<List<Message>> requestToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            List<Message> spotParts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        return requestToSpotViaRouterChannel(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                0L,
                0L,
                spotParts,
                timeout,
                requestAdmission);
    }

    public CompletionStage<List<Message>> requestToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            List<Message> spotParts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        return callRuntime.requestToSpot(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                0L,
                0L,
                spotParts,
                timeout,
                requestAdmission);
    }

    public CompletionStage<List<Message>> requestToSpotViaRouterChannel(
            String routerChannelId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> spotParts,
            ZLinkServiceOperationRegistry operations,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            CompletableFuture<Void> requestAdmission) {
        return sockets.submitToSpot(
                routerChannelId,
                targetNodeRid,
                spotRouteBridgeOwner,
                bridge -> {
                    CompletableFuture<List<Message>> result = new CompletableFuture<>();
                    ZLinkCompletionBridge.forwardCancellation(operation.completion(), result);
                    ZLinkSpotRouteBridgeDispatcher.submitRequest(
                            bridge,
                            routerChannelId,
                            targetNodeRid,
                            targetSpotId,
                            targetNodeGeneration,
                            copyMessages(spotParts),
                            operations.remainingTimeout(operation.id()),
                            result,
                            requestAdmission);
                    return result;
                },
                node ->
                        ZLinkSpotRouterNodeDispatcher.request(
                                routerChannelId,
                                node,
                                targetNodeRid,
                                targetSpotId,
                                targetSpotGeneration,
                                targetNodeGeneration,
                                authorityOwnerGeneration,
                                ownerLeaseGeneration,
                                spotParts,
                                operations,
                                operation,
                                requestAdmission));
    }

    @Override
    public void close() {
        try {
            closeCore(null);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new CompletionException(failure);
        } catch (TimeoutException | ExecutionException failure) {
            throw new CompletionException(failure);
        }
    }

    /** Completes the channel teardown using the host's absolute shutdown deadline. */
    public CompletionStage<Void> closeAsync(long deadline) {

        CompletableFuture<Void> completion = new CompletableFuture<>();
        Thread.ofVirtual()
                .name("zlink-java-channel-close")
                .start(
                        () -> {
                            try {
                                closeCore(deadline);
                                completion.complete(null);
                            } catch (Throwable failure) {
                                completion.completeExceptionally(failure);
                            }
                        });
        return completion;
    }

    public void markClientServerDraining() {
        sockets.markClientServerDraining();
    }

    public AutoCloseable bindOwnerAdmission(
            systems.zlink.framework.runtime.locations.ZLinkLocationRuntime locationRuntime) {
        Objects.requireNonNull(locationRuntime, "locationRuntime");
        AutoCloseable subscription =
                locationRuntime.addOwnerAdmissionListener(
                        open -> sockets.setClientServerFenced(!open));
        AutoCloseable previous = ownerAdmissionSubscription;
        ownerAdmissionSubscription = subscription;
        if (previous != null) {
            try {
                previous.close();
            } catch (Exception ignored) {
            }
        }
        return subscription;
    }

    long reportedDispatchErrorCount() {
        return dispatchErrors.reportedCount();
    }

    ZLinkClientServerServerState clientServerServerState(String channelName) {
        return sockets.clientServerServerState(channelName);
    }

    public CompletionStage<Void> awaitClientServerQuiescence() {
        return dispatchRegistry.awaitQuiescence();
    }

    private void closeCore(Long deadline)
            throws InterruptedException, TimeoutException, ExecutionException {
        AutoCloseable subscription = ownerAdmissionSubscription;
        ownerAdmissionSubscription = null;
        if (subscription != null) {
            try {
                subscription.close();
            } catch (Exception ignored) {
            }
        }
        markClientServerDraining();
        beginClose();
        // Location stop removes native connections, so settle their liveness callers first.
        timeoutExecutor.shutdownNow();
        infrastructureExecutor.shutdown();
        boolean terminatedWithinDeadline = awaitTerminated(timeoutExecutor, deadline);
        terminatedWithinDeadline &= awaitTerminated(infrastructureExecutor, deadline);
        try {
            // Spec 03-client-server-channel §6: wait for accepted handlers and replies to finish
            // before removing Store descriptors.
            Throwable quiescenceFailure = null;
            try {
                awaitWithinDeadline(dispatchRegistry.awaitQuiescence(), deadline);
            } catch (InterruptedException | TimeoutException | ExecutionException failure) {
                quiescenceFailure = failure;
            }
            CompletionStage<Void> clientServerStop = CompletableFuture.completedFuture(null);
            if (clientServerLocationRuntime != null) {
                clientServerStop = clientServerLocationRuntime.stop();
            }
            CompletionStage<Void> fanoutStop = CompletableFuture.completedFuture(null);
            if (fanoutLocationRuntime != null) {
                fanoutStop = fanoutLocationRuntime.stop();
            }
            if (manualFanoutRuntime != null) {
                manualFanoutRuntime.close();
            }
            awaitInfrastructureSettlement("ClientServer location", clientServerStop, deadline);
            awaitInfrastructureSettlement("fanout location", fanoutStop, deadline);
            if (quiescenceFailure instanceof InterruptedException interrupted) {
                throw interrupted;
            }
            if (quiescenceFailure instanceof TimeoutException timeout) {
                throw timeout;
            }
            if (quiescenceFailure instanceof ExecutionException execution) {
                throw execution;
            }
        } finally {
            receiveLoops.close();
            receiveLoops.awaitTermination();
            closeSpotRouteBridges();
            sockets.closeAll(deadline);
            if (ownsContext) {
                context.close();
            }
            if (!terminatedWithinDeadline) {
                throw new TimeoutException(
                        "host shutdown deadline expired stopping Channel infrastructure");
            }
        }
    }

    private static void awaitInfrastructureSettlement(
            String owner, CompletionStage<Void> settlement, Long deadline)
            throws InterruptedException, TimeoutException {
        try {
            awaitWithinDeadline(settlement, deadline);
        } catch (ExecutionException failure) {
            LOGGER.log(
                    Level.WARNING,
                    owner + " cleanup failed while closing the channel runtime",
                    failure.getCause());
        }
    }

    private static void awaitWithinDeadline(CompletionStage<Void> stage, Long deadline)
            throws InterruptedException, TimeoutException, ExecutionException {
        if (deadline == null) {
            stage.toCompletableFuture().get();
            return;
        }
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0L) {
            throw new TimeoutException("host shutdown deadline expired");
        }
        stage.toCompletableFuture().get(remaining, TimeUnit.NANOSECONDS);
    }

    public void closeSpotRouteBridges() {
        sockets.closeSpotRouteBridges();
    }

    public void beginClose() {
        running = false;
        callRuntime.beginClose();
        sockets.rejectPendingAdmission();
        dispatchRegistry.sealClosingAdmission();
    }

    private void scheduleInfrastructureAtFixedRate(
            Runnable task, long initialDelay, long period, TimeUnit unit) {
        AtomicBoolean admitted = new AtomicBoolean();
        timeoutExecutor.scheduleAtFixedRate(
                () -> signalInfrastructure(admitted, task), initialDelay, period, unit);
    }

    private void signalInfrastructure(AtomicBoolean admitted, Runnable task) {
        if (!running || !admitted.compareAndSet(false, true)) {
            return;
        }
        try {
            infrastructureExecutor.execute(
                    () -> {
                        try {
                            if (running) {
                                task.run();
                            }
                        } finally {
                            admitted.set(false);
                        }
                    });
        } catch (RejectedExecutionException closing) {
            admitted.set(false);
            if (running) {
                throw closing;
            }
        }
    }

    private static boolean awaitTerminated(ExecutorService executor, Long deadline)
            throws InterruptedException {
        boolean withinDeadline = deadline == null || executor.isTerminated();
        if (!withinDeadline) {
            long remaining = Math.max(0L, deadline - System.nanoTime());
            withinDeadline = executor.awaitTermination(remaining, TimeUnit.NANOSECONDS);
        }
        // Expiry determines the host result, but cannot let a later teardown stage destroy
        // the shared context while a binding call is still running (shutdown spec §14).
        while (!executor.isTerminated()) {
            executor.awaitTermination(Long.MAX_VALUE, TimeUnit.NANOSECONDS);
        }
        return withinDeadline;
    }

    private ZLinkBackendSpotRouteBridge requireSpotRouteBridge(String channelName) {
        ZLinkBackendSpotRouteBridge existing = sockets.spotRouteBridge(channelName);
        if (existing != null) {
            return existing;
        }
        ZLinkBackendSpotRouteBridge bridge =
                sockets.requireSpotRouteBridge(channelName, spotRouteBridgeOwner);
        return bridge;
    }

    private ZLinkBackendSpotRouteBridge resolveSpotRouteBridgeForDispatch(String channelName) {
        return spotRouteBridgeOwner == null ? null : requireSpotRouteBridge(channelName);
    }

    ZLinkBackendPublisherSocket requirePublisher(String channelName) {
        ZLinkBackendPublisherSocket publisher = sockets.publisher(channelName);
        if (publisher == null) {
            throw new ZLinkConfigurationException(
                    "fanout publisher is not configured: " + channelName);
        }
        return publisher;
    }

    ZLinkBackendRouterSocket requireRouteRouter(String channelName) {
        ZLinkBackendRouterSocket router = sockets.routeRouter(channelName);
        if (router == null) {
            throw new ZLinkConfigurationException(
                    "route mesh channel is not configured: " + channelName);
        }
        return router;
    }

    static List<Message> copyMessages(List<Message> parts) {
        List<Message> copy = new ArrayList<>(parts.size());
        try {
            for (Message part : parts) {
                copy.add(Message.from(part));
            }
            return copy;
        } catch (RuntimeException ex) {
            copy.forEach(Message::close);
            throw ex;
        }
    }

    private void startRequestLoop(String channelName, ZLinkBackendRouterSocket router) {
        var serverPeers = sockets.clientServerServerPeersForChannel(channelName);
        ZLinkClientServerServerState serverState = sockets.clientServerServerState(channelName);
        receiveLoops.startRequest(
                router,
                serverState == null ? null : serverState::onMonitorEvent,
                (received, permit) -> {
                    if (!received.isSinglePart()) {
                        reportReceiveFailure(
                                ZLinkDispatchErrorSurface.CHANNEL,
                                received.replyToken().isPresent()
                                        ? ZLinkDispatchMessageKind.REQUEST
                                        : ZLinkDispatchMessageKind.SEND,
                                channelName,
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "record must contain exactly one Core part"));
                        return false;
                    }
                    int kind = ZLinkRecordCodec.peekKind(received.singlePartOrThrow().dataBuffer());
                    if (kind == ZLinkRecordCodec.SERVICE) {
                        ZLinkRecordCodec.Ranges ranges;
                        try {
                            ranges =
                                    ZLinkRecordCodec.decode(
                                            received.singlePartOrThrow().dataBuffer());
                        } catch (IllegalArgumentException malformed) {
                            reportReceiveFailure(
                                    ZLinkDispatchErrorSurface.CHANNEL,
                                    received.replyToken().isPresent()
                                            ? ZLinkDispatchMessageKind.REQUEST
                                            : ZLinkDispatchMessageKind.SEND,
                                    channelName,
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                            malformed.getMessage(),
                                            malformed));
                            return false;
                        }
                        sockets.handleClientServerControl(
                                channelName, router, received, serverPeers, ranges);
                        return false;
                    }
                    if (kind != ZLinkRecordCodec.CHANNEL) {
                        reportReceiveFailure(
                                ZLinkDispatchErrorSurface.CHANNEL,
                                received.replyToken().isPresent()
                                        ? ZLinkDispatchMessageKind.REQUEST
                                        : ZLinkDispatchMessageKind.SEND,
                                channelName,
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "unknown record kind " + kind));
                        return false;
                    }
                    sockets.recordClientServerApplication(serverPeers, received);
                    return messageDispatcher.dispatchClientServerRaw(channelName, received, permit);
                },
                error ->
                        reportReceiveFailure(
                                ZLinkDispatchErrorSurface.CHANNEL,
                                ZLinkDispatchMessageKind.REQUEST,
                                channelName,
                                error));
    }

    public boolean dispatchSpotRouteBridgePacket(ZLinkBackendReceived received) {
        return routeDispatcher.dispatchBridgePacket(received);
    }

    static boolean looksLikeSpotRouteBridgePacket(List<Message> parts) {
        if (parts.isEmpty()) {
            return false;
        }
        String packetName = parts.get(0).toUtf8String();
        return SPOT_ROUTE_BRIDGE_SEND_PACKET_NAME.equals(packetName)
                || SPOT_ROUTE_BRIDGE_REQUEST_PACKET_NAME.equals(packetName);
    }

    static boolean sameMessageParts(List<byte[]> expected, List<Message> actual) {
        if (expected.size() != actual.size()) {
            return false;
        }
        for (int i = 0; i < expected.size(); i++) {
            if (!Arrays.equals(expected.get(i), actual.get(i).toByteArray())) {
                return false;
            }
        }
        return true;
    }

    static boolean sameFirstMessagePart(List<byte[]> expected, List<Message> actual) {
        if (expected.isEmpty() || actual.isEmpty()) {
            return false;
        }
        return Arrays.equals(expected.get(0), actual.get(0).toByteArray());
    }

    /** The failure a framework error reply carries, or {@code null} for any other reply. */
    static ZLinkFrameworkException frameworkErrorReplyFailure(List<Message> parts) {
        return ZLinkFrameworkErrorReply.failure(parts);
    }

    private void startRouteLoop(String channelName, ZLinkBackendRouterSocket router) {
        receiveLoops.startRoute(
                router,
                sockets.routeSocketLock(channelName, this),
                () -> spotRouteBridgeDrainer.drainNow(channelName),
                received -> routeDispatcher.dispatch(channelName, router, received),
                error ->
                        reportReceiveFailure(
                                ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                                ZLinkDispatchMessageKind.REQUEST,
                                channelName,
                                error));
    }

    private void reportReceiveFailure(
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind messageKind,
            String channelName,
            Throwable error) {
        dispatchReporter.report(
                surface,
                messageKind,
                ZLinkDispatchErrorReason.INVALID_FRAME,
                ZLinkDispatchErrorAction.DROP,
                null,
                channelName,
                null,
                error);
    }

    static boolean isNoDataReceive(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof ZlinkRecvException ex) {
                return ex.getResult() == systems.zlink.contracts.sockets.RecvResult.NO_DATA;
            }
            current = current.getCause();
        }
        return false;
    }

    private void startSubscribeLoop(String channelName, ZLinkBackendSubscriberSocket subscriber) {
        receiveLoops.startSubscribe(
                subscriber,
                received -> messageDispatcher.dispatchPublish(channelName, received),
                error ->
                        reportReceiveFailure(
                                ZLinkDispatchErrorSurface.CHANNEL,
                                ZLinkDispatchMessageKind.PUBLISH,
                                channelName,
                                error));
    }

    static String requestErrorSummary(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof ZlinkRequestException request) {
                return "request result="
                        + request.getResult()
                        + ", errno="
                        + request.getNativeErrno();
            }
            if (current instanceof ZlinkSubmitException submit) {
                return "submit result=" + submit.getResult() + ", errno=" + submit.getNativeErrno();
            }
            current = current.getCause();
        }
        return String.valueOf(error);
    }

    @FunctionalInterface
    public interface RouteInternalRequestHandler {
        CompletionStage<Message> handle(RoutingId sourceRoutingId, Message payload);
    }
}
