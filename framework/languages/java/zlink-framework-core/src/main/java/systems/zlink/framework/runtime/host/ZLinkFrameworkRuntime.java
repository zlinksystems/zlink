package systems.zlink.framework.runtime.host;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActorClient;
import systems.zlink.framework.actors.ZLinkActorDirectory;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.channels.ZLinkChannelRuntimeOptions;
import systems.zlink.framework.channels.ZLinkClient;
import systems.zlink.framework.channels.ZLinkFanoutClient;
import systems.zlink.framework.channels.ZLinkRouteClient;
import systems.zlink.framework.channels.ZLinkRouteMeshRuntimeOptions;
import systems.zlink.framework.configuration.ZLinkMessageFlowControl;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationReadiness;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkLocationRuntimeQuery;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkClientServerRuntime;
import systems.zlink.framework.monitoring.ZLinkFanoutRuntime;
import systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkListenerStatus;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.monitoring.ZLinkRouteMeshRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.channels.ZLinkMeshApplicationDispatcher;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectServerDescriptorPublisher.RoutingIdCollisionException;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreNewsMesh;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkEndedInstanceCreationCleanup;
import systems.zlink.framework.runtime.locations.ZLinkLocationAutoConnectHost;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkLocationReadinessService;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.mesh.ZLinkMeshNodesRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.spots.SpotNodeRegistration;
import systems.zlink.framework.runtime.spots.ZLinkSpotRuntime;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime.RelocationAuthorityErrorException;
import systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime.RelocationBlockedException;
import systems.zlink.framework.runtime.streams.ZLinkStreamRuntime;
import systems.zlink.framework.spots.ActorSpotHandleResolver;
import systems.zlink.framework.spots.SpotHandleResolver;
import systems.zlink.framework.spots.ZLinkSpotManager;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkSpotPublisherClient;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Logger;

public final class ZLinkFrameworkRuntime implements AutoCloseable, ZLinkMessageFlowControl {
    public static final Duration DEFAULT_TERMINATION_DEADLINE = Duration.ofSeconds(30);
    private static final long RELOCATION_TARGET_WAIT_POLL_MILLIS = 25;
    private static final long EXECUTOR_GRACEFUL_SHUTDOWN_SECONDS = 1;
    private static final long EXECUTOR_FORCED_SHUTDOWN_SECONDS = 4;
    private volatile CallServices callServices;

    private record CallServices(
            ZLinkChannelRuntime channels,
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            systems.zlink.framework.runtime.actors.ZLinkActorClientRuntime actorClient) {}

    private final systems.zlink.framework.runtime.channels.ZLinkChannelCalls channelCalls;
    private final ZLinkMessageSerializer callSerializer;
    private final ZLinkActorClient actorCalls;
    private final ZLinkActorManager actorManagerCalls;
    private final ZLinkSpotManager spotManagerCalls;
    private final ZLinkSpotPublisherClient publisherCalls;
    private final ZLinkSpotOutbound outboundCalls = ZLinkSpotRuntime.ambientOutbound();

    private ZLinkSpotRuntime callSpots() {
        var value = admitCall().spots();
        if (value == null) throw new ZLinkConfigurationException("Spot runtime is not configured");
        return value;
    }

    private String selectObjectMesh(String requestedMesh) {
        if (locationStores == null) {
            throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    "Location Store is not configured");
        }
        return systems.zlink.framework.runtime.mesh.ZLinkObjectMeshSelection.resolve(
                requestedMesh, registration.meshNodes(), meshNodes.nodesByName().keySet());
    }

    private ZLinkActorRuntime callActors(String selectedMesh) {
        var value = admitCall().actors();
        if (value == null) {
            throw new ZLinkFrameworkException(
                    selectedMesh == null
                            ? ZLinkFrameworkErrorKind.NOT_CONFIGURED
                            : ZLinkFrameworkErrorKind.NOT_FOUND,
                    selectedMesh == null
                            ? "Actor runtime is not configured"
                            : "Actor Mesh was not found: " + selectedMesh);
        }
        return value;
    }

    private systems.zlink.framework.runtime.actors.ZLinkActorClientRuntime callActorClient() {
        var value = admitCall().actorClient();
        if (value == null)
            throw new ZLinkConfigurationException(
                    "Actor client requires a SPOT node and location store");
        return value;
    }

    private CallServices admitCall() {
        if (closeGate.closing() || hostStop.draining()) {
            throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    "framework runtime is shutting down");
        }
        CallServices services = callServices;
        if (services == null) {
            throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "framework runtime has not started");
        }
        return services;
    }

    private final List<ZLinkMeshApplicationDispatcher> meshDispatchers =
            new java.util.concurrent.CopyOnWriteArrayList<>();
    final ZLinkMeshNodesRuntime meshNodes = new ZLinkMeshNodesRuntime();
    systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime spotRetire;
    private ZLinkActorDirectory actorDirectory;
    private ZLinkStreamRuntime streams;
    private ZLinkBackendContext backendContext;
    private final systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
            applicationJobQueue;
    private final ZLinkStateLane capacityStateLane = new ZLinkStateLane();
    private ZLinkRuntimeMetrics.Registration objectCapacityMetricRegistration = () -> {};
    private final List<ZLinkRuntimeMetrics.Registration> activationMetricRegistrations =
            new ArrayList<>();
    private ZLinkRuntimeMetrics.Registration hostStateMetricRegistration = () -> {};
    private ZLinkRuntimeMetrics.Registration capacityMetricRegistration = () -> {};
    private ZLinkRuntimeMetrics.Registration applicationJobQueuePressureMetricRegistration =
            () -> {};
    private ZLinkRuntimeMetrics.Registration meshTopologyMetricRegistration = () -> {};
    private long capacityMeasurementEpoch;
    private systems.zlink.framework.monitoring.ZLinkCoreHwmStatus lastCoreHwmStatus;
    private final AtomicBoolean coreHwmContextActive = new AtomicBoolean(false);
    private final ZLinkFrameworkRegistration registration;
    private final systems.zlink.framework.runtime.channels.ZLinkTopologyRuntimeViews
            topologyRuntime;
    private ZLinkRegisteredLocationStores locationStores;
    final ZLinkMeshDrainCoordinator meshDrains;
    ZLinkLocationRuntime locationRuntime;
    private ZLinkLocationRuntimeQuery locationRuntimeQuery;
    private ZLinkLocationLifecycle locationLifecycle;
    ZLinkLocationAutoConnectHost locationAutoConnectHost;
    private ZLinkEndedInstanceCreationCleanup endedInstanceCreationCleanup;
    private systems.zlink.framework.runtime.internal.locations.ZLinkObjectServerDescriptorPublisher
            objectDescriptors;
    private volatile ZLinkRouteMeshRuntimeOptions routeMeshRuntimeOptions;
    private SpotTransportAddressResolver spotTransportAddressResolver;
    ZLinkStoreLocationResolvers storeLocationResolvers;
    private final AtomicBoolean spotRuntimeStopped = new AtomicBoolean(false);
    private final CompletableFuture<Void> startupReady = new CompletableFuture<>();
    private final AtomicReference<ZLinkFrameworkRuntimeState> runtimeState =
            new AtomicReference<>(ZLinkFrameworkRuntimeState.PREPARING);
    private final AtomicReference<CompletableFuture<ZLinkTerminationResult>> activeTermination =
            new AtomicReference<>();
    final AtomicReference<RelocationOperation> activeRelocation = new AtomicReference<>();
    private volatile Instant relocationDeadline;
    // Orders a preflight that outlived its operation with the reopening of placement.
    private final Object relocationPlacement = new Object();

    private Instant reportedDeadline() {
        var deadline = hostStop.deadline();
        return deadline == null ? relocationDeadline : deadline.wallTime();
    }

    private final AtomicReference<ZLinkFrameworkRelocationResult> lastRelocationResult =
            new AtomicReference<>();
    private final AtomicReference<ZLinkFrameworkTerminationResult> lastTerminationResult =
            new AtomicReference<>();
    private final ZLinkCloseGate closeGate = new ZLinkCloseGate();
    final ZLinkHostStop hostStop =
            new ZLinkHostStop(
                    new ZLinkHostStop.Operations() {
                        @Override
                        public void expireStores() {
                            registration.locations().storeLifetime().expire();
                        }

                        @Override
                        public boolean handedOffStoreCalls() {
                            return registration.locations().storeLifetime().handedOff();
                        }

                        @Override
                        public void releaseWaits() {
                            try {
                                if (registration.serialExecutor()
                                        instanceof
                                        systems.zlink.framework.runtime.internal.handlers
                                                        .ZLinkSerialTaskExecutor
                                                serial) serial.expire();
                                meshDispatchers.forEach(ZLinkMeshApplicationDispatcher::expire);
                                if (channels() != null) channels().releaseClientServerWaits();
                            } finally {
                                meshNodes
                                        .nodesByName()
                                        .values()
                                        .forEach(ZLinkInternalMeshNode::cancelPendingOperations);
                            }
                        }

                        @Override
                        public CompletionStage<Throwable> closeForced() {
                            return closeAsync().handle((closed, failure) -> failure);
                        }
                    });
    // Shared, runtime-mutable message-flow mode cell, installed into the diagnostics
    // options so every surface observes setMessageFlowMode live.
    private final AtomicReference<ZLinkMessageFlowLogMode> messageFlowMode;
    private final ZLinkRuntimeEventDispatcher eventDispatcher;
    private static final String RUNTIME_STATUS_SOURCE = "host";
    private final systems.zlink.framework.runtime.internal.monitoring.ZLinkTopologyStatusSource<
                    systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus>
            runtimeStatusSource =
                    new systems.zlink.framework.runtime.internal.monitoring
                            .ZLinkTopologyStatusSource<>(
                            (key, previous) -> runtimeStatus(),
                            status ->
                                    List.of(
                                            status.state(),
                                            status.isReady(),
                                            status.acceptingWork(),
                                            status.capacity(),
                                            status.deadline(),
                                            status.relocationResult(),
                                            status.terminationResult(),
                                            status.safeToShutdown()),
                            (status, sequence) ->
                                    new ZLinkFrameworkRuntimeStatus(
                                            status.state(),
                                            status.isReady(),
                                            status.acceptingWork(),
                                            status.deadline(),
                                            status.relocationResult(),
                                            status.terminationResult(),
                                            status.safeToShutdown(),
                                            status.capacity(),
                                            sequence,
                                            status.observedAt()),
                            ZLinkFrameworkRuntimeStatus::sequence,
                            status ->
                                    status.state() == ZLinkFrameworkRuntimeState.STOPPED
                                            || status.state() == ZLinkFrameworkRuntimeState.ERROR,
                            status -> status.state() == ZLinkFrameworkRuntimeState.RELOCATED);
    private final ZLinkRouteMeshRuntimeView routeMeshRuntime = new ZLinkRouteMeshRuntimeView(this);

    private final systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.Host
            telemetryHost;

    private ZLinkFrameworkRuntime(
            DefaultZLinkFrameworkOptions options, ZLinkRuntimeEventDispatcher eventDispatcher) {
        this(options, eventDispatcher, ZLinkFrameworkRuntimeConstruction.defaults());
    }

    private ZLinkFrameworkRuntime(
            DefaultZLinkFrameworkOptions options,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkFrameworkRuntimeConstruction construction) {
        eventDispatcher =
                eventDispatcher == null ? new ZLinkRuntimeEventDispatcher() : eventDispatcher;
        this.eventDispatcher = eventDispatcher;
        this.registration = options.registration();
        this.topologyRuntime =
                new systems.zlink.framework.runtime.channels.ZLinkTopologyRuntimeViews(
                        registration.channels(), this::channels, () -> runtimeState.get());
        this.callSerializer = serializerFor(options);
        this.actorCalls =
                new systems.zlink.framework.runtime.actors.ZLinkActorClientCalls(
                        this::callActorClient);
        this.actorManagerCalls =
                new systems.zlink.framework.runtime.actors.ZLinkActorManagerCalls(
                        () -> admitCall().actors(),
                        registration.defaultRequestTimeout(),
                        registration.meshNodes().isEmpty()
                                        && registration.spotNodes().stream()
                                                .anyMatch(node -> !node.actorFactories().isEmpty())
                                ? java.util.function.UnaryOperator.identity()
                                : this::selectObjectMesh);
        this.spotManagerCalls =
                new systems.zlink.framework.runtime.spots.ZLinkSpotManagerCalls(
                        () -> admitCall().spots(), this::selectObjectMesh);
        this.publisherCalls =
                ZLinkSpotRuntime.publisherCalls(
                        this::callSpots, callSerializer, registration.codecs()::contentTypeFor);
        this.channelCalls =
                new systems.zlink.framework.runtime.channels.ZLinkChannelCalls(
                        registration, callSerializer, () -> admitCall().channels());
        this.telemetryHost =
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.openHost();
        this.applicationJobQueue = this.registration.applicationJobQueue();
        this.applicationJobQueue.bindTelemetryHost(telemetryHost);
        this.meshDrains =
                construction.meshDrains() == null
                        ? new systems.zlink.framework.runtime.internal.drain
                                .ZLinkMeshDrainCoordinator(
                                this.registration.meshNodes().stream()
                                        .map(MeshNodeRegistration::meshName)
                                        .toList())
                        : construction.meshDrains().get();
        var diagnostics = this.registration.dispatchOptions().diagnostics();
        this.messageFlowMode = new AtomicReference<>(diagnostics.messageFlow());
        diagnostics.installLiveMode(this.messageFlowMode);
    }

    ZLinkChannelRuntime channels() {
        return callServices == null ? null : callServices.channels();
    }

    ZLinkSpotRuntime spots() {
        return callServices == null ? null : callServices.spots();
    }

    ZLinkActorRuntime actors() {
        return callServices == null ? null : callServices.actors();
    }

    private void startComponents(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory,
            ZLinkFrameworkRuntimeConstruction construction) {
        options.validate();
        registration.codecs().freeze();
        ZLinkMessageSerializer serializer = callSerializer;
        ZLinkBackendAdapterOptions adapterOptions =
                new ZLinkBackendAdapterOptions(options.defaultRequestTimeout(), telemetryHost);
        ZLinkStreamCodec defaultStreamCodec = defaultStreamCodec(options);
        ZLinkHandlerActivator.MutableServices runtimeHandlers =
                ZLinkHandlerActivator.services(handlerFactory);
        if (construction.channelSpotAddressResolver() != null) {
            runtimeHandlers.add(
                    systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver
                            .class,
                    construction.channelSpotAddressResolver());
        }
        runtimeHandlers.add(
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.Host.class,
                telemetryHost);
        runtimeHandlers.add(ZLinkFrameworkRegistration.class, this.registration);
        runtimeHandlers.add(ZLinkFrameworkRuntime.class, this);
        var relocationAdapters =
                new systems.zlink.framework.runtime.internal.relocation
                        .ZLinkRelocationAdapterRegistry(this.registration, handlerFactory);
        if (relocationAdapters.hasAdapters()) {
            runtimeHandlers.add(
                    systems.zlink.framework.runtime.internal.relocation
                            .ZLinkRelocationAdapterRegistry.class,
                    relocationAdapters);
        }
        ZLinkFrameworkLocationSubsystem locationSubsystem =
                ZLinkFrameworkLocationSubsystem.create(
                        this.registration,
                        runtimeHandlers,
                        eventDispatcher,
                        () -> {
                            if (!closeGate.closing()
                                    && runtimeState.get() != ZLinkFrameworkRuntimeState.ERROR) {
                                publishRuntimeState(ZLinkFrameworkRuntimeState.ERROR);
                                shutdown();
                            }
                            var deadline = hostStop.deadline();
                            return deadline == null ? null : deadline.monotonicTime();
                        },
                        () -> {
                            var deadline = hostStop.deadline();
                            return deadline == null || deadline.expired();
                        },
                        () -> hostStop.draining() || closeGate.closing(),
                        telemetryHost,
                        construction);
        this.locationStores = locationSubsystem.locationStores();
        if (locationSubsystem.enabled()) {
            this.locationRuntime = locationSubsystem.locationRuntime();
            this.locationRuntimeQuery = locationSubsystem.locationRuntimeQuery();
            this.locationLifecycle = locationSubsystem.locationLifecycle();
            this.locationAutoConnectHost = locationSubsystem.locationAutoConnectHost();
            this.spotTransportAddressResolver = locationSubsystem.spotTransportAddressResolver();
            this.storeLocationResolvers = locationSubsystem.storeLocationResolvers();
        } else {
            this.locationRuntime = null;
            this.locationRuntimeQuery = null;
            this.locationLifecycle = null;
            this.locationAutoConnectHost = null;
            this.spotTransportAddressResolver = null;
            this.storeLocationResolvers = null;
        }
        ZLinkChannelBackendAdapter channelBackend =
                backendFactory.createChannelAdapter(adapterOptions);
        this.backendContext = channelBackend.createContext();
        this.coreHwmContextActive.set(true);
        var pendingCalls = new java.util.ArrayList<AutoCloseable>();
        try {
            ZLinkChannelRuntime channels =
                    ZLinkFrameworkChannelSubsystem.create(
                                    options,
                                    channelBackend,
                                    this.backendContext,
                                    backendFactory,
                                    adapterOptions,
                                    serializer,
                                    runtimeHandlers,
                                    eventDispatcher,
                                    construction)
                            .channels();
            pendingCalls.add(channels);
            channels.setCallFactories(channelCalls);
            topologyRuntime.attach(channels);
            channels.setHostStateSupplier(runtimeState::get);
            if (this.locationRuntime != null) {
                channels.bindOwnerAdmission(this.locationRuntime);
            }
            if (!this.registration.meshNodes().isEmpty()) {
                ZLinkMeshBackendAdapter meshAdapter =
                        backendFactory.createMeshAdapter(adapterOptions);
                this.meshNodes.start(
                        this.registration.meshNodes(),
                        meshAdapter,
                        this.backendContext,
                        mesh -> {
                            var dispatcher =
                                    new ZLinkMeshApplicationDispatcher(
                                            mesh,
                                            serializer,
                                            this.registration,
                                            runtimeHandlers,
                                            this.meshDrains);
                            meshDispatchers.add(dispatcher);
                            return dispatcher;
                        },
                        true,
                        this.applicationJobQueue);
            }
            this.meshNodes
                    .nodesByName()
                    .forEach(
                            (meshName, node) -> {
                                node.setPeerAdmissionSealGate(
                                        () -> this.meshDrains.isSealed(meshName));
                                channels.registerSpotRouterNode(meshName, node.spotNode());
                                channels.recordListener(
                                        ZLinkListenerKind.ROUTE_MESH,
                                        meshName,
                                        node.advertisedEndpoint());
                            });
            systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver
                    peerAuthorityResolver = null;
            if (this.locationStores != null
                    && this.locationStores.unifiedStore()
                            instanceof ZLinkLocationRepository store) {
                peerAuthorityResolver =
                        new systems.zlink.framework.runtime.locations
                                .ZLinkMeshPeerAuthorityResolver(store, this.locationRuntime);
                store.observePeerOwnerReads(peerAuthorityResolver);
                var meshPeerAuthorityResolver = peerAuthorityResolver;
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) -> {
                                    meshPeerAuthorityResolver.bindRouteRetention(
                                            meshName, node::retainsPeerAdmission);
                                    node.setPeerAuthorityResolver(meshPeerAuthorityResolver);
                                    if (node instanceof ZLinkStoreNewsMesh mesh)
                                        this.locationRuntime.exchangeStoreNews(mesh);
                                });
            }
            if (this.storeLocationResolvers != null && this.locationRuntime != null) {
                var meshPeerAuthorityResolver = peerAuthorityResolver;
                this.storeLocationResolvers.meshNodesListed(
                        new systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers
                                .MeshNodesListener() {
                            @Override
                            public long storeEpoch() {
                                return meshPeerAuthorityResolver == null
                                        ? 0L
                                        : meshPeerAuthorityResolver.storeEpoch();
                            }

                            @Override
                            public void onFullScan(
                                    String meshName,
                                    systems.zlink.framework.runtime.locations
                                                    .ZLinkOwnerLeaseReadOrder.ReadIdentity
                                            readIdentity) {
                                if (meshPeerAuthorityResolver != null) {
                                    meshPeerAuthorityResolver.completeScan(meshName, readIdentity);
                                    var node = meshNodes.nodesByName().get(meshName);
                                    if (node != null) {
                                        node.retireMissingManualPeerAdmissions(
                                                (rid, gen) ->
                                                        meshPeerAuthorityResolver
                                                                .isDescriptorMissingFromScan(
                                                                        meshName, rid, gen));
                                    }
                                }
                            }

                            @Override
                            public void onListed(
                                    String meshName,
                                    systems.zlink.framework.runtime.locations
                                                    .ZLinkOwnerLeaseReadOrder.ReadIdentity
                                            readIdentity,
                                    java.util.List<
                                                    systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkMeshNodeDescriptor>
                                            nodes) {
                                if (meshPeerAuthorityResolver != null) {
                                    if (readIdentity.storeEpoch()
                                            != meshPeerAuthorityResolver.storeEpoch()) {
                                        return;
                                    }
                                    var node = meshNodes.nodesByName().get(meshName);
                                    meshPeerAuthorityResolver.observeDescriptors(
                                            meshName,
                                            readIdentity,
                                            nodes,
                                            node == null
                                                    ? (rid, gen) -> false
                                                    : node::retainsPeerAdmission);
                                }
                                locationRuntime.meshNodesListed(meshName, nodes);
                            }
                        });
            }
            this.objectDescriptors =
                    this.locationRuntime != null
                                    && this.locationStores.unifiedStore()
                                            instanceof
                                            systems.zlink.framework.runtime.internal.locations
                                                            .ZLinkLocationRepository
                                                    store
                            ? new systems.zlink.framework.runtime.internal.locations
                                    .ZLinkObjectServerDescriptorPublisher(
                                    store,
                                    this.locationRuntime,
                                    this.registration,
                                    this.meshNodes.nodesByName(),
                                    this.storeLocationResolvers::observePublishedMeshNode)
                            : null;
            if (this.locationRuntime != null) {
                var meshPeerAuthorityResolver = peerAuthorityResolver;
                this.locationRuntime.setStoreHealthSignal(routeMeshRuntime::signalAll);
                this.locationRuntime.setStoreReplacedListener(
                        () -> {
                            this.storeLocationResolvers.invalidateAllRoutes();
                            if (meshPeerAuthorityResolver != null) {
                                meshPeerAuthorityResolver.storeReplaced();
                            }
                            this.meshNodes
                                    .nodesByName()
                                    .values()
                                    .forEach(ZLinkInternalMeshNode::clearLocalOwnerFence);
                        });
            }
            this.routeMeshRuntimeOptions =
                    new systems.zlink.framework.runtime.channels
                            .ZLinkRouteMeshRuntimeOptionsRuntime(
                            this.meshNodes.nodesByName(), this::recordDescriptorOptionChange);
            runtimeHandlers.add(ZLinkRouteMeshRuntimeOptions.class, this.routeMeshRuntimeOptions);

            var admissionQueueHost =
                    systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueHost.create(
                            this.registration.streamNodes(),
                            this.registration.meshNodes(),
                            locationSubsystem.enabled(),
                            locationSubsystem.enabled()
                                    ? locationSubsystem.liveLocationRows()::ownerLeaseLive
                                    : null);
            if (admissionQueueHost != null) {
                runtimeHandlers.add(
                        systems.zlink.framework.runtime.streams.ZLinkAdmissionQueueHost.class,
                        admissionQueueHost);
            }
            ZLinkFrameworkSpotSubsystem spotSubsystem =
                    ZLinkFrameworkSpotSubsystem.create(
                            options,
                            backendFactory,
                            adapterOptions,
                            serializer,
                            runtimeHandlers,
                            eventDispatcher,
                            channels,
                            this.backendContext,
                            this.locationLifecycle,
                            this.locationStores == null
                                    ? null
                                    : this.locationStores.authorityStore(),
                            this.locationStores != null
                                            && this.locationStores.unifiedStore()
                                                    instanceof ZLinkLocationRepository store
                                    ? store
                                    : null,
                            this.locationRuntime,
                            this.storeLocationResolvers,
                            this.spotTransportAddressResolver,
                            this.meshNodes.nodesByName(),
                            construction);
            ZLinkSpotRuntime spots = spotSubsystem.spots();
            if (spots != null) {
                spots.setCallAdmission(() -> admitCall());
                hostStop.directDeadlineElapsed.thenRun(spots::stopInstanceReady);
                spots.bindRelocationShutdown(
                        hostStop.forced(),
                        () -> {
                            var deadline = hostStop.deadline();
                            return hostStop.forcing() || (deadline != null && deadline.expired());
                        });
                pendingCalls.add(spots);
                spots.setCountChanged(routeMeshRuntime::signalAll);
            }

            this.endedInstanceCreationCleanup =
                    this.locationStores != null
                                    && this.locationStores.authorityStore() != null
                                    && !this.meshNodes.nodesByName().isEmpty()
                            ? new ZLinkEndedInstanceCreationCleanup(
                                    this.locationStores.authorityStore(),
                                    this.meshNodes.nodesByName())
                            : null;

            ZLinkFrameworkActorSubsystem actorSubsystem =
                    ZLinkFrameworkActorSubsystem.create(
                            backendFactory,
                            this.registration,
                            serializer,
                            runtimeHandlers,
                            runtimeHandlers,
                            eventDispatcher,
                            defaultStreamCodec,
                            channels,
                            spots,
                            this.locationLifecycle,
                            this.storeLocationResolvers,
                            spotSubsystem.remoteAddressResolver(),
                            this.locationStores != null
                                            && this.locationStores.unifiedStore()
                                                    instanceof
                                                    systems.zlink.framework.runtime.internal
                                                                    .locations
                                                                    .ZLinkLocationRepository
                                                            store
                                    ? store
                                    : null,
                            this.meshNodes.nodesByName(),
                            this.meshDrains,
                            this.startupReady,
                            construction.joinNanoTime() == null
                                    ? System::nanoTime
                                    : construction.joinNanoTime());
            ZLinkActorRuntime actors = actorSubsystem.actors();
            if (actors != null)
                pendingCalls.add(() -> actors.closeAsync().toCompletableFuture().join());
            if (actors != null) actors.setCountChanged(routeMeshRuntime::signalAll);
            this.actorDirectory = actorSubsystem.actorDirectory();
            var actorClient = actorSubsystem.actorClient();

            ZLinkFrameworkStreamSubsystem streamSubsystem =
                    ZLinkFrameworkStreamSubsystem.create(
                            options,
                            backendFactory,
                            adapterOptions,
                            serializer,
                            runtimeHandlers,
                            eventDispatcher,
                            this.meshNodes,
                            this.backendContext,
                            spots,
                            actors);
            runtimeHandlers.add(ZLinkClient.class, channelCalls);
            runtimeHandlers.add(ZLinkFanoutClient.class, channelCalls);
            runtimeHandlers.add(ZLinkRouteClient.class, channelCalls);
            runtimeHandlers.add(ZLinkSpotManager.class, spotManagerCalls);
            runtimeHandlers.add(ZLinkSpotOutbound.class, outboundCalls);
            runtimeHandlers.add(ZLinkSpotPublisherClient.class, publisherCalls);
            runtimeHandlers.add(ZLinkActorManager.class, actorManagerCalls);
            runtimeHandlers.add(ZLinkActorClient.class, actorCalls);
            // Spot·Actor service 등록을 마친 catalog로 STREAM 시작 전에 생성 절차를 준비한다.
            prepareConstruction(runtimeHandlers);
            this.streams = streamSubsystem.streams();
            if (this.streams != null) {
                this.streams.attachAdmissionQueue(channelCalls, this.locationRuntime);

                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setSessionRelocationRouteHandler(
                                                (transportSource, command) ->
                                                        this.streams.handleSessionRelocationRoute(
                                                                meshName,
                                                                transportSource,
                                                                command)));
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setSessionActorFenceHandler(
                                                (ownerNodeRid,
                                                        stream,
                                                        sessionRid,
                                                        actor,
                                                        bindingGeneration,
                                                        leaseGeneration,
                                                        publishBinding) ->
                                                        this.streams.refreshSessionActorFence(
                                                                meshName,
                                                                ownerNodeRid,
                                                                stream,
                                                                sessionRid,
                                                                actor,
                                                                bindingGeneration,
                                                                leaseGeneration,
                                                                publishBinding)));
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setSessionRelocationSealHandler(
                                                (receivingNodeRid, transportSource, command) ->
                                                        this.streams.handleSessionRelocationSeal(
                                                                meshName,
                                                                receivingNodeRid,
                                                                transportSource,
                                                                command)));
                this.meshNodes
                        .nodesByName()
                        .values()
                        .forEach(
                                node -> {
                                    node.setBoundSessionSendHandler(
                                            this.streams::handleBoundSessionSend);
                                    node.setBoundSessionReplyHandler(
                                            this.streams::handleBoundSessionReply);
                                });
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setBoundSessionCloseHandler(
                                                (request, requestPending) ->
                                                        this.streams.handleBoundSessionClose(
                                                                meshName,
                                                                node.routingId(),
                                                                request,
                                                                requestPending)));
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setBoundSessionUnboundHandler(
                                                request ->
                                                        this.streams.handleBoundSessionUnbound(
                                                                meshName,
                                                                node.routingId(),
                                                                request)));
                this.meshNodes
                        .nodesByName()
                        .forEach(
                                (meshName, node) ->
                                        node.setBoundSessionReplacedHandler(
                                                (transportSource, replacement) ->
                                                        this.streams.handleBoundSessionReplaced(
                                                                meshName,
                                                                transportSource,
                                                                replacement)));
            }
            this.spotRetire =
                    spots != null
                                    && actors != null
                                    && this.locationStores != null
                                    && this.locationStores.authorityStore() != null
                                    && this.locationStores.unifiedStore()
                                            instanceof
                                            systems.zlink.framework.runtime.internal.locations
                                                            .ZLinkLocationRepository
                                                    locationStore
                            ? construction
                                    .spotRetireRuntimeFactory()
                                    .create(
                                            spots,
                                            actors,
                                            this.registration.meshNodes(),
                                            this.meshNodes.nodesByName(),
                                            locationStore,
                                            this.storeLocationResolvers,
                                            this.locationStores.authorityStore(),
                                            this.registration.locations().options(),
                                            relocationAdapters,
                                            this.registration.applicationVersion(),
                                            this.registration.maintenanceWave(),
                                            this.registration
                                                    .locations()
                                                    .options()
                                                    .sessionRelocationSealTimeout(),
                                            this.meshDrains::isSealed,
                                            construction.relocationStateMachines(),
                                            construction
                                                    .aggregateRelocationAuthorityStoreDecorator(),
                                            construction.targetNormalizerDecorator(),
                                            construction.joinNanoTime() == null
                                                    ? System::nanoTime
                                                    : construction.joinNanoTime(),
                                            construction.joinClock() == null
                                                    ? java.time.InstantSource.system()
                                                    : construction.joinClock(),
                                            construction.joinDelayScheduler())
                            : null;

            if (this.spotRetire != null) {
                this.spotRetire.onSourceQuiescenceChanged(
                        () -> runtimeStatusSource.signal(RUNTIME_STATUS_SOURCE));
            }

            construction
                    .callServicesPublication()
                    .accept(
                            () -> {
                                if (!closeGate.publish(
                                        () -> {
                                            this.callServices =
                                                    new CallServices(
                                                            channels, spots, actors, actorClient);
                                            pendingCalls.clear();
                                        }))
                                    throw new IllegalStateException(
                                            "framework runtime closed during startup");
                            });
            if (closeGate.closing())
                throw new IllegalStateException("framework runtime closed during startup");
            if (this.streams != null) {
                this.streams.start(hostStop.forced());
                for (var streamNode : this.registration.streamNodes()) {
                    String endpoint = this.streams.boundListenerEndpoint(streamNode);
                    if (endpoint != null) {
                        channels.recordListener(
                                ZLinkListenerKind.STREAM, streamNode.name(), endpoint);
                    }
                }
            }

            if (locationStores != null
                    && locationStores.unifiedStore()
                            instanceof
                            systems.zlink.framework.runtime.internal.locations
                                            .ZLinkProviderLocationRepository
                                    repository) {
                objectCapacityMetricRegistration = repository.registerCapacityObservation();
            }
            if (locationRuntime != null) {
                var scopes = new ArrayList<Map<String, String>>();
                registration
                        .meshNodes()
                        .forEach(
                                node ->
                                        scopes.add(
                                                Map.of(
                                                        ZLinkRuntimeMetrics.Tag.SCOPE_KIND.wire(),
                                                        "mesh",
                                                        ZLinkRuntimeMetrics.Tag.SCOPE_NAME.wire(),
                                                        node.meshName())));
                registration
                        .channels()
                        .forEach(
                                channel ->
                                        scopes.add(
                                                Map.of(
                                                        ZLinkRuntimeMetrics.Tag.SCOPE_KIND.wire(),
                                                        "channel",
                                                        ZLinkRuntimeMetrics.Tag.SCOPE_NAME.wire(),
                                                        channel.name())));
                locationRuntime.metricScopes(scopes);
            }
            for (var configured : registration.meshNodes()) {
                var tags = Map.of(ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(), configured.meshName());
                activationMetricRegistrations.add(
                        ZLinkRuntimeMetrics.registerObservable(
                                ZLinkRuntimeMetrics.Metric.OBJECT_ACTIVATION_ACTIVE,
                                tags,
                                () -> activationConcurrency(configured).active()));
                activationMetricRegistrations.add(
                        ZLinkRuntimeMetrics.registerObservable(
                                ZLinkRuntimeMetrics.Metric.OBJECT_ACTIVATION_LIMIT,
                                tags,
                                configured::activationConcurrency));
            }
            this.hostStateMetricRegistration =
                    ZLinkRuntimeMetrics.registerHostState(
                            () -> ZLinkRuntimeMetrics.wire(runtimeState.get()));
            this.capacityMetricRegistration =
                    ZLinkRuntimeMetrics.registerHostCapacity(this::capacityStatus);
            this.applicationJobQueuePressureMetricRegistration =
                    ZLinkRuntimeMetrics.registerApplicationJobQueuePressure(
                            applicationJobQueue::pressureMetrics);
            this.meshTopologyMetricRegistration =
                    ZLinkRuntimeMetrics.registerMeshTopology(this::meshTopologyMetrics);
            if (publishesDescriptors()) {
                this.locationRuntime.setOwnerLeaseRecoveryListener(
                        ownerLeaseWork(() -> startOwnerBoundRuntime(spotSubsystem)));
            }
            locationSubsystem
                    .startup()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    failStartup(failure);
                                } else if (this.locationRuntime != null
                                        && !this.locationRuntime.holdsOwnerLease()) {
                                    startupReady.complete(null);
                                } else if (publishesDescriptors()) {
                                    this.locationRuntime
                                            .publishWithStartupOwnerLease()
                                            .whenComplete(
                                                    (published, publicationFailure) ->
                                                            startupReady.complete(null));
                                } else {
                                    startOwnerBoundRuntime(spotSubsystem);
                                }
                            });
        } catch (RuntimeException | Error failure) {
            for (int index = pendingCalls.size() - 1; index >= 0; index--) {
                try {
                    pendingCalls.get(index).close();
                } catch (Exception closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
            throw failure;
        }
    }

    /** Runs the shutdown routine over what a failed start opened; its failures stay attached. */
    private void rollBackStartup(Throwable failure) {
        try {
            close();
        } catch (RuntimeException closeFailure) {
            failure.addSuppressed(closeFailure);
        }
    }

    private void recordMeshListener(String meshName, ZLinkInternalMeshNode node) {
        channels()
                .recordListener(ZLinkListenerKind.ROUTE_MESH, meshName, node.advertisedEndpoint());
    }

    /**
     * A runtime option change is already in the node values every descriptor reads. The publisher
     * records it as pending and publishes it now when the host serves; its owner lease renewal
     * publishes it again until a publication confirms it.
     */
    private void recordDescriptorOptionChange() {
        if (this.objectDescriptors == null) {
            return;
        }
        this.objectDescriptors.markChanged();
        if (runtimeState.get() == ZLinkFrameworkRuntimeState.SERVING) {
            this.objectDescriptors.publishChanged(ZLinkFrameworkRuntimeState.SERVING);
        }
    }

    private boolean publishesDescriptors() {
        return this.locationRuntime != null && this.objectDescriptors != null;
    }

    /**
     * The owner lease work the location runtime runs after it holds the lease: a host that left
     * Preparing republishes its descriptors; a Preparing host runs the given startup step.
     */
    private java.util.function.Function<Boolean, CompletionStage<Void>> ownerLeaseWork(
            Supplier<CompletionStage<Void>> preparing) {
        return published -> {
            ZLinkFrameworkRuntimeState state = runtimeState.get();
            if (state == ZLinkFrameworkRuntimeState.ERROR
                    || state == ZLinkFrameworkRuntimeState.DRAINING
                    || state == ZLinkFrameworkRuntimeState.STOPPED) {
                return CompletableFuture.completedFuture(null);
            }
            if (published && state != ZLinkFrameworkRuntimeState.PREPARING) {
                var publication =
                        state == ZLinkFrameworkRuntimeState.SERVING
                                        && this.objectDescriptors != null
                                ? publishRecordedOptionChange()
                                : CompletableFuture.<Void>completedFuture(null);
                if (spotRetire != null) {
                    publication.thenRun(this::renewReplyRowsAfterLeasePublication);
                }
                publication.thenRun(this::reconcileUncertainClosingsAfterLeasePublication);
                return publication;
            }
            return state == ZLinkFrameworkRuntimeState.PREPARING
                    ? preparing.get()
                    : recoverOwnerLeaseDescriptors(state)
                            .thenRun(this::reconcileUncertainClosingsAfterLeasePublication)
                            .exceptionallyCompose(this::stopPublishingAfterCollision);
        };
    }

    /**
     * Location runtime §5.1: a running host whose automatic RID another node holds becomes Error
     * and publishes nothing more. Its descriptor stays unconfirmed, so admission stays closed.
     */
    private CompletionStage<Void> stopPublishingAfterCollision(Throwable failure) {
        Throwable cause = unwrapCompletionFailure(failure);
        if (!(cause instanceof RoutingIdCollisionException))
            return CompletableFuture.failedFuture(failure);
        publishRuntimeState(ZLinkFrameworkRuntimeState.ERROR);
        Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                .log(java.util.logging.Level.SEVERE, "MeshNode RID collision after rejoin", cause);
        return CompletableFuture.completedFuture(null);
    }

    private void reconcileUncertainClosingsAfterLeasePublication() {
        CallServices services = callServices;
        if (services == null
                || closeGate.closing()
                || hostStop.draining()
                || runtimeState.get() == ZLinkFrameworkRuntimeState.ERROR) {
            return;
        }
        if (services.actors() != null) {
            services.actors()
                    .reconcileUncertainDestroys()
                    .exceptionally(
                            failure -> {
                                Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                                        .log(
                                                java.util.logging.Level.WARNING,
                                                "Uncertain Actor destroy reconciliation failed",
                                                unwrapCompletionFailure(failure));
                                return null;
                            });
        }
        if (services.spots() != null) {
            services.spots()
                    .reconcileUncertainCloses()
                    .exceptionally(
                            failure -> {
                                Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                                        .log(
                                                java.util.logging.Level.WARNING,
                                                "Uncertain Spot close reconciliation failed",
                                                unwrapCompletionFailure(failure));
                                return null;
                            });
        }
    }

    private void renewReplyRowsAfterLeasePublication() {
        CompletableFuture.completedFuture(locationRuntime.ownerLeaseRenewedAt())
                .thenCompose(spotRetire::renewReplyRows)
                .exceptionally(
                        failure -> {
                            Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                                    .log(
                                            java.util.logging.Level.WARNING,
                                            "Relocation reply row retention renewal failed",
                                            unwrapCompletionFailure(failure));
                            return null;
                        });
    }

    /** An unconfirmed publication leaves the change recorded for the next renewal. */
    private CompletionStage<Void> publishRecordedOptionChange() {
        return this.objectDescriptors
                .publishChanged(ZLinkFrameworkRuntimeState.SERVING)
                .exceptionallyCompose(
                        failure ->
                                unwrapCompletionFailure(failure)
                                                instanceof
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkObjectServerDescriptorPublisher
                                                        .UnconfirmedPublicationException
                                        ? CompletableFuture.completedFuture(null)
                                        : CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<Void> recoverOwnerLeaseDescriptors(ZLinkFrameworkRuntimeState state) {
        return this.objectDescriptors
                .recoverAfterOwnerLease(state, this.locationRuntime.recoveryPreviousOwnerToken())
                .thenCompose(
                        ignored ->
                                this.locationAutoConnectHost == null
                                        ? CompletableFuture.completedFuture(null)
                                        : this.locationAutoConnectHost.recoverOwnerLease());
    }

    /**
     * Owner-bound startup: claims the descriptors, starts the owner-bound components once, then
     * publishes Serving. Once the components run, a retry publishes Serving only.
     */
    private CompletionStage<Void> startOwnerBoundRuntime(
            ZLinkFrameworkSpotSubsystem spotSubsystem) {
        return endOwnerBoundStartup(
                (publishesDescriptors()
                                ? this.objectDescriptors.recoverAfterOwnerLease(
                                        ZLinkFrameworkRuntimeState.PREPARING,
                                        this.locationRuntime.recoveryPreviousOwnerToken())
                                : CompletableFuture.<Void>completedFuture(null))
                        .thenCompose(ignored -> startOwnerBoundComponents(spotSubsystem))
                        .thenRun(
                                () -> {
                                    if (publishesDescriptors()) {
                                        this.locationRuntime.setOwnerLeaseRecoveryListener(
                                                ownerLeaseWork(this::enterServing));
                                    }
                                })
                        .thenCompose(ignored -> publishServing()));
    }

    private CompletionStage<Void> enterServing() {
        return endOwnerBoundStartup(publishServing());
    }

    private CompletionStage<Void> publishServing() {
        return (publishesDescriptors()
                        ? recoverOwnerLeaseDescriptors(ZLinkFrameworkRuntimeState.SERVING)
                        : CompletableFuture.<Void>completedFuture(null))
                .thenRun(
                        () ->
                                this.meshNodes
                                        .nodesByName()
                                        .values()
                                        .forEach(ZLinkInternalMeshNode::markServiceReady));
    }

    /**
     * Location runtime §5: the one place that decides how owner-bound startup ends. A confirmed
     * publication enters Serving. An unconfirmed one leaves admission closed and startup ends as
     * Preparing; each renewal retries it. Any other failure, including another owner's definite
     * rejection, is a startup error. A fixed RID claim inside its MeshNode §3.3 release wait is the
     * normal first start and restart, so it is logged at INFO; only a publication the Store did not
     * confirm is a WARNING.
     */
    private CompletionStage<Void> endOwnerBoundStartup(CompletionStage<Void> ownerBoundStartup) {
        return ownerBoundStartup
                .thenRun(this::completeOwnerBoundStartup)
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrapCompletionFailure(failure);
                            if (cause
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkObjectServerDescriptorPublisher
                                                    .UnconfirmedPublicationException
                                            unconfirmed) {
                                Logger logger =
                                        Logger.getLogger(ZLinkFrameworkRuntime.class.getName());
                                if (unconfirmed.releaseWaitPending()) {
                                    logger.info(
                                            "Startup descriptor publication waits for the fixed"
                                                    + " RID release wait");
                                } else {
                                    logger.log(
                                            java.util.logging.Level.WARNING,
                                            "Startup descriptor publication unconfirmed",
                                            cause);
                                }
                                return CompletableFuture.completedFuture(null);
                            }
                            failStartup(cause);
                            return CompletableFuture.failedFuture(cause);
                        });
    }

    private void failStartup(Throwable failure) {
        Throwable cause = unwrapCompletionFailure(failure);
        publishRuntimeState(ZLinkFrameworkRuntimeState.ERROR);
        Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                .warning("Framework startup failed: " + cause.getMessage());
        startupReady.completeExceptionally(cause);
    }

    private void completeOwnerBoundStartup() {
        if (hostStop.draining()) {
            throw new IllegalStateException("Framework startup was interrupted by shutdown");
        }
        publishRuntimeState(ZLinkFrameworkRuntimeState.SERVING);
        routeMeshRuntime.startObserving();
        startupReady.complete(null);
        Logger.getLogger(ZLinkFrameworkRuntime.class.getName()).info("ZLINK_FRAMEWORK_READY");
    }

    private CompletionStage<Void> startOwnerBoundComponents(
            ZLinkFrameworkSpotSubsystem spotSubsystem) {
        return (this.locationStores == null || this.locationStores.unifiedStore() == null
                        ? CompletableFuture.<Void>completedFuture(null)
                        : CompletableFuture.allOf(
                                this.meshNodes.nodesByName().values().stream()
                                        .map(
                                                node ->
                                                        node.refreshLocalAuthorityFence()
                                                                .toCompletableFuture())
                                        .toArray(CompletableFuture[]::new)))
                .thenCompose(ignored -> spotSubsystem.startup())
                .thenCompose(
                        ignored ->
                                this.spotRetire == null
                                        ? CompletableFuture.completedFuture(null)
                                        : this.spotRetire.startup())
                .thenCompose(
                        ignored ->
                                this.endedInstanceCreationCleanup == null
                                        ? CompletableFuture.completedFuture(null)
                                        : this.endedInstanceCreationCleanup.start())
                .thenCompose(
                        ignored ->
                                ZLinkFrameworkAutoConnectSubsystem.start(
                                        this.locationAutoConnectHost,
                                        this.registration,
                                        channels(),
                                        this.meshNodes,
                                        spots()));
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, ZLinkBackendAdapterProvider backendFactory) {
        return start(options, backendFactory, ZLinkHandlerActivator.reflection(), null);
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory) {
        return start(options, backendFactory, handlerFactory, null);
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        return start(
                options,
                backendFactory,
                handlerFactory,
                eventDispatcher,
                ZLinkFrameworkRuntimeConstruction.defaults());
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkFrameworkRuntimeConstruction construction) {
        ZLinkFrameworkRuntime runtime = prepareHost(options, eventDispatcher, construction);
        try {
            runtime.startComponents(options, backendFactory, handlerFactory, construction);
            return runtime;
        } catch (RuntimeException | Error failure) {
            runtime.rollBackStartup(failure);
            throw failure;
        }
    }

    static ZLinkFrameworkRuntime prepareHost(
            DefaultZLinkFrameworkOptions options, ZLinkRuntimeEventDispatcher eventDispatcher) {
        return new ZLinkFrameworkRuntime(options, eventDispatcher);
    }

    static ZLinkFrameworkRuntime prepareHost(
            DefaultZLinkFrameworkOptions options,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ZLinkFrameworkRuntimeConstruction construction) {
        return new ZLinkFrameworkRuntime(options, eventDispatcher, construction);
    }

    static void startPreparedHost(
            ZLinkFrameworkRuntime runtime,
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory) {
        startPreparedHost(
                runtime,
                options,
                backendFactory,
                handlerFactory,
                ZLinkFrameworkRuntimeConstruction.defaults());
    }

    static void startPreparedHost(
            ZLinkFrameworkRuntime runtime,
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory,
            ZLinkFrameworkRuntimeConstruction construction) {
        try {
            runtime.startComponents(options, backendFactory, handlerFactory, construction);
            runtime.startupCompletion().toCompletableFuture().join();
        } catch (RuntimeException | Error failure) {
            runtime.rollBackStartup(failure);
            throw failure;
        }
    }

    static ZLinkFrameworkRuntime startHost(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        ZLinkFrameworkRuntime runtime = prepareHost(options, eventDispatcher);
        startPreparedHost(runtime, options, backendFactory, handlerFactory);
        return runtime;
    }

    static ZLinkMessageSerializer serializerFor(DefaultZLinkFrameworkOptions options) {
        return options.registration()
                .codecs()
                .serializerWithFallback(new ZLinkJsonMessageSerializer());
    }

    private static ZLinkStreamCodec defaultStreamCodec(DefaultZLinkFrameworkOptions options) {
        return options.registration()
                .codecs()
                .streamCodecForCustomSerializer()
                .orElse(ZLinkStreamCodec.JSON);
    }

    private void prepareConstruction(ZLinkHandlerActivator.MutableServices runtimeHandlers) {
        var constructionTypes = new HashSet<>(registration.constructionTypes());
        constructionTypes.removeAll(
                ZLinkSpotRuntime.prepareConstruction(registration, runtimeHandlers));
        constructionTypes.removeAll(
                ZLinkStreamRuntime.prepareConstruction(registration, runtimeHandlers));
        runtimeHandlers.prepare(constructionTypes);
    }

    public ZLinkClient client() {
        return channelCalls;
    }

    public ZLinkChannelRuntimeOptions channelRuntimeOptions() {
        return channels();
    }

    // Runtime toggle (ZLinkMessageFlowControl): flip the shared live-mode cell so every
    // surface starts/stops tracing without a restart. Thread-safe.
    @Override
    public CompletableFuture<Void> setMessageFlowModeAsync(ZLinkMessageFlowLogMode mode) {
        if (mode == null) {
            throw new IllegalArgumentException("mode is required");
        }
        messageFlowMode.set(mode);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public ZLinkMessageFlowLogMode messageFlowMode() {
        return registration.dispatchOptions().diagnostics().effectiveMessageFlow();
    }

    public ZLinkFanoutClient fanout() {
        return channelCalls;
    }

    public ZLinkRouteClient route() {
        return channelCalls;
    }

    public ZLinkRouteMeshRuntime routeMeshRuntime() {
        return routeMeshRuntime;
    }

    ZLinkRouteMeshRuntimeOptions routeMeshRuntimeOptionsInternal() {
        ZLinkRouteMeshRuntimeOptions options = routeMeshRuntimeOptions;
        if (options == null) {
            throw new ZLinkConfigurationException("RouteMesh runtime options are not configured");
        }
        return options;
    }

    public ZLinkClientServerRuntime clientServerRuntime() {
        return topologyRuntime.clientServer();
    }

    public ZLinkFanoutRuntime fanoutRuntime() {
        return topologyRuntime.fanout();
    }

    /**
     * Returns the endpoint the current local listener provides to remote processes. The query reads
     * the listener's bound record once; a missing record is a configuration error.
     */
    public ZLinkListenerStatus listenerStatus(ZLinkListenerKind kind, String name) {
        return new ZLinkListenerStatus(
                kind, name, channels().listenerEndpoint(kind, name), Instant.now());
    }

    public ZLinkSpotManager spotManager() {
        return spotManagerCalls;
    }

    public ZLinkSpotOutbound spotOutbound() {
        return outboundCalls;
    }

    public ZLinkSpotPublisherClient spotPublisherClient() {
        return publisherCalls;
    }

    ZLinkInternalMeshNode monitoringMeshNode(String meshName) {
        return meshNodes.nodesByName().get(meshName);
    }

    ZLinkLocationRepository authorityStoreForRuntimeConstruction() {
        return locationStores == null ? null : locationStores.authorityStore();
    }

    ZLinkBackendContext backendContextForRuntimeConstruction() {
        return backendContext;
    }

    public ZLinkLocationRuntimeQuery monitoringLocationRuntimeQuery() {
        if (locationRuntimeQuery == null) {
            throw new ZLinkConfigurationException("Location runtime is not configured");
        }
        return locationRuntimeQuery;
    }

    public systems.zlink.framework.runtime.internal.monitoring.ZLinkMeshNodeMonitoringProjection
            monitoringMeshNodeProjection(String meshName) {
        var configured =
                registration.meshNodes().stream()
                        .filter(candidate -> candidate.meshName().equals(meshName))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new ZLinkConfigurationException(
                                                "RouteMesh is not configured: " + meshName));
        ZLinkInternalMeshNode node = meshNodes.nodesByName().get(meshName);
        if (node == null) {
            throw new ZLinkConfigurationException("RouteMesh is not configured: " + meshName);
        }
        // The MeshNode descriptor publisher builds the descriptor from this same projection, so
        // status reads the values this process publishes and never waits on the Location Store.
        return systems.zlink.framework.runtime.internal.monitoring.ZLinkMeshNodeMonitoringProjection
                .fromRegistration(
                        configured, node.status().descriptorRevision(), node.placementWeight())
                .withLocalActivationRecords(
                        activeActorCount(meshName),
                        activeSpotCount(meshName),
                        activationConcurrency(configured));
    }

    /**
     * The MeshNode's activation admission record (MeshNode §5.1). Without a Spot runtime no
     * activation can be admitted, so the record stays at zero.
     */
    private systems.zlink.framework.locations.ZLinkActivationConcurrency activationConcurrency(
            MeshNodeRegistration configured) {
        return spots() == null
                ? new systems.zlink.framework.locations.ZLinkActivationConcurrency(
                        0, configured.activationConcurrency())
                : spots().activationAdmission(configured.meshName()).snapshot();
    }

    systems.zlink.framework.locations.ZLinkActivationConcurrency activationConcurrency(
            String meshName) {
        return activationConcurrency(
                registration.meshNodes().stream()
                        .filter(candidate -> candidate.meshName().equals(meshName))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new ZLinkConfigurationException(
                                                "RouteMesh is not configured: " + meshName)));
    }

    /** Actors activated on the named MeshNode in this process (runtime monitoring §5). */
    public int activeActorCount(String meshName) {
        return actors() == null ? 0 : actors().activeActorCount(meshName);
    }

    /** Spots activated on the named MeshNode in this process (runtime monitoring §5). */
    public int activeSpotCount(String meshName) {
        return spots() == null ? 0 : spots().activeSpotCount(meshName);
    }

    public List<String> monitoringMeshNodeChannelNames(String meshName) {
        return registration.meshNodes().stream()
                .filter(candidate -> candidate.meshName().equals(meshName))
                .findFirst()
                .map(MeshNodeRegistration::channelNames)
                .orElseThrow(
                        () ->
                                new ZLinkConfigurationException(
                                        "RouteMesh is not configured: " + meshName));
    }

    private List<ZLinkRuntimeMetrics.MeshTopologyMetrics> meshTopologyMetrics() {
        List<ZLinkRuntimeMetrics.MeshTopologyMetrics> result = new ArrayList<>();
        for (MeshNodeRegistration configured : registration.meshNodes()) {
            ZLinkInternalMeshNode node = meshNodes.nodesByName().get(configured.meshName());
            if (node == null) {
                continue;
            }
            Set<RoutingId> configuredPeers = new HashSet<>(node.configuredPeerIds());
            List<ZLinkRuntimeMetrics.MeshChannelTopologyMetrics> channelTopology =
                    monitoringMeshNodeChannelNames(configured.meshName()).stream()
                            .distinct()
                            .sorted()
                            .map(
                                    channelName ->
                                            new ZLinkRuntimeMetrics.MeshChannelTopologyMetrics(
                                                    channelName,
                                                    node.readyChannelMemberCount(channelName)))
                            .toList();
            boolean manual = !configured.peers().isEmpty() || locationStores == null;
            String source =
                    locationStores == null
                            ? "manual"
                            : manual ? "manual_and_location_store" : "location_store";
            result.add(
                    new ZLinkRuntimeMetrics.MeshTopologyMetrics(
                            configured.meshName(),
                            source,
                            configuredPeers.size(),
                            configuredPeers.stream().filter(node::isPeerTransportConnected).count(),
                            node.readyPeerCount(),
                            channelTopology));
        }
        return List.copyOf(result);
    }

    public ZLinkLocationReadiness locationReadiness() {
        if (locationRuntimeQuery == null) {
            throw new ZLinkConfigurationException("Location runtime is not configured");
        }
        return new ZLinkLocationReadinessService(locationRuntimeQuery);
    }

    public boolean stopSpotRuntime() {
        if (spots() == null || !spotRuntimeStopped.compareAndSet(false, true)) {
            return false;
        }
        spots().beginClose();
        spots().closeAsync();
        return true;
    }

    public ZLinkActorManager actorManager() {
        return actorManagerCalls;
    }

    public ZLinkActorDirectory actorDirectory() {
        if (actorDirectory == null) {
            throw new ZLinkConfigurationException(
                    "Actor directory requires a SPOT node and location store");
        }
        return actorDirectory;
    }

    public ZLinkActorClient actorClient() {
        return actorCalls;
    }

    public SpotHandleResolver spotHandleResolver() {
        if (spotTransportAddressResolver instanceof SpotHandleResolver resolver) {
            return resolver;
        }
        throw new ZLinkConfigurationException(
                "SpotHandleResolver requires a configured location store");
    }

    public ActorSpotHandleResolver actorSpotHandleResolver() {
        if (spotTransportAddressResolver instanceof ActorSpotHandleResolver resolver) {
            return resolver;
        }
        throw new ZLinkConfigurationException(
                "ActorSpotHandleResolver requires a configured location store");
    }

    public ZLinkSessionActorsRuntime sessionActors(String streamNodeName, RoutingId sessionRid) {
        if (streams == null) {
            throw new ZLinkConfigurationException("Stream runtime is not configured");
        }
        return streams.sessionActors(streamNodeName, sessionRid);
    }

    ZLinkFrameworkRuntimeState state() {
        return runtimeState.get();
    }

    public ZLinkFrameworkRuntimeStatus status() {
        return runtimeStatusSource.snapshot(RUNTIME_STATUS_SOURCE);
    }

    public void resetCapacityMetrics() {
        if (!coreHwmContextActive.get()) {
            throw inactiveCapacityContext();
        }
        inCapacityStateLane(
                () -> {
                    try {
                        backendContext.resetCoreHwmBudgetMetrics();
                        applicationJobQueue.resetMetrics();
                        capacityMeasurementEpoch = Math.incrementExact(capacityMeasurementEpoch);
                    } catch (RuntimeException failure) {
                        if (!coreHwmContextActive.get()) {
                            throw inactiveCapacityContext(failure);
                        }
                        throw failure;
                    }
                    return null;
                });
    }

    public Flow.Publisher<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>> observe() {
        return runtimeStatusSource.observe(RUNTIME_STATUS_SOURCE, 64);
    }

    public CompletionStage<ZLinkFrameworkRelocationResult> relocate(
            ZLinkFrameworkRelocationOptions options) {
        Objects.requireNonNull(options, "options");
        long sourceVersion = registration.applicationVersion();
        long effectiveTargetVersion;
        if (options.mode() == ZLinkFrameworkRelocationMode.PLANNED_MAINTENANCE) {
            if (options.targetApplicationVersion() != null) {
                throw new IllegalArgumentException(
                        "planned maintenance does not accept a target application version");
            }
            effectiveTargetVersion = sourceVersion;
        } else {
            if (options.targetApplicationVersion() == null
                    || options.targetApplicationVersion() <= sourceVersion) {
                throw new IllegalArgumentException(
                        "rolling update requires a target application version greater than the"
                                + " source version");
            }
            effectiveTargetVersion = options.targetApplicationVersion();
        }
        Duration deadline =
                options.deadline() == null ? DEFAULT_TERMINATION_DEADLINE : options.deadline();
        if (locationRuntime != null && !locationRuntime.isOwnerAdmissionOpen()) {
            return CompletableFuture.completedFuture(
                    blockedRelocation(
                            options.mode(),
                            effectiveTargetVersion,
                            ZLinkFrameworkRelocationReason.RUNTIME_NOT_READY));
        }
        if (runtimeState.get() == ZLinkFrameworkRuntimeState.RELOCATED
                && lastRelocationResult.get() != null) {
            return CompletableFuture.completedFuture(lastRelocationResult.get());
        }
        RelocationOperation current = activeRelocation.get();
        if (current != null) {
            return current.matches(options.mode(), effectiveTargetVersion)
                    ? independentRelocationWaiter(current.completion())
                    : CompletableFuture.completedFuture(
                            blockedRelocation(
                                    options.mode(),
                                    effectiveTargetVersion,
                                    ZLinkFrameworkRelocationReason.OPERATION_IN_PROGRESS));
        }
        var completion = new CompletableFuture<ZLinkFrameworkRelocationResult>();
        var candidate =
                new RelocationOperation(
                        options.mode(),
                        effectiveTargetVersion,
                        completion,
                        new CompletableFuture<>(),
                        new AtomicBoolean(),
                        new AtomicBoolean(),
                        new AtomicBoolean(),
                        System.nanoTime());
        if (!activeRelocation.compareAndSet(null, candidate)) {
            return relocate(options);
        }
        if (activeTermination.get() != null || closeGate.closing()) {
            cancelRelocationForShutdown(candidate);
        }
        boolean stoppedBeforeStart = relocationCancelledByStop(candidate);
        ZLinkFrameworkRuntimeState currentState = runtimeState.get();
        if (currentState != ZLinkFrameworkRuntimeState.SERVING || stoppedBeforeStart) {
            boolean cancelled = stoppedBeforeStart || relocationCancelledByStop(candidate);
            completeRelocation(
                    candidate,
                    blockedRelocation(
                            options.mode(),
                            effectiveTargetVersion,
                            cancelled
                                    ? ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED
                                    : ZLinkFrameworkRelocationReason.RUNTIME_NOT_READY),
                    currentState);
            return independentRelocationWaiter(completion);
        }
        Instant relocationDeadline = Instant.now().plus(deadline);
        this.relocationDeadline = relocationDeadline;
        ZLinkFrameworkRelocationReason topology =
                locationRuntime != null && locationRuntime.hasPendingCommittedCleanup()
                        ? ZLinkFrameworkRelocationReason.OPERATION_IN_PROGRESS
                        : validateRelocationTopology();
        if (topology != ZLinkFrameworkRelocationReason.NONE) {
            ZLinkFrameworkRelocationReason reason =
                    relocationCancelledByStop(candidate)
                            ? ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED
                            : topology;
            completeRelocation(
                    candidate,
                    blockedRelocation(options.mode(), effectiveTargetVersion, reason),
                    ZLinkFrameworkRuntimeState.SERVING);
            return independentRelocationWaiter(completion);
        }
        CompletionStage<Void> relocation =
                relocateWithTargetWait(
                        relocationDeadline, options.mode(), effectiveTargetVersion, candidate);
        relocation.whenComplete(
                (ignored, relocationFailure) -> {
                    Throwable relocationCause = unwrapCompletionFailure(relocationFailure);
                    boolean stoppedByClose = relocationCancelledByStop(candidate);
                    ZLinkFrameworkRelocationResult result;
                    ZLinkFrameworkRuntimeState nextState;
                    if (relocationFailure == null && !stoppedByClose) {
                        result =
                                new ZLinkFrameworkRelocationResult(
                                        options.mode(),
                                        effectiveTargetVersion,
                                        ZLinkFrameworkRelocationOutcome.RELOCATED,
                                        ZLinkFrameworkRelocationReason.NONE);
                        nextState = ZLinkFrameworkRuntimeState.RELOCATED;
                    } else {
                        ZLinkFrameworkRelocationReason failureReason =
                                relocationReason(
                                        stoppedByClose,
                                        relocationCause,
                                        ZLinkFrameworkRelocationReason.NONE);
                        result =
                                blockedRelocation(
                                        options.mode(), effectiveTargetVersion, failureReason);
                        nextState =
                                !stoppedByClose
                                                && relocationCause
                                                        instanceof RelocationAuthorityErrorException
                                        ? ZLinkFrameworkRuntimeState.ERROR
                                        : ZLinkFrameworkRuntimeState.SERVING;
                    }
                    //  Settled unit authority decides the host state
                    //  (spec 30 §13): every unit on the target is
                    //  Relocated, a split or an expired source lease is
                    //  Error, every unit on the source is Serving.
                    completeRelocation(candidate, result, nextState);
                });
        return independentRelocationWaiter(completion);
    }

    private static <T> CompletionStage<T> withinRelocationDeadline(
            CompletionStage<T> stage, Instant deadline) {
        long remaining = Duration.between(Instant.now(), deadline).toMillis();
        if (remaining <= 0) {
            return CompletableFuture.failedFuture(
                    new TimeoutException("Relocation preflight deadline exceeded"));
        }
        return ZLinkExecutionSubmission.orTimeout(
                stage.toCompletableFuture(), remaining, TimeUnit.MILLISECONDS);
    }

    private enum TargetCheck {
        NOT_STARTED,
        CHECKING,
        CONFIRMED
    }

    private CompletionStage<Void> relocateWithTargetWait(
            Instant deadline,
            ZLinkFrameworkRelocationMode mode,
            long targetVersion,
            RelocationOperation operation) {
        if (relocationCancelledByStop(operation)) {
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime
                            .RelocationBlockedException(
                            ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                            "Shutdown was requested before relocation admission"));
        }
        if (!Instant.now().isBefore(deadline)) {
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime
                            .RelocationBlockedException(
                            ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE,
                            "No eligible relocation target became Ready before the deadline"));
        }
        var targetCheck = new AtomicReference<>(TargetCheck.NOT_STARTED);
        Function<List<Consumer<List<ZLinkMeshNodeDescriptor>>>, CompletionStage<Void>>
                targetPreflight =
                        checks -> {
                            targetCheck.set(TargetCheck.CHECKING);
                            return validateRelocationTargets(targetVersion, deadline, checks)
                                    .thenRun(
                                            () -> {
                                                if (!operation.cancellation().isDone()) {
                                                    targetCheck.set(TargetCheck.CONFIRMED);
                                                }
                                            });
                        };
        Supplier<CompletionStage<Void>> closePlacement = () -> closeRelocationPlacement(operation);
        CompletionStage<Void> attempt =
                spotRetire == null
                        ? ZLinkUserSpotRetireRuntime.preflightWithoutRelocationRuntime(
                                        spots(),
                                        actors(),
                                        registration.meshNodes(),
                                        closePlacement,
                                        operation.cancellation())
                                .thenCompose(ignored -> publishRelocating(operation))
                        : spotRetire.relocateAll(
                                deadline,
                                () -> relocationCancelledByStop(operation),
                                mode,
                                targetVersion,
                                targetPreflight,
                                closePlacement,
                                () -> publishRelocating(operation),
                                operation.cancellation());
        // The attempt can still run after its deadline. This signal comes before the outcome, so
        // that attempt can no longer close placement or publish Relocating.
        CompletionStage<Void> bounded =
                withinRelocationDeadline(attempt, deadline)
                        .whenComplete(
                                (ignored, failure) -> {
                                    Throwable cause = unwrapCompletionFailure(failure);
                                    if (cause instanceof TimeoutException) {
                                        operation.cancellation().completeExceptionally(cause);
                                    }
                                });
        return bounded.exceptionallyCompose(
                failure -> {
                    Throwable cause = unwrapCompletionFailure(failure);
                    boolean relocating;
                    synchronized (relocationPlacement) {
                        relocating = runtimeState.get() == ZLinkFrameworkRuntimeState.RELOCATING;
                        if (!relocating && !relocationCancelledByStop(operation)) {
                            openRelocationPlacement();
                        }
                    }
                    if (relocating
                            && !relocationCancelledByStop(operation)
                            && !(cause instanceof RelocationAuthorityErrorException)) {
                        // Spec 30 §13: source admission stays closed until every attempted
                        // descriptor confirms Serving. This cleanup follows the operation's
                        // deadline terminal, so that terminal cannot bypass rollback.
                        operation.rollingBack().set(true);
                        boolean published = operation.published().get();
                        Instant rollbackDeadline =
                                published ? Instant.now().plus(Duration.ofSeconds(2)) : deadline;
                        CompletionStage<Void> restoration =
                                CompletableFuture.<Void>completedFuture(null)
                                        .thenCompose(
                                                ignored ->
                                                        objectDescriptors == null
                                                                ? CompletableFuture.completedFuture(
                                                                        null)
                                                                : objectDescriptors.publish(
                                                                        ZLinkFrameworkRuntimeState
                                                                                .SERVING));
                        return withinRelocationDeadline(restoration, rollbackDeadline)
                                .<CompletionStage<Void>>handle(
                                        (ignored, rollbackFailure) -> {
                                            if (relocationCancelledByStop(operation)) {
                                                return CompletableFuture.failedFuture(
                                                        new RelocationBlockedException(
                                                                ZLinkFrameworkRelocationReason
                                                                        .SHUTDOWN_REQUESTED,
                                                                "Shutdown was requested during"
                                                                        + " relocation descriptor"
                                                                        + " rollback"));
                                            }
                                            if (rollbackFailure != null) {
                                                Logger.getLogger(
                                                                ZLinkFrameworkRuntime.class
                                                                        .getName())
                                                        .log(
                                                                java.util.logging.Level.WARNING,
                                                                "Host relocation descriptor"
                                                                        + " rollback failed",
                                                                unwrapCompletionFailure(
                                                                        rollbackFailure));
                                                Duration remaining =
                                                        Duration.between(
                                                                Instant.now(), rollbackDeadline);
                                                Duration teardownBudget =
                                                        published
                                                                ? Duration.ofSeconds(2)
                                                                : (remaining.isNegative()
                                                                        ? Duration.ZERO
                                                                        : remaining);
                                                Throwable callerCause =
                                                        new RelocationRollbackTeardownException(
                                                                "Relocation descriptor rollback"
                                                                        + " failed");
                                                return beginTermination(
                                                                teardownBudget,
                                                                ZLinkTerminationReason
                                                                        .TEARDOWN_FAILED)
                                                        .thenCompose(
                                                                terminal ->
                                                                        CompletableFuture
                                                                                .failedFuture(
                                                                                        terminal
                                                                                                                .reason()
                                                                                                        == ZLinkTerminationReason
                                                                                                                .TEARDOWN_FAILED
                                                                                                ? callerCause
                                                                                                : cause));
                                            }
                                            return CompletableFuture.failedFuture(cause);
                                        })
                                .thenCompose(stage -> stage);
                    }
                    if (targetCheck.get() == TargetCheck.CHECKING
                            && !relocating
                            && !operation.published().get()
                            && cause instanceof TimeoutException
                            && !relocationCancelledByStop(operation)) {
                        return CompletableFuture.failedFuture(
                                new RelocationBlockedException(
                                        ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE,
                                        "No eligible relocation target became Ready before the"
                                                + " deadline"));
                    }
                    if (!operation.published().get()
                            && cause
                                    instanceof
                                    systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime
                                                    .RelocationBlockedException
                                            blocked
                            && blocked.reason() == ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE
                            && Instant.now().isBefore(deadline)
                            && !relocationCancelledByStop(operation)) {
                        return CompletableFuture.runAsync(
                                        () -> {},
                                        ZLinkExecutionSubmission.delayedExecutor(
                                                RELOCATION_TARGET_WAIT_POLL_MILLIS,
                                                TimeUnit.MILLISECONDS))
                                .thenCompose(
                                        ignored ->
                                                relocateWithTargetWait(
                                                        deadline, mode, targetVersion, operation));
                    }
                    return CompletableFuture.failedFuture(cause);
                });
    }

    /**
     * Refuses new placements on this host. The stage ends with the placements accepted before, so
     * the inventory read after it is complete (Host relocation §4, §7).
     */
    CompletionStage<Void> closeRelocationPlacement(RelocationOperation operation) {
        synchronized (relocationPlacement) {
            requireRunningPreflight(operation);
            CompletionStage<Void> actorPlacements =
                    actors() == null
                            ? CompletableFuture.completedFuture(null)
                            : actors().beginRelocation();
            CompletionStage<Void> spotPlacements =
                    spots() == null
                            ? CompletableFuture.completedFuture(null)
                            : spots().beginRelocation();
            return spotPlacements.thenCombine(actorPlacements, (ignored, none) -> null);
        }
    }

    private void openRelocationPlacement() {
        synchronized (relocationPlacement) {
            if (activeTermination.get() != null || closeGate.closing()) return;
            if (spots() != null) spots().cancelRelocation();
            if (actors() != null) actors().cancelRelocation();
        }
    }

    private void sealAdmissionsForShutdown() {
        if (spots() != null) spots().sealAdmissionsForShutdown();
        if (actors() != null) actors().sealAdmissionsForShutdown();
    }

    CompletionStage<Void> publishRelocating(RelocationOperation operation) {
        CompletionStage<Void> publication;
        synchronized (relocationPlacement) {
            requireRunningPreflight(operation);
            if (!runtimeState.compareAndSet(
                    ZLinkFrameworkRuntimeState.SERVING, ZLinkFrameworkRuntimeState.RELOCATING)) {
                throw new RelocationBlockedException(
                        ZLinkFrameworkRelocationReason.RUNTIME_NOT_READY,
                        "The host left Serving during relocation preflight");
            }
            ZLinkRuntimeMetrics.publishHostState();
            publication =
                    objectDescriptors == null
                            ? CompletableFuture.completedFuture(null)
                            : objectDescriptors.publish(ZLinkFrameworkRuntimeState.RELOCATING);
        }
        return publication.thenRun(
                () -> {
                    signalRuntimeStatus(null);
                    operation.published().set(true);
                });
    }

    /** Ends a preflight that still runs after the deadline or Shutdown ended its operation. */
    private static void requireRunningPreflight(RelocationOperation operation) {
        if (!operation.cancellation().isDone()) return;
        operation.cancellation().join();
        throw new RelocationBlockedException(
                ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                "Shutdown was requested during relocation preflight");
    }

    private CompletionStage<Void> validateRelocationTargets(
            long targetVersion,
            Instant deadline,
            List<Consumer<List<ZLinkMeshNodeDescriptor>>> checks) {
        if (!checks.isEmpty()) {
            return validateRelocationTargetPopulation(targetVersion, deadline, checks);
        }
        return automaticRouteMeshRetirePreflight()
                .thenCompose(
                        reason ->
                                reason == ZLinkTerminationReason.NONE
                                        ? retireActorTargetPreflight()
                                        : CompletableFuture.completedFuture(reason))
                .thenCompose(
                        reason ->
                                reason == ZLinkTerminationReason.NONE
                                        ? validateRelocationTargetPopulation(
                                                targetVersion, deadline, checks)
                                        : CompletableFuture.failedFuture(
                                                new RelocationBlockedException(
                                                        toPublicRelocationReason(reason),
                                                        "Host relocation target preflight"
                                                                + " failed")));
    }

    private CompletionStage<Void> validateRelocationTargetPopulation(
            long targetVersion,
            Instant deadline,
            List<Consumer<List<ZLinkMeshNodeDescriptor>>> checks) {
        if (storeLocationResolvers == null) {
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime
                            .RelocationBlockedException(
                            ZLinkFrameworkRelocationReason.STORE_UNAVAILABLE,
                            "Location Store is unavailable"));
        }
        var snapshot = new ArrayList<ZLinkMeshNodeDescriptor>();
        CompletionStage<Void> result = CompletableFuture.completedFuture(null);
        for (var mesh : registration.meshNodes()) {
            result =
                    result.thenCompose(
                            ignored ->
                                    withinRelocationDeadline(
                                                    storeLocationResolvers.listLiveMeshNodes(
                                                            mesh.meshName()),
                                                    deadline)
                                            .thenAccept(
                                                    nodes -> {
                                                        if (!hasRelocationTarget(
                                                                mesh, nodes, targetVersion)) {
                                                            throw new RelocationBlockedException(
                                                                    ZLinkFrameworkRelocationReason
                                                                            .TARGET_UNAVAILABLE,
                                                                    "No eligible relocation target"
                                                                            + " is Ready in Mesh: "
                                                                            + mesh.meshName());
                                                        }
                                                        snapshot.addAll(nodes);
                                                    }));
        }
        return result.thenRun(() -> checks.forEach(check -> check.accept(snapshot)));
    }

    private boolean hasRelocationTarget(
            MeshNodeRegistration mesh, List<ZLinkMeshNodeDescriptor> nodes, long targetVersion) {
        var local = meshNodes.nodesByName().get(mesh.meshName());
        if (local == null) {
            return false;
        }
        var wave = registration.maintenanceWave();
        for (var node : nodes) {
            if (node.state() == ZLinkFrameworkRuntimeState.SERVING
                    && node.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                    && !node.rid().equals(mesh.routingId())
                    && node.applicationVersion() == targetVersion
                    && (wave.isEmpty() || !wave.equals(node.maintenanceWave()))
                    && node.placementWeight() > 0
                    && local.isCanonicalRelocationTargetAdmitted(
                            node.rid(), node.lifecycleGeneration())) {
                return true;
            }
        }
        return false;
    }

    private boolean relocationCancelledByDirectClose() {
        return spotRetire != null && spotRetire.hasCancelledBoundary();
    }

    private static void cancelRelocationForShutdown(RelocationOperation operation) {
        if (operation == null) return;
        operation.shutdownCancelled().set(true);
        operation.cancellation().complete(null);
    }

    private boolean relocationCancelledByStop(RelocationOperation operation) {
        return activeTermination.get() != null
                || operation.shutdownCancelled().get()
                || relocationCancelledByDirectClose();
    }

    private ZLinkFrameworkRelocationReason relocationReason(
            boolean stoppedByClose,
            Throwable failure,
            ZLinkFrameworkRelocationReason successReason) {
        if (failure != null) {
            Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                    .log(java.util.logging.Level.WARNING, "Host relocation failed", failure);
        }
        if (failure instanceof RelocationRollbackTeardownException) {
            return ZLinkFrameworkRelocationReason.RELOCATION_FAILED;
        }
        if (stoppedByClose) {
            return ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED;
        }
        if (failure == null) {
            return successReason;
        }
        if (failure
                instanceof
                systems.zlink.framework.runtime.spots.ZLinkUserSpotRetireRuntime
                                .RelocationBlockedException
                        blocked) {
            return blocked.reason();
        }
        // Spec 30 §13: only Store/provider, owner-lease and conditional-write boundaries
        // mark Store failures. Other untyped failures remain RelocationFailed.
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause
                    instanceof
                    systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure) {
                return ZLinkFrameworkRelocationReason.STORE_UNAVAILABLE;
            }
        }
        if (failure instanceof TimeoutException || failure instanceof CancellationException) {
            return ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED;
        }
        return ZLinkFrameworkRelocationReason.RELOCATION_FAILED;
    }

    private void completeRelocation(
            RelocationOperation operation,
            ZLinkFrameworkRelocationResult result,
            ZLinkFrameworkRuntimeState state) {
        var metricTags =
                Map.of(
                        ZLinkRuntimeMetrics.Tag.MODE.wire(),
                        ZLinkRuntimeMetrics.wire(result.mode()),
                        ZLinkRuntimeMetrics.Tag.OUTCOME.wire(),
                        ZLinkRuntimeMetrics.wire(result.outcome()));
        ZLinkRuntimeMetrics.record(
                ZLinkRuntimeMetrics.Metric.HOST_RELOCATION_DURATION.metricName(),
                (System.nanoTime() - operation.startedNanos()) / 1_000_000_000d,
                metricTags);
        if (result.outcome() == ZLinkFrameworkRelocationOutcome.BLOCKED) {
            ZLinkRuntimeMetrics.increment(
                    ZLinkRuntimeMetrics.Metric.HOST_RELOCATION_BLOCKED.metricName(),
                    Map.of(
                            ZLinkRuntimeMetrics.Tag.MODE.wire(),
                            ZLinkRuntimeMetrics.wire(result.mode()),
                            ZLinkRuntimeMetrics.Tag.REASON.wire(),
                            ZLinkRuntimeMetrics.wire(result.reason())));
        }
        lastRelocationResult.set(result);
        if (state == ZLinkFrameworkRuntimeState.SERVING && !relocationCancelledByStop(operation)) {
            openRelocationPlacement();
        }
        publishRelocationState(state);
        activeRelocation.compareAndSet(operation, null);
        operation.completion().complete(result);
    }

    record RelocationOperation(
            ZLinkFrameworkRelocationMode mode,
            long effectiveTargetVersion,
            CompletableFuture<ZLinkFrameworkRelocationResult> completion,
            CompletableFuture<Void> cancellation,
            AtomicBoolean shutdownCancelled,
            AtomicBoolean published,
            AtomicBoolean rollingBack,
            long startedNanos) {
        RelocationOperation {
            Objects.requireNonNull(mode, "mode");
            Objects.requireNonNull(completion, "completion");
            Objects.requireNonNull(cancellation, "cancellation");
            Objects.requireNonNull(shutdownCancelled, "shutdownCancelled");
            Objects.requireNonNull(published, "published");
            Objects.requireNonNull(rollingBack, "rollingBack");
        }

        boolean matches(ZLinkFrameworkRelocationMode requestedMode, long requestedTargetVersion) {
            return mode == requestedMode && effectiveTargetVersion == requestedTargetVersion;
        }
    }

    private static final class RelocationRollbackTeardownException extends RuntimeException {
        private RelocationRollbackTeardownException(String message) {
            super(message);
        }
    }

    private static ZLinkFrameworkRelocationResult blockedRelocation(
            ZLinkFrameworkRelocationMode mode,
            long targetVersion,
            ZLinkFrameworkRelocationReason reason) {
        return new ZLinkFrameworkRelocationResult(
                mode, targetVersion, ZLinkFrameworkRelocationOutcome.BLOCKED, reason);
    }

    private static Throwable unwrapCompletionFailure(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException || current instanceof ExecutionException) {
            if (current.getCause() == null) {
                break;
            }
            current = current.getCause();
        }
        return current;
    }

    private static ZLinkFrameworkRelocationReason toPublicRelocationReason(
            ZLinkTerminationReason reason) {
        return switch (reason) {
            case NONE -> ZLinkFrameworkRelocationReason.NONE;
            case TARGET_UNAVAILABLE -> ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE;
            case STORE_UNAVAILABLE -> ZLinkFrameworkRelocationReason.STORE_UNAVAILABLE;
            case RELOCATION_DISABLED -> ZLinkFrameworkRelocationReason.RELOCATION_DISABLED;
            case STATE_INCOMPATIBLE -> ZLinkFrameworkRelocationReason.STATE_INCOMPATIBLE;
            case DEADLINE_EXCEEDED -> ZLinkFrameworkRelocationReason.DEADLINE_EXCEEDED;
            case RELOCATION_FAILED, TEARDOWN_FAILED ->
                    ZLinkFrameworkRelocationReason.RELOCATION_FAILED;
            case RUNTIME_NOT_READY -> ZLinkFrameworkRelocationReason.RUNTIME_NOT_READY;
            case MANUAL_TOPOLOGY_UNSUPPORTED ->
                    ZLinkFrameworkRelocationReason.MANUAL_TOPOLOGY_UNSUPPORTED;
        };
    }

    private static CompletionStage<ZLinkFrameworkRelocationResult> independentRelocationWaiter(
            CompletionStage<ZLinkFrameworkRelocationResult> source) {
        var waiter = new CompletableFuture<ZLinkFrameworkRelocationResult>();
        source.whenComplete(
                (result, failure) -> {
                    if (failure == null) {
                        waiter.complete(result);
                    } else {
                        waiter.completeExceptionally(failure);
                    }
                });
        return waiter;
    }

    public CompletionStage<ZLinkFrameworkTerminationResult> shutdown() {
        return shutdown(DEFAULT_TERMINATION_DEADLINE);
    }

    public CompletionStage<ZLinkFrameworkTerminationResult> shutdown(Duration deadline) {
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isZero() || deadline.isNegative()) {
            throw new IllegalArgumentException("termination deadline must be positive");
        }
        return beginTermination(deadline, null).thenApply(this::toPublicTerminationResult);
    }

    CompletionStage<ZLinkTerminationResult> beginTermination(
            Duration deadline, ZLinkTerminationReason forcedReason) {
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isNegative()) {
            throw new IllegalArgumentException("termination budget must not be negative");
        }
        CompletableFuture<ZLinkTerminationResult> current = activeTermination.get();
        if (current != null) {
            // Spec 30 §14: the Shutdown admission owner keeps its terminal result.
            return independentWaiter(current);
        }
        var candidate = new CompletableFuture<ZLinkTerminationResult>();
        if (!activeTermination.compareAndSet(null, candidate)) {
            return beginTermination(deadline, forcedReason);
        }
        sealAdmissionsForShutdown();
        long startedNanos = System.nanoTime();
        hostStop.result()
                .thenAccept(
                        outcome ->
                                completeTermination(
                                        candidate,
                                        forcedReason == null
                                                ? outcome.terminal()
                                                : ZLinkHostStop.terminal(
                                                        ZLinkTerminationOutcome.FORCE_STOPPED,
                                                        forcedReason),
                                        startedNanos,
                                        outcome.failure()));
        hostStop.start(deadline, drainSteps());
        return independentWaiter(candidate);
    }

    private void completeTermination(
            CompletableFuture<ZLinkTerminationResult> completion,
            ZLinkTerminationResult terminal,
            long startedNanos,
            Throwable failure) {
        publishShutdownTerminal(terminal, startedNanos, failure);
        completion.complete(terminal);
    }

    private void publishShutdownTerminal(
            ZLinkTerminationResult terminal, long startedNanos, Throwable failure) {
        ZLinkRuntimeMetrics.record(
                ZLinkRuntimeMetrics.Metric.HOST_SHUTDOWN_DURATION.metricName(),
                (System.nanoTime() - startedNanos) / 1_000_000_000d,
                Map.of(
                        ZLinkRuntimeMetrics.Tag.OUTCOME.wire(),
                        ZLinkRuntimeMetrics.wire(terminal.outcome())));
        if (terminal.outcome() == ZLinkTerminationOutcome.FORCE_STOPPED) {
            ZLinkRuntimeMetrics.increment(
                    ZLinkRuntimeMetrics.Metric.HOST_SHUTDOWN_FORCED.metricName(),
                    Map.of(
                            ZLinkRuntimeMetrics.Tag.REASON.wire(),
                            ZLinkRuntimeMetrics.wire(terminal.reason())));
        }
        lastTerminationResult.set(mapPublicTerminationResult(terminal));
        publishRuntimeState(ZLinkFrameworkRuntimeState.STOPPED, failure);
    }

    private ZLinkFrameworkRelocationReason validateRelocationTopology() {
        boolean locationStoreAvailable = storeLocationResolvers != null;
        if (registration.channels().stream()
                        .anyMatch(channel -> channel.blocksAutomaticRetire(locationStoreAvailable))
                || registration.meshNodes().stream().anyMatch(node -> !node.peers().isEmpty())) {
            return ZLinkFrameworkRelocationReason.MANUAL_TOPOLOGY_UNSUPPORTED;
        }
        return ZLinkFrameworkRelocationReason.NONE;
    }

    private CompletionStage<ZLinkTerminationReason> retireActorTargetPreflight() {
        if (actors() == null || actors().activeActorTypes().isEmpty()) {
            return CompletableFuture.completedFuture(ZLinkTerminationReason.NONE);
        }
        if (storeLocationResolvers == null || spots() == null) {
            return CompletableFuture.completedFuture(ZLinkTerminationReason.STORE_UNAVAILABLE);
        }
        Set<RoutingId> localNodes = new HashSet<>();
        spots().nodesByName().values().forEach(node -> localNodes.add(node.routingId()));
        CompletionStage<ZLinkTerminationReason> result =
                CompletableFuture.completedFuture(ZLinkTerminationReason.NONE);
        for (String actorType : actors().activeActorTypes().stream().sorted().toList()) {
            result =
                    result.thenCompose(
                            current -> {
                                if (current != ZLinkTerminationReason.NONE) {
                                    return CompletableFuture.completedFuture(current);
                                }
                                String meshName = actorDrainMeshName(registration, actorType);
                                if (meshName == null) {
                                    return CompletableFuture.completedFuture(
                                            ZLinkTerminationReason.TARGET_UNAVAILABLE);
                                }
                                return storeLocationResolvers
                                        .listPeers(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkAutoConnectType.SPOT_MESH,
                                                meshName,
                                                ZLinkLocationRole.SPOT)
                                        .thenApply(
                                                found ->
                                                        found.stream()
                                                                        .filter(
                                                                                peer ->
                                                                                        !peer
                                                                                                .draining())
                                                                        .anyMatch(
                                                                                peer ->
                                                                                        isEligibleActorHandoffTarget(
                                                                                                peer,
                                                                                                actorType,
                                                                                                localNodes))
                                                                ? ZLinkTerminationReason.NONE
                                                                : ZLinkTerminationReason
                                                                        .TARGET_UNAVAILABLE);
                            });
        }
        return result;
    }

    private CompletionStage<ZLinkTerminationReason> automaticRouteMeshRetirePreflight() {
        if (registration.meshNodes().isEmpty()) {
            return CompletableFuture.completedFuture(ZLinkTerminationReason.NONE);
        }
        if (storeLocationResolvers == null) {
            return CompletableFuture.completedFuture(ZLinkTerminationReason.STORE_UNAVAILABLE);
        }
        CompletionStage<ZLinkTerminationReason> result =
                CompletableFuture.completedFuture(ZLinkTerminationReason.NONE);
        for (var mesh :
                registration.meshNodes().stream()
                        .sorted(Comparator.comparing(MeshNodeRegistration::meshName))
                        .toList()) {
            result =
                    result.thenCompose(
                            current -> {
                                if (current != ZLinkTerminationReason.NONE) {
                                    return CompletableFuture.completedFuture(current);
                                }
                                var local = meshNodes.nodesByName().get(mesh.meshName());
                                if (local == null) {
                                    return CompletableFuture.completedFuture(
                                            ZLinkTerminationReason.TARGET_UNAVAILABLE);
                                }
                                return storeLocationResolvers
                                        .listPeers(
                                                systems.zlink.framework.runtime.internal.locations
                                                        .ZLinkAutoConnectType.ROUTE_MESH,
                                                mesh.meshName(),
                                                ZLinkLocationRole.ROUTER)
                                        .thenApply(
                                                snapshot -> {
                                                    return hasExactReadyReplacement(
                                                                    snapshot,
                                                                    local.status().routingId(),
                                                                    local.peers())
                                                            ? ZLinkTerminationReason.NONE
                                                            : ZLinkTerminationReason
                                                                    .TARGET_UNAVAILABLE;
                                                });
                            });
        }
        return result;
    }

    static boolean hasExactReadyReplacement(
            List<ZLinkAutoConnectPeer> descriptorSnapshot,
            RoutingId localNodeRid,
            List<MeshPeerEntry> corePeers) {
        Objects.requireNonNull(descriptorSnapshot, "descriptorSnapshot");
        Objects.requireNonNull(localNodeRid, "localNodeRid");
        Objects.requireNonNull(corePeers, "corePeers");
        var replacements =
                descriptorSnapshot.stream()
                        .filter(peer -> !peer.draining())
                        .filter(peer -> !peer.nodeRid().equals(localNodeRid))
                        .toList();
        return replacements.stream()
                .anyMatch(
                        descriptor ->
                                corePeers.stream()
                                        .anyMatch(
                                                peer ->
                                                        peer.routingId()
                                                                        .equals(
                                                                                descriptor
                                                                                        .nodeRid())
                                                                && peer.lifecycleGeneration()
                                                                        == descriptor.generation()
                                                                && peer.state()
                                                                        == systems.zlink.framework
                                                                                .runtime.internal
                                                                                .binding.spot
                                                                                .MeshPeerState
                                                                                .ADMITTED));
    }

    private systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus runtimeStatus() {
        ZLinkFrameworkRuntimeState state = runtimeState.get();
        return new systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus(
                state,
                state.isReadyState(),
                state.acceptsWork(!hostStop.draining()),
                Optional.ofNullable(reportedDeadline()),
                Optional.ofNullable(lastRelocationResult.get()),
                Optional.ofNullable(lastTerminationResult.get()),
                safeToShutdown(state),
                capacityStatus(),
                0,
                Instant.now());
    }

    /**
     * Spec 30 §11 — this source published every relocation unit past its Message Follow route
     * removal point (S4) and its cutover retransmission window ended, so a Shutdown no longer
     * discards follow routes or retransmission copies. Both are source-local observations.
     */
    private boolean safeToShutdown(ZLinkFrameworkRuntimeState state) {
        return state == ZLinkFrameworkRuntimeState.RELOCATED
                && (spotRetire == null || spotRetire.relocationSourceQuiescent());
    }

    private systems.zlink.framework.monitoring.ZLinkHostCapacityStatus capacityStatus() {
        return inCapacityStateLane(
                () -> {
                    systems.zlink.framework.monitoring.ZLinkCoreHwmStatus core =
                            coreHwmBudgetSnapshot()
                                    .map(this::projectCoreHwm)
                                    .orElseGet(
                                            () ->
                                                    lastCoreHwmStatus == null
                                                            ? initialCoreHwmStatus()
                                                            : lastCoreHwmStatus);
                    lastCoreHwmStatus = core;
                    var queue = applicationJobQueue.snapshot();
                    var queueStatus =
                            new systems.zlink.framework.monitoring.ZLinkApplicationJobQueueStatus(
                                    queue.configuredProfile(),
                                    queue.configuredManualMax().isPresent()
                                            ? Optional.of(queue.configuredManualMax().getAsLong())
                                            : Optional.empty(),
                                    queue.configuredPauseThresholdPercent(),
                                    queue.configuredResumeThresholdPercent(),
                                    queue.effectiveProcessorCount(),
                                    queue.effectiveMaxQueuedApplicationJobs(),
                                    queue.pausePermitCount(),
                                    queue.resumePermitCount(),
                                    queue.reservedSupplyPermits(),
                                    queue.queuedApplicationJobs(),
                                    queue.permitsInUse(),
                                    queue.peakPermitsInUse(),
                                    queue.pressureState(),
                                    queue.currentPauseDuration(),
                                    queue.capacityWaiters(),
                                    queue.capacityWaitCount(),
                                    queue.capacityWaitDuration());
                    return new systems.zlink.framework.monitoring.ZLinkHostCapacityStatus(
                            capacityMeasurementEpoch, core, queueStatus);
                });
    }

    private systems.zlink.framework.monitoring.ZLinkCoreHwmStatus initialCoreHwmStatus() {
        var inbound = registration.inboundDispatch();
        return new systems.zlink.framework.monitoring.ZLinkCoreHwmStatus(
                inbound.coreHwmMemoryLimitBytes().isPresent()
                        ? Optional.of(inbound.coreHwmMemoryLimitBytes().getAsLong())
                        : Optional.empty(),
                inbound.coreHwmBudgetBytes().isPresent()
                        ? Optional.of(inbound.coreHwmBudgetBytes().getAsLong())
                        : Optional.empty(),
                inbound.coreHwmProfile(),
                inbound.coreHwmBudgetBytes().orElse(0L),
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L);
    }

    private systems.zlink.framework.monitoring.ZLinkCoreHwmStatus projectCoreHwm(
            systems.zlink.contracts.core.CoreHwmBudgetSnapshot snapshot) {
        var inbound = registration.inboundDispatch();
        return new systems.zlink.framework.monitoring.ZLinkCoreHwmStatus(
                inbound.coreHwmMemoryLimitBytes().isPresent()
                        ? Optional.of(inbound.coreHwmMemoryLimitBytes().getAsLong())
                        : Optional.empty(),
                inbound.coreHwmBudgetBytes().isPresent()
                        ? Optional.of(inbound.coreHwmBudgetBytes().getAsLong())
                        : Optional.empty(),
                inbound.coreHwmProfile(),
                snapshot.effectiveCoreBudgetBytes(),
                snapshot.totalAppliedHwmBytes(),
                snapshot.coreQueueAccountedBytes(),
                snapshot.applicationAccountedBytes(),
                snapshot.currentAccountedBytes(),
                snapshot.provisionalAccountedBytes(),
                snapshot.peakAccountedBytes(),
                snapshot.completionCurrentAccountedBytes(),
                snapshot.completionPeakAccountedBytes(),
                snapshot.completionPendingMessageCount(),
                snapshot.totalMessagingAccountedBytes(),
                snapshot.monitorQueueAppliedHwmBytes(),
                snapshot.monitorQueueAccountedBytes(),
                snapshot.totalInstanceAppliedHwmBytes(),
                snapshot.totalInstanceAccountedBytes(),
                snapshot.blockedRatioPpm(),
                snapshot.activeDirectionalQueueCount(),
                snapshot.activeCompletionDirectionalQueueCount(),
                snapshot.activeSendQueueCount(),
                snapshot.activeReceiveQueueCount(),
                snapshot.outstandingApplicationLeaseCount(),
                snapshot.retiredQueueCount(),
                snapshot.deferredOriginCreditBytes());
    }

    private Optional<systems.zlink.contracts.core.CoreHwmBudgetSnapshot> coreHwmBudgetSnapshot() {
        if (!coreHwmContextActive.get()) {
            return Optional.empty();
        }
        try {
            return backendContext.coreHwmBudgetSnapshot();
        } catch (RuntimeException failure) {
            if (!coreHwmContextActive.get()) {
                return Optional.empty();
            }
            throw failure;
        }
    }

    private <T> T inCapacityStateLane(Supplier<T> work) {
        return capacityStateLane.awaitResult(work);
    }

    private static IllegalStateException inactiveCapacityContext() {
        return new IllegalStateException(
                "Capacity metrics reset requires an active Framework runtime context");
    }

    private static IllegalStateException inactiveCapacityContext(RuntimeException cause) {
        return new IllegalStateException(
                "Capacity metrics reset requires an active Framework runtime context", cause);
    }

    private ZLinkFrameworkTerminationResult toPublicTerminationResult(
            ZLinkTerminationResult result) {
        ZLinkFrameworkTerminationResult mapped = mapPublicTerminationResult(result);
        lastTerminationResult.set(mapped);
        return mapped;
    }

    private static ZLinkFrameworkTerminationResult mapPublicTerminationResult(
            ZLinkTerminationResult result) {
        return new ZLinkFrameworkTerminationResult(
                result.outcome() == ZLinkTerminationOutcome.STOPPED
                        ? ZLinkFrameworkTerminationOutcome.STOPPED
                        : ZLinkFrameworkTerminationOutcome.FORCE_STOPPED,
                switch (result.reason()) {
                    case NONE -> ZLinkFrameworkTerminationReason.NONE;
                    case DEADLINE_EXCEEDED -> ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED;
                    default -> ZLinkFrameworkTerminationReason.TEARDOWN_FAILED;
                });
    }

    void publishRuntimeState(ZLinkFrameworkRuntimeState state) {
        publishRuntimeState(state, null);
    }

    private void publishRelocationState(ZLinkFrameworkRuntimeState requested) {
        boolean[] changed = {false};
        ZLinkFrameworkRuntimeState next =
                runtimeState.updateAndGet(
                        current -> {
                            if (current == ZLinkFrameworkRuntimeState.DRAINING
                                    || current == ZLinkFrameworkRuntimeState.STOPPED
                                    || current == ZLinkFrameworkRuntimeState.ERROR) {
                                changed[0] = false;
                                return current;
                            }
                            if (activeTermination.get() != null) {
                                changed[0] = false;
                                return current;
                            }
                            changed[0] = current != requested;
                            return requested;
                        });
        if (changed[0]) {
            publishRuntimeStateSideEffects(next, null);
        } else {
            signalRuntimeStatus(null);
        }
    }

    private void publishRuntimeState(
            ZLinkFrameworkRuntimeState state, Throwable terminationFailure) {
        runtimeState.set(state);
        publishRuntimeStateSideEffects(state, terminationFailure);
    }

    private void publishRuntimeStateSideEffects(
            ZLinkFrameworkRuntimeState state, Throwable terminationFailure) {
        ZLinkRuntimeMetrics.publishHostState();
        if (objectDescriptors != null
                && (state == ZLinkFrameworkRuntimeState.RELOCATING
                        || state == ZLinkFrameworkRuntimeState.RELOCATED)) {
            objectDescriptors
                    .publish(state)
                    .exceptionally(
                            failure -> {
                                Logger.getLogger(ZLinkFrameworkRuntime.class.getName())
                                        .warning(
                                                "Object Server descriptor state publication failed:"
                                                        + " "
                                                        + failure.getMessage());
                                return null;
                            });
        }
        signalRuntimeStatus(terminationFailure);
    }

    private void signalRuntimeStatus(Throwable terminationFailure) {
        var status = status();
        if (eventDispatcher != null) {
            Throwable actual =
                    terminationFailure == null ? null : unwrapCompletionFailure(terminationFailure);
            String stage = "shutdown";
            if (actual instanceof ZLinkFrameworkShutdown.Failure staged) {
                stage = staged.stage();
                actual = staged.getCause();
            }
            eventDispatcher.publishHostStatus(status, stage, actual);
        }
        runtimeStatusSource.signal(RUNTIME_STATUS_SOURCE);
        routeMeshRuntime.signalAll();
        topologyRuntime.signalAll();
    }

    @Override
    public void close() {
        if (!ZLinkBlockingCalls.mayWaitForLaneTurn()) {
            throw new IllegalStateException(
                    "Framework runtime cannot be closed from its execution context");
        }
        try {
            var termination = activeTermination.get();
            if (termination != null) {
                termination.get();
            } else {
                closeAsync().toCompletableFuture().get();
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new ZLinkConfigurationException("framework shutdown was interrupted", error);
        } catch (ExecutionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof RuntimeException runtimeError) {
                throw runtimeError;
            }
            throw new ZLinkConfigurationException("framework shutdown failed", cause);
        } finally {
            hostStateMetricRegistration.close();
        }
    }

    CompletionStage<Void> closeAsync() {
        return closeAsync(DEFAULT_TERMINATION_DEADLINE);
    }

    CompletionStage<Void> closeAsync(Duration directCloseBudget) {
        return closeGate.close(
                () -> {
                    var directDeadline =
                            hostStop.startDirectClose(directCloseBudget, closeGate.closed());
                    cancelRelocationForShutdown(activeRelocation.get());
                    CompletionStage<Void> cancelledBoundaries =
                            directDeadline != null && spotRetire != null
                                    ? spotRetire
                                            .cancelPendingBoundaries()
                                            .toCompletableFuture()
                                            .applyToEither(
                                                    hostStop.directDeadlineElapsed, ignored -> null)
                                    : CompletableFuture.completedFuture(null);
                    CompletionStage<Void> settlements =
                            spotRetire == null
                                    ? CompletableFuture.completedFuture(null)
                                    : cancelledBoundaries.thenCompose(
                                            ignored -> {
                                                if (directDeadline != null) {
                                                    spotRetire.onStopDeadline(directDeadline);
                                                }
                                                return spotRetire.closeSourceSettlements();
                                            });
                    return settlements
                            .thenCompose(ignored -> closeCoreAsync(directDeadline))
                            .whenComplete((ignored, failure) -> telemetryHost.close());
                });
    }

    private void stopBackendContext(boolean interruptSubmissions) {
        inCapacityStateLane(
                () -> {
                    if (!coreHwmContextActive.get()) return null;
                    try {
                        coreHwmBudgetSnapshot()
                                .ifPresent(
                                        snapshot -> lastCoreHwmStatus = projectCoreHwm(snapshot));
                    } catch (RuntimeException unreadable) {
                        // The last status is an observation; the context still has to end.
                        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.log(
                                telemetryHost,
                                Logger.getLogger(ZLinkFrameworkRuntime.class.getName()),
                                java.util.logging.Level.WARNING,
                                () -> "The last Core HWM status could not be read",
                                unreadable);
                    }
                    coreHwmContextActive.set(false);
                    if (interruptSubmissions) backendContext.shutdown();
                    return null;
                });
    }

    Duration meshCloseLinger() {
        return ZLinkMeshNodesRuntime.closeLinger(
                hostStop.draining(),
                hostStop.forcing() || hostStop.forced().isDone(),
                hostStop.deadline());
    }

    private void closeBackendContext() {
        stopBackendContext(false);
        applicationJobQueue.close();
        capacityMetricRegistration.close();
        applicationJobQueuePressureMetricRegistration.close();
        meshTopologyMetricRegistration.close();
        objectCapacityMetricRegistration.close();
        for (var registration : activationMetricRegistrations) {
            registration.close();
        }
        activationMetricRegistrations.clear();
        backendContext.close();
    }

    boolean closing() {
        return closeGate.closing();
    }

    private CompletionStage<Void> closeCoreAsync(ZLinkDrainDeadline directDeadline) {
        var closeDeadline = hostStop.deadline();
        long startedNanos = System.nanoTime();
        if (locationAutoConnectHost != null) locationAutoConnectHost.sealDiscovery();
        ZLinkFrameworkRuntimeState currentState = runtimeState.get();
        if (currentState != ZLinkFrameworkRuntimeState.STOPPED
                && currentState != ZLinkFrameworkRuntimeState.ERROR) {
            publishRuntimeState(ZLinkFrameworkRuntimeState.DRAINING);
        }
        startupReady.completeExceptionally(
                new IllegalStateException("Framework runtime is shutting down"));
        if (spots() != null && !spotRuntimeStopped.get()) {
            spots().beginClose();
        }
        if (channels() != null) {
            channels().beginClose();
        }
        ZLinkFrameworkShutdown shutdown = new ZLinkFrameworkShutdown(closeDeadline::expired);
        shutdown.deferCloseStage("store_close", registration.locations().storeLifetime()::close);
        // Close completion admission after accepted runtime components have
        // finished their teardown, so graceful drain can still publish the
        // replies it already accepted.
        shutdown.defer("executor_close", this::closeHandlerExecutor);
        if (backendContext != null) {
            shutdown.defer("context_close", this::closeBackendContext);
        }
        shutdown.defer("route_mesh_close", routeMeshRuntime::close);
        if (storeLocationResolvers != null) {
            shutdown.defer("location_resolvers_close", storeLocationResolvers::close);
        }
        shutdown.defer("mesh_nodes_close", () -> meshNodes.close(this::meshCloseLinger));
        if (locationRuntime != null) {
            shutdown.defer("location_close", locationRuntime::close);
            shutdown.defer("location_lifecycle_close", locationLifecycle::close);
            shutdown.deferCloseStage(
                    "location_stop",
                    () -> locationRuntime.stopAt(hostStop.deadline().monotonicTime()));
            if (objectDescriptors != null) {
                shutdown.deferStage(
                        "descriptor_remove",
                        () -> objectDescriptors.remove(hostStop.deadline()::expired));
                shutdown.deferStage(
                        "draining_publication",
                        () ->
                                objectDescriptors
                                        .publish(ZLinkFrameworkRuntimeState.DRAINING)
                                        .exceptionally(
                                                failure -> {
                                                    Logger.getLogger(
                                                                    ZLinkFrameworkRuntime.class
                                                                            .getName())
                                                            .warning(
                                                                    "Object Server descriptor state"
                                                                            + " publication failed: "
                                                                            + failure.getMessage());
                                                    return null;
                                                }));
            }
        }
        if (spots() != null) {
            shutdown.deferCloseStage(
                    "spot_close",
                    () -> {
                        if (spotRuntimeStopped.compareAndSet(false, true)) {
                            return spots().closeAsync();
                        }
                        return CompletableFuture.completedFuture(null);
                    });
        }
        if (channels() != null) {
            shutdown.deferCloseStage(
                    "channel_close",
                    () ->
                            channels()
                                    .closeAsync(
                                            hostStop.deadline().monotonicTime(),
                                            () -> stopBackendContext(true)));
        }
        if (locationAutoConnectHost != null) {
            shutdown.deferCloseStage("auto_connect_stop", locationAutoConnectHost::stop);
        }
        if (channels() != null) {
            // LIFO order: runs before auto_connect_stop so direct close() also sets Core
            // peerWeight(0) and settles accepted ClientServer handlers before removing descriptors.
            shutdown.deferCloseStage(
                    "client_server_quiescence",
                    () -> {
                        channels().markClientServerDraining(hostStop.deadline().monotonicTime());
                        if (hostStop.forced().isDone()) {
                            return CompletableFuture.completedFuture(null);
                        }
                        channels().beginClose();
                        return channels()
                                .awaitClientServerQuiescence(hostStop.deadline().monotonicTime());
                    });
        }
        if (actors() != null) {
            shutdown.deferCloseStage("instance_close", actors()::closeAsync);
        }
        if (streams != null) {
            shutdown.deferCloseStage("stream_close", streams::closeAsync);
        }
        if (spotRetire != null) {
            // An accepted target can still own sealed ingress after its authority CAS.
            shutdown.deferCloseStage(
                    "relocation_targets_close", spotRetire::closeAcceptedTargetRelocations);
        }
        if (hostStop.forced().isDone()) {
            shutdown.deferCloseStage(
                    "application_drain",
                    () -> {
                        var pending = new ArrayList<CompletableFuture<?>>();
                        var observation =
                                new ZLinkShutdownObservation(
                                        java.util.concurrent.Executors
                                                .newSingleThreadScheduledExecutor(
                                                        Thread.ofPlatform()
                                                                .daemon()
                                                                .name("zlink-shutdown-observer")
                                                                .factory()),
                                        items -> {
                                            if (spots() != null) spots().collectRunning(items);
                                            if (streams != null) streams.collectRunning(items);
                                            if (channels() != null)
                                                channels().collectRunning(items);
                                            for (var mesh : meshDispatchers)
                                                mesh.collectRunning(items);
                                        },
                                        running ->
                                                Logger.getLogger(
                                                                ZLinkFrameworkRuntime.class
                                                                        .getName())
                                                        .warning("Shutdown pending " + running));
                        if (streams != null)
                            pending.add(streams.notifyServerDrain().toCompletableFuture());
                        if (spots() != null && !spotRuntimeStopped.get()) {
                            pending.add(spots().stopWorkers().toCompletableFuture());
                            pending.add(
                                    spots().notifyClosing(closeDeadline.wallTime())
                                            .toCompletableFuture());
                        }
                        if (channels() != null) {
                            pending.add(
                                    channels()
                                            .awaitClientServerQuiescence(
                                                    closeDeadline.monotonicTime())
                                            .toCompletableFuture());
                        }
                        pending.add(meshDrains.awaitAllZero().toCompletableFuture());
                        return CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new))
                                .whenComplete(
                                        (ignored, failure) -> {
                                            observation.close();
                                            registration.locations().storeLifetime().stopRenewals();
                                        });
                    });
        }
        return shutdown.closeAsync()
                .handle(
                        (ignored, failure) -> {
                            if (channels() != null) {
                                channels().clearListenerRecords();
                            }
                            var expired = hostStop.settleDirectClose(directDeadline, failure);
                            if (expired != null) {
                                var completion = new CompletableFuture<ZLinkTerminationResult>();
                                if (activeTermination.compareAndSet(null, completion)) {
                                    completeTermination(
                                            completion,
                                            expired.terminal(),
                                            startedNanos,
                                            expired.failure());
                                }
                            } else if (!hostStop.draining() && !hostStop.forced().isDone()) {
                                publishRuntimeState(
                                        failure == null
                                                ? ZLinkFrameworkRuntimeState.STOPPED
                                                : ZLinkFrameworkRuntimeState.ERROR);
                            } else if (failure == null && activeTermination.get() == null) {
                                publishRuntimeState(ZLinkFrameworkRuntimeState.STOPPED);
                            }
                            if (failure != null) {
                                throw new java.util.concurrent.CompletionException(
                                        unwrapCompletionFailure(failure));
                            }
                            return null;
                        });
    }

    /** The start of Shutdown, in order. Any step can wait for a state lane. */
    private List<Runnable> drainSteps() {
        var acceptedTargetRelocations =
                new AtomicReference<CompletionStage<Void>>(CompletableFuture.completedFuture(null));
        return List.of(
                () -> {
                    cancelRelocationForShutdown(activeRelocation.get());
                    // The forced stop also ends source settlements with this deadline.
                    if (spotRetire != null) spotRetire.onStopDeadline(hostStop.deadline());
                    if (locationRuntime != null) locationRuntime.cancelStartup();
                },
                () -> {
                    meshDrains.sealAll();
                    if (locationAutoConnectHost != null) locationAutoConnectHost.sealDiscovery();
                    meshNodes
                            .nodesByName()
                            .values()
                            .forEach(ZLinkInternalMeshNode::markServiceDraining);
                },
                () -> {
                    if (spotRetire != null)
                        acceptedTargetRelocations.set(
                                spotRetire.drainAcceptedTargetRelocations(
                                        meshDrains.awaitAllZero()));
                },
                () -> {
                    if (channels() != null) {
                        channels().markClientServerDraining(hostStop.deadline().monotonicTime());
                    }
                },
                () -> {
                    if (streams != null) streams.beginDrain(hostStop.deadline());
                    if (spots() != null) spots().beginDrain().exceptionally(error -> null);
                    if (actors() != null) actors().beginDrain();
                },
                () -> {
                    publishRuntimeState(ZLinkFrameworkRuntimeState.DRAINING);
                    runDrain(meshDrains.awaitAllZero(), acceptedTargetRelocations.get());
                });
    }

    static <T> CompletionStage<T> independentWaiter(CompletionStage<T> shared) {
        return shared.thenApply(result -> result);
    }

    public boolean isReady() {
        return runtimeState.get().isReadyState();
    }

    CompletionStage<Void> startupCompletion() {
        return independentWaiter(startupReady);
    }

    boolean ownerAdmissionOpen() {
        return locationRuntime == null || locationRuntime.isOwnerAdmissionOpen();
    }

    CompletionStage<Boolean> renewOwnerLeaseOnce() {
        return locationRuntime.renewOwnerLeaseOnce();
    }

    private void runDrain(
            CompletionStage<Void> meshBarrier, CompletionStage<Void> acceptedTargetRelocations) {
        RelocationOperation sourceRelocation = activeRelocation.get();
        // Only a published Relocation that has not entered rollback can have active source
        // units. Rollback can itself await Shutdown.
        CompletionStage<?> sourceSettlement =
                sourceRelocation == null
                                || !sourceRelocation.published().get()
                                || sourceRelocation.rollingBack().get()
                        ? CompletableFuture.completedFuture(null)
                        : sourceRelocation.completion();
        CompletionStage<Void> markerPublished =
                locationAutoConnectHost == null
                        ? CompletableFuture.completedFuture(null)
                        : locationAutoConnectHost.markDraining();
        traceDrainStage("draining_publication", markerPublished);
        markerPublished.whenComplete(
                (ignored, publishFailure) -> {
                    if (publishFailure != null) {
                        hostStop.requestForce(
                                new ZLinkFrameworkShutdown.Failure(
                                        "draining_publication", publishFailure));
                        return;
                    }
                    CompletionStage<Void> applicationBarrier =
                            traceDrainStage("mesh", meshBarrier)
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "target_relocation",
                                                            acceptedTargetRelocations))
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "source_relocation", sourceSettlement))
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "spot",
                                                            spots() == null
                                                                    ? CompletableFuture
                                                                            .completedFuture(null)
                                                                    : spots().awaitDrainBarrier()))
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "actor",
                                                            actors() == null
                                                                    ? CompletableFuture
                                                                            .completedFuture(null)
                                                                    : actors().awaitDrainBarrier()))
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "client_server",
                                                            channels() == null
                                                                    ? CompletableFuture
                                                                            .completedFuture(null)
                                                                    : channels()
                                                                            .awaitClientServerQuiescence(
                                                                                    hostStop.deadline()
                                                                                            .monotonicTime())))
                                    .thenCompose(
                                            barrierStep ->
                                                    traceDrainStage(
                                                            "sent_requests", awaitSentRequests()));
                    applicationBarrier.whenComplete(
                            (barrierIgnored, barrierFailure) -> {
                                if (barrierFailure != null) {
                                    hostStop.requestForce(
                                            new ZLinkFrameworkShutdown.Failure(
                                                    "application_barrier", barrierFailure));
                                    return;
                                }
                                CompletionStage<Void> serverStreamBarrier =
                                        traceDrainStage(
                                                "server_stream",
                                                streams == null
                                                        ? CompletableFuture.completedFuture(null)
                                                        : ZLinkFrameworkShutdown.atStage(
                                                                "stream_drain",
                                                                () ->
                                                                        streams.awaitDrainBarrier()
                                                                                .thenCompose(
                                                                                        ignoredStream ->
                                                                                                streams
                                                                                                        .notifyServerDrain())));
                                CompletionStage<Void> spotClosing =
                                        serverStreamBarrier.thenCompose(
                                                ignoredStream -> {
                                                    if (hostStop.forced().isDone()) {
                                                        return CompletableFuture.failedFuture(
                                                                hostStop.forced().join());
                                                    }
                                                    return traceDrainStage(
                                                            "spot_closing",
                                                            spots() == null
                                                                    ? CompletableFuture
                                                                            .completedFuture(null)
                                                                    : ZLinkFrameworkShutdown
                                                                            .atStage(
                                                                                    "spot_closing",
                                                                                    () ->
                                                                                            spots().notifyClosing(
                                                                                                            hostStop.deadline()
                                                                                                                    .wallTime())));
                                                });
                                CompletionStage<Void> actorShutdown =
                                        spotClosing.thenCompose(
                                                closingIgnored ->
                                                        traceDrainStage(
                                                                "actor_close",
                                                                actors() == null
                                                                        ? CompletableFuture
                                                                                .completedFuture(
                                                                                        null)
                                                                        : ZLinkFrameworkShutdown
                                                                                .atStage(
                                                                                        "instance_close",
                                                                                        actors()
                                                                                                ::closeAsync)));
                                CompletionStage<Void> spotDrain =
                                        actorShutdown.thenCompose(
                                                streamIgnored ->
                                                        traceDrainStage(
                                                                "spot_close",
                                                                spots() == null
                                                                        ? CompletableFuture
                                                                                .completedFuture(
                                                                                        null)
                                                                        : ZLinkFrameworkShutdown
                                                                                .atStage(
                                                                                        "spot_close",
                                                                                        () ->
                                                                                                spots().continueDrain(
                                                                                                                systems
                                                                                                                        .zlink
                                                                                                                        .framework
                                                                                                                        .spots
                                                                                                                        .ZLinkSpotCloseReason
                                                                                                                        .HOST_SHUTDOWN,
                                                                                                                hostStop.deadline()
                                                                                                                        .wallTime()))));
                                spotDrain.whenComplete(
                                        (workloadsIgnored, workloadFailure) -> {
                                            if (workloadFailure != null) {
                                                hostStop.requestForce(workloadFailure);
                                                return;
                                            }
                                            completeDrain();
                                        });
                            });
                });
    }

    /**
     * Completes when every request this host already sent has its result (05-host-relocation-flow
     * §14 step 3). The forced stop ends them too, and the drain must not continue behind it.
     */
    private CompletionStage<Void> awaitSentRequests() {
        var transports = new ArrayList<CompletableFuture<Void>>();
        if (channels() != null) {
            transports.add(channels().awaitSentRequests().toCompletableFuture());
        }
        for (var node : meshNodes.nodesByName().values()) {
            transports.add(node.awaitSentRequests().toCompletableFuture());
        }
        return CompletableFuture.allOf(transports.toArray(CompletableFuture[]::new))
                .thenCompose(
                        ignored ->
                                hostStop.forcing()
                                        ? hostStop.forced()
                                                .thenCompose(CompletableFuture::failedFuture)
                                        : CompletableFuture.completedFuture(null));
    }

    private <T> CompletionStage<T> traceDrainStage(String stage, CompletionStage<T> work) {
        if (messageFlowMode.get() == ZLinkMessageFlowLogMode.OFF) {
            return work;
        }
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.logStderr(
                telemetryHost, "ZLINK_FRAMEWORK_DRAIN stage=" + stage + " transition=started");
        work.whenComplete(
                (ignored, failure) ->
                        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.logStderr(
                                telemetryHost,
                                "ZLINK_FRAMEWORK_DRAIN stage="
                                        + stage
                                        + " transition="
                                        + (failure == null ? "completed" : "failed")
                                        + (failure == null ? "" : " error=" + failure)));
        return work;
    }

    static String actorDrainMeshName(ZLinkFrameworkRegistration registration, String actorType) {
        String objectMesh =
                registration.meshNodes().stream()
                        .filter(node -> node.actorFactories().containsKey(actorType))
                        .map(systems.zlink.framework.runtime.mesh.MeshNodeRegistration::meshName)
                        .findFirst()
                        .orElse(null);
        if (objectMesh != null) {
            return objectMesh;
        }
        return registration.spotNodes().stream()
                .filter(node -> node.actorFactories().containsKey(actorType))
                .map(SpotNodeRegistration::meshName)
                .findFirst()
                .orElse(null);
    }

    static boolean isEligibleActorHandoffTarget(
            ZLinkAutoConnectPeer peer, String actorType, Set<RoutingId> localNodes) {
        return peer != null
                && actorType != null
                && peer.capabilities() != null
                && peer.capabilities().contains("actor:" + actorType)
                && !localNodes.contains(peer.nodeRid());
    }

    private void completeDrain() {
        if (hostStop.settled()) return;
        ZLinkTeardownExecutor.execute(
                () -> {
                    if (hostStop.settled()) return;
                    hostStop.settleDrain(traceDrainStage("owner_cleanup", closeAsync()));
                });
    }

    private void closeHandlerExecutor() {
        RuntimeException failure = null;
        if (registration.closeHandlerExecutor()) {
            try {
                closeConfiguredHandlerExecutor();
            } catch (RuntimeException ex) {
                failure = ex;
            }
        }
        try {
            closeSerialExecutor();
        } catch (RuntimeException ex) {
            if (failure == null) {
                failure = ex;
            } else {
                failure.addSuppressed(ex);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    private void closeConfiguredHandlerExecutor() {
        if (registration.handlerExecutor() instanceof ExecutorService executor) {
            executor.shutdown();
            try {
                if (!executor.awaitTermination(
                        EXECUTOR_GRACEFUL_SHUTDOWN_SECONDS, TimeUnit.SECONDS)) {
                    executor.shutdownNow();
                    executor.awaitTermination(EXECUTOR_FORCED_SHUTDOWN_SECONDS, TimeUnit.SECONDS);
                }
            } catch (InterruptedException ex) {
                executor.shutdownNow();
                Thread.currentThread().interrupt();
                throw new ZLinkConfigurationException("failed to close handler executor", ex);
            }
        } else if (registration.handlerExecutor() instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception ex) {
                throw new ZLinkConfigurationException("failed to close handler executor", ex);
            }
        }
    }

    private void closeSerialExecutor() {
        registration.serialExecutor().shutdown();
        try {
            if (!registration
                    .serialExecutor()
                    .awaitTermination(EXECUTOR_GRACEFUL_SHUTDOWN_SECONDS, TimeUnit.SECONDS)) {
                registration.serialExecutor().shutdownNow();
                registration
                        .serialExecutor()
                        .awaitTermination(EXECUTOR_FORCED_SHUTDOWN_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException ex) {
            registration.serialExecutor().shutdownNow();
            Thread.currentThread().interrupt();
            throw new ZLinkConfigurationException("failed to close serial executor", ex);
        }
    }
}
