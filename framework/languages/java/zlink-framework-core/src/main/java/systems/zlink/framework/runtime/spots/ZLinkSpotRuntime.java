package systems.zlink.framework.runtime.spots;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.actors.ZLinkActorJoinCompletionSealedException;
import systems.zlink.framework.runtime.actors.ZLinkActorReplyRoute;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.channels.ChannelKind;
import systems.zlink.framework.runtime.channels.ChannelRegistration;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerScanner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerKind;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectAlreadyExists;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCommitResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserveResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectTypeMismatch;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityExhausted;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementTarget;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.locations.ZLinkTargetReservation;
import systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker;
import systems.zlink.framework.runtime.internal.messaging.ZLinkLocalActorJoiner;
import systems.zlink.framework.runtime.internal.metrics.ZLinkMeshMessageMetrics;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace.UncertainClosingOutcome;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRouteFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.UserSpotCloseFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.runtime.messaging.ZLinkPacketNames;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotActorMembershipLifecycle;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;
import systems.zlink.framework.spots.ZLinkSpotCreateCall;
import systems.zlink.framework.spots.ZLinkSpotCreateResult;
import systems.zlink.framework.spots.ZLinkSpotCreateState;
import systems.zlink.framework.spots.ZLinkSpotGetOrCreateCall;
import systems.zlink.framework.spots.ZLinkSpotManager;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkSpotPublisherClient;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public final class ZLinkSpotRuntime extends ZLinkSpotContextHost
        implements ZLinkSpotManager, AutoCloseable {
    // Execution loss detaches the activation before relocation can collect it.
    private volatile Set<SpotActivationBase<?>> relocationDiscardedSpots;

    Set<SpotActivationBase<?>> beginSpotDiscardTracking() {
        var tracking = ConcurrentHashMap.<SpotActivationBase<?>>newKeySet();
        relocationDiscardedSpots = tracking;
        return tracking;
    }

    void endSpotDiscardTracking(Set<SpotActivationBase<?>> tracking) {
        if (relocationDiscardedSpots == tracking) relocationDiscardedSpots = null;
    }

    private void recordSpotDiscard(SpotActivationBase<?> activation) {
        var tracking = relocationDiscardedSpots;
        if (tracking != null && !activation.hasCommittedClose()) {
            tracking.add(activation);
        }
    }

    private static final java.util.logging.Logger LOGGER =
            java.util.logging.Logger.getLogger(ZLinkSpotRuntime.class.getName());
    private final ZLinkSpotManagerCalls callFactories =
            new ZLinkSpotManagerCalls(() -> this, this::resolveObjectMesh);

    public static Set<Class<?>> prepareConstruction(
            ZLinkFrameworkRegistration registration, ZLinkHandlerActivator handlerFactory) {
        return ZLinkSpotActivationFactory.prepareConstruction(registration, handlerFactory);
    }

    private static final int ACTOR_RECV_INFO_NO_BIND = 1;
    private static final long ACTOR_JOURNAL_SIZE_HINT_OVERHEAD_BYTES = 512L;

    private final ZLinkBackendContext context;
    private final boolean ownsContext;
    final ZLinkFrameworkRegistration frameworkRegistration;
    final List<ZLinkInternalSpotNode> nodes = new ArrayList<>();
    private final Map<String, ZLinkInternalSpotNode> nodesByName = new HashMap<>();
    private final ZLinkSpotLocationCoordinator spotLocations = new ZLinkSpotLocationCoordinator();
    private final ZLinkSpotLifecycle spotLifecycle;
    private final ZLinkActorSessionCoordinator actorSessions = new ZLinkActorSessionCoordinator();
    private final ZLinkActorSpotAdmission actorAdmissions = new ZLinkActorSpotAdmission();
    private final ZLinkInternalSpotNode primaryNode;
    private final String primaryNodeSourceName;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkSpotRouteMessages routeMessages;
    private final ZLinkSpotDirectOutbound directOutbound;
    private final ZLinkSpotRoutedOutbound routedOutbound;
    final ZLinkSpotPublisherRuntime publishers;
    private final ZLinkHandlerActivator handlerFactory;
    final ZLinkDispatchErrorReporter dispatchErrors;
    final Executor handlerExecutor;
    private final Supplier<ZLinkStateLane> timerStateLaneFactory;
    private final systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
            applicationJobQueue;
    private final List<ZLinkSuspendInvocationAdapter> suspendHandlerInvokers;
    private final ZLinkSpotHandlerInvoker spotHandlerInvoker;
    private final ZLinkSpotHandlerLoader handlerLoader;
    private final ZLinkSpotActivationFactory activationFactory;
    private final Duration defaultRequestTimeout;
    private final ZLinkActorBoundSessionSender boundSessionSender;
    final ZLinkChannelRuntime channels;
    private final List<ChannelRegistration> routeMeshChannels = new ArrayList<>();
    private final Set<RoutingId> manualRouterPeerNodeRids = ConcurrentHashMap.newKeySet();
    final Map<String, ZLinkInstanceSpotActivation> instanceSpotActivations =
            new ConcurrentHashMap<>();

    record ClosingFence(String spotId, long objectGeneration, long ownerGeneration) {}

    record RetainedClose(
            ZLinkSpotCloseCoordinator coordinator,
            UserSpotCloseFence commandFence,
            Supplier<String> closingVersion,
            CompletableFuture<Boolean> registration) {
        boolean matches(UserSpotCloseFence requested) {
            return commandFence != null
                    && commandFence.targetNodeRid().equals(requested.targetNodeRid())
                    && commandFence.targetNodeGeneration() == requested.targetNodeGeneration()
                    && (commandFence.storeVersion().equals(requested.storeVersion())
                            || requested.storeVersion().equals(closingVersion.get()));
        }
    }

    final Map<ClosingFence, RetainedClose> closingCoordinators = new ConcurrentHashMap<>();
    final Map<String, ZLinkUserSpotOperationHandler> userSpotOperationHandlers =
            new ConcurrentHashMap<>();
    private final Clock instanceSpotActivationClock;
    private final Map<String, Duration> instanceSpotIdleTimeouts = new HashMap<>();
    private final List<ZLinkInternalMeshNode> routeMeshNodes;
    final Map<String, ZLinkInternalMeshNode> routeMeshNodesByName;
    private final Map<String, ZLinkActivationAdmission> activationAdmissions;
    // Generations that a closed Instance Spot starts for its retained requests. They take no
    // MeshNode activation admission.
    private final ZLinkActivationAdmission instanceReincarnations =
            new ZLinkActivationAdmission(Integer.MAX_VALUE);
    private final ZLinkActivationAdmission membershipAdmissions =
            new ZLinkActivationAdmission(Integer.MAX_VALUE);
    private final Set<CompletableFuture<Void>> pendingInitializations =
            ConcurrentHashMap.newKeySet();
    private BooleanSupplier relocationStopReached = () -> false;
    private volatile Runnable finalInventoryReadObserver;
    private volatile ZLinkLocationRepository userSpotAuthorityStore;
    volatile ZLinkLocationRepository userSpotLocationStore;
    private volatile systems.zlink.framework.runtime.locations.ZLinkLocationRuntime
            userSpotLocationRuntime;
    private volatile systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers
            userSpotLocationResolvers;
    private final systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec
            userSpotAuthorities =
                    new systems.zlink.framework.runtime.locations
                            .ZLinkServiceAuthorityPayloadCodec();
    private final systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
            userSpotPayloads =
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec();
    private final systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
            userSpotWireCodec =
                    new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec();
    final ZLinkSpotRelocationReplyRoutes relocationReplyRoutes =
            new ZLinkSpotRelocationReplyRoutes();
    private final ZLinkSpotOutboundScope outboundScope = new ZLinkSpotOutboundScope();
    private final Set<CompletableFuture<Void>> instanceAdmissions = ConcurrentHashMap.newKeySet();
    private final Set<CompletableFuture<Void>> instanceReadyWaits = ConcurrentHashMap.newKeySet();
    private volatile boolean instanceReadyStopped;
    private volatile boolean closing;
    volatile boolean draining;
    private volatile boolean relocating;
    private final ZLinkWorkerPool workerPool;
    final ScheduledExecutorService timerExecutor;
    private final ExecutorService infrastructureExecutor =
            Executors.newVirtualThreadPerTaskExecutor();

    private static ScheduledExecutorService createTimerExecutor() {
        var executor =
                new ScheduledThreadPoolExecutor(
                        1,
                        task -> {
                            Thread thread = new Thread(task, "zlink-java-spot-timer");
                            thread.setDaemon(true);
                            return thread;
                        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration) {
        this(backendFactory, adapterOptions, registration, null);
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                ZLinkHandlerActivator.reflection());
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkHandlerActivator handlerFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                new ZLinkStringMessageSerializer(),
                handlerFactory);
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                serializer,
                handlerFactory,
                null);
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                null,
                true,
                serializer,
                handlerFactory,
                eventDispatcher,
                Map.of());
    }

    ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ScheduledExecutorService timerExecutor,
            ThreadPoolExecutor multicastExecutor,
            Executor handlerExecutor) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                serializer,
                handlerFactory,
                eventDispatcher,
                timerExecutor,
                multicastExecutor,
                handlerExecutor,
                null);
    }

    ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ScheduledExecutorService timerExecutor,
            ThreadPoolExecutor multicastExecutor,
            Executor handlerExecutor,
            Supplier<ZLinkStateLane> timerStateLaneFactory) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                null,
                true,
                serializer,
                handlerFactory,
                eventDispatcher,
                Map.of(),
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")),
                timerExecutor,
                multicastExecutor,
                handlerExecutor,
                timerStateLaneFactory,
                null);
    }

    ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ScheduledExecutorService timerExecutor,
            ThreadPoolExecutor multicastExecutor,
            Executor handlerExecutor,
            Supplier<ZLinkStateLane> timerStateLaneFactory,
            Clock instanceSpotActivationClock) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                false,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")),
                timerExecutor,
                multicastExecutor,
                handlerExecutor,
                timerStateLaneFactory,
                instanceSpotActivationClock);
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                false,
                serializer,
                handlerFactory,
                eventDispatcher,
                Map.of());
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                false,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")));
    }

    public ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                false,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                admission);
    }

    private ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                ownsContext,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")));
    }

    private ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                ownsContext,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                admission,
                null,
                null,
                null,
                null,
                null);
    }

    ZLinkSpotRuntime(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            boolean ownsContext,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            ScheduledExecutorService timerExecutor,
            ThreadPoolExecutor multicastExecutor,
            Executor handlerExecutor,
            Supplier<ZLinkStateLane> timerStateLaneFactory,
            Clock instanceSpotActivationClock) {
        if (registration.spotNodes().isEmpty() && meshNodes.isEmpty()) {
            throw new ZLinkConfigurationException("at least one mesh node is required");
        }
        this.frameworkRegistration = registration;
        this.instanceSpotActivationClock =
                Objects.requireNonNullElseGet(instanceSpotActivationClock, Clock::systemUTC);
        this.routeMeshNodes = List.copyOf(meshNodes.values());
        this.routeMeshNodesByName = Map.copyOf(meshNodes);
        Map<String, ZLinkActivationAdmission> admissions = new HashMap<>();
        for (var meshRegistration : registration.meshNodes()) {
            admissions.put(
                    meshRegistration.meshName(),
                    new ZLinkActivationAdmission(meshRegistration.activationConcurrency()));
        }
        this.activationAdmissions = Map.copyOf(admissions);
        this.channels = channels;
        this.serializer = Objects.requireNonNull(serializer, "serializer");
        this.routeMessages = new ZLinkSpotRouteMessages(this.serializer);
        this.handlerFactory = handlerFactory;
        if (!registration.meshNodes().isEmpty()) ZLinkTelemetryOwner.prepare();
        this.handlerExecutor =
                ZLinkFlowContext.propagating(
                        Objects.requireNonNull(
                                handlerExecutor == null
                                        ? registration.handlerExecutor()
                                        : handlerExecutor,
                                "handlerExecutor"));
        this.timerStateLaneFactory =
                timerStateLaneFactory == null ? ZLinkStateLane::new : timerStateLaneFactory;
        this.timerExecutor = timerExecutor == null ? createTimerExecutor() : timerExecutor;
        this.applicationJobQueue = registration.applicationJobQueue();
        this.dispatchErrors =
                new ZLinkDispatchErrorReporter(
                        registration.dispatchOptions(),
                        handlerFactory,
                        this.handlerExecutor,
                        eventDispatcher);
        for (ZLinkInternalMeshNode meshNode : this.routeMeshNodes) {
            meshNode.setDispatchErrorReporter(this.dispatchErrors);
        }
        this.directOutbound = new ZLinkSpotDirectOutbound(routeMessages, dispatchErrors.flow());
        this.routedOutbound =
                new ZLinkSpotRoutedOutbound(
                        channels,
                        routeMessages,
                        directOutbound,
                        dispatchErrors.flow(),
                        nodesByName::get);
        this.publishers =
                new ZLinkSpotPublisherRuntime(
                        serializer,
                        routeMessages,
                        Math.max(2, Runtime.getRuntime().availableProcessors()),
                        registration.codecs()::contentTypeFor,
                        dispatchErrors.flow(),
                        multicastExecutor);
        this.suspendHandlerInvokers = registration.suspendHandlerInvokers();
        this.spotHandlerInvoker = new ZLinkSpotHandlerInvoker(serializer, suspendHandlerInvokers);
        this.workerPool =
                new ZLinkWorkerPool(
                        registration.workers().minThreads(),
                        registration.workers().maxThreads(),
                        registration.workers().idleTimeout());
        ZLinkScannedHandlerCatalog scannedHandlers =
                ZLinkHandlerScanner.scan(registration.handlerPackageMarkers());
        this.handlerLoader =
                new ZLinkSpotHandlerLoader(
                        scannedHandlers,
                        new ZLinkSpotActorHandlerCatalog(serializer, suspendHandlerInvokers),
                        handlerFactory,
                        spotHandlerInvoker.suspendHandlerInvokers());
        ZLinkChannelBackendAdapter channelAdapter =
                backendFactory.createChannelAdapter(adapterOptions);
        ZLinkSpotBackendAdapter spotAdapter =
                registration.spotNodes().isEmpty()
                        ? null
                        : backendFactory.createSpotAdapter(adapterOptions);
        this.context = context == null ? channelAdapter.createContext() : context;
        this.ownsContext = ownsContext;
        this.defaultRequestTimeout = registration.defaultRequestTimeout();
        this.boundSessionSender = new ZLinkActorBoundSessionSender(this::isClosing);
        Map<String, ZLinkInternalSpotNode> routeBridgeNodesByName = new HashMap<>();
        Set<Class<? extends ZLinkSpot<?>>> initializedSpotTypes = new HashSet<>();
        Map<Class<? extends ZLinkSpot<?>>, ZLinkUserSpotExecutionMode>
                initializedSpotExecutionModes = new HashMap<>();
        Map<
                        Class<? extends ZLinkSpot<?>>,
                        systems.zlink.framework.configuration.ZLinkSpotRelocationCoordinationMode>
                initializedSpotRelocationCoordinationModes = new HashMap<>();
        List<EntrySpotInitialization> entrySpotInitializations = new ArrayList<>();
        for (SpotNodeRegistration nodeRegistration : registration.spotNodes()) {
            ZLinkInternalSpotNode node =
                    spotAdapter.createSpotNode(this.context, resolveSpotNodeMode(nodeRegistration));
            if (nodeRegistration.nodeRoutingId() != null) {
                node.setRoutingId(nodeRegistration.nodeRoutingId());
                if (nodeRegistration.pubSubEnabled()) {
                    node.setPublisherRoutingId(
                            deriveRoutingId(nodeRegistration.nodeRoutingId(), "pub"));
                    node.setSubscriberRoutingId(
                            deriveRoutingId(nodeRegistration.nodeRoutingId(), "sub"));
                }
            }
            if (!nodeRegistration.entrySpots().isEmpty()
                    || !nodeRegistration.actorFactories().isEmpty()) {
                ZLinkBackendSpot entryBackendSpot = node.entrySpot();
                entryBackendSpot.setRoutingId(nodeRegistration.entrySpotId());
                entrySpotInitializations.add(
                        new EntrySpotInitialization(
                                nodeRegistration.meshName(),
                                node.routingId(),
                                entryBackendSpot,
                                nodeRegistration.entrySpots()));
            }
            if (nodeRegistration.routerBind() != null) {
                node.setRouterBind(nodeRegistration.routerBind());
            }
            if (nodeRegistration.pubBind() != null) {
                node.setPubBind(nodeRegistration.pubBind());
            }
            for (SpotNodeRegistration.RouterManualConnection connection :
                    nodeRegistration.routerManualConnections()) {
                if (connection.peerRoutingId() != null) {
                    node.connectPeer(connection.peerRoutingId(), connection.endpoint());
                    manualRouterPeerNodeRids.add(connection.peerRoutingId());
                } else {
                    node.connectPeer(connection.endpoint());
                }
            }
            for (String endpoint : nodeRegistration.pubSubManualConnections()) {
                node.connectPeer(endpoint);
            }
            nodes.add(node);
            nodesByName.put(nodeRegistration.nodeName(), node);
            initializedSpotTypes.addAll(nodeRegistration.spotFactories());
            nodeRegistration
                    .spotFactories()
                    .forEach(
                            type ->
                                    initializedSpotExecutionModes.putIfAbsent(
                                            type,
                                            systems.zlink.framework.configuration
                                                    .ZLinkUserSpotExecutionMode.SPOT_WIDE));
            if (nodeRegistration.pubSubEnabled()) {
                publishers.register(nodeRegistration.meshName(), node);
            }
            if (nodeRegistration.routerEnabled()) {
                routeBridgeNodesByName.put(nodeRegistration.nodeName(), node);
                if (channels != null) {
                    channels.registerSpotRouterNode(nodeRegistration.meshName(), node);
                    if (!nodeRegistration.meshName().equals(nodeRegistration.nodeName())) {
                        channels.registerSpotRouterNode(nodeRegistration.nodeName(), node);
                    }
                }
            }
            spotLocations.registerNode(
                    nodeRegistration.meshName(),
                    node.routingId(),
                    node.entrySpot().spotId(),
                    node.entrySpot().lifecycleGeneration(),
                    nodeRegistration.routerBind(),
                    nodeRegistration.pubSubEnabled());
        }
        for (var nodeRegistration : registration.meshNodes()) {
            if (nodeRegistration.spotFactories().isEmpty()
                    && nodeRegistration.entrySpots().isEmpty()
                    && nodeRegistration.actorFactories().isEmpty()
                    && nodeRegistration.channelNames().isEmpty()
                    && !nodeRegistration.objectRoleEnabled()) {
                continue;
            }
            ZLinkInternalMeshNode meshNode = meshNodes.get(nodeRegistration.meshName());
            if (meshNode == null) {
                throw new ZLinkConfigurationException(
                        "MeshNode runtime is missing: " + nodeRegistration.meshName());
            }
            ZLinkInternalSpotNode node = meshNode.spotNode();
            meshNode.setInstanceSpotActivationValidator(this::readInstanceSpotActivationTarget);
            instanceSpotIdleTimeouts.put(
                    nodeRegistration.meshName(), nodeRegistration.instanceSpotIdleTimeout());
            nodeRegistration
                    .relocatableInstanceSpotFactories()
                    .values()
                    .forEach(
                            factory ->
                                    meshNode.registerInstanceSpotType(
                                            factory.stableType(),
                                            new ZLinkInternalMeshNode
                                                    .InstanceSpotActivationHandler() {
                                                @Override
                                                public CompletionStage<Void> activate(
                                                        String stableType,
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence
                                                                route,
                                                        ZLinkBackendSpot backendSpot) {
                                                    return activate(
                                                            stableType,
                                                            route,
                                                            backendSpot,
                                                            Long.MAX_VALUE);
                                                }

                                                @Override
                                                public RuntimeException expiryRefusal(
                                                        boolean request, long deadlineUnixMs) {
                                                    return request
                                                                    && instanceSpotActivationExpired(
                                                                            deadlineUnixMs)
                                                            ? instanceSpotActivationDeadlineFailure(
                                                                    null)
                                                            : null;
                                                }

                                                @Override
                                                public CompletionStage<
                                                                systems.zlink.framework.runtime
                                                                        .internal.service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence>
                                                        reserve(
                                                                systems.zlink.framework.runtime
                                                                                .internal.service
                                                                                .ZLinkInstanceActivationRequest
                                                                        envelope,
                                                                ZLinkAuthorityReadResult
                                                                        authority) {
                                                    return reserveInstanceSpotTarget(
                                                            envelope, authority);
                                                }

                                                @Override
                                                public CompletionStage<Void> activate(
                                                        String stableType,
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence
                                                                route,
                                                        ZLinkBackendSpot backendSpot,
                                                        long deadlineUnixMs) {
                                                    return activateInstanceSpotTarget(
                                                            nodeRegistration.meshName(),
                                                            factory,
                                                            route,
                                                            backendSpot,
                                                            deadlineUnixMs);
                                                }

                                                @Override
                                                public CompletionStage<Void> activate(
                                                        String stableType,
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence
                                                                route,
                                                        ZLinkBackendSpot backendSpot,
                                                        long deadlineUnixMs,
                                                        java.util.function.BiFunction<
                                                                        ZLinkBackendSpot,
                                                                        CompletableFuture<Void>,
                                                                        CompletionStage<Void>>
                                                                enqueueFirst) {
                                                    return activateInstanceSpotTarget(
                                                            nodeRegistration.meshName(),
                                                            factory,
                                                            route,
                                                            backendSpot,
                                                            deadlineUnixMs,
                                                            enqueueFirst);
                                                }

                                                @Override
                                                public CompletionStage<Void> activate(
                                                        String stableType,
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence
                                                                route,
                                                        ZLinkBackendSpot backendSpot,
                                                        long deadlineUnixMs,
                                                        java.util.function.BiFunction<
                                                                        ZLinkBackendSpot,
                                                                        CompletableFuture<Void>,
                                                                        CompletionStage<Void>>
                                                                enqueueFirst,
                                                        boolean request,
                                                        ZLinkInternalMeshNode
                                                                        .InstanceSpotActivationHandler
                                                                        .JoinAdmission
                                                                admitJoined) {
                                                    return activateInstanceSpotTarget(
                                                            nodeRegistration.meshName(),
                                                            factory,
                                                            route,
                                                            backendSpot,
                                                            deadlineUnixMs,
                                                            enqueueFirst,
                                                            request,
                                                            admitJoined);
                                                }

                                                @Override
                                                public <T> CompletionStage<T> admit(
                                                        Supplier<CompletionStage<T>> work) {
                                                    return admitInstance(
                                                            nodeRegistration.meshName(), work);
                                                }

                                                @Override
                                                public CompletionStage<Void> admitExisting(
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceRouteFence
                                                                currentRoute,
                                                        systems.zlink.framework.runtime.internal
                                                                        .service
                                                                        .ZLinkServiceM6BWireCodec
                                                                        .InstanceSpotMessage
                                                                message,
                                                        ZLinkBackendReceived received,
                                                        java.util.function.Predicate<
                                                                        InstanceRouteFence>
                                                                stageIngress) {
                                                    var requested =
                                                            (InstanceRouteFence) message.route();
                                                    var rejection =
                                                            instanceApplicationAdmissionFailure(
                                                                    currentRoute,
                                                                    requested,
                                                                    message.followed());
                                                    if (rejection == null
                                                            && stageIngress.test(currentRoute)) {
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    }
                                                    // Staging can stop accepting once the
                                                    // activation is registered and owns the
                                                    // backlog.
                                                    var existing =
                                                            instanceSpotActivations.get(
                                                                    requested.targetSpotId());
                                                    // Close can replace the incarnation after the
                                                    // authority read.
                                                    if (existing != null
                                                            && existing.context.objectGeneration()
                                                                    > currentRoute
                                                                            .objectGeneration()) {
                                                        rejection =
                                                                instanceApplicationAdmissionFailure(
                                                                        existing
                                                                                .authorityRouteFence(),
                                                                        requested,
                                                                        message.followed());
                                                    }
                                                    if (rejection != null) {
                                                        received.close();
                                                        return CompletableFuture.failedFuture(
                                                                rejection);
                                                    }
                                                    return existing == null
                                                            ? null
                                                            : existing.admitRoute(received);
                                                }
                                            }));
            if (nodeRegistration.objectServer()) {
                ZLinkBackendSpot entryBackendSpot = node.entrySpot();
                entryBackendSpot.setRoutingId(nodeRegistration.entrySpotId());
                entrySpotInitializations.add(
                        new EntrySpotInitialization(
                                nodeRegistration.meshName(),
                                node.routingId(),
                                entryBackendSpot,
                                nodeRegistration.entrySpots()));
            }
            nodes.add(node);
            nodesByName.put(nodeRegistration.meshName(), node);
            initializedSpotTypes.addAll(nodeRegistration.spotFactories());
            nodeRegistration
                    .relocatableSpotFactories()
                    .values()
                    .forEach(
                            factory -> {
                                var previous =
                                        initializedSpotExecutionModes.put(
                                                factory.spotType(),
                                                factory.options().executionMode());
                                if (previous != null
                                        && previous != factory.options().executionMode()) {
                                    throw new ZLinkConfigurationException(
                                            "User Spot class is registered with conflicting "
                                                    + "execution modes: "
                                                    + factory.spotType().getName());
                                }
                                initializedSpotRelocationCoordinationModes.put(
                                        factory.spotType(),
                                        factory.options().relocationCoordinationMode());
                            });
            if (!nodeRegistration.channelNames().isEmpty()) {
                publishers.register(nodeRegistration.meshName(), node);
                if (channels != null) {
                    channels.registerSpotRouterNode(nodeRegistration.meshName(), node);
                    for (String channelName : nodeRegistration.channelNames()) {
                        publishers.register(channelName, node);
                        channels.registerSpotRouterNode(channelName, node);
                    }
                }
            }
            spotLocations.registerNode(
                    nodeRegistration.meshName(),
                    node.routingId(),
                    node.entrySpot().spotId(),
                    node.entrySpot().lifecycleGeneration(),
                    nodeRegistration.bindEndpoint(),
                    !nodeRegistration.channelNames().isEmpty());
        }
        for (var channel : registration.channels()) {
            if (channel.kind() == ChannelKind.ROUTE_MESH) {
                routeMeshChannels.add(channel);
            }
        }
        attachRouteMeshSpotBridges(routeBridgeNodesByName);
        if (!registration.spotNodes().isEmpty()) {
            this.primaryNode = nodesByName.get(registration.spotNodes().get(0).nodeName());
            this.primaryNodeSourceName = registration.spotNodes().get(0).nodeName();
        } else {
            var primaryRegistration = registration.meshNodes().get(0);
            this.primaryNode = nodesByName.get(primaryRegistration.meshName());
            this.primaryNodeSourceName = primaryRegistration.meshName();
        }
        this.activationFactory =
                new ZLinkSpotActivationFactory(
                        this,
                        workerPool,
                        handlerLoader,
                        spotHandlerInvoker,
                        handlerFactory,
                        initializedSpotExecutionModes,
                        initializedSpotRelocationCoordinationModes);
        this.spotLifecycle =
                new ZLinkSpotLifecycle(
                        nodesByName::get,
                        infrastructureExecutor,
                        spotLocations,
                        initializedSpotTypes,
                        activationFactory,
                        actorSessions::hasActorsInSpot);
        for (EntrySpotInitialization initialization : entrySpotInitializations) {
            var entrySpotTypes = initialization.entrySpots();
            if (entrySpotTypes.isEmpty()) {
                entrySpotTypes = java.util.Collections.singletonList(null);
            }
            for (Class<? extends ZLinkEntrySpot<?>> entrySpotType : entrySpotTypes) {
                String meshName = initialization.meshName();
                spotLifecycle.addEntrySpot(
                        meshName,
                        systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls.submit(
                                () ->
                                        activationFactory.activateEntry(
                                                meshName,
                                                initialization.nodeRid(),
                                                initialization.backendSpot(),
                                                entrySpotType)));
            }
        }
    }

    public void installUserSpotOperationHandlers(
            ZLinkLocationRepository authorityStore,
            ZLinkLocationRepository locationStore,
            ZLinkLocationRuntime locationRuntime,
            systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers
                    locationResolvers) {
        Objects.requireNonNull(authorityStore, "authorityStore");
        Objects.requireNonNull(locationStore, "locationStore");
        userSpotAuthorityStore = authorityStore;
        userSpotLocationStore = locationStore;
        userSpotLocationRuntime = Objects.requireNonNull(locationRuntime, "locationRuntime");
        userSpotLocationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
        for (var registration : frameworkRegistration.meshNodes()) {
            ZLinkInternalMeshNode meshNode = routeMeshNodesByName.get(registration.meshName());
            if (meshNode == null) {
                throw new ZLinkConfigurationException(
                        "MeshNode runtime is missing: " + registration.meshName());
            }
            meshNode.setDefaultRequestTimeout(requestTimeoutOf(registration.meshName()));
            meshNode.spotNode()
                    .setSpotAdmissionResolver(
                            (spotId,
                                    authorityOwnerGeneration,
                                    instanceIntent,
                                    activationPresent,
                                    instanceRoute) ->
                                    targetSpotAdmission(
                                            authorityStore,
                                            meshNode.spotNode().routingId(),
                                            spotId,
                                            authorityOwnerGeneration,
                                            instanceIntent,
                                            activationPresent,
                                            instanceRoute));
            if (registration.relocatableSpotFactories().isEmpty()) {
                continue;
            }
            ZLinkUserSpotOperationHandler handler =
                    new ZLinkUserSpotOperationHandler(
                            registration.meshName(),
                            meshNode,
                            authorityStore,
                            this,
                            spotLifecycle,
                            serializer,
                            registration.relocatableSpotFactories(),
                            activationAdmission(registration.meshName()));
            meshNode.setUserSpotOperationHandler(handler);
            userSpotOperationHandlers.put(registration.meshName(), handler);
        }
    }

    static RuntimeException instanceApplicationAdmissionFailure(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    current,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    requested) {
        return instanceApplicationAdmissionFailure(current, requested, false);
    }

    private static RuntimeException instanceApplicationAdmissionFailure(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    current,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    requested,
            boolean followed) {
        if (followed
                ? !current.spotFence().equals(requested.spotFence())
                : current.objectGeneration() < requested.objectGeneration()) {
            return ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Instance Spot is behind the requested generation",
                    FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE);
        }
        if (!current.targetNodeRid().equals(requested.targetNodeRid())
                || current.targetNodeGeneration() != requested.targetNodeGeneration()
                || !current.ownerId().equals(requested.ownerId())
                || current.leaseGeneration() != requested.leaseGeneration()
                || (current.objectGeneration() == requested.objectGeneration()
                        && current.authorityOwnerGeneration()
                                != requested.authorityOwnerGeneration())) {
            return ZLinkFrameworkErrorOrigin.ownerFenceRefusal("Instance Spot owner fence changed");
        }
        return null;
    }

    private boolean hasLocalReadyInstanceSpot(
            String spotId,
            RoutingId targetNodeRid,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    instanceRoute) {
        if (instanceRoute == null) {
            return false;
        }
        ZLinkInstanceSpotActivation existing = instanceSpotActivations.get(spotId);
        return existing != null
                && !existing.hasCommittedClose()
                && existing.context.nodeRid().equals(targetNodeRid)
                && (existing.context.execution == null || !existing.context.execution.discarded())
                && existing.authorityFenceMatches(instanceRoute);
    }

    CompletionStage<? extends RuntimeException> targetSpotAdmission(
            ZLinkLocationRepository authorityStore,
            RoutingId targetNodeRid,
            String spotId,
            long authorityOwnerGeneration,
            boolean instanceIntent,
            boolean activationPresent,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    instanceRoute) {
        var hostRejection = spotHostAdmissionFailure(spotId);
        if (hostRejection != null) {
            return CompletableFuture.completedFuture(hostRejection);
        }
        if (activationPresent || hasLocalReadyInstanceSpot(spotId, targetNodeRid, instanceRoute)) {
            return CompletableFuture.completedFuture(null);
        }
        return authorityStore
                .read(
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                spotId),
                        () -> false)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthoritySnapshot snapshot) {
                                var authority = userSpotAuthorities.decode(snapshot.payload());
                                if (authority.isEmpty()) {
                                    return CompletableFuture.completedFuture(
                                            ZLinkFrameworkErrorOrigin.framework(
                                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                                    "Spot is not available: " + spotId));
                                }
                                if (!authority.get().nodeRid().equals(targetNodeRid)
                                        || (instanceRoute == null
                                                && authorityOwnerGeneration != 0
                                                && snapshot.authorityOwnerGeneration()
                                                        != authorityOwnerGeneration)) {
                                    return CompletableFuture.completedFuture(
                                            ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                                    "Spot owner fence has changed: " + spotId));
                                }
                                if (instanceRoute != null
                                        && authority.get().instance().isPresent()
                                        && (instanceIntent
                                                || authority.get().state()
                                                        != systems.zlink.framework.runtime.locations
                                                                .ZLinkServiceAuthorityPayloadCodec
                                                                .State.CLOSING)) {
                                    //  The target takes the Instance route fence from the
                                    //  authority it has just read, Ready or Closing, so the
                                    //  admitted message does not depend on the background
                                    //  route scan, which drops a Closing authority.
                                    ZLinkInternalMeshNode routeNode =
                                            routeMeshNodesByName.get(authority.get().meshName());
                                    if (routeNode != null) {
                                        routeNode.registerInstanceIntent(
                                                authority.get().stableType(),
                                                instanceRoute(authority.get(), snapshot));
                                    }
                                    return CompletableFuture.completedFuture(null);
                                }
                                if (authority.get().state()
                                        == systems.zlink.framework.runtime.locations
                                                .ZLinkServiceAuthorityPayloadCodec.State.CLOSING) {
                                    if (instanceIntent)
                                        return CompletableFuture.completedFuture(null);
                                    ZLinkInstanceSpotActivation instance =
                                            instanceSpotActivations.get(spotId);
                                    SpotActivation user = spotLifecycle.spotActivationFor(spotId);
                                    CompletionStage<Void> admission;
                                    if (instance != null
                                            && instance.authorityFenceMatches(
                                                    authority.get().ownerId(),
                                                    authority.get().ownerLeaseGeneration(),
                                                    snapshot.authorityOwnerGeneration())) {
                                        admission =
                                                instance.context
                                                        .ownerQueue()
                                                        .admitIngress(
                                                                () ->
                                                                        CompletableFuture
                                                                                .completedFuture(
                                                                                        null));
                                    } else if (user != null
                                            && user.backendSpot.lifecycleGeneration()
                                                    == snapshot.objectGeneration()) {
                                        admission =
                                                user.context.admitIngress(
                                                        () ->
                                                                CompletableFuture.completedFuture(
                                                                        null));
                                    } else {
                                        return CompletableFuture.completedFuture(
                                                ZLinkFrameworkErrorOrigin.framework(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "Spot activation is unavailable: "
                                                                + spotId));
                                    }
                                    return admission.handle(
                                            (ignored, failure) -> {
                                                if (failure == null) return null;
                                                Throwable cause = unwrapCompletion(failure);
                                                if (cause instanceof RuntimeException error)
                                                    return error;
                                                throw new CompletionException(cause);
                                            });
                                }
                                if (authority.get().state()
                                                == systems.zlink.framework.runtime.locations
                                                        .ZLinkServiceAuthorityPayloadCodec.State
                                                        .CREATING
                                        && !instanceIntent) {
                                    return CompletableFuture.completedFuture(
                                            ZLinkFrameworkErrorOrigin.framework(
                                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                                    "Spot is still creating: " + spotId));
                                }
                                return CompletableFuture.completedFuture(
                                        ZLinkFrameworkErrorOrigin.framework(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Spot activation is unavailable: " + spotId));
                            }
                            return CompletableFuture.completedFuture(
                                    authorityOwnerGeneration != 0
                                            ? ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                                    "Spot is not available: " + spotId)
                                            : ZLinkFrameworkErrorOrigin.framework(
                                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                                    "Spot is not available: " + spotId));
                        });
    }

    private static ZLinkBackendSpotNodeMode resolveSpotNodeMode(SpotNodeRegistration registration) {
        if (registration.routerEnabled() && registration.pubSubEnabled()) {
            return ZLinkBackendSpotNodeMode.ALL;
        }
        if (registration.routerEnabled()) {
            return ZLinkBackendSpotNodeMode.ROUTED;
        }
        if (registration.pubSubEnabled()) {
            return ZLinkBackendSpotNodeMode.PUBSUB;
        }
        throw new ZLinkConfigurationException(
                "spot node must enable router or pub/sub capability: " + registration.nodeName());
    }

    private static RoutingId deriveRoutingId(RoutingId base, String suffix) {
        byte[] baseBytes = base.toBytes();
        byte[] suffixBytes = suffix.getBytes(StandardCharsets.UTF_8);
        if (baseBytes.length + 1 + suffixBytes.length > RoutingId.MAX_LENGTH) {
            throw new ZLinkConfigurationException("derived routing id must be at most 255 bytes");
        }
        byte[] bytes = new byte[baseBytes.length + 1 + suffixBytes.length];
        System.arraycopy(baseBytes, 0, bytes, 0, baseBytes.length);
        System.arraycopy(suffixBytes, 0, bytes, baseBytes.length + 1, suffixBytes.length);
        return RoutingId.from(bytes);
    }

    @Override
    public ZLinkSpotCreateCall create(String spotType) {
        rejectAfterRelocationReady("User Spot create");
        return callFactories.create(spotType);
    }

    @Override
    public ZLinkSpotGetOrCreateCall getOrCreate(String spotId, String spotType) {
        rejectAfterRelocationReady("User Spot getOrCreate");
        return callFactories.getOrCreate(spotId, spotType);
    }

    @Override
    public CompletionStage<Optional<SpotRef>> find(String spotId) {
        rejectAfterRelocationReady("User Spot find");
        ensureOwnerAdmissionOpen();
        Objects.requireNonNull(spotId, "spotId");
        ZLinkLocationRepository store = requireUserSpotAuthorityStore();
        return settleEndedSpotCreation(spotId)
                .thenCompose(
                        ignored ->
                                store.read(
                                        systems.zlink.framework.runtime.locations
                                                .ZLinkAuthorityKeyCodec.spot(spotId),
                                        () -> false))
                .thenApply(
                        read ->
                                read instanceof ZLinkAuthoritySnapshot snapshot
                                        ? readyRef(snapshot, spotId)
                                        : Optional.empty());
    }

    @Override
    public CompletionStage<Boolean> close(SpotRef spot) {
        rejectAfterRelocationReady("User Spot close");
        Objects.requireNonNull(spot, "spot");
        return closeSpot(spot.spotId(), spot.objectGeneration());
    }

    @Override
    CompletionStage<Boolean> closeSpot(String spotId, long objectGeneration) {
        var caller =
                ZLinkServiceOperationRegistry.<Boolean>prepareOperation(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                                .next());
        closeIntent(spotId, objectGeneration)
                .thenCompose(
                        target -> {
                            if (target.isEmpty()) {
                                return CompletableFuture.completedFuture(false);
                            }
                            CloseIntent close = target.orElseThrow();
                            return close.source()
                                    .requestUserSpotClose(
                                            close.intent().target().targetNodeRid(),
                                            close.intent(),
                                            defaultRequestTimeout,
                                            caller)
                                    .thenApply(ZLinkInternalMeshNode.UserSpotCloseResponse::closed);
                        })
                .whenComplete(
                        (closed, failure) -> {
                            if (failure == null) caller.complete(closed);
                            else caller.completeExceptionally(failure);
                        });
        return caller;
    }

    @Override
    CompletionStage<Boolean> closeSpotOnLifecycle(DefaultSpotContext context) {
        SpotActivation activation = spotLifecycle.spotActivationFor(context.spotId());
        return activation == null || activation.context != context
                ? CompletableFuture.completedFuture(false)
                : ZLinkSerialExecutionQueue.yieldCurrent(
                                closeIntent(context.spotId(), context.objectGeneration()))
                        .thenCompose(
                                intent ->
                                        intent.isEmpty()
                                                ? CompletableFuture.completedFuture(false)
                                                : userSpotOperationHandlers
                                                        .get(intent.orElseThrow().meshName())
                                                        .closeOnLifecycle(
                                                                activation,
                                                                intent.orElseThrow()
                                                                        .intent()
                                                                        .target(),
                                                                Instant.ofEpochMilli(
                                                                        intent.orElseThrow()
                                                                                .intent()
                                                                                .deadlineUnixMs())));
    }

    private record CloseIntent(
            String meshName,
            ZLinkInternalMeshNode source,
            ZLinkInternalMeshNode.UserSpotCloseIntent intent) {}

    /**
     * Reads the current owner of {@code spot} and builds the fenced Close request for it. The
     * target owner alone decides generation, owner fence, membership and moving results; the source
     * only reports an absent row as the idempotent {@code false}.
     */
    private CompletionStage<Optional<CloseIntent>> closeIntent(
            String spotId, long objectGeneration) {
        ZLinkLocationRepository store = requireUserSpotAuthorityStore();
        return store.read(
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                spotId),
                        () -> false)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return Optional.empty();
                            }
                            var authority =
                                    userSpotAuthorities
                                            .decode(snapshot.payload())
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "invalid User Spot authority"));
                            // Design principles "제어 결정과 요청 수락의 소유", Spot address
                            // messaging §7.1: the requester only selects the current owner
                            // route; the target owner alone judges the fenced Close.
                            ZLinkInternalMeshNode source =
                                    routeMeshNodesByName.get(authority.meshName());
                            if (source == null) {
                                throw new IllegalStateException(
                                        "Object client Mesh is not configured: "
                                                + authority.meshName());
                            }
                            long deadline =
                                    System.currentTimeMillis() + defaultRequestTimeout.toMillis();
                            return Optional.of(
                                    new CloseIntent(
                                            authority.meshName(),
                                            source,
                                            new ZLinkInternalMeshNode.UserSpotCloseIntent(
                                                    new systems.zlink.framework.runtime.internal
                                                            .service.ZLinkServiceM6BWireCodec
                                                            .UserSpotCloseFence(
                                                            spotId,
                                                            objectGeneration,
                                                            authority.nodeRid(),
                                                            authority.nodeGeneration(),
                                                            snapshot.authorityOwnerGeneration(),
                                                            snapshot.storeVersion()),
                                                    deadline)));
                        });
    }

    /** The default request timeout of this host's MeshNode for the Mesh. */
    private Duration requestTimeoutOf(String meshName) {
        return frameworkRegistration.meshNodes().stream()
                .filter(node -> node.meshName().equals(meshName))
                .map(node -> node.defaultRequestTimeout())
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(defaultRequestTimeout);
    }

    Instant defaultCloseDeadline(Instant startedAt) {
        return startedAt.plus(defaultRequestTimeout);
    }

    static void rejectAfterRelocationReady(String operation) {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectAfterRelocationReady(operation);
    }

    CompletionStage<ZLinkSpotCreateResult> submitUserSpot(
            String requestedId,
            String stableType,
            String selectedMesh,
            ZLinkMessage request,
            Duration timeout,
            boolean getOrCreate) {
        final ZLinkLocationRuntime.Creation acceptedCreation;
        try {
            acceptedCreation =
                    userSpotLocationRuntime == null
                            ? null
                            : userSpotLocationRuntime.startCreation();
        } catch (ZLinkFrameworkException admissionClosed) {
            return CompletableFuture.failedFuture(admissionClosed);
        }
        var submission =
                ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                submitAcceptedUserSpot(
                                        requestedId,
                                        stableType,
                                        selectedMesh,
                                        request,
                                        timeout,
                                        getOrCreate,
                                        acceptedCreation));
        return acceptedCreation == null ? submission : acceptedCreation.untilDispatch(submission);
    }

    private CompletionStage<ZLinkSpotCreateResult> submitAcceptedUserSpot(
            String requestedId,
            String stableType,
            String selectedMesh,
            ZLinkMessage request,
            Duration timeout,
            boolean getOrCreate,
            ZLinkLocationRuntime.Creation acceptedCreation) {
        ZLinkFrameworkException closed = closedForNewState();
        if (closed != null) {
            return CompletableFuture.failedFuture(closed);
        }
        ZLinkLocationRepository locations = requireUserSpotLocationStore();
        String spotId = requestedId == null ? UUID.randomUUID().toString() : requestedId;
        var encodedRequest = ZLinkPayloadEncoding.encode(serializer, request);
        byte[] applicationBytes;
        try (var requestPayload = encodedRequest.payload()) {
            java.nio.ByteBuffer buffer = ZLinkFrameworkMultipartView.buffer(requestPayload, 0);
            applicationBytes = new byte[buffer.remaining()];
            buffer.get(applicationBytes);
        }
        var payload =
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                        .ApplicationPayload(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                                .CREATION_REQUEST_PACKET_NAME,
                        encodedRequest.contentType(),
                        applicationBytes);
        if (applicationBytes.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "User Spot creation request exceeds 1 MiB"));
        }
        Duration effectiveTimeout = timeout == null ? defaultRequestTimeout : timeout;
        long deadline = System.currentTimeMillis() + effectiveTimeout.toMillis();
        var sourceNode = routeMeshNodesByName.get(selectedMesh);
        if (sourceNode == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            "Object Mesh was not found: " + selectedMesh));
        }
        UUID operationUuid = UUID.randomUUID();
        long operationHigh = operationUuid.getMostSignificantBits() & Long.MAX_VALUE;
        long operationLow = operationUuid.getLeastSignificantBits() & Long.MAX_VALUE;
        if (operationHigh == 0 && operationLow == 0) {
            operationLow = 1;
        }
        var operation =
                new ZLinkCreationOperationIdentity(
                        sourceNode.status().routingId(),
                        sourceNode.status().lifecycleGeneration(),
                        operationHigh,
                        operationLow);
        var caller =
                ZLinkServiceOperationRegistry.<ZLinkSpotCreateResult>prepareOperation(
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                                .next());
        return creationOperations()
                .submit(
                        caller,
                        effectiveTimeout,
                        () ->
                                ZLinkObjectCreationDeadline.classify(
                                        placeUserSpot(
                                                locations,
                                                selectedMesh,
                                                spotId,
                                                stableType,
                                                payload,
                                                operation,
                                                deadline,
                                                getOrCreate,
                                                Set.of(),
                                                false,
                                                caller,
                                                acceptedCreation),
                                        deadline),
                        ignored -> {});
    }

    private ZLinkServiceOperationRegistry creationOperations() {
        return channels != null
                ? channels.spotRequestOperations()
                : primaryNode.operationRegistry();
    }

    private CompletionStage<ZLinkSpotCreateResult> placeUserSpot(
            ZLinkLocationRepository locations,
            String meshName,
            String spotId,
            String stableType,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .ApplicationPayload
                    payload,
            ZLinkCreationOperationIdentity operation,
            long deadline,
            boolean getOrCreate,
            Set<ZLinkPlacementTarget> excludedTargets,
            boolean refreshCapacity,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            ZLinkLocationRuntime.Creation acceptedCreation) {
        if (acceptedCreation != null) acceptedCreation.resumeSelection(terminal);
        return ZLinkLocationRuntime.Creation.beforePlacement(acceptedCreation, terminal, deadline)
                .thenCompose(
                        ignored ->
                                observeUserSpotAuthority(
                                        locations,
                                        meshName,
                                        spotId,
                                        stableType,
                                        operation,
                                        deadline,
                                        getOrCreate,
                                        excludedTargets,
                                        refreshCapacity,
                                        terminal))
                .thenCompose(
                        existing -> {
                            if (existing.isPresent()) {
                                return CompletableFuture.completedFuture(existing.orElseThrow());
                            }
                            return selectUserSpotTarget(
                                            meshName,
                                            stableType,
                                            excludedTargets,
                                            refreshCapacity,
                                            terminal,
                                            acceptedCreation == null
                                                    ? null
                                                    : acceptedCreation.placementRefreshBudget())
                                    .handle(
                                            (target, failure) -> {
                                                if (failure == null) {
                                                    return sendUserSpotCreate(
                                                            locations,
                                                            meshName,
                                                            spotId,
                                                            stableType,
                                                            payload,
                                                            operation,
                                                            target,
                                                            deadline,
                                                            getOrCreate,
                                                            excludedTargets,
                                                            terminal,
                                                            acceptedCreation);
                                                }
                                                Throwable cause = unwrapCompletion(failure);
                                                if (!(cause
                                                                instanceof
                                                                ZLinkFrameworkException unavailable)
                                                        || unavailable.kind()
                                                                != ZLinkFrameworkErrorKind
                                                                        .UNAVAILABLE) {
                                                    return CompletableFuture
                                                            .<ZLinkSpotCreateResult>failedFuture(
                                                                    cause);
                                                }
                                                return locations
                                                        .read(
                                                                systems.zlink.framework.runtime
                                                                        .locations
                                                                        .ZLinkAuthorityKeyCodec
                                                                        .spot(spotId),
                                                                () ->
                                                                        ZLinkObjectCreationDeadline
                                                                                .isEnded(
                                                                                        terminal,
                                                                                        deadline))
                                                        .thenCompose(
                                                                current -> {
                                                                    if (current
                                                                            instanceof
                                                                            ZLinkAuthoritySnapshot) {
                                                                        return placeUserSpot(
                                                                                locations,
                                                                                meshName,
                                                                                spotId,
                                                                                stableType,
                                                                                payload,
                                                                                operation,
                                                                                deadline,
                                                                                getOrCreate,
                                                                                excludedTargets,
                                                                                false,
                                                                                terminal,
                                                                                acceptedCreation);
                                                                    }
                                                                    return CompletableFuture
                                                                            .failedFuture(cause);
                                                                });
                                            })
                                    .thenCompose(result -> result);
                        });
    }

    private CompletionStage<Optional<ZLinkSpotCreateResult>> observeUserSpotAuthority(
            ZLinkLocationRepository locations,
            String meshName,
            String spotId,
            String stableType,
            ZLinkCreationOperationIdentity operation,
            long deadline,
            boolean getOrCreate,
            Set<ZLinkPlacementTarget> excludedTargets,
            boolean refreshCapacity,
            ZLinkServiceOperationRegistry.Operation<?> terminal) {
        String key = systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(spotId);
        ZLinkStoreCancellation cancellation =
                () -> ZLinkObjectCreationDeadline.isEnded(terminal, deadline);
        if (cancellation.isCancellationRequested()) {
            return ZLinkObjectCreationDeadline.ended(terminal, deadline);
        }
        return settleEndedSpotCreation(spotId)
                .thenCompose(
                        settled ->
                                cancellation.isCancellationRequested()
                                        ? ZLinkObjectCreationDeadline.ended(terminal, deadline)
                                        : locations.read(key, cancellation))
                .thenCompose(
                        read -> {
                            if (cancellation.isCancellationRequested()) {
                                return ZLinkObjectCreationDeadline.ended(terminal, deadline);
                            }
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            boolean active =
                                    snapshot.allocation().state()
                                            == ZLinkPlacementAllocationState.ACTIVE;
                            if (!getOrCreate && active) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.ALREADY_EXISTS,
                                                "User Spot already exists"));
                            }
                            var existing = existingResult(snapshot, spotId, stableType);
                            return snapshot.hasLiveOwner(locations)
                                    .thenCompose(
                                            live -> {
                                                if (cancellation.isCancellationRequested()) {
                                                    return ZLinkObjectCreationDeadline.ended(
                                                            terminal, deadline);
                                                }
                                                if (!live) {
                                                    return locations
                                                            .releaseEndedReservation(
                                                                    key,
                                                                    snapshot.storeVersion(),
                                                                    cancellation)
                                                            .thenCompose(
                                                                    ignored ->
                                                                            cancellation
                                                                                            .isCancellationRequested()
                                                                                    ? ZLinkObjectCreationDeadline
                                                                                            .ended(
                                                                                                    terminal,
                                                                                                    deadline)
                                                                                    : locations
                                                                                            .read(
                                                                                                    key,
                                                                                                    cancellation))
                                                            .thenCompose(
                                                                    afterRelease -> {
                                                                        if (cancellation
                                                                                .isCancellationRequested()) {
                                                                            return ZLinkObjectCreationDeadline
                                                                                    .ended(
                                                                                            terminal,
                                                                                            deadline);
                                                                        }
                                                                        if (!(afterRelease
                                                                                instanceof
                                                                                ZLinkAuthoritySnapshot
                                                                                        observed)) {
                                                                            return CompletableFuture
                                                                                    .completedFuture(
                                                                                            Optional
                                                                                                    .empty());
                                                                        }
                                                                        if (!observed.storeVersion()
                                                                                .equals(
                                                                                        snapshot
                                                                                                .storeVersion())) {
                                                                            return observeUserSpotAuthority(
                                                                                    locations,
                                                                                    meshName,
                                                                                    spotId,
                                                                                    stableType,
                                                                                    operation,
                                                                                    deadline,
                                                                                    getOrCreate,
                                                                                    excludedTargets,
                                                                                    refreshCapacity,
                                                                                    terminal);
                                                                        }
                                                                        if (existing.isPresent()) {
                                                                            return userSpotLocationResolvers
                                                                                    .resolveReadySpot(
                                                                                            spotId,
                                                                                            observed)
                                                                                    .thenApply(
                                                                                            route -> {
                                                                                                if (route
                                                                                                        == null) {
                                                                                                    throw new ZLinkFrameworkException(
                                                                                                            ZLinkFrameworkErrorKind
                                                                                                                    .UNAVAILABLE,
                                                                                                            "User Spot"
                                                                                                                    + " authority"
                                                                                                                    + " is unavailable");
                                                                                                }
                                                                                                return existing;
                                                                                            });
                                                                        }
                                                                        return delayForAuthorityPoll(
                                                                                        OptionalLong
                                                                                                .of(
                                                                                                        deadline),
                                                                                        terminal)
                                                                                .thenCompose(
                                                                                        ignored ->
                                                                                                observeUserSpotAuthority(
                                                                                                        locations,
                                                                                                        meshName,
                                                                                                        spotId,
                                                                                                        stableType,
                                                                                                        operation,
                                                                                                        deadline,
                                                                                                        getOrCreate,
                                                                                                        excludedTargets,
                                                                                                        refreshCapacity,
                                                                                                        terminal));
                                                                    });
                                                }
                                                if (existing.isPresent()) {
                                                    return userSpotLocationResolvers
                                                            .resolveReadySpot(spotId, snapshot)
                                                            .thenApply(
                                                                    route -> {
                                                                        if (route == null) {
                                                                            throw new ZLinkFrameworkException(
                                                                                    ZLinkFrameworkErrorKind
                                                                                            .UNAVAILABLE,
                                                                                    "User Spot"
                                                                                            + " authority"
                                                                                            + " is unavailable");
                                                                        }
                                                                        return existing;
                                                                    });
                                                }
                                                return delayForAuthorityPoll(
                                                                OptionalLong.of(deadline), terminal)
                                                        .thenCompose(
                                                                ignored ->
                                                                        observeUserSpotAuthority(
                                                                                locations,
                                                                                meshName,
                                                                                spotId,
                                                                                stableType,
                                                                                operation,
                                                                                deadline,
                                                                                getOrCreate,
                                                                                excludedTargets,
                                                                                refreshCapacity,
                                                                                terminal));
                                            });
                        });
    }

    private static CompletionStage<Void> delayForAuthorityPoll(OptionalLong deadline) {
        return delayForAuthorityPoll(deadline, null);
    }

    private static CompletionStage<Void> delayForAuthorityPoll(
            OptionalLong deadline, ZLinkServiceOperationRegistry.Operation<?> terminal) {
        if (terminal != null && deadline.isPresent()) {
            if (ZLinkObjectCreationDeadline.isEnded(terminal, deadline.getAsLong())) {
                return ZLinkObjectCreationDeadline.ended(terminal, deadline.getAsLong());
            }
        } else if (deadline.isPresent() && System.currentTimeMillis() >= deadline.getAsLong()) {
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }
        return CompletableFuture.runAsync(
                () -> {}, ZLinkExecutionSubmission.delayedExecutor(10, TimeUnit.MILLISECONDS));
    }

    private CompletionStage<ZLinkSpotCreateResult> sendUserSpotCreate(
            ZLinkLocationRepository locations,
            String meshName,
            String spotId,
            String stableType,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .ApplicationPayload
                    payload,
            ZLinkCreationOperationIdentity operation,
            ZLinkMeshNodeDescriptor target,
            long deadline,
            boolean getOrCreate,
            Set<ZLinkPlacementTarget> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            ZLinkLocationRuntime.Creation acceptedCreation) {
        ZLinkInternalMeshNode source = routeMeshNodesByName.get(meshName);
        if (source == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            "Object Mesh was not found: " + meshName));
        }
        var intent =
                new ZLinkInternalMeshNode.UserSpotCreateIntent(
                        spotId,
                        stableType,
                        target.rid(),
                        target.lifecycleGeneration(),
                        payload,
                        deadline);
        return (acceptedCreation == null
                        ? CompletableFuture.<Void>completedFuture(null)
                        : acceptedCreation.awaitDispatch(
                                target.rid().equals(source.status().routingId()), deadline))
                .thenCompose(ignored -> ensureManualObjectPeer(meshName, source, target))
                .thenCompose(
                        ignored -> {
                            if (ZLinkObjectCreationDeadline.isEnded(terminal, deadline)) {
                                return ZLinkObjectCreationDeadline.ended(terminal, deadline);
                            }
                            return source.requestAcceptedUserSpotCreate(
                                    target.rid(),
                                    intent,
                                    remainingTimeout(deadline),
                                    operation.operationIdHigh(),
                                    operation.operationIdLow(),
                                    terminal,
                                    acceptedCreation);
                        })
                .thenApply(response -> toSpotCreateResult(meshName, target, response))
                .exceptionallyCompose(
                        error -> {
                            Throwable cause = unwrapCompletion(error);
                            if (cause instanceof ZLinkFrameworkException framework
                                    && framework.kind() == ZLinkFrameworkErrorKind.DATA_LOST) {
                                return CompletableFuture.failedFuture(framework);
                            }
                            if (placementRefusal(cause) == ZLinkPlacementTarget.Refusal.EXCLUDE_RUN
                                    || (cause
                                                    instanceof
                                                    systems.zlink.contracts.errors
                                                            .ZlinkSubmitException
                                            && terminal.wasDefinitelyNotSubmitted())) {
                                return placeUserSpot(
                                        locations,
                                        meshName,
                                        spotId,
                                        stableType,
                                        payload,
                                        operation,
                                        deadline,
                                        getOrCreate,
                                        excluding(excludedTargets, target),
                                        false,
                                        terminal,
                                        acceptedCreation);
                            }
                            if (placementRefusal(cause)
                                    == ZLinkPlacementTarget.Refusal.READ_AUTHORITY) {
                                return delayForAuthorityPoll(OptionalLong.of(deadline), terminal)
                                        .thenCompose(
                                                ignored ->
                                                        placeUserSpot(
                                                                locations,
                                                                meshName,
                                                                spotId,
                                                                stableType,
                                                                payload,
                                                                operation,
                                                                deadline,
                                                                getOrCreate,
                                                                excludedTargets,
                                                                false,
                                                                terminal,
                                                                acceptedCreation));
                            }
                            if (cause instanceof ZLinkFrameworkException framework
                                    && ZLinkRequestFailureMapping.causeCode(framework)
                                            == zlink.framework.service.v1.ServiceWireV1
                                                    .FrameworkErrorCode
                                                    .FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE) {
                                return CompletableFuture.failedFuture(framework);
                            }
                            return ZLinkObjectCreationDeadline.afterLostAnswer(
                                    creationOperations(),
                                    terminal,
                                    cause,
                                    deadline,
                                    userSpotLocationRuntime.ownerLeaseRenewTimeout(),
                                    cancellation ->
                                            locations.readCreationTerminal(operation, cancellation),
                                    envelope ->
                                            CompletableFuture.completedFuture(
                                                    decodeUserSpotTerminalResult(
                                                            meshName,
                                                            target.rid(),
                                                            spotId,
                                                            envelope)));
                        });
    }

    private static Duration remainingTimeout(long deadlineUnixMs) {
        long remainingMillis = deadlineUnixMs - System.currentTimeMillis();
        return remainingMillis <= 0 ? Duration.ofNanos(1) : Duration.ofMillis(remainingMillis);
    }

    private static ZLinkPlacementTarget.Refusal placementRefusal(Throwable failure) {
        return ZLinkPlacementTarget.refusal(ZLinkRequestFailureMapping.causeCode(failure));
    }

    private ZLinkSpotCreateResult toSpotCreateResult(
            String meshName,
            ZLinkMeshNodeDescriptor target,
            ZLinkInternalMeshNode.UserSpotCreateResponse response) {
        ZLinkMessage reply = null;
        if (!response.applicationReply().isEmpty()) {
            byte[] replyBytes = response.applicationReply().getLast().toByteArray();
            String contentType = response.applicationReplyContentType();
            reply =
                    contentType == null
                            ? ZLinkMessage.fromEncoded(
                                    ZLinkEncodedPayload.from(replyBytes), serializer)
                            : ZLinkReceivedPayload.fromEncoded(
                                    ZLinkEncodedPayload.from(replyBytes),
                                    ZLinkCodecRegistration.serializerForReceivedContentType(
                                            serializer, contentType),
                                    contentType);
        }
        response.applicationReply().forEach(Message::close);
        SpotRef spotRef =
                new SpotRef(response.spotId(), response.objectGeneration(), meshName, target.rid());
        return new ZLinkSpotCreateResult(
                spotRef,
                switch (response.result()) {
                    case EXISTING -> ZLinkSpotCreateState.EXISTING;
                    case CREATED -> ZLinkSpotCreateState.CREATED;
                    case REJECTED -> ZLinkSpotCreateState.REJECTED;
                },
                reply);
    }

    private ZLinkSpotCreateResult decodeUserSpotTerminalResult(
            String meshName, RoutingId fallbackNodeRid, String spotId, byte[] envelope) {
        var decoded =
                userSpotWireCodec.decodeCreationOperationTerminal(
                        envelope, meshName, fallbackNodeRid);
        if (decoded.terminalResult() != systems.zlink.contracts.sockets.RequestResult.OK.value()
                || decoded.creation() == null) {
            ZLinkBackendRequestResult result =
                    ZLinkBackendRequestResult.fromWireTerminal(decoded.terminalResult());
            ZLinkFrameworkErrorKind kind = result.toFrameworkErrorKind(decoded.failureCode());
            throw ZLinkRequestFailureMapping.receivedFailure(
                    kind,
                    "User Spot create failed with terminal result "
                            + result
                            + " and failure code "
                            + ZLinkRequestFailureMapping.failureName(decoded.failureCode()),
                    decoded.failureCode(),
                    Map.of());
        }
        var frame = decoded.applicationPayload();
        ZLinkMessage reply =
                frame == null
                        ? null
                        : ZLinkReceivedPayload.fromEncoded(
                                ZLinkEncodedPayload.from(frame.payload()),
                                ZLinkCodecRegistration.serializerForReceivedContentType(
                                        serializer, frame.contentType()),
                                frame.contentType());
        var ref = decoded.creation().actor();
        SpotRef spotRef =
                ref == null
                        ? null
                        : new SpotRef(
                                spotId, ref.objectGeneration(), ref.meshName(), ref.nodeRid());
        return new ZLinkSpotCreateResult(
                spotRef,
                switch (decoded.creation().result()) {
                    case EXISTING -> ZLinkSpotCreateState.EXISTING;
                    case CREATED -> ZLinkSpotCreateState.CREATED;
                    case REJECTED -> ZLinkSpotCreateState.REJECTED;
                },
                reply);
    }

    ZLinkLocationOwnerToken currentLocationOwnerToken() {
        return userSpotLocationRuntime == null ? null : userSpotLocationRuntime.currentOwnerToken();
    }

    boolean holdsLocationOwnerLease(ZLinkLocationOwnerToken token) {
        return userSpotLocationRuntime != null && userSpotLocationRuntime.holdsOwnerLease(token);
    }

    ZLinkUnconfirmedReservationTracker unconfirmedReservationTracker() {
        return userSpotLocationRuntime != null
                ? userSpotLocationRuntime.unconfirmedReservationTracker()
                : spotLocations.unconfirmedReservationTracker();
    }

    private CompletionStage<Void> ensureManualObjectPeer(
            String meshName,
            ZLinkInternalMeshNode source,
            systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor target) {
        if (source.status().routingId().equals(target.rid())
                || manualRouterPeerNodeRids.contains(target.rid())) {
            return CompletableFuture.completedFuture(null);
        }
        boolean configured =
                frameworkRegistration.meshNodes().stream()
                        .filter(node -> node.meshName().equals(meshName))
                        .flatMap(node -> node.peers().stream())
                        .anyMatch(
                                peer ->
                                        peer.expectedRoutingId() == null
                                                && peer.endpoint().equals(target.endpoint()));
        if (!configured) {
            return CompletableFuture.completedFuture(null);
        }
        return source.observePeerAdmissionExpectation(
                target.rid(),
                target.endpoint(),
                target.lifecycleGeneration(),
                target.securityIdentity(),
                target.objectRole());
    }

    private Optional<ZLinkSpotCreateResult> existingResult(
            ZLinkAuthoritySnapshot snapshot, String spotId, String stableType) {
        if (snapshot.allocation().objectKind() != ZLinkPlacementObjectKind.USER_SPOT
                || !snapshot.allocation().stableType().equals(stableType)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TYPE_MISMATCH, "User Spot type does not match");
        }
        var authority =
                userSpotAuthorities
                        .decode(snapshot.payload())
                        .orElseThrow(
                                () -> new IllegalStateException("invalid User Spot authority"));
        if (!authority.stableType().equals(stableType)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.TYPE_MISMATCH, "User Spot type does not match");
        }
        if (authority.state()
                != systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec.State
                        .READY) {
            return Optional.empty();
        }
        return Optional.of(
                new ZLinkSpotCreateResult(
                        new SpotRef(
                                spotId,
                                snapshot.objectGeneration(),
                                authority.meshName(),
                                authority.nodeRid()),
                        ZLinkSpotCreateState.EXISTING,
                        null));
    }

    private CompletionStage<ZLinkMeshNodeDescriptor> selectUserSpotTarget(
            String meshName,
            String stableType,
            Set<ZLinkPlacementTarget> excludedTargets,
            boolean refreshCapacity,
            CompletableFuture<?> terminal,
            java.util.concurrent.atomic.AtomicBoolean refreshBudget) {
        return userSpotLocationResolvers.selectPlacement(
                meshName,
                ZLinkPlacementObjectKind.USER_SPOT,
                stableType,
                routeMeshNodesByName.get(meshName),
                excludedTargets,
                terminal,
                refreshCapacity,
                refreshBudget);
    }

    private static ZLinkMeshNodeDescriptorKey descriptorKey(ZLinkMeshNodeDescriptor node) {
        return new ZLinkMeshNodeDescriptorKey(node.meshName(), node.rid());
    }

    private static Set<ZLinkPlacementTarget> excluding(
            Set<ZLinkPlacementTarget> current, ZLinkMeshNodeDescriptor node) {
        var result = new HashSet<>(current);
        result.add(ZLinkPlacementTarget.of(node));
        return Set.copyOf(result);
    }

    private Optional<SpotRef> readyRef(ZLinkAuthoritySnapshot snapshot, String spotId) {
        return userSpotAuthorities
                .decode(snapshot.payload())
                .filter(
                        authority ->
                                authority.state()
                                        == systems.zlink.framework.runtime.locations
                                                .ZLinkServiceAuthorityPayloadCodec.State.READY)
                .map(
                        authority ->
                                new SpotRef(
                                        spotId,
                                        snapshot.objectGeneration(),
                                        authority.meshName(),
                                        authority.nodeRid()));
    }

    private String resolveObjectMesh(String requested) {
        return systems.zlink.framework.runtime.mesh.ZLinkObjectMeshSelection.resolve(
                requested, frameworkRegistration.meshNodes(), routeMeshNodesByName.keySet());
    }

    private ZLinkLocationRepository requireUserSpotAuthorityStore() {
        if (userSpotAuthorityStore == null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    "User Spot Location authority is not configured");
        }
        return userSpotAuthorityStore;
    }

    private ZLinkLocationRepository requireUserSpotLocationStore() {
        if (userSpotLocationStore == null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                    "User Spot Location Store is not configured");
        }
        return userSpotLocationStore;
    }

    static String requireStableType(String value) {
        if (value == null
                || value.isBlank()
                || value.getBytes(StandardCharsets.UTF_8).length > 255
                || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("spotType must be 1..255 UTF-8 bytes without NUL");
        }
        return value;
    }

    @Override
    public void close() {
        closeAsync();
    }

    public CompletionStage<Void> closeAsync() {
        beginClose();
        var closing = new ArrayList<CompletableFuture<Void>>();
        closing.add(spotLifecycle.closeAllAsync().toCompletableFuture());
        for (var activation : List.copyOf(instanceSpotActivations.values())) {
            closing.add(
                    activation
                            .closeAsync(ZLinkSpotCloseReason.HOST_SHUTDOWN, Instant.now())
                            .toCompletableFuture());
        }
        for (var node : nodes) {
            closing.add(node.instanceActivationTerminals().toCompletableFuture());
        }
        closing.addAll(List.copyOf(detachedRelocationCleanups));
        return CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new))
                .whenComplete(
                        (ignored, failure) -> {
                            instanceSpotActivations
                                    .values()
                                    .forEach(activation -> recordInstanceCount(activation, -1));
                            instanceSpotActivations.clear();
                            signalCountChanged();
                            spotLifecycle.closePopulationMetrics();
                        })
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(failure, publishers.closeAsync()))
                .thenCompose(stage -> stage)
                .handleAsync(
                        (ignored, failure) -> {
                            RuntimeException firstFailure =
                                    failure == null
                                            ? null
                                            : failure instanceof RuntimeException runtime
                                                    ? runtime
                                                    : new RuntimeException(failure);
                            for (ZLinkInternalSpotNode node : nodes) {
                                firstFailure = closeRuntimeComponent(node::close, firstFailure);
                            }
                            infrastructureExecutor.shutdown();
                            try {
                                if (!infrastructureExecutor.awaitTermination(1, TimeUnit.SECONDS)) {
                                    infrastructureExecutor.shutdownNow();
                                    infrastructureExecutor.awaitTermination(4, TimeUnit.SECONDS);
                                }
                            } catch (InterruptedException interrupted) {
                                infrastructureExecutor.shutdownNow();
                                Thread.currentThread().interrupt();
                                if (firstFailure == null) {
                                    firstFailure =
                                            new ZLinkConfigurationException(
                                                    "failed to close Spot infrastructure executor",
                                                    interrupted);
                                } else {
                                    firstFailure.addSuppressed(interrupted);
                                }
                            }
                            timerExecutor.shutdownNow();
                            workerPool.close();
                            if (ownsContext) {
                                firstFailure = closeRuntimeComponent(context::close, firstFailure);
                            }
                            if (firstFailure != null) {
                                reportSpotLifecycleFailure(null, firstFailure);
                                throw firstFailure;
                            }
                            return null;
                        },
                        ZLinkTeardownExecutor::execute);
    }

    public void beginClose() {
        sealAdmissionsForShutdown();
        closing = true;
        if (userSpotLocationRuntime != null) userSpotLocationRuntime.cancelCommittedCleanup();
        endPendingInitializations();
    }

    public CompletionStage<Void> beginDrain() {
        sealAdmissionsForShutdown();
        draining = true;
        if (userSpotLocationRuntime != null) userSpotLocationRuntime.cancelCommittedCleanup();
        spotLifecycle.sealApplicationAdmission();
        return CompletableFuture.completedFuture(null);
    }

    public void sealAdmissionsForShutdown() {
        activationAdmissions.values().forEach(ZLinkActivationAdmission::beginShutdown);
        instanceReincarnations.beginShutdown();
        membershipAdmissions.beginShutdown();
    }

    public void bindRelocationShutdown(
            CompletionStage<Throwable> forced, BooleanSupplier stopReached) {
        relocationStopReached = stopReached;
        forced.thenRun(this::endPendingInitializations);
        forced.thenRun(this::stopInstanceReady);
    }

    /** Spot close waits for activation terminals before the Location runtime stops (§14). */
    public void stopInstanceReady() {
        instanceReadyStopped = true;
        instanceReadyWaits.forEach(wait -> wait.complete(null));
    }

    private void endPendingInitializations() {
        pendingInitializations.forEach(
                wait -> wait.completeExceptionally(new TargetShutdownCancellationException()));
    }

    CompletionStage<Void> awaitActivationInitialization(
            Supplier<CompletionStage<Void>> initialize) {
        // Register before checking the deadline so a concurrent forced stop sees this wait.
        var wait = new CompletableFuture<Void>();
        pendingInitializations.add(wait);
        if (closing || relocationStopReached.getAsBoolean()) {
            wait.completeExceptionally(new TargetShutdownCancellationException());
        } else if (!wait.isDone()) {
            ZLinkHandlerStages.fromStageSupplier(initialize)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    wait.complete(null);
                                } else {
                                    wait.completeExceptionally(failure);
                                }
                            });
        }
        return wait.handle(
                (ignored, failure) -> {
                    pendingInitializations.remove(wait);
                    if (relocationStopReached.getAsBoolean()) {
                        throw new TargetShutdownCancellationException();
                    }
                    if (failure != null) {
                        throw new CompletionException(failure);
                    }
                    return null;
                });
    }

    CompletionStage<Void> awaitInstanceInitialization(
            String spotId, Supplier<CompletionStage<Void>> initialize) {
        return awaitActivationInitialization(initialize)
                .exceptionallyCompose(
                        failure ->
                                CompletableFuture.failedFuture(
                                        SpotActivationBase.isTargetShutdownCancellation(failure)
                                                ? spotShutdownFailure(spotId)
                                                : unwrapCompletion(failure)));
    }

    /** Refuses new placements. The stage ends with the placements admitted before. */
    public CompletionStage<Void> beginRelocation() {
        relocating = true;
        return CompletableFuture.allOf(
                Stream.concat(
                                activationAdmissions.values().stream(),
                                Stream.of(instanceReincarnations, membershipAdmissions))
                        .map(admission -> admission.beginRelocation().toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    /**
     * True while a Spot creation, cold activation, reincarnation, inbound Join or {@code
     * LeaveActor} holds an admission permit. Spot {@code Close} is excluded (Host relocation §5.1,
     * §7).
     */
    boolean hasInFlightPlacement() {
        return activationAdmissions.values().stream()
                        .anyMatch(admission -> admission.snapshot().active() > 0)
                || instanceReincarnations.snapshot().active() > 0
                || membershipAdmissions.snapshot().active() > 0;
    }

    public void cancelRelocation() {
        activationAdmissions.values().forEach(ZLinkActivationAdmission::cancelRelocation);
        instanceReincarnations.cancelRelocation();
        membershipAdmissions.cancelRelocation();
        if (!membershipAdmissions.isShuttingDown()) {
            relocating = false;
        }
    }

    /**
     * Ends when every in-flight Spot {@code Closing} CAS (User Spot and Instance Spot) has settled,
     * without waiting for post-CAS cleanup (Host relocation §12). Uncertain idle closes start or
     * join their authority re-read.
     */
    CompletionStage<Void> awaitUserSpotClosesSettled() {
        return CompletableFuture.allOf(
                Stream.concat(
                                spotLifecycle.userSpotActivations().stream(),
                                instanceSpotActivations.values().stream())
                        .map(SpotActivationBase::resolveClosingDecision)
                        .filter(Objects::nonNull)
                        .map(
                                decision ->
                                        decision.toCompletableFuture()
                                                .handle((ignored, failure) -> null))
                        .toArray(CompletableFuture[]::new));
    }

    /**
     * Re-reads Store authority for User Spot and Instance Spot closes whose {@code Closing} CAS was
     * uncertain, using the owner-lease heartbeat hook instead of a separate timer.
     */
    public CompletionStage<Void> reconcileUncertainCloses() {
        return CompletableFuture.allOf(
                Stream.concat(
                                spotLifecycle.userSpotActivations().stream(),
                                instanceSpotActivations.values().stream())
                        .map(SpotActivationBase::reconcileUncertainClose)
                        .map(
                                stage ->
                                        stage.toCompletableFuture()
                                                .handle((ignored, failure) -> null))
                        .toArray(CompletableFuture[]::new));
    }

    private final Set<CompletionStage<Void>> relocationReplies = ConcurrentHashMap.newKeySet();

    void observeRelocationReply(CompletionStage<Void> delivery) {
        CompletionStage<Void> observed = delivery.handle((ignored, failure) -> null);
        relocationReplies.add(observed);
        observed.whenComplete((ignored, failure) -> relocationReplies.remove(observed));
    }

    private <T> CompletionStage<T> admitInstance(
            String meshName, Supplier<CompletionStage<T>> work) {
        // Register before admission so shutdown cannot miss a creation that won the seal race.
        var settled = new CompletableFuture<Void>();
        instanceAdmissions.add(settled);
        try {
            var result = activationAdmission(meshName).admit("Instance Spot activation", work);
            result.whenComplete((ignored, failure) -> finishInstanceAdmission(settled));
            return result;
        } catch (RuntimeException | Error failure) {
            finishInstanceAdmission(settled);
            throw failure;
        }
    }

    private void finishInstanceAdmission(CompletableFuture<Void> settled) {
        // Creation errors belong to the caller. Shutdown only needs the admission to have ended.
        settled.complete(null);
        instanceAdmissions.remove(settled);
    }

    private CompletionStage<Void> awaitInstanceTurns() {
        // An initializing Instance is registered only after its first request has been enqueued.
        return CompletableFuture.allOf(instanceAdmissions.toArray(CompletableFuture[]::new))
                .thenCompose(
                        ignored -> {
                            var waits = new ArrayList<CompletableFuture<Void>>();
                            for (var spot : instanceSpotActivations.values()) {
                                waits.add(spot.context.awaitQuiescence().toCompletableFuture());
                            }
                            for (var node : nodes) {
                                waits.add(node.instanceActivationTerminals().toCompletableFuture());
                            }
                            return CompletableFuture.allOf(waits.toArray(CompletableFuture[]::new));
                        });
    }

    public CompletionStage<Void> awaitDrainBarrier() {
        // Publication registers the reply stages before the host enters this barrier.
        var replies =
                relocationReplies.stream()
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(
                spotLifecycle.awaitApplicationTurns().toCompletableFuture(),
                awaitInstanceTurns().toCompletableFuture(),
                CompletableFuture.allOf(replies));
    }

    public CompletionStage<Void> continueDrain() {
        return continueDrain(ZLinkSpotCloseReason.HOST_SHUTDOWN, Instant.now());
    }

    public void collectRunning(List<String> items) {
        systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess.collectWorkers(
                workerPool, items);
        spotLifecycle.collectRunning(items);
        instanceSpotActivations
                .values()
                .forEach(
                        activation ->
                                systems.zlink.framework.runtime.internal.execution
                                        .ZLinkSpotCloseCallAccess.collectRunning(
                                        activation.context.ownerQueue(),
                                        items,
                                        "instance " + activation.context.spotId()));
    }

    public CompletionStage<Void> stopWorkers() {
        return CompletableFuture.runAsync(workerPool::close, Thread.ofPlatform().daemon()::start);
    }

    private final java.util.Set<CompletableFuture<Void>> detachedRelocationCleanups =
            ConcurrentHashMap.newKeySet();
    private volatile Instant shutdownDeadline;

    Instant shutdownDeadline() {
        return shutdownDeadline;
    }

    Instant resolveClosingDeadline(ZLinkSpotCloseReason reason, Instant deadline, boolean waited) {
        Instant hostShutdown =
                reason == ZLinkSpotCloseReason.HOST_SHUTDOWN ? null : shutdownDeadline;
        if (hostShutdown != null) {
            return hostShutdown;
        }
        if (waited || deadline == null) {
            return defaultCloseDeadline(Instant.now());
        }
        return deadline;
    }

    void trackDetachedRelocationCleanup(Supplier<CompletionStage<Void>> cleanup) {
        CompletableFuture<Void> tracker = new CompletableFuture<>();
        detachedRelocationCleanups.add(tracker);
        CompletionStage<Void> stage;
        try {
            stage = Objects.requireNonNull(cleanup.get(), "detached relocation cleanup");
        } catch (Throwable failure) {
            stage = CompletableFuture.failedFuture(failure);
        }
        stage.whenComplete(
                (ignored, failure) -> {
                    detachedRelocationCleanups.remove(tracker);
                    if (failure != null) {
                        ZLinkTelemetryOwner.log(
                                telemetryHost(),
                                LOGGER,
                                java.util.logging.Level.WARNING,
                                () -> "Relocation source cleanup failed:",
                                failure);
                    }
                    tracker.complete(null);
                });
    }

    public CompletionStage<Void> notifyClosing(Instant deadline) {
        shutdownDeadline = deadline;
        List<CompletableFuture<Void>> closing = new ArrayList<>();
        closing.add(
                spotLifecycle
                        .notifyClosing(ZLinkSpotCloseReason.HOST_SHUTDOWN, deadline)
                        .toCompletableFuture());
        for (ZLinkInstanceSpotActivation activation :
                List.copyOf(instanceSpotActivations.values())) {
            closing.add(
                    activation
                            .closingStage(ZLinkSpotCloseReason.HOST_SHUTDOWN, deadline)
                            .toCompletableFuture());
        }
        closing.addAll(List.copyOf(detachedRelocationCleanups));
        return finishClosing(workerPool, closing);
    }

    static CompletionStage<Void> finishClosing(
            ZLinkWorkerPool pool, List<CompletableFuture<Void>> closing) {
        var callbacks = CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new));
        // Preserve the callback outcome until work submitted by its peers has returned.
        return callbacks
                .handle(
                        (ignored, failure) ->
                                systems.zlink.framework.runtime.internal.execution
                                        .ZLinkSpotCloseCallAccess.awaitWorkers(pool))
                .thenCompose(workers -> workers)
                .thenCompose(ignored -> callbacks);
    }

    public CompletionStage<Void> continueDrain(ZLinkSpotCloseReason reason, Instant deadline) {
        return spotLifecycle
                .releaseRecreatableSpots(reason, deadline)
                .thenCompose(
                        ignored ->
                                CompletableFuture.allOf(
                                        nodes.stream()
                                                .map(
                                                        ZLinkInternalSpotNode
                                                                ::awaitPendingActorRequests)
                                                .map(CompletionStage::toCompletableFuture)
                                                .toArray(CompletableFuture[]::new)));
    }

    private volatile Runnable countChanged = () -> {};

    public void setCountChanged(Runnable callback) {
        countChanged = Objects.requireNonNull(callback, "callback");
        spotLifecycle.setCountChanged(this::signalCountChanged);
    }

    private void signalCountChanged() {
        try {
            countChanged.run();
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () -> "Spot count observer failed",
                    failure);
        }
    }

    public int activeUserSpotCount() {
        return spotLifecycle.userSpotCount();
    }

    /** Instance Spots activated in this process. */
    public int activeInstanceSpotCount() {
        return instanceSpotActivations.size();
    }

    /** User and Instance Spots activated on the named MeshNode in this process. */
    public int activeSpotCount(String meshName) {
        int userSpots = spotLifecycle.userSpotCount(meshName);
        int instanceSpots =
                (int)
                        instanceSpotActivations.values().stream()
                                .filter(
                                        activation ->
                                                meshName.equals(activation.context.meshName()))
                                .count();
        return userSpots + instanceSpots;
    }

    public List<String> activeUserSpotIds() {
        return spotLifecycle.userSpotIds();
    }

    ZLinkSpotRelocationReplyRoutes.Registration registerRelocationReply(
            WireRecord acceptedRecord,
            ZLinkBackendReceived received,
            String spotId,
            long objectGeneration) {
        return relocationReplyRoutes.register(acceptedRecord, received, spotId, objectGeneration);
    }

    ZLinkSpotRelocationReplyRoutes.LazyRegistration registerRelocationReplyLazy(
            Supplier<WireRecord> acceptedRecord,
            ZLinkBackendReceived received,
            String spotId,
            long objectGeneration) {
        return relocationReplyRoutes.registerLazy(
                acceptedRecord, received, spotId, objectGeneration);
    }

    /** Expired-owner terminal of one relocated object's pending requests (spec 28 §4.4). */
    CompletionStage<Void> failRelocationRepliesUnavailable(
            boolean actor, String objectId, long objectGeneration) {
        return relocationReplyRoutes.failUnavailable(actor, objectId, objectGeneration);
    }

    CompletionStage<Void> bindRelocationRepliesAsync(
            Map<String, List<ZLinkQueuedWireRecord>> journal,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long targetAttemptGeneration) {
        return bindRelocationRepliesAsync(
                journal,
                new ZLinkSpotRelocationReplyRoutes.TargetFence(
                        targetNodeRid, targetNodeGeneration, targetAttemptGeneration));
    }

    CompletionStage<Void> bindRelocationRepliesAsync(
            Map<String, List<ZLinkQueuedWireRecord>> journal,
            ZLinkSpotRelocationReplyRoutes.TargetFence target) {
        return relocationReplyRoutes.bindCommittedAsync(journal, target);
    }

    CompletionStage<Void> clearRelocationRepliesAsync(
            ZLinkSpotRelocationReplyRoutes.TargetFence target) {
        return relocationReplyRoutes.clearCommittedAsync(target);
    }

    CompletionStage<ZLinkSpotRelocationReplyRoutes.Ack> relayRelocationReply(
            ZLinkSpotRelocationReplyRoutes.Relay relay, RoutingId transportSource) {
        return relocationReplyRoutes.relay(relay, transportSource);
    }

    public String userSpotMeshName(String spotId) {
        return meshNameForSpot(spotId);
    }

    public boolean drainComplete() {
        return spotLifecycle.userSpotsDrained()
                && nodes.stream().noneMatch(ZLinkInternalSpotNode::hasPendingActorRequests);
    }

    ZLinkFrameworkException closedForNewState() {
        return ZLinkActivationAdmission.closedException(
                closing || draining || membershipAdmissions.isShuttingDown(),
                relocating,
                "SPOT creation");
    }

    void requireAcceptingNewState() {
        ZLinkFrameworkException closed = closedForNewState();
        if (closed != null) {
            throw closed;
        }
    }

    boolean isClosing() {
        return closing;
    }

    boolean isRelocating() {
        return relocating;
    }

    ScheduledFuture<?> scheduleInstanceSpotIdleCheck(Runnable task, long delayNanos) {
        if (closing || timerExecutor.isShutdown()) {
            return null;
        }
        try {
            return timerExecutor.schedule(task, Math.max(1L, delayNanos), TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            if (closing || timerExecutor.isShutdown()) {
                return null;
            }
            throw rejected;
        }
    }

    Instant actorJoinPreparationTime() {
        return instanceSpotActivationClock.instant();
    }

    void scheduleActorJoinPreparationExpiry(Instant deadline, Runnable task) {
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(task, "task");
        timerExecutor.schedule(
                task,
                computeDelayNanos(actorJoinPreparationTime(), deadline),
                TimeUnit.NANOSECONDS);
    }

    void scheduleRelocationCleanup(Instant deadline, Runnable task) {
        scheduleRelocationCleanup(deadline, Instant.now(), task);
    }

    void scheduleRelocationCleanup(Instant deadline, Instant now, Runnable task) {
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(task, "task");
        long delayNanos = computeDelayNanos(now, deadline);
        try {
            timerExecutor.schedule(task, delayNanos, TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.RejectedExecutionException rejected) {
            if (!timerExecutor.isShutdown()) {
                throw rejected;
            }
            task.run();
        }
    }

    private static long computeDelayNanos(Instant now, Instant deadline) {
        long delayNanos;
        try {
            delayNanos = Duration.between(now, deadline).toNanos();
        } catch (ArithmeticException overflow) {
            delayNanos = Long.MAX_VALUE;
        }
        return Math.max(1L, delayNanos);
    }

    boolean isDraining() {
        return draining;
    }

    ZLinkFrameworkException spotHostAdmissionFailure(String spotId) {
        return draining ? spotShutdownFailure(spotId) : spotCloseFailure(spotId);
    }

    ZLinkFrameworkException spotCloseFailure(String spotId) {
        return closing || instanceReadyStopped || relocationStopReached.getAsBoolean()
                ? spotShutdownFailure(spotId)
                : null;
    }

    private static ZLinkFrameworkException spotShutdownFailure(String spotId) {
        return ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Spot runtime is draining: " + spotId);
    }

    private static boolean isFrameworkShutdown(Throwable failure) {
        return ZLinkFrameworkErrorOrigin.isFramework(failure)
                && ((ZLinkFrameworkException) failure).kind()
                        == ZLinkFrameworkErrorKind.SHUTTING_DOWN;
    }

    ZLinkActorSessionCoordinator actorSessions() {
        return actorSessions;
    }

    ZLinkSpotLifecycle spotLifecycle() {
        return spotLifecycle;
    }

    ZLinkActorSpotAdmission actorAdmissions() {
        return actorAdmissions;
    }

    ZLinkMessageSerializer serializerForSpot() {
        return serializer;
    }

    Duration relocationForwardRetention() {
        return frameworkRegistration.locations().options().messageFollowDuration();
    }

    static RuntimeException closeRuntimeComponent(Runnable close, RuntimeException firstFailure) {
        try {
            close.run();
        } catch (RuntimeException error) {
            if (firstFailure == null) {
                return error;
            }
            firstFailure.addSuppressed(error);
        }
        return firstFailure;
    }

    public ZLinkInternalSpotNode primaryNode() {
        return primaryNode;
    }

    private ZLinkInternalSpotNode spotNodeForMesh(String meshName) {
        ZLinkInternalMeshNode meshNode =
                meshName == null ? null : routeMeshNodesByName.get(meshName);
        if (meshNode != null) return meshNode.spotNode();
        if (routeMeshNodesByName.isEmpty()) return primaryNode;
        throw new ZLinkConfigurationException("Spot Mesh is not configured: " + meshName);
    }

    private volatile Runnable beforeInstanceRegistrationForTest = () -> {};

    void setBeforeInstanceRegistrationForTest(Runnable callback) {
        beforeInstanceRegistrationForTest = callback;
    }

    void setClosingForTest(boolean value) {
        closing = value;
    }

    public ZLinkInternalSpotNode node(String nodeName) {
        ZLinkInternalSpotNode node = nodesByName.get(nodeName);
        if (node == null) {
            throw new ZLinkConfigurationException("unknown SpotNode: " + nodeName);
        }
        return node;
    }

    ZLinkInternalSpotNode nodeByRid(String meshName, RoutingId nodeRid) {
        ZLinkInternalSpotNode node = node(meshName);
        if (!node.routingId().equals(nodeRid)) {
            throw new ZLinkConfigurationException(
                    "SpotNode routing id does not match Mesh '" + meshName + "': " + nodeRid);
        }
        return node;
    }

    public void attachActorRuntime(ZLinkActorRuntime actorRuntime) {
        actorRuntime.setActorDispatchTargetResolver(this::actorDispatchTargetFor);
        actorRuntime.setCurrentDispatchTarget(this::currentActorDispatchTarget);
        actorRuntime.setActorTimerDisposer(this::closeActorTimers);
        actorRuntime.setActorJoinAuthorityStore(
                frameworkRegistration.locations().storeInstance() == null
                        ? null
                        : new systems.zlink.framework.runtime.internal.locations
                                .ZLinkProviderLocationRepository(
                                frameworkRegistration.locations().storeInstance()));
        actorSessions.attach(
                actorRuntime,
                this::notifyEntrySpotActorCreated,
                ZLinkSuspendInvocationContext::currentEntrySpotDispatch,
                this::notifySpotActorDisconnected,
                this::spotFor,
                this::meshNameForSpot);
        actorAdmissions.attach(actorRuntime, this::isDraining);
        actorRuntime.setLocalActorJoiner((ZLinkLocalActorJoiner) this::joinLocalActor);
    }

    /** The activation admission record of the named MeshNode (MeshNode §5.1). */
    public ZLinkActivationAdmission activationAdmission(String meshName) {
        ZLinkActivationAdmission admission = activationAdmissions.get(meshName);
        if (admission == null) {
            throw new ZLinkConfigurationException("RouteMesh is not configured: " + meshName);
        }
        return admission;
    }

    ZLinkActivationAdmission membershipAdmissions() {
        return membershipAdmissions;
    }

    ZLinkActivationAdmission instanceReincarnations() {
        return instanceReincarnations;
    }

    void setFinalInventoryReadObserverForTest(Runnable observer) {
        finalInventoryReadObserver = observer;
    }

    void notifyFinalInventoryReadForTest() {
        Runnable observer = finalInventoryReadObserver;
        if (observer != null) observer.run();
    }

    public Map<String, ZLinkInternalSpotNode> nodesByName() {
        return Map.copyOf(nodesByName);
    }

    public ZLinkSpotOutbound outbound() {
        return outboundScope.ambient();
    }

    public ZLinkInstanceSpotCallRuntime instanceSpotCalls() {
        return new ZLinkInstanceSpotCallRuntime() {
            @Override
            public long activationDeadline(String meshName) {
                long started = instanceSpotActivationClock.millis();
                Duration timeout;
                try {
                    // Existing Ready Instance Spots ignore missing/ambiguous inMesh (§4.1 step 4).
                    timeout = requestTimeoutOf(resolveObjectMesh(meshName));
                } catch (ZLinkFrameworkException unresolved) {
                    timeout = defaultRequestTimeout;
                }
                return started + timeout.toMillis();
            }

            @Override
            public String metricMeshName(String requestedMesh, String callerMesh) {
                return requestedMesh != null && nodesByName.containsKey(requestedMesh)
                        ? requestedMesh
                        : callerMesh;
            }

            @Override
            public CompletionStage<Void> send(
                    String spotId,
                    String stableType,
                    String meshName,
                    systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView
                            payload,
                    Optional<String> packetName,
                    String contentType,
                    Map<String, String> metadata,
                    long deadline,
                    systems.zlink.framework.runtime.internal.spots.SpotTransportAddress
                            readyRoute) {
                return resolveInstanceSpotRoute(
                                spotId,
                                stableType,
                                meshName,
                                deadline,
                                OptionalLong.empty(),
                                null,
                                null,
                                readyRoute,
                                Set.of())
                        .thenCompose(
                                activation -> {
                                    List<Message> parts =
                                            routeMessages.encodeSend(
                                                    "",
                                                    packetName,
                                                    payload,
                                                    contentType,
                                                    metadata,
                                                    systems.zlink.framework.runtime.internal
                                                            .diagnostics.ZLinkFlowContext
                                                            .current());
                                    return activation
                                            .source()
                                            .submitInstanceSpotSend(
                                                    activation.route(),
                                                    activation.stableType(),
                                                    activation
                                                            .source()
                                                            .spotNode()
                                                            .entrySpot()
                                                            .spotId(),
                                                    systems.zlink.framework.runtime.messaging
                                                            .ZLinkApplicationMetadata.copyOf(
                                                                    metadata)
                                                            .frame(),
                                                    parts)
                                            .thenAccept(ignored -> {})
                                            .whenComplete(
                                                    (ignored, failure) -> {
                                                        if (failure != null) {
                                                            reportInstanceSpotFailure(
                                                                    activation,
                                                                    spotId,
                                                                    packetName.orElse(null),
                                                                    false,
                                                                    failure);
                                                        }
                                                        systems.zlink.framework.runtime.internal
                                                                .service.ZLinkFrameworkMultipartView
                                                                .closeAll(parts);
                                                    });
                                });
            }

            @Override
            public <T> CompletionStage<T> request(
                    String spotId,
                    String stableType,
                    String meshName,
                    Message payload,
                    Optional<String> packetName,
                    String contentType,
                    Map<String, String> metadata,
                    ZLinkServiceOperationRegistry operationOwner,
                    ZLinkServiceOperationRegistry.Operation<T> operation,
                    java.util.function.Function<List<Message>, T> replyDecoder,
                    systems.zlink.framework.runtime.internal.spots.SpotTransportAddress readyRoute,
                    SpotTransportAddressResolver resolver,
                    CompletableFuture<Void> requestAdmission) {
                Duration remaining = operationOwner.remainingTimeout(operation.id());
                long deadlineUnixMs = System.currentTimeMillis() + remaining.toMillis();
                MetadataFrame applicationMetadata =
                        systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata.copyOf(
                                        metadata)
                                .frame();
                List<Message> parts =
                        routeMessages.encodeRequest(
                                "",
                                packetName,
                                payload,
                                contentType,
                                metadata,
                                systems.zlink.framework.runtime.internal.diagnostics
                                        .ZLinkFlowContext.current(),
                                remaining);
                return requestInstanceSpot(
                                spotId,
                                stableType,
                                meshName,
                                readyRoute,
                                resolver,
                                applicationMetadata,
                                parts,
                                deadlineUnixMs,
                                operationOwner,
                                operation,
                                replyDecoder,
                                requestAdmission,
                                Set.of(),
                                null)
                        .whenComplete((ignored, failure) -> parts.forEach(Message::close))
                        .thenApply(reply -> reply == null ? null : replyDecoder.apply(reply));
            }

            private CompletionStage<List<Message>> requestInstanceSpot(
                    String spotId,
                    String stableType,
                    String meshName,
                    systems.zlink.framework.runtime.internal.spots.SpotTransportAddress readyRoute,
                    SpotTransportAddressResolver resolver,
                    MetadataFrame applicationMetadata,
                    List<Message> parts,
                    long deadlineUnixMs,
                    ZLinkServiceOperationRegistry operationOwner,
                    ZLinkServiceOperationRegistry.Operation<?> operation,
                    java.util.function.Function<List<Message>, ?> replyDecoder,
                    CompletableFuture<Void> requestAdmission,
                    Set<ZLinkPlacementTarget> excluded,
                    Throwable lastRefusal) {
                var resolved =
                        resolveInstanceSpotRoute(
                                        spotId,
                                        stableType,
                                        meshName,
                                        deadlineUnixMs,
                                        OptionalLong.of(deadlineUnixMs),
                                        null,
                                        operation,
                                        readyRoute,
                                        excluded)
                                .toCompletableFuture();
                return resolver.observeTerminal(
                                spotId,
                                resolved.thenCompose(
                                        activation ->
                                                activation
                                                        .source()
                                                        .requestInstanceSpot(
                                                                activation.route(),
                                                                activation.stableType(),
                                                                activation
                                                                        .source()
                                                                        .spotNode()
                                                                        .entrySpot()
                                                                        .spotId(),
                                                                applicationMetadata,
                                                                parts,
                                                                operationOwner,
                                                                operation,
                                                                replyDecoder,
                                                                requestAdmission)
                                                        .exceptionallyComposeAsync(
                                                                failure -> {
                                                                    Throwable cause =
                                                                            unwrapCompletion(
                                                                                    failure);
                                                                    if (dispatchErrors
                                                                                    .errorsEnabled()
                                                                            && (requestAdmission
                                                                                            != null
                                                                                    ? !requestAdmission
                                                                                                    .isDone()
                                                                                            || requestAdmission
                                                                                                    .isCompletedExceptionally()
                                                                                    : cause
                                                                                                    instanceof
                                                                                                    systems
                                                                                                            .zlink
                                                                                                            .contracts
                                                                                                            .errors
                                                                                                            .ZlinkSubmitException
                                                                                            || cause
                                                                                                            .getCause()
                                                                                                    instanceof
                                                                                                    systems
                                                                                                            .zlink
                                                                                                            .contracts
                                                                                                            .errors
                                                                                                            .ZlinkSubmitException)
                                                                            && !isInstanceSpotAuthorityRefusal(
                                                                                    failure)) {
                                                                        reportInstanceSpotFailure(
                                                                                activation,
                                                                                activation
                                                                                        .route()
                                                                                        .targetSpotId(),
                                                                                null,
                                                                                true,
                                                                                failure);
                                                                    }
                                                                    return CompletableFuture
                                                                            .failedFuture(failure);
                                                                },
                                                                ZLinkExecutionSubmission
                                                                        .infrastructureExecutor())))
                        .exceptionallyComposeAsync(
                                failure -> {
                                    if (lastRefusal != null
                                            && unwrapCompletion(failure)
                                                    instanceof
                                                    ZLinkPlacementTarget.CandidatesExhausted)
                                        return CompletableFuture.failedFuture(lastRefusal);
                                    if (!resolved.isDone() || resolved.isCompletedExceptionally())
                                        return CompletableFuture.failedFuture(failure);
                                    var activation = resolved.getNow(null);
                                    var next = excluded;
                                    Throwable refusal = lastRefusal;
                                    if (activation.route()
                                                    instanceof
                                                    systems.zlink.framework.runtime.internal.service
                                                                    .ZLinkServiceM6BWireCodec
                                                                    .InstanceColdActivation
                                                            cold
                                            && placementRefusal(failure)
                                                    == ZLinkPlacementTarget.Refusal.EXCLUDE_RUN) {
                                        var refused = new java.util.HashSet<>(excluded);
                                        refused.add(
                                                new ZLinkPlacementTarget(
                                                        cold.targetMeshName(),
                                                        cold.targetNodeRid(),
                                                        cold.targetNodeGeneration()));
                                        next = Set.copyOf(refused);
                                        refusal = unwrapCompletion(failure);
                                    } else if (!isInstanceSpotAuthorityRefusal(failure))
                                        return CompletableFuture.failedFuture(failure);
                                    if (operationOwner.remainingTimeout(operation.id()).isZero())
                                        return operation.thenApply(ignored -> null);
                                    operationOwner.releaseRelocationReplyAfterRefusal(operation);
                                    operation.retractSent();
                                    var omitted = next;
                                    var previous = refusal;
                                    CompletionStage<Void> refresh =
                                            placementRefusal(failure)
                                                            == ZLinkPlacementTarget.Refusal
                                                                    .READ_AUTHORITY
                                                    ? delayForAuthorityPoll(
                                                            OptionalLong.of(deadlineUnixMs),
                                                            operation)
                                                    : CompletableFuture.completedFuture(null);
                                    return refresh.thenCompose(
                                            unused ->
                                                    requestInstanceSpot(
                                                            spotId,
                                                            stableType,
                                                            meshName,
                                                            null,
                                                            resolver,
                                                            applicationMetadata,
                                                            parts,
                                                            deadlineUnixMs,
                                                            operationOwner,
                                                            operation,
                                                            replyDecoder,
                                                            requestAdmission,
                                                            omitted,
                                                            previous));
                                },
                                ZLinkExecutionSubmission.infrastructureExecutor());
            }
        };
    }

    private static boolean isInstanceSpotAuthorityRefusal(Throwable failure) {
        return placementRefusal(failure) == ZLinkPlacementTarget.Refusal.READ_AUTHORITY;
    }

    private void reportInstanceSpotFailure(
            InstanceActivation activation,
            String spotId,
            String packetName,
            boolean request,
            Throwable failure) {
        if (!dispatchErrors.errorsEnabled()) return;
        Throwable cause = unwrapCompletion(failure);
        dispatchErrors.report(
                new systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.INSTANCE_SPOT,
                        request ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReporter.reasonFrom(
                                cause, ZLinkRequestFailureMapping.causeCode(cause)),
                        request
                                ? ZLinkDispatchErrorAction.FAIL_CALLER
                                : ZLinkDispatchErrorAction.DROP,
                        packetName,
                        null,
                        null,
                        spotId,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        activation.route().targetNodeRid().toString(),
                        cause));
    }

    private CompletionStage<InstanceActivation> resolveInstanceSpotRoute(
            String spotId,
            String requestedType,
            String requestedMesh,
            long activationDeadline,
            OptionalLong requestDeadline,
            InstanceSpotReadDeadline sharedDeadline,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            systems.zlink.framework.runtime.internal.spots.SpotTransportAddress readyRoute,
            Set<ZLinkPlacementTarget> excluded) {
        systems.zlink.framework.runtime.internal.spots.ZLinkSpotIdValidator.requireCallerAssignable(
                spotId);
        var admissionFailure = spotHostAdmissionFailure(spotId);
        if (admissionFailure != null) {
            return CompletableFuture.failedFuture(admissionFailure);
        }
        if (readyRoute != null) {
            requireInstanceSpotType(
                    readyRoute.spotKind() == systems.zlink.framework.spots.ZLinkSpotKind.INSTANCE,
                    readyRoute.stableType(),
                    requestedType);
            return CompletableFuture.completedFuture(
                    new InstanceActivation(
                            routeMeshNodesByName.get(readyRoute.routerChannelId()),
                            new systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                    readyRoute.targetNodeRid(),
                                    readyRoute.targetNodeGeneration(),
                                    readyRoute.spotId(),
                                    readyRoute.spotGeneration(),
                                    readyRoute.ownerId(),
                                    readyRoute.authorityOwnerGeneration(),
                                    readyRoute.ownerLeaseGeneration(),
                                    readyRoute.storeVersion()),
                            readyRoute.stableType()));
        }
        var store = requireUserSpotLocationStore();
        String key = systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(spotId);
        var readDeadline =
                sharedDeadline != null
                        ? sharedDeadline
                        : requestDeadline.isPresent()
                                ? new InstanceSpotReadDeadline(
                                        requestDeadline.getAsLong(), terminal)
                                : null;
        CompletionStage<InstanceActivation> resolution =
                readInstanceSpotAuthority(store, key, readDeadline)
                        .thenCompose(
                                current ->
                                        resolveInstanceSpotAuthority(
                                                spotId,
                                                requestedType,
                                                requestedMesh,
                                                activationDeadline,
                                                requestDeadline,
                                                readDeadline,
                                                terminal,
                                                excluded,
                                                store,
                                                key,
                                                current));
        return readDeadline == null
                ? resolution
                : resolution.whenComplete((ignored, failure) -> readDeadline.close());
    }

    private CompletionStage<InstanceActivation> resolveInstanceSpotAuthority(
            String spotId,
            String requestedType,
            String requestedMesh,
            long activationDeadline,
            OptionalLong requestDeadline,
            InstanceSpotReadDeadline readDeadline,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Set<ZLinkPlacementTarget> excluded,
            ZLinkLocationRepository store,
            String key,
            ZLinkAuthorityReadResult current) {
        if (current instanceof ZLinkAuthoritySnapshot existing) {
            var authority = userSpotAuthorities.decode(existing.payload()).orElseThrow();
            requireInstanceSpotType(
                    authority.instance().isPresent(), authority.stableType(), requestedType);
            if (existing.allocation().state()
                    == systems.zlink.framework.runtime.internal.locations
                            .ZLinkPlacementAllocationState.ACTIVE) {
                return systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver
                        .resolveForCall(
                                userSpotLocationResolvers
                                        .resolveReadySpot(spotId, existing)
                                        .thenApply(
                                                route ->
                                                        Optional.ofNullable(route)
                                                                .map(
                                                                        systems.zlink.framework
                                                                                        .runtime
                                                                                        .internal
                                                                                        .spots
                                                                                        .SpotTransportAddress
                                                                                ::fromRoute)),
                                true)
                        .thenCompose(
                                route ->
                                        route == null
                                                ? coldInstanceActivation(
                                                        authority.meshName(),
                                                        authority.stableType(),
                                                        spotId,
                                                        activationDeadline,
                                                        Optional.of(existing.allocation()),
                                                        terminal,
                                                        excluded)
                                                : resolveInstanceSpotRoute(
                                                        spotId,
                                                        requestedType,
                                                        requestedMesh,
                                                        activationDeadline,
                                                        requestDeadline,
                                                        readDeadline,
                                                        terminal,
                                                        route,
                                                        excluded));
            }
            if (existing.allocation().state()
                    == systems.zlink.framework.runtime.internal.locations
                            .ZLinkPlacementAllocationState.PENDING) {
                return userSpotLocationResolvers
                        .listLiveMeshNodes(authority.meshName())
                        .thenCompose(
                                descriptors -> {
                                    var allocation = existing.allocation();
                                    var target =
                                            descriptors.stream()
                                                    .filter(
                                                            descriptor ->
                                                                    descriptor
                                                                                    .rid()
                                                                                    .equals(
                                                                                            allocation
                                                                                                    .descriptor()
                                                                                                    .rid())
                                                                            && descriptor
                                                                                            .lifecycleGeneration()
                                                                                    == allocation
                                                                                            .descriptorLifecycleGeneration())
                                                    .findFirst();
                                    if (target.isPresent()) {
                                        return CompletableFuture.completedFuture(
                                                coldInstanceActivation(
                                                        authority.meshName(),
                                                        spotId,
                                                        activationDeadline,
                                                        new InstanceTarget(
                                                                authority.stableType(),
                                                                target.orElseThrow())));
                                    }
                                    return awaitAuthorityChange(
                                                    store,
                                                    key,
                                                    existing.storeVersion(),
                                                    spotId,
                                                    requestDeadline,
                                                    readDeadline)
                                            .thenCompose(
                                                    changed ->
                                                            resolveInstanceSpotAuthority(
                                                                    spotId,
                                                                    requestedType,
                                                                    requestedMesh,
                                                                    activationDeadline,
                                                                    requestDeadline,
                                                                    readDeadline,
                                                                    terminal,
                                                                    excluded,
                                                                    store,
                                                                    key,
                                                                    changed));
                                });
            }
            return coldInstanceActivation(
                    authority.meshName(),
                    authority.stableType(),
                    spotId,
                    activationDeadline,
                    Optional.empty(),
                    terminal,
                    excluded);
        }
        String meshName = resolveObjectMesh(requestedMesh);
        return coldInstanceActivation(
                meshName,
                requestedType,
                spotId,
                activationDeadline,
                Optional.empty(),
                terminal,
                excluded);
    }

    private static CompletionStage<ZLinkAuthorityReadResult> readInstanceSpotAuthority(
            ZLinkLocationRepository store, String key, InstanceSpotReadDeadline deadline) {
        if (deadline == null) {
            return store.read(key, () -> false);
        }
        if (deadline.isCancellationRequested()) {
            return deadline.ended();
        }
        CompletionStage<ZLinkAuthorityReadResult> read;
        try {
            read = store.read(key, deadline.cancellation);
        } catch (CancellationException failure) {
            read = CompletableFuture.failedFuture(failure);
        }
        return deadline.bound(read);
    }

    private CompletionStage<ZLinkAuthorityReadResult> awaitAuthorityChange(
            ZLinkLocationRepository locations,
            String key,
            String observedVersion,
            String spotId,
            OptionalLong requestDeadline,
            InstanceSpotReadDeadline deadline) {
        if (deadline != null && deadline.isCancellationRequested()) {
            return deadline.ended();
        }
        return delayForAuthorityPoll(requestDeadline)
                .thenCompose(
                        ignored -> {
                            if (deadline != null && deadline.isCancellationRequested()) {
                                return deadline.ended();
                            }
                            var closingFailure = spotHostAdmissionFailure(spotId);
                            if (closingFailure != null) {
                                return CompletableFuture.failedFuture(closingFailure);
                            }
                            var read = readInstanceSpotAuthority(locations, key, deadline);
                            return read.thenCompose(
                                    current -> {
                                        if (!(current instanceof ZLinkAuthoritySnapshot snapshot)
                                                || !snapshot.storeVersion()
                                                        .equals(observedVersion)) {
                                            return CompletableFuture.completedFuture(current);
                                        }
                                        return awaitAuthorityChange(
                                                locations,
                                                key,
                                                observedVersion,
                                                spotId,
                                                requestDeadline,
                                                deadline);
                                    });
                        });
    }

    static final class InstanceSpotReadDeadline {
        private final long deadlineMillis;
        private final Clock clock;
        private final ZLinkServiceOperationRegistry.Operation<?> caller;
        private final CompletableFuture<ZLinkAuthorityReadResult> timer = new CompletableFuture<>();
        private final ZLinkStoreCancellation cancellation = this::isCancellationRequested;

        InstanceSpotReadDeadline(long deadlineMillis) {
            this(deadlineMillis, null);
        }

        InstanceSpotReadDeadline(
                long deadlineMillis, ZLinkServiceOperationRegistry.Operation<?> caller) {
            this(
                    deadlineMillis,
                    Clock.systemUTC(),
                    (delay, wake) ->
                            ZLinkExecutionSubmission.scheduleAfter(
                                    wake,
                                    TimeUnit.NANOSECONDS.convert(delay),
                                    TimeUnit.NANOSECONDS),
                    caller);
        }

        InstanceSpotReadDeadline(
                long deadlineMillis,
                Clock clock,
                BiFunction<Duration, Runnable, ScheduledFuture<?>> scheduler) {
            this(deadlineMillis, clock, scheduler, null);
        }

        InstanceSpotReadDeadline(
                long deadlineMillis,
                Clock clock,
                BiFunction<Duration, Runnable, ScheduledFuture<?>> scheduler,
                ZLinkServiceOperationRegistry.Operation<?> caller) {
            this.deadlineMillis = deadlineMillis;
            this.clock = clock;
            this.caller = caller;
            ZLinkExecutionSubmission.scheduleAt(
                    Instant.ofEpochMilli(deadlineMillis),
                    clock,
                    scheduler,
                    timer,
                    () -> timer.completeExceptionally(ZLinkObjectCreationDeadline.exceeded(null)));
        }

        boolean isCancellationRequested() {
            return timer.isCompletedExceptionally()
                    || (caller == null
                            ? clock.millis() >= deadlineMillis
                            : ZLinkObjectCreationDeadline.isEnded(
                                    caller, deadlineMillis, clock::millis));
        }

        CompletionStage<ZLinkAuthorityReadResult> ended() {
            return caller != null
                    ? ZLinkObjectCreationDeadline.ended(caller, deadlineMillis, clock::millis)
                    : CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }

        CompletionStage<ZLinkAuthorityReadResult> bound(
                CompletionStage<ZLinkAuthorityReadResult> read) {
            var checkedRead =
                    read.thenApply(
                            result -> {
                                if (timer.isDone()) {
                                    return timer.getNow(null);
                                }
                                if (clock.millis() >= deadlineMillis) {
                                    throw ZLinkObjectCreationDeadline.exceeded(null);
                                }
                                if (caller != null && caller.isEnded()) {
                                    throw new CancellationException(
                                            "Object creation request cancelled");
                                }
                                return result;
                            });
            var classifiedRead =
                    ZLinkObjectCreationDeadline.classify(
                            checkedRead, deadlineMillis, clock::millis);
            return classifiedRead.toCompletableFuture().applyToEither(timer, result -> result);
        }

        void close() {
            timer.cancel(false);
        }
    }

    private static void requireInstanceSpotType(
            boolean instance, String actualType, String requestedType) {
        if (!instance || requestedType != null && !requestedType.equals(actualType)) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.TYPE_MISMATCH, "Instance Spot type does not match");
        }
    }

    private CompletionStage<InstanceActivation> coldInstanceActivation(
            String meshName,
            String stableType,
            String spotId,
            long activationDeadline,
            Optional<systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation>
                    ended,
            CompletableFuture<?> terminal,
            Set<ZLinkPlacementTarget> excluded) {
        return selectInstanceSpotTarget(meshName, stableType, ended, terminal, excluded)
                .thenApply(
                        target ->
                                coldInstanceActivation(
                                        meshName, spotId, activationDeadline, target));
    }

    private InstanceActivation coldInstanceActivation(
            String meshName, String spotId, long activationDeadline, InstanceTarget target) {
        return new InstanceActivation(
                routeMeshNodesByName.get(meshName),
                new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                        .InstanceColdActivation(
                        target.descriptor().rid(),
                        target.descriptor().lifecycleGeneration(),
                        spotId,
                        meshName,
                        target.stableType(),
                        Long.toString(target.descriptor().descriptorRevision()),
                        activationDeadline),
                target.stableType());
    }

    CompletionStage<String> resolveInstanceType(String meshName, String requestedType) {
        if (requestedType != null) {
            return CompletableFuture.completedFuture(requireStableType(requestedType));
        }
        return userSpotLocationResolvers
                .listLiveMeshNodes(meshName)
                .thenApply(ZLinkStoreLocationResolvers::instanceTypes)
                .thenApply(
                        types -> {
                            if (types.size() != 1) {
                                if (types.isEmpty())
                                    throw ZLinkFrameworkErrorOrigin.framework(
                                            ZLinkFrameworkErrorKind.NOT_FOUND,
                                            "No serving Instance Spot type is registered in Mesh: "
                                                    + meshName);
                                throw new IllegalStateException(
                                        "Instance Spot type is required when multiple types are"
                                                + " registered");
                            }
                            return types.getFirst();
                        });
    }

    CompletionStage<InstanceTarget> selectInstanceSpotTarget(
            String meshName,
            String stableType,
            Optional<systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation>
                    ended,
            CompletableFuture<?> terminal) {
        return selectInstanceSpotTarget(meshName, stableType, ended, terminal, Set.of());
    }

    private CompletionStage<InstanceTarget> selectInstanceSpotTarget(
            String meshName,
            String stableType,
            Optional<systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocation>
                    ended,
            CompletableFuture<?> terminal,
            Set<ZLinkPlacementTarget> excluded) {
        var admissionFailure = spotHostAdmissionFailure(stableType);
        if (admissionFailure != null) {
            return CompletableFuture.failedFuture(admissionFailure);
        }
        return userSpotLocationResolvers
                .selectInstancePlacement(
                        meshName,
                        stableType,
                        connectedInstanceTargets(meshName),
                        ended,
                        terminal,
                        excluded)
                .thenApply(target -> new InstanceTarget(target.stableType(), target.descriptor()));
    }

    private Set<RoutingId> connectedInstanceTargets(String meshName) {
        ZLinkInternalMeshNode source = routeMeshNodesByName.get(meshName);
        if (source == null) {
            return Set.of();
        }
        return source.peers().stream()
                .filter(peer -> peer.state() == MeshPeerState.ADMITTED)
                .map(peer -> peer.routingId())
                .collect(Collectors.toUnmodifiableSet());
    }

    private static final int INSTANCE_TARGET_PAGE_SIZE = 1000;

    private void requireInstanceCreationOpen(
            ZLinkInstanceActivationRequest envelope, ZLinkAuthoritySnapshot current) {
        if (current == null) ensureOwnerAdmissionOpen();
        // A relocation keeps the admission already held.
        if (!activationAdmission(envelope.targetMeshName()).isShuttingDown()) return;
        if (current != null && !ownerOf(current).equals(currentLocationOwnerToken())) {
            throw ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                    "Instance Spot activation conflicted");
        }
        if (current == null && envelope.request()) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Instance Spot creation admission is closed",
                    zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                            .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
        }
        throw ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Instance Spot activation is closed");
    }

    CompletionStage<ZLinkAuthorityReadResult> readInstanceSpotActivationTarget(
            ZLinkInstanceActivationRequest envelope) {
        ensureOwnerAdmissionOpen();
        var store = requireUserSpotLocationStore();
        ZLinkStoreCancellation cancellation =
                () -> instanceSpotActivationExpired(envelope.deadlineUnixMs());
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        envelope.targetSpotId());
        // A provider may throw cancellation before returning its stage.
        var read =
                settleEndedSpotCreation(envelope.targetSpotId())
                        .thenCompose(
                                ignored ->
                                        store.read(
                                                key,
                                                envelope.request() ? cancellation : () -> false))
                        .thenApply(
                                authority -> {
                                    if (authority instanceof ZLinkAuthorityMissing)
                                        requireInstanceCreationOpen(envelope, null);
                                    return authority;
                                })
                        .exceptionallyCompose(
                                failure ->
                                        CompletableFuture.failedFuture(
                                                instanceSpotActivationFailure(
                                                        failure, envelope.deadlineUnixMs())))
                        .toCompletableFuture();
        // The activation deadline of a one-way send covers the activation, not this read
        // (06-spot-address-messaging §5).
        return ZLinkExecutionSubmission.orTimeout(
                read,
                envelope.request()
                        ? envelope.deadlineUnixMs() - instanceSpotActivationClock.millis()
                        : requestTimeoutOf(envelope.targetMeshName()).toMillis(),
                TimeUnit.MILLISECONDS,
                () -> instanceSpotActivationDeadlineFailure(null));
    }

    CompletionStage<
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence>
            reserveInstanceSpotTarget(
                    systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest
                            envelope) {
        return readInstanceSpotActivationTarget(envelope)
                .thenCompose(read -> reserveInstanceSpotTarget(envelope, read));
    }

    CompletionStage<
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence>
            reserveInstanceSpotTarget(
                    ZLinkInstanceActivationRequest envelope, ZLinkAuthorityReadResult read) {
        var store = requireUserSpotLocationStore();
        var local = routeMeshNodesByName.get(envelope.targetMeshName());
        if (local == null
                || !local.routingId().equals(envelope.targetNodeRid())
                || local.lifecycleGeneration() != envelope.targetNodeGeneration()) {
            return CompletableFuture.failedFuture(
                    ZLinkFrameworkErrorOrigin.framework(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Cold activation target descriptor changed"));
        }
        ZLinkStoreCancellation cancellation =
                () -> instanceSpotActivationExpired(envelope.deadlineUnixMs());
        if (envelope.request() && cancellation.isCancellationRequested()) {
            return CompletableFuture.failedFuture(instanceSpotActivationDeadlineFailure(null));
        }
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        envelope.targetSpotId());
        return CompletableFuture.completedFuture(read)
                .thenCompose(
                        currentRead -> {
                            if (currentRead instanceof ZLinkAuthoritySnapshot current) {
                                var authority =
                                        userSpotAuthorities.decode(current.payload()).orElseThrow();
                                if (authority.instance().isEmpty()
                                        || !authority.stableType().equals(envelope.stableType())) {
                                    recordInstanceConflict(
                                            envelope,
                                            authority.instance().isEmpty()
                                                    ? "spot_kind"
                                                    : "spot_type");
                                    return CompletableFuture.failedFuture(
                                            ZLinkFrameworkErrorOrigin.framework(
                                                    ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                                                    "Instance Spot type does not match"));
                                }
                                requireInstanceCreationOpen(envelope, current);
                                if (current.allocation().state()
                                        != systems.zlink.framework.runtime.internal.locations
                                                .ZLinkPlacementAllocationState.ACTIVE) {
                                    return CompletableFuture.failedFuture(
                                            ZLinkFrameworkErrorOrigin.framework(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "Instance Spot creation is in progress"));
                                }
                                return store.releaseEndedReservation(
                                                key, current.storeVersion(), cancellation)
                                        .thenCompose(
                                                released -> {
                                                    if (released) {
                                                        if (envelope.request()
                                                                && cancellation
                                                                        .isCancellationRequested()) {
                                                            return CompletableFuture.failedFuture(
                                                                    instanceSpotActivationDeadlineFailure(
                                                                            null));
                                                        }
                                                        return reserveInstanceSpotTarget(envelope);
                                                    }
                                                    return CompletableFuture.failedFuture(
                                                            ZLinkFrameworkErrorOrigin.framework(
                                                                    ZLinkFrameworkErrorKind
                                                                            .UNAVAILABLE,
                                                                    "Cold activation target is not"
                                                                            + " the current owner"));
                                                })
                                        .whenComplete(
                                                (route, failure) ->
                                                        ZLinkRuntimeMetrics.recordInstanceTakeover(
                                                                envelope.targetMeshName(),
                                                                envelope.stableType(),
                                                                failure));
                            }
                            return store.listMeshNodes(
                                            envelope.targetMeshName(),
                                            new ZLinkPageRequest(INSTANCE_TARGET_PAGE_SIZE, null))
                                    .thenCompose(
                                            page -> {
                                                var descriptor =
                                                        page.items().stream()
                                                                .filter(
                                                                        node ->
                                                                                node.rid()
                                                                                                .equals(
                                                                                                        envelope
                                                                                                                .targetNodeRid())
                                                                                        && node
                                                                                                        .lifecycleGeneration()
                                                                                                == envelope
                                                                                                        .targetNodeGeneration())
                                                                .findFirst()
                                                                .orElseThrow(
                                                                        () ->
                                                                                ZLinkFrameworkErrorOrigin
                                                                                        .framework(
                                                                                                ZLinkFrameworkErrorKind
                                                                                                        .UNAVAILABLE,
                                                                                                "Cold activation"
                                                                                                        + " target"
                                                                                                        + " descriptor"
                                                                                                        + " is missing"));
                                                var request =
                                                        new ZLinkObjectReservationRequest(
                                                                ZLinkPlacementObjectKind
                                                                        .INSTANCE_SPOT,
                                                                key,
                                                                envelope.stableType(),
                                                                null,
                                                                descriptorKey(descriptor),
                                                                descriptor.lifecycleGeneration(),
                                                                new ZLinkLocationOwnerToken(
                                                                        descriptor.ownerId(),
                                                                        descriptor
                                                                                .leaseGeneration()),
                                                                userSpotAuthorities.encodeInstance(
                                                                        ZLinkServiceAuthorityPayloadCodec
                                                                                .State.CREATING,
                                                                        envelope.stableType(),
                                                                        envelope.targetSpotId(),
                                                                        descriptor.ownerId(),
                                                                        descriptor
                                                                                .leaseGeneration(),
                                                                        envelope.targetMeshName(),
                                                                        envelope.targetNodeRid(),
                                                                        envelope
                                                                                .targetNodeGeneration()),
                                                                ZLinkPlacementCapacityBundle.spot(
                                                                        ZLinkPlacementObjectKind
                                                                                .INSTANCE_SPOT,
                                                                        envelope.stableType(),
                                                                        1));
                                                var tracker = unconfirmedReservationTracker();
                                                var targetOwner =
                                                        new ZLinkLocationOwnerToken(
                                                                descriptor.ownerId(),
                                                                descriptor.leaseGeneration());
                                                requireInstanceCreationOpen(envelope, null);
                                                return ZLinkTargetReservation.reserve(
                                                                store,
                                                                tracker,
                                                                request,
                                                                () ->
                                                                        instanceSpotActivationExpired(
                                                                                envelope
                                                                                        .deadlineUnixMs()),
                                                                () ->
                                                                        local.lifecycleGeneration()
                                                                                        == envelope
                                                                                                .targetNodeGeneration()
                                                                                && (userSpotLocationRuntime
                                                                                                == null
                                                                                        || userSpotLocationRuntime
                                                                                                .holdsOwnerLease(
                                                                                                        targetOwner)))
                                                        .thenCompose(
                                                                result -> {
                                                                    if (result
                                                                            instanceof
                                                                            ZLinkObjectReserved
                                                                                    reserved) {
                                                                        var reservation =
                                                                                reserved
                                                                                        .reservation();
                                                                        return CompletableFuture
                                                                                .completedFuture(
                                                                                        new InstanceRouteFence(
                                                                                                envelope
                                                                                                        .targetNodeRid(),
                                                                                                envelope
                                                                                                        .targetNodeGeneration(),
                                                                                                envelope
                                                                                                        .targetSpotId(),
                                                                                                reservation
                                                                                                        .objectGeneration(),
                                                                                                descriptor
                                                                                                        .ownerId(),
                                                                                                reservation
                                                                                                        .authorityOwnerGeneration(),
                                                                                                descriptor
                                                                                                        .leaseGeneration(),
                                                                                                reservation
                                                                                                        .storeVersion()));
                                                                    }
                                                                    return CompletableFuture
                                                                            .failedFuture(
                                                                                    instanceReservationFailure(
                                                                                            result));
                                                                });
                                            });
                        })
                .exceptionallyCompose(
                        failure ->
                                CompletableFuture.failedFuture(
                                        instanceSpotActivationFailure(
                                                failure, envelope.deadlineUnixMs())));
    }

    CompletionStage<ZLinkInstanceSpotActivation> prepareInstanceSpotRelocation(
            String meshName,
            Class<? extends ZLinkInstanceSpot> spotType,
            String spotId,
            long objectGeneration,
            byte[] timerEnvelope) {
        var mesh = routeMeshNodesByName.get(meshName);
        var nodeRid = mesh.status().routingId();
        if (instanceSpotActivations.containsKey(spotId)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Instance Spot relocation target already exists"));
        }
        return CompletableFuture.supplyAsync(
                        () -> nodeByRid(meshName, nodeRid).createSpot(spotId, objectGeneration),
                        infrastructureExecutor)
                .thenCompose(
                        backend ->
                                activationFactory.activateInstanceRelocation(
                                        meshName, nodeRid, spotType, backend, timerEnvelope));
    }

    void setRelocatedInstanceAuthority(
            ZLinkInstanceSpotActivation activation, ZLinkAuthoritySnapshot snapshot) {
        var allocation = snapshot.allocation();
        var route =
                new InstanceRouteFence(
                        allocation.descriptor().rid(),
                        allocation.descriptorLifecycleGeneration(),
                        activation.context.spotId(),
                        snapshot.objectGeneration(),
                        snapshot.ownerId(),
                        snapshot.authorityOwnerGeneration(),
                        snapshot.ownerLeaseGeneration(),
                        snapshot.storeVersion());
        activation.setAuthorityFence(route);
        routeMeshNodesByName
                .get(activation.context.meshName())
                .registerInstanceIntent(allocation.stableType(), route);
    }

    CompletionStage<Void> publishRelocatedInstanceSpot(
            ZLinkInstanceSpotActivation activation, ZLinkAuthoritySnapshot committed) {
        return activation
                .context
                .confirmReady(committed)
                .thenCompose(
                        ignored ->
                                activation
                                        .context
                                        .ownerQueue()
                                        .underSharedSpotGateAsync(
                                                () -> recordInstanceActivation(activation)))
                .thenCompose(
                        discarded -> {
                            if (discarded != null) return discarded;
                            startInstanceIdleEviction(activation);
                            if (committed != null) {
                                rememberRecoveredSpot(committed, activation.context.spotId());
                            }
                            return activation.context.finishActivationPreparation();
                        });
    }

    boolean isPublished(ZLinkInstanceSpotActivation activation) {
        return instanceSpotActivations.get(activation.context.spotId()) == activation;
    }

    private CompletionStage<Void> recordInstanceActivation(ZLinkInstanceSpotActivation activation) {
        if (instanceSpotActivations.put(activation.context.spotId(), activation) == null) {
            recordInstanceCount(activation, 1);
            signalCountChanged();
        }
        // This host can lose the authority before the Spot is registered. Its cleanup then found
        // nothing to remove, so it is done here. The cleanup marks the execution before it looks
        // for the Spot, so it finds every Spot that is not marked yet.
        var execution = activation.context.execution;
        if (execution != null && execution.discarded()) {
            return SpotActivationBase.finishCleanup(
                    ZLinkLocationRuntime.rightLost(),
                    ZLinkHandlerStages.fromStageSupplier(
                            () -> discardInstanceSpotActivation(activation)));
        }
        return null;
    }

    private void startInstanceIdleEviction(ZLinkInstanceSpotActivation activation) {
        activation.startIdleEviction(
                instanceSpotIdleTimeouts.getOrDefault(
                        activation.context.meshName(), Duration.ZERO));
    }

    /** One local Instance Spot creation. Both parts are null on a host without a Location Store. */
    private record InstanceCreation(
            systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation right,
            ZLinkLocationOwnerToken owner,
            ZLinkObjectReservation reservation,
            CompletableFuture<ZLinkInstanceSpotActivation> submitted) {
        void requireHeld() {
            if (right != null) right.requireHeld(owner);
        }

        void tracked() {
            if (right != null) right.tracked();
        }
    }

    /**
     * Ties one local creation to the owner lease that this host holds now. §5.1: when that right
     * ends, {@code activate} is not waited for. Its activation can no longer write Ready, and the
     * messages that it already queued end here.
     */
    private CompletionStage<Void> createInstanceUnderRight(
            ZLinkLocationOwnerToken owner,
            ZLinkObjectReservation reservation,
            java.util.function.Function<InstanceCreation, CompletionStage<Void>> activate) {
        var submitted = new CompletableFuture<ZLinkInstanceSpotActivation>();
        var right =
                userSpotLocationRuntime == null
                        ? spotLocations.startCreation()
                        : userSpotLocationRuntime.startCreation();
        if (right == null) return activate.apply(new InstanceCreation(null, null, null, submitted));
        if (reservation != null) right.reservedAs(reservation);
        var creation = new InstanceCreation(right, owner, reservation, submitted);
        return right.untilLost(
                        CompletableFuture.completedFuture(null)
                                .thenCompose(
                                        ignored -> {
                                            creation.requireHeld();
                                            return activate.apply(creation);
                                        }))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null)
                                submitted.thenCompose(
                                        activation ->
                                                activation.context.failActivationPreparation(
                                                        unwrapCompletion(failure)));
                        });
    }

    private CompletionStage<Void> publishInstanceActivation(
            InstanceCreation creation,
            ZLinkInstanceSpotActivation activation,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            Supplier<CompletionStage<ZLinkAuthoritySnapshot>> commitReady,
            ZLinkInternalMeshNode.InstanceSpotActivationHandler.JoinAdmission admitJoined) {
        CompletableFuture<Void> admission = new CompletableFuture<>();
        return activation
                .context
                .ownerQueue()
                .underSharedSpotGateAsync(
                        () -> {
                            creation.requireHeld();
                            return Objects.requireNonNull(
                                    enqueueFirst.apply(activation.backendSpot, admission),
                                    "first message terminal");
                        })
                .whenComplete(
                        (first, refused) -> {
                            if (refused == null) creation.submitted().complete(activation);
                        })
                .thenCompose(
                        first -> {
                            Supplier<CompletionStage<Void>> publish =
                                    () ->
                                            commitReady
                                                    .get()
                                                    .thenCompose(
                                                            committed ->
                                                                    activation
                                                                            .context
                                                                            .confirmReady(committed)
                                                                            .thenApply(
                                                                                    ignored ->
                                                                                            committed))
                                                    .thenCompose(
                                                            committed -> {
                                                                creation.tracked();
                                                                beforeInstanceRegistrationForTest
                                                                        .run();
                                                                var discard =
                                                                        new AtomicReference<
                                                                                CompletionStage<
                                                                                        Void>>();
                                                                return admitJoined
                                                                        .admit(
                                                                                () -> {
                                                                                    var discarded =
                                                                                            recordInstanceActivation(
                                                                                                    activation);
                                                                                    if (discarded
                                                                                            != null) {
                                                                                        discard.set(
                                                                                                discarded);
                                                                                        throw new CompletionException(
                                                                                                ZLinkLocationRuntime
                                                                                                        .rightLost());
                                                                                    }
                                                                                    if (committed
                                                                                            != null) {
                                                                                        rememberRecoveredSpot(
                                                                                                committed,
                                                                                                activation
                                                                                                        .context
                                                                                                        .spotId());
                                                                                    }
                                                                                },
                                                                                activation.context
                                                                                        ::openActivationPreparationAdmission)
                                                                        .exceptionallyCompose(
                                                                                failure -> {
                                                                                    var discarded =
                                                                                            discard
                                                                                                    .get();
                                                                                    return discarded
                                                                                                    != null
                                                                                            ? discarded
                                                                                            : CompletableFuture
                                                                                                    .failedFuture(
                                                                                                            failure);
                                                                                });
                                                            });
                            return (creation.reservation() == null
                                            ? publish.get()
                                            : creation.right()
                                                    .publishSpot(creation.reservation(), publish))
                                    .thenCompose(
                                            ignored -> {
                                                startInstanceIdleEviction(activation);
                                                first.whenComplete(
                                                        (done, failure) ->
                                                                activation.context
                                                                        .finishActivationPreparation());
                                                // Ready belongs to the Spot. The first caller
                                                // observes its own
                                                // refusal through the handler terminal in the
                                                // registry.
                                                return admission.handle(
                                                        (accepted, failure) -> (Void) null);
                                            });
                        });
    }

    private CompletionStage<Void> activateInstanceSpotTarget(
            String meshName,
            systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration
                                    .RelocatableInstanceSpotFactory<
                            ?>
                    factory,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    route,
            ZLinkBackendSpot backendSpot,
            long deadlineUnixMs) {
        return activateInstanceSpotTarget(
                meshName,
                factory,
                route,
                backendSpot,
                deadlineUnixMs,
                (ignored, admission) -> {
                    admission.complete(null);
                    return CompletableFuture.completedFuture(null);
                });
    }

    private CompletionStage<Void> activateInstanceSpotTarget(
            String meshName,
            systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration
                                    .RelocatableInstanceSpotFactory<
                            ?>
                    factory,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    route,
            ZLinkBackendSpot backendSpot,
            long deadlineUnixMs,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst) {
        return activateInstanceSpotTarget(
                meshName,
                factory,
                route,
                backendSpot,
                deadlineUnixMs,
                enqueueFirst,
                true,
                (register, openQueue) -> {
                    register.run();
                    return openQueue.get();
                });
    }

    private CompletionStage<Void> activateInstanceSpotTarget(
            String meshName,
            systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration
                                    .RelocatableInstanceSpotFactory<
                            ?>
                    factory,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    route,
            ZLinkBackendSpot backendSpot,
            long deadlineUnixMs,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            boolean request,
            ZLinkInternalMeshNode.InstanceSpotActivationHandler.JoinAdmission admitJoined) {
        if (request && instanceSpotActivationExpired(deadlineUnixMs)) {
            return CompletableFuture.failedFuture(instanceSpotActivationDeadlineFailure(null));
        }
        // Settled once, either by submitting the Ready record or by the deadline. A deadline that
        // comes first ends the activation without waiting for application initialization.
        var readySubmission = new CompletableFuture<Void>();
        var activation = new CompletableFuture<Void>();
        readySubmission.whenComplete(
                (submitted, failure) -> {
                    if (failure != null) activation.completeExceptionally(failure);
                });
        if (request) scheduleInstanceSpotActivationTimeout(readySubmission, deadlineUnixMs);
        activateInstanceSpotTargetCore(
                        meshName,
                        factory,
                        route,
                        backendSpot,
                        deadlineUnixMs,
                        enqueueFirst,
                        request,
                        admitJoined,
                        readySubmission)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                activation.complete(null);
                            } else {
                                readySubmission.completeExceptionally(failure);
                                activation.completeExceptionally(failure);
                            }
                        });
        return activation.exceptionallyCompose(
                failure ->
                        CompletableFuture.failedFuture(
                                unwrapCompletion(failure) instanceof TimeoutException
                                        ? instanceSpotActivationDeadlineFailure(
                                                unwrapCompletion(failure))
                                        : instanceSpotActivationFailure(failure, deadlineUnixMs)));
    }

    private void scheduleInstanceSpotActivationTimeout(
            CompletableFuture<Void> readySubmission, long deadlineUnixMs) {
        // Keep activation continuations off the shared Spot timer thread.
        ZLinkExecutionSubmission.scheduleAt(
                Instant.ofEpochMilli(deadlineUnixMs),
                () -> Instant.ofEpochMilli(instanceSpotActivationClock.millis()),
                (remaining, wake) ->
                        timerExecutor.schedule(
                                () -> {
                                    if (readySubmission.isDone()) {
                                        return;
                                    }
                                    try {
                                        infrastructureExecutor.execute(wake);
                                    } catch (
                                            java.util.concurrent.RejectedExecutionException
                                                    rejected) {
                                        if (!closing && !infrastructureExecutor.isShutdown()) {
                                            throw rejected;
                                        }
                                        readySubmission.completeExceptionally(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                        "Spot runtime is closing",
                                                        rejected));
                                    }
                                },
                                remaining.toMillis(),
                                TimeUnit.MILLISECONDS),
                readySubmission,
                () -> readySubmission.completeExceptionally(new TimeoutException()));
    }

    private Throwable instanceSpotActivationFailure(Throwable failure, long deadlineUnixMs) {
        Throwable cause = unwrapCompletion(failure);
        if (cause instanceof java.util.concurrent.CancellationException
                && !closing
                && instanceSpotActivationExpired(deadlineUnixMs)) {
            return instanceSpotActivationDeadlineFailure(cause);
        }
        return cause;
    }

    private boolean instanceSpotActivationExpired(long deadlineUnixMs) {
        return instanceSpotActivationClock.millis() >= deadlineUnixMs;
    }

    private static ZLinkFrameworkException instanceSpotActivationDeadlineFailure(Throwable cause) {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                "Instance activation deadline expired",
                cause);
    }

    private CompletionStage<Void> activateInstanceSpotTargetCore(
            String meshName,
            systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration
                                    .RelocatableInstanceSpotFactory<
                            ?>
                    factory,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    route,
            ZLinkBackendSpot backendSpot,
            long deadlineUnixMs,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            boolean request,
            ZLinkInternalMeshNode.InstanceSpotActivationHandler.JoinAdmission admitJoined,
            CompletableFuture<Void> readySubmission) {
        var store = requireUserSpotLocationStore();
        ZLinkStoreCancellation readCancellation =
                () -> {
                    if (instanceSpotActivationExpired(deadlineUnixMs)) {
                        throw instanceSpotActivationDeadlineFailure(null);
                    }
                    return false;
                };
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        route.targetSpotId());
        return settleEndedSpotCreation(route.targetSpotId())
                .thenCompose(settled -> store.read(key, request ? readCancellation : () -> false))
                .thenCompose(
                        read -> {
                            if (!(read
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthoritySnapshot
                                            snapshot)) {
                                return CompletableFuture.failedFuture(
                                        ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                                "Instance Spot authority is unavailable"));
                            }
                            var authority =
                                    userSpotAuthorities
                                            .decode(snapshot.payload())
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "invalid Instance Spot"
                                                                            + " authority"));
                            var allocation = snapshot.allocation();
                            boolean matchesRoute =
                                    authority.instance().isPresent()
                                            && factory.stableType().equals(authority.stableType())
                                            && meshName.equals(authority.meshName())
                                            && route.targetSpotId().equals(authority.spotId())
                                            && route.targetNodeRid().equals(authority.nodeRid())
                                            && route.targetNodeGeneration()
                                                    == authority.nodeGeneration()
                                            && route.objectGeneration()
                                                    == snapshot.objectGeneration()
                                            && route.authorityOwnerGeneration()
                                                    == snapshot.authorityOwnerGeneration()
                                            && route.leaseGeneration()
                                                    == snapshot.ownerLeaseGeneration()
                                            && route.ownerId().equals(snapshot.ownerId())
                                            && route.storeVersion().equals(snapshot.storeVersion())
                                            && allocation.objectKind()
                                                    == systems.zlink.framework.locations
                                                            .ZLinkPlacementObjectKind.INSTANCE_SPOT
                                            && allocation.stableType().equals(factory.stableType());
                            if (matchesRoute
                                    && authority.state()
                                            == systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec.State.READY
                                    && allocation.state()
                                            == systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkPlacementAllocationState.ACTIVE) {
                                return createInstanceUnderRight(
                                        ownerOf(snapshot),
                                        null,
                                        creation ->
                                                activateReservedInstance(
                                                        meshName,
                                                        factory.spotType(),
                                                        route,
                                                        backendSpot,
                                                        creation,
                                                        enqueueFirst,
                                                        () -> {
                                                            if (request)
                                                                claimReadySubmission(
                                                                        readySubmission,
                                                                        deadlineUnixMs);
                                                            return CompletableFuture
                                                                    .completedFuture(snapshot);
                                                        },
                                                        admitJoined));
                            }
                            if (!request && instanceSpotActivationExpired(deadlineUnixMs)) {
                                return CompletableFuture.failedFuture(
                                        instanceSpotActivationDeadlineFailure(null));
                            }
                            var pending =
                                    snapshot.pendingCreation()
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "Instance Spot creation"
                                                                            + " projection is"
                                                                            + " missing"));
                            if (!matchesRoute
                                    || authority.state()
                                            != systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec.State
                                                    .CREATING
                                    || allocation.state()
                                            != systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkPlacementAllocationState.PENDING) {
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "Instance Spot reservation fence is stale"));
                            }
                            var reservation =
                                    new systems.zlink.framework.runtime.internal.locations
                                            .ZLinkObjectReservation(
                                            key,
                                            snapshot.storeVersion(),
                                            snapshot.objectGeneration(),
                                            snapshot.authorityOwnerGeneration(),
                                            pending.reservationId(),
                                            allocation.descriptor(),
                                            allocation.descriptorLifecycleGeneration(),
                                            ownerOf(snapshot));
                            if (userSpotLocationRuntime != null) {
                                var previous = userSpotLocationRuntime.startCreation();
                                previous.reservedAs(reservation);
                                var waiting =
                                        previous.precedingLocalGeneration(
                                                reservation, deadlineUnixMs);
                                if (waiting != null)
                                    return previous.untilLost(waiting)
                                            .exceptionallyCompose(
                                                    failure ->
                                                            ZLinkLocationRuntime.Creation
                                                                    .<Void>abortBeforeSubmission(
                                                                            previous,
                                                                            store,
                                                                            reservation,
                                                                            unwrapCompletion(
                                                                                    failure)))
                                            .thenCompose(
                                                    ignored ->
                                                            activateInstanceSpotTargetCore(
                                                                    meshName,
                                                                    factory,
                                                                    route,
                                                                    backendSpot,
                                                                    deadlineUnixMs,
                                                                    enqueueFirst,
                                                                    request,
                                                                    admitJoined,
                                                                    readySubmission));
                                previous.tracked();
                            }
                            var activation =
                                    createReservedInstance(
                                            store,
                                            meshName,
                                            factory,
                                            route,
                                            backendSpot,
                                            snapshot,
                                            reservation,
                                            deadlineUnixMs,
                                            enqueueFirst,
                                            admitJoined,
                                            readySubmission);
                            if (!request) {
                                scheduleInstanceSpotActivationTimeout(
                                        readySubmission, deadlineUnixMs);
                            }
                            return activation;
                        });
    }

    private static ZLinkLocationOwnerToken ownerOf(ZLinkAuthoritySnapshot snapshot) {
        return new ZLinkLocationOwnerToken(snapshot.ownerId(), snapshot.ownerLeaseGeneration());
    }

    private CompletionStage<Void> createReservedInstance(
            ZLinkLocationRepository store,
            String meshName,
            systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration
                                    .RelocatableInstanceSpotFactory<
                            ?>
                    factory,
            InstanceRouteFence route,
            ZLinkBackendSpot backendSpot,
            ZLinkAuthoritySnapshot creating,
            ZLinkObjectReservation reservation,
            long deadlineUnixMs,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            ZLinkInternalMeshNode.InstanceSpotActivationHandler.JoinAdmission admitJoined,
            CompletableFuture<Void> readySubmission) {
        byte[] ready =
                userSpotAuthorities.encodeInstance(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        factory.stableType(),
                        route.targetSpotId(),
                        creating.ownerId(),
                        creating.ownerLeaseGeneration(),
                        meshName,
                        route.targetNodeRid(),
                        route.targetNodeGeneration());
        java.util.function.Function<Throwable, CompletionStage<Void>> abort =
                failure ->
                        store.abort(reservation, () -> false)
                                .thenCompose(
                                        aborted -> {
                                            if (aborted
                                                    != systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkObjectAbortResult
                                                            .STALE) {
                                                unconfirmedReservationTracker()
                                                        .finishReservation(
                                                                reservation.reservationVersion());
                                            }
                                            return CompletableFuture.failedFuture(
                                                    unwrapCompletion(failure));
                                        });
        CompletionStage<Void> activation;
        try {
            activation =
                    createInstanceUnderRight(
                            reservation.targetOwner(),
                            reservation,
                            creation ->
                                    activateReservedInstance(
                                                    meshName,
                                                    factory.spotType(),
                                                    route,
                                                    backendSpot,
                                                    creation,
                                                    enqueueFirst,
                                                    () ->
                                                            commitInstanceReady(
                                                                    store,
                                                                    creation,
                                                                    reservation,
                                                                    route.targetSpotId(),
                                                                    creating,
                                                                    ready,
                                                                    deadlineUnixMs,
                                                                    readySubmission),
                                                    admitJoined)
                                            .exceptionallyCompose(abort));
        } catch (ZLinkFrameworkException closed) {
            activation = abort.apply(closed);
        }
        return activation.whenComplete(
                (ignored, failure) ->
                        unconfirmedReservationTracker()
                                .releaseUnconfirmedReservation(reservation.reservationVersion()));
    }

    private CompletionStage<Void> activateReservedInstance(
            String meshName,
            Class<? extends ZLinkInstanceSpot> spotType,
            InstanceRouteFence route,
            ZLinkBackendSpot backendSpot,
            InstanceCreation creation,
            java.util.function.BiFunction<
                            ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                    enqueueFirst,
            Supplier<CompletionStage<ZLinkAuthoritySnapshot>> commitReady,
            ZLinkInternalMeshNode.InstanceSpotActivationHandler.JoinAdmission admitJoined) {
        return CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                activationFactory.activateInstance(
                                        meshName, route.targetNodeRid(), spotType, backendSpot))
                .exceptionallyCompose(
                        failure -> {
                            var cause = unwrapCompletion(failure);
                            return CompletableFuture.failedFuture(
                                    cause instanceof CancellationException
                                                    || isFrameworkShutdown(cause)
                                            ? cause
                                            : new ZLinkObjectCreationDeadline.ApplicationFailure(
                                                    cause));
                        })
                .thenCompose(
                        activation -> {
                            activation.setAuthorityFence(route);
                            return publishInstanceActivation(
                                            creation,
                                            activation,
                                            enqueueFirst,
                                            commitReady,
                                            admitJoined)
                                    .exceptionallyCompose(
                                            failure ->
                                                    SpotActivationBase.finishCleanup(
                                                            failure,
                                                            discardInstanceSpotActivation(
                                                                    activation, failure)));
                        });
    }

    /** Refuses the Ready submission when the deadline has already ended the activation. */
    private static ZLinkFrameworkException instanceReservationFailure(
            ZLinkObjectReserveResult result) {
        String message = "Instance cold activation reservation was refused";
        if (result instanceof ZLinkObjectConflict || result instanceof ZLinkObjectAlreadyExists) {
            return ZLinkFrameworkErrorOrigin.ownerFenceRefusal(message);
        }
        if (result instanceof ZLinkPlacementCapacityExhausted) {
            return ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    message,
                    zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                            .FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
        }
        return ZLinkFrameworkErrorOrigin.framework(
                result instanceof ZLinkObjectTypeMismatch
                        ? ZLinkFrameworkErrorKind.TYPE_MISMATCH
                        : ZLinkFrameworkErrorKind.UNAVAILABLE,
                message);
    }

    private void claimReadySubmission(
            CompletableFuture<Void> readySubmission, long deadlineUnixMs) {
        if (instanceSpotActivationExpired(deadlineUnixMs) || !readySubmission.complete(null)) {
            throw instanceSpotActivationDeadlineFailure(null);
        }
    }

    private CompletionStage<ZLinkAuthoritySnapshot> commitInstanceReady(
            ZLinkLocationRepository store,
            InstanceCreation creation,
            ZLinkObjectReservation reservation,
            String spotId,
            ZLinkAuthoritySnapshot creating,
            byte[] ready,
            long deadlineUnixMs,
            CompletableFuture<Void> readySubmission) {
        // The first request already passed admission. Direct close still prevents publication.
        var rejection = spotCloseFailure(spotId);
        if (rejection != null) return CompletableFuture.failedFuture(rejection);
        // §5.1: a result under an ended lease is neither recorded nor used.
        creation.requireHeld();
        ensureOwnerAdmissionOpen();
        claimReadySubmission(readySubmission, deadlineUnixMs);
        // Host relocation §14: caller deadline does not cancel submitted Ready; only host shutdown
        // stop deadline requests cancellation, and an indeterminate outcome is re-checked via §10.
        ZLinkStoreCancellation shutdownStop =
                () ->
                        instanceReadyStopped
                                || relocationStopReached.getAsBoolean()
                                || (creation.right() != null
                                        && creation.right().isHostShutdownStopReached());
        var lastFailure = new AtomicReference<Throwable>();
        var stop = new CompletableFuture<Void>();
        if (creation.right() != null) {
            creation.right().lostSignal().thenRun(() -> stop.complete(null));
        }
        instanceReadyWaits.add(stop);
        return ZLinkTargetReservation.settle(
                        store,
                        reservation,
                        null,
                        () ->
                                !shutdownStop.isCancellationRequested()
                                        && (creation.right() == null
                                                || creation.right().isHeld(creation.owner())),
                        stop,
                        current ->
                                CompletableFuture.completedFuture(null)
                                        .thenCompose(
                                                ignored ->
                                                        store.commit(current, ready, shutdownStop))
                                        .whenComplete(
                                                (result, failure) -> lastFailure.set(failure)),
                        result -> {
                            if (result == ZLinkObjectCommitResult.GENERATION_EXHAUSTED) {
                                throw new IllegalStateException(
                                        "Instance Spot Ready commit lost its reservation");
                            }
                            return result == ZLinkObjectCommitResult.COMMITTED
                                    || result == ZLinkObjectCommitResult.ALREADY_COMMITTED;
                        })
                .whenComplete((result, failure) -> instanceReadyWaits.remove(stop))
                .thenApply(
                        settled -> {
                            ZLinkAuthoritySnapshot confirmed;
                            if (settled.outcome() == ZLinkTargetReservation.SettleOutcome.APPLIED) {
                                confirmed =
                                        ZLinkAuthorityStored.created(creating, ready)
                                                .snapshot(reservation.authorityKey());
                            } else if (settled.outcome()
                                            == ZLinkTargetReservation.SettleOutcome
                                                    .RESERVATION_ENDED
                                    && settled.authority()
                                            instanceof ZLinkAuthoritySnapshot snapshot
                                    && snapshot.allocation().state()
                                            == ZLinkPlacementAllocationState.ACTIVE
                                    && snapshot.objectGeneration() == creating.objectGeneration()
                                    && snapshot.authorityOwnerGeneration()
                                            == creating.authorityOwnerGeneration()
                                    && snapshot.ownerId().equals(creating.ownerId())
                                    && snapshot.ownerLeaseGeneration()
                                            == creating.ownerLeaseGeneration()) {
                                confirmed = snapshot;
                            } else {
                                if (creation.right() != null)
                                    creation.right().abandonUnconfirmedReady();
                                if (lastFailure.get() != null)
                                    throw new CompletionException(lastFailure.get());
                                throw new IllegalStateException(
                                        "Instance Spot Ready commit lost its reservation");
                            }
                            unconfirmedReservationTracker()
                                    .finishReservation(reservation.reservationVersion());
                            return confirmed;
                        });
    }

    private record InstanceTarget(
            String stableType,
            systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor
                    descriptor) {}

    /** The Instance route fence of one authority snapshot read from the Location Store. */
    private static systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                    .InstanceRouteFence
            instanceRoute(
                    systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec
                                    .SpotAuthority
                            authority,
                    ZLinkAuthoritySnapshot snapshot) {
        return new systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                .InstanceRouteFence(
                authority.nodeRid(),
                authority.nodeGeneration(),
                authority.spotId(),
                snapshot.objectGeneration(),
                snapshot.ownerId(),
                snapshot.authorityOwnerGeneration(),
                snapshot.ownerLeaseGeneration(),
                snapshot.storeVersion());
    }

    private record InstanceActivation(
            ZLinkInternalMeshNode source,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRoute
                    route,
            String stableType) {}

    public void setCallAdmission(Runnable admission) {
        directOutbound.setCallAdmission(admission);
        publishers.setCallAdmission(admission);
    }

    public static ZLinkSpotPublisherClient publisherCalls(
            java.util.function.Supplier<ZLinkSpotRuntime> access,
            systems.zlink.framework.ZLinkMessageSerializer serializer,
            java.util.function.Function<Class<?>, String> contentTypeResolver) {
        return new ZLinkDefaultSpotPublisherClient(
                () -> access.get().publishers, serializer, contentTypeResolver);
    }

    public static ZLinkSpotOutbound ambientOutbound() {
        return new ZLinkSpotOutboundScope().ambient();
    }

    public ZLinkSpotPublisherClient publisherClient() {
        return publishers.client();
    }

    CompletionStage<Void> withinRenewTimeout(CompletionStage<Void> operation) {
        return userSpotLocationRuntime.withinRenewTimeout(operation);
    }

    CompletionStage<Void> cleanCommitted(
            ZLinkLocationOwnerToken owner,
            Function<ZLinkStoreCancellation, CompletionStage<Void>> operation) {
        return cleanCommitted(owner, operation, ignored -> {});
    }

    CompletionStage<Void> cleanCommitted(
            ZLinkLocationOwnerToken owner,
            Function<ZLinkStoreCancellation, CompletionStage<Void>> operation,
            java.util.function.Consumer<Throwable> onTimeout) {
        return userSpotLocationRuntime.cleanCommitted(
                owner, operation, () -> draining || closing, onTimeout);
    }

    boolean isOwnerLeaseValid(ZLinkLocationOwnerToken owner) {
        return spotLocations.isOwnerLeaseValid(owner);
    }

    Optional<Instant> ownerAdmissionDeadline(ZLinkLocationOwnerToken owner) {
        return spotLocations.ownerAdmissionDeadline(owner);
    }

    public void setLocationLifecycle(ZLinkLocationLifecycle lifecycle) {
        spotLocations.setLifecycle(lifecycle);
    }

    public CompletionStage<Void> claimEntrySpotLocations() {
        return spotLifecycle
                .registerEntryExecutions(userSpotLocationRuntime)
                .thenCompose(ignored -> spotLocations.claimEntrySpotsAsync());
    }

    private void checkActorDeadline(ZLinkBackendActorReceived header) {
        var location = userSpotLocationRuntime;
        if (location == null) return;
        var deadline = header.wireDeadline();
        if (deadline == null) {
            checkHeldRequest(
                    header.receivedAt(), header.localRequestDeadline(), location.lastReopenedAt());
            return;
        }
        checkHeldActorRequest(
                deadline.receivedMs(),
                deadline.receivedNanos(),
                deadline.unixMs(),
                location.lastReopenedNanos());
    }

    void checkHeldRequest(Instant receivedAt, Instant deadline) {
        var location = userSpotLocationRuntime;
        if (location != null) checkHeldRequest(receivedAt, deadline, location.lastReopenedAt());
    }

    static void checkHeldRequest(Instant receivedAt, Instant deadline, Instant reopenedAt) {
        // A deadline valid on arrival proves that a later reopening covered this request.
        if (deadline != null && deadline.isAfter(receivedAt) && !deadline.isAfter(reopenedAt))
            rejectExpiredRequest();
    }

    static void checkHeldActorRequest(
            long receivedMs, long receivedNanos, Long deadlineUnixMs, Long reopenedNanos) {
        if (deadlineUnixMs == null || reopenedNanos == null) return;
        if (deadlineUnixMs <= receivedMs) return;
        long elapsed = reopenedNanos - receivedNanos;
        if (elapsed >= 0 && deadlineUnixMs - receivedMs <= elapsed / 1_000_000L)
            rejectExpiredRequest();
    }

    private static void rejectExpiredRequest() {
        throw ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                "request expired while execution was paused");
    }

    public CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef, ZLinkStreamHeader header, Message payload) {
        return dispatchLocalSessionActor(actorRef, null, header, payload, Instant.now());
    }

    CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            Instant receivedAt) {
        return dispatchLocalSessionActor(actorRef, header, payload, receivedAt, null);
    }

    CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            Instant receivedAt,
            Instant deadline) {
        return dispatchLocalSessionActor(actorRef, null, header, payload, receivedAt, deadline);
    }

    public CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long bindingGeneration,
            long acceptedSessionSequence,
            ZLinkStreamHeader header,
            Message payload) {
        WireRecord acceptedRecord =
                actorSessions
                        .runtime()
                        .encodeLocalSessionActorAccepted(
                                actorRef,
                                sourceNodeRid,
                                sourceSessionRid,
                                bindingGeneration,
                                acceptedSessionSequence,
                                header,
                                payload);
        return dispatchLocalSessionActor(actorRef, acceptedRecord, header, payload, Instant.now());
    }

    // Session -> local Actor relay inherits STREAM's UNPAUSABLE source category and acquires
    // immediately without waiting (spec 04 §3). encodeLocalActorAccepted() already includes
    // both header and payload bytes inside acceptedRecord.payload().
    static long relayJobBytes(WireRecord acceptedRecord, Message payload) {
        return acceptedRecord != null ? acceptedRecord.payload().length : payload.size();
    }

    public CompletionStage<Void> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long bindingGeneration,
            long acceptedSessionSequence,
            ZLinkStreamHeader header,
            Message payload,
            java.util.function.Consumer<LocalActorReply> submitReply) {
        WireRecord acceptedRecord =
                actorSessions
                        .runtime()
                        .encodeLocalSessionActorAccepted(
                                actorRef,
                                sourceNodeRid,
                                sourceSessionRid,
                                bindingGeneration,
                                acceptedSessionSequence,
                                header,
                                payload);
        Instant receivedAt = Instant.now();
        CompletableFuture<Void> admission =
                header.requestSequence().isEmpty() ? new CompletableFuture<>() : null;
        long relayBytes = relayJobBytes(acceptedRecord, payload);
        ZLinkApplicationJobQueue.Permit relayPermit =
                applicationJobQueue.acquireImmediate(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
        relayPermit.setPayloadBytes(relayBytes);
        CompletionStage<Optional<LocalActorReply>> dispatched;
        try (var ignoredScope =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.enter(
                        relayPermit)) {
            dispatched =
                    actorSessions.dispatchLocalSession(
                            actorRef,
                            acceptedRecord,
                            header,
                            payload,
                            admission,
                            spotId -> spotSurfaceFor(spotId) != null,
                            local -> {
                                var execution =
                                        dispatchLocalSessionActor(
                                                actorRef, header, payload, local, receivedAt, null);
                                // Register the reply before the Actor turn releases its gate.
                                return execution.thenApply(
                                        reply -> {
                                            reply.ifPresent(submitReply);
                                            return Optional.empty();
                                        });
                            });
        } finally {
            relayPermit.abandonReservation();
        }
        CompletionStage<Void> terminal =
                dispatched
                        .thenAccept(reply -> reply.ifPresent(submitReply))
                        .whenComplete((ignored, failure) -> payload.close());
        if (admission == null) {
            return terminal;
        }
        // Routing failures and routes that bypass the local mailbox settle from their own terminal.
        terminal.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        admission.complete(null);
                    } else {
                        admission.completeExceptionally(failure);
                    }
                });
        return admission;
    }

    private CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            WireRecord acceptedRecord,
            ZLinkStreamHeader header,
            Message payload,
            Instant receivedAt) {
        return dispatchLocalSessionActor(
                actorRef, acceptedRecord, header, payload, receivedAt, null);
    }

    private CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            WireRecord acceptedRecord,
            ZLinkStreamHeader header,
            Message payload,
            Instant receivedAt,
            Instant deadline) {
        return actorSessions.dispatchLocalSession(
                actorRef,
                acceptedRecord,
                header,
                payload,
                null,
                spotId -> spotSurfaceFor(spotId) != null,
                local ->
                        dispatchLocalSessionActor(
                                actorRef, header, payload, local, receivedAt, deadline));
    }

    CompletionStage<Optional<Message>> dispatchTransferBacklog(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord) {
        return dispatchTransferBacklog(
                actorRef, header, payload, acceptedJournalRecord, Instant.now());
    }

    CompletionStage<Optional<Message>> dispatchTransferBacklog(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Instant receivedAt) {
        return dispatchTransferBacklog(
                actorRef, header, payload, acceptedJournalRecord, receivedAt, null);
    }

    CompletionStage<Optional<Message>> dispatchTransferBacklog(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Instant receivedAt,
            Instant deadline) {
        return actorSessions.dispatchTransferBacklog(
                actorRef,
                header,
                payload,
                acceptedJournalRecord,
                spotId -> spotSurfaceFor(spotId) != null,
                local ->
                        dispatchLocalSessionActor(
                                        actorRef, header, payload, local, receivedAt, deadline)
                                .thenApply(reply -> reply.map(LocalActorReply::payload)));
    }

    CompletionStage<Optional<LocalActorReply>> dispatchMessageFollow(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord) {
        return dispatchMessageFollow(
                actorRef, header, payload, acceptedJournalRecord, Instant.now());
    }

    CompletionStage<Optional<LocalActorReply>> dispatchMessageFollow(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Instant receivedAt) {
        return dispatchMessageFollow(
                actorRef, header, payload, acceptedJournalRecord, receivedAt, null);
    }

    CompletionStage<Optional<LocalActorReply>> dispatchMessageFollow(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Instant receivedAt,
            Instant deadline) {
        return actorSessions.dispatchMessageFollow(
                actorRef,
                header,
                payload,
                acceptedJournalRecord,
                local ->
                        dispatchLocalSessionActor(
                                actorRef, header, payload, local, receivedAt, deadline));
    }

    CompletionStage<Optional<byte[]>> replayPreparedActor(
            ZLinkSpotLifecycle.PreparedUserSpot preparedSpot,
            ZLinkActorRuntime.PreparedTransferredActor preparedActor,
            ZLinkActorAcceptedJournal.Record record) {
        Object spotSurface = spotLifecycle.preparedSpot(preparedSpot);
        return replayPreparedActorOnSurface(spotSurface, preparedActor, record)
                .thenApply(ZLinkSpotRuntime::takeReplayPayloadBytes);
    }

    CompletionStage<Optional<LocalActorReply>> replayPreparedActorAtSpot(
            String spotId,
            ZLinkActorRuntime.PreparedTransferredActor preparedActor,
            ZLinkActorAcceptedJournal.Record record) {
        Object spotSurface = spotSurfaceFor(spotId);
        if (spotSurface == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "target execution Spot is unavailable: " + spotId));
        }
        return replayPreparedActorOnSurface(spotSurface, preparedActor, record);
    }

    private CompletionStage<Optional<LocalActorReply>> replayPreparedActorOnSurface(
            Object spotSurface,
            ZLinkActorRuntime.PreparedTransferredActor preparedActor,
            ZLinkActorAcceptedJournal.Record record) {
        ZLinkActor actor = preparedActor.actor();
        boolean request = record.header().requestSequence().isPresent();
        SpotActorPacketHandlerRegistration handler =
                resolveActorPacketHandler(
                        record.header().packetName(),
                        spotSurface,
                        request
                                ? ZLinkScannedHandlerKind.ACTOR_REQUEST
                                : ZLinkScannedHandlerKind.ACTOR_SEND);
        if (handler == null
                || request != (handler.kind() == ZLinkScannedHandlerKind.ACTOR_REQUEST)
                || !handler.actorType().isInstance(actor)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "staged Actor handler is unavailable or mismatched: "
                                    + record.header().packetName()));
        }
        Message payload = Message.from(record.payload());
        CompletionStage<Optional<LocalActorReply>> dispatched;
        try {
            dispatched =
                    dispatchLocalSessionActorPacket(
                            handler,
                            spotSurface,
                            actor,
                            payload,
                            contentTypeFor(record.header().codec()),
                            record.header().metadata(),
                            Instant.now());
        } catch (RuntimeException failure) {
            payload.close();
            return CompletableFuture.failedFuture(failure);
        }
        return dispatched.whenComplete((ignored, failure) -> payload.close());
    }

    static Optional<byte[]> takeReplayPayloadBytes(Optional<LocalActorReply> reply) {
        return reply.map(
                value -> {
                    try (Message payload = value.payload()) {
                        return payload.toByteArray();
                    }
                });
    }

    CompletionStage<Optional<LocalActorReply>> replyTransferredRequestDirect(
            String meshName,
            ZLinkBackendActorRef targetActorRef,
            ZLinkStreamHeader requestHeader,
            ZLinkActorReplyRoute replyRoute,
            ZLinkServiceFrozenRecordCodec.WireRecord acceptedJournalRecord,
            Optional<LocalActorReply> reply) {
        if (replyRoute == null || reply.isEmpty()) {
            return CompletableFuture.completedFuture(reply);
        }
        ZLinkMessageFlowTracer.TracePoint repliedTracePoint =
                dispatchErrors.flow().begin(ZLinkMessageFlowOutcome.REPLIED);
        if (repliedTracePoint != null) {
            repliedTracePoint.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.REPLIED,
                            ZLinkDispatchErrorSurface.SPOT_ACTOR,
                            ZLinkDispatchMessageKind.ACTOR_REQUEST,
                            "handoff_direct_reply",
                            null,
                            null,
                            Long.toUnsignedString(replyRoute.requestId()),
                            replyRoute.sourceNodeRid().toString(),
                            null,
                            replyRoute.actorRef().actorId(),
                            null));
        }
        LocalActorReply actorReply = reply.get();
        byte[] frameBytes;
        try (Message payload = actorReply.payload()) {
            ZLinkStreamHeader responseHeader =
                    ZLinkStreamHeader.createResponse(
                            requestHeader,
                            actorReply.codec(),
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            requestHeader.packetName(),
                            Map.of());
            frameBytes = ZLinkStreamFrameCodec.encode(responseHeader, payload.toByteArray());
        }
        if (requestHeader.requestSequence().isPresent() && acceptedJournalRecord != null) {
            var accepted = ZLinkServiceFrozenRecordCodec.decodeActor(acceptedJournalRecord);
            if (accepted.sourceSessionRid() != null
                    && accepted.sourceBindingGeneration() > 0
                    && accepted.sourceSessionSequence() > 0) {
                var tail =
                        new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                accepted.sourceSessionRid(),
                                accepted.sourceBindingGeneration(),
                                accepted.sourceSessionSequence());
                if (primaryNode.hasRemoteActorBoundSessionRoute(targetActorRef)) {
                    CompletionStage<Void> orderedReply;
                    try (Message frame = Message.from(frameBytes)) {
                        orderedReply =
                                primaryNode.submitTransferredBoundSessionReply(
                                        targetActorRef,
                                        accepted.operationHigh(),
                                        accepted.operationLow(),
                                        tail,
                                        List.of(frame));
                    }
                    return orderedReply.thenApply(ignored -> Optional.empty());
                }
                if (!primaryNode.hasLocalActorBoundSessionRoute(targetActorRef)) {
                    return CompletableFuture.failedFuture(
                            new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                    "handoff bound Session reply route is unavailable"));
                }
            }
        }
        CompletionStage<Void> submission;
        try {
            submission =
                    sendActorBoundSessionWithRetry(
                            nodeByRid(meshName, targetActorRef.nodeRid()),
                            targetActorRef,
                            targetActorRef.actorId(),
                            frameBytes,
                            "handoff direct reply failed sourceNode="
                                    + replyRoute.sourceNodeRid()
                                    + " sourceSession="
                                    + replyRoute.sourceSessionRid()
                                    + " requestId="
                                    + Long.toUnsignedString(replyRoute.requestId()));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return submission.thenApply(ignored -> Optional.empty());
    }

    private CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorSessionCoordinator.LocalDispatch local,
            Instant receivedAt) {
        return dispatchLocalSessionActor(actorRef, header, payload, local, receivedAt, null);
    }

    private CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActor(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorSessionCoordinator.LocalDispatch local,
            Instant receivedAt,
            Instant deadline) {
        if (deadline != null) checkHeldRequest(receivedAt, deadline);
        ZLinkActor actor = local.actor();
        Object spotSurface = localActorSpotSurface(actor);
        boolean isRequest =
                header.requestSequence().isPresent()
                        || header.kind() == ZLinkStreamMessageKind.REQUEST;
        SpotActorPacketHandlerRegistration handler =
                resolveActorPacketHandler(
                        header.packetName(),
                        spotSurface,
                        isRequest
                                ? ZLinkScannedHandlerKind.ACTOR_REQUEST
                                : ZLinkScannedHandlerKind.ACTOR_SEND);
        if (handler == null
                || isRequest != (handler.kind() == ZLinkScannedHandlerKind.ACTOR_REQUEST)) {
            ZLinkConfigurationException error =
                    new ZLinkConfigurationException(
                            handler == null
                                    ? "actor packet handler is not registered: "
                                            + header.packetName()
                                    : "actor packet kind does not match handler kind: "
                                            + header.packetName());
            reportDispatchError(
                    DispatchFailureReport.of(
                                    ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                    isRequest
                                            ? ZLinkDispatchMessageKind.ACTOR_REQUEST
                                            : ZLinkDispatchMessageKind.ACTOR_SEND,
                                    ZLinkDispatchErrorReason.HANDLER_MISSING,
                                    isRequest
                                            ? ZLinkDispatchErrorAction.REPLY_ERROR
                                            : ZLinkDispatchErrorAction.DROP)
                            .packetName(header.packetName())
                            .spotId(local.joinedSpotId().orElse(null))
                            .actorId(actor.context().actorId())
                            .correlationId(
                                    header.requestSequence().map(Object::toString).orElse(null))
                            .error(error));
            return CompletableFuture.failedFuture(error);
        }
        if (!handler.actorType().isInstance(actor)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "actor packet handler target type does not match actor: "
                                    + actorRef.actorId()));
        }
        return dispatchLocalSessionActorPacket(
                handler,
                spotSurface,
                actor,
                payload,
                contentTypeFor(header.codec()),
                header.metadata(),
                receivedAt);
    }

    public void drainRoutedDispatchQueues() {
        if (closing) {
            return;
        }
        spotLifecycle.drainRoutedDispatchQueues();
    }

    private <T> CompletionStage<T> withCurrentOutbound(
            DefaultSpotOutbound outbound, Supplier<CompletionStage<T>> action) {
        CompletableFuture<T> result = new CompletableFuture<>();
        var flow = ZLinkFlowContext.current();
        try {
            outboundScope.run(
                    outbound,
                    () -> {
                        action.get()
                                .whenComplete(
                                        (value, error) ->
                                                ZLinkFlowContext.run(
                                                        flow,
                                                        () -> {
                                                            if (error != null) {
                                                                result.completeExceptionally(error);
                                                            } else {
                                                                result.complete(value);
                                                            }
                                                        }));
                        return null;
                    });
        } catch (RuntimeException ex) {
            result.completeExceptionally(ex);
        }
        return result;
    }

    private CompletionStage<Void> dispatchActorPacketToHandler(
            DefaultSpotOutbound outbound,
            SpotActorPacketHandlerRegistration handler,
            Object spotSurface,
            ZLinkActor actor,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            Message payload,
            ZLinkSpotRelocationReplyRoutes.LazyRegistration relocationReply) {
        try {
            return dispatchActorPacketToHandlerBody(
                    outbound,
                    handler,
                    spotSurface,
                    actor,
                    packetHeader,
                    headerPart,
                    payload,
                    relocationReply);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private CompletionStage<Void> dispatchActorPacketToHandlerBody(
            DefaultSpotOutbound outbound,
            SpotActorPacketHandlerRegistration handler,
            Object spotSurface,
            ZLinkActor actor,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            Message payload,
            ZLinkSpotRelocationReplyRoutes.LazyRegistration relocationReply) {
        var actorFlow = ZLinkFlowContext.current();
        boolean noBindRequest = isNoBindActorRequest(packetHeader, headerPart);
        boolean actorIsRequest = handler.kind() == ZLinkScannedHandlerKind.ACTOR_REQUEST;
        String actorPacketName = packetHeader.packetName();
        String actorId = actor.context().actorId();
        ZLinkDispatchMessageKind actorKind =
                actorIsRequest
                        ? ZLinkDispatchMessageKind.ACTOR_REQUEST
                        : ZLinkDispatchMessageKind.ACTOR_SEND;
        traceActorFlow(
                ZLinkMessageFlowOutcome.RECEIVED,
                actorKind,
                actorPacketName,
                packetHeader.requestSeq(),
                actorId);
        CompletionStage<Optional<Message>> stage =
                withCurrentOutbound(
                        outbound,
                        () -> {
                            CompletionStage<Optional<Message>> admitted =
                                    actorSessions.runPacketTurn(
                                            actor,
                                            headerPart,
                                            () -> {
                                                if (actorIsRequest) checkActorDeadline(headerPart);
                                                traceActorFlow(
                                                        ZLinkMessageFlowOutcome.ADMITTED,
                                                        actorKind,
                                                        actorPacketName,
                                                        packetHeader.requestSeq(),
                                                        actorId);
                                                traceActorFlow(
                                                        ZLinkMessageFlowOutcome.DISPATCHED,
                                                        actorKind,
                                                        actorPacketName,
                                                        packetHeader.requestSeq(),
                                                        actorId);
                                                return actorIsRequest
                                                        ? invokeActorRequestHandler(
                                                                handler,
                                                                spotSurface,
                                                                actor,
                                                                payload,
                                                                contentTypeFor(
                                                                        ZLinkStreamCodec.fromValue(
                                                                                packetHeader
                                                                                        .codec())),
                                                                packetHeader.metadata(),
                                                                headerPart.receivedAt())
                                                        : invokeActorSendHandler(
                                                                        handler,
                                                                        spotSurface,
                                                                        actor,
                                                                        payload,
                                                                        contentTypeFor(
                                                                                ZLinkStreamCodec
                                                                                        .fromValue(
                                                                                                packetHeader
                                                                                                        .codec())),
                                                                        packetHeader.metadata(),
                                                                        headerPart.receivedAt())
                                                                .thenApply(
                                                                        ignored ->
                                                                                Optional.empty());
                                            },
                                            relocationReply == null
                                                    ? headerPart::acceptedJournalRecord
                                                    : relocationReply::record,
                                            relocationReply == null
                                                    ? () -> {}
                                                    : relocationReply::releaseForRelocation);
                            return admitted;
                        });
        return stage.handle(
                        (reply, error) -> {
                            if (error != null) {
                                boolean remoteBoundRequest =
                                        actorIsRequest
                                                && isRemoteBoundActorRequest(
                                                        packetHeader, headerPart);
                                reportDispatchError(
                                        DispatchFailureReport.of(
                                                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                                        actorKind,
                                                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                                        actorIsRequest
                                                                ? ZLinkDispatchErrorAction
                                                                        .REPLY_ERROR
                                                                : ZLinkDispatchErrorAction.DROP)
                                                .packetName(actorPacketName)
                                                .actorId(actorId)
                                                .sourceRid(headerPart.sourceNodeRid())
                                                .correlationId(
                                                        packetHeader
                                                                .requestSeq()
                                                                .map(String::valueOf)
                                                                .orElse(null))
                                                .error(error));
                                if (!actorIsRequest) {
                                    return Optional.<ActorDispatchReply>empty();
                                }
                                if (remoteBoundRequest) {
                                    throw new CompletionException(unwrapCompletion(error));
                                }
                                return Optional.of(
                                        new ActorDispatchReply(
                                                ActorPacketFrames.encodeError(packetHeader, error),
                                                true));
                            }
                            return reply.map(message -> new ActorDispatchReply(message, false));
                        })
                .thenCompose(
                        reply -> {
                            if (reply.isEmpty()) {
                                return CompletableFuture.completedFuture(null);
                            }
                            byte[] frameBytes;
                            try (Message frame =
                                    reply.get().streamFrame()
                                            ? reply.get().message()
                                            : ActorPacketFrames.encodeReply(
                                                    packetHeader,
                                                    reply.get().message(),
                                                    ZLinkPacketNames.resolve(handler.replyType()),
                                                    streamCodecFor(handler.replyType()))) {
                                frameBytes = frame.toByteArray();
                            }
                            return sendActorReplyFrame(
                                    actor.context().meshName(),
                                    actorId,
                                    headerPart.actor(),
                                    headerPart.sourceNodeRid(),
                                    headerPart.sourceSessionRid(),
                                    headerPart.requestId(),
                                    headerPart.flags(),
                                    noBindRequest,
                                    frameBytes);
                        })
                .whenComplete(
                        (ignored, error) -> {
                            if (relocationReply != null) {
                                relocationReply.completeLocal();
                            }
                            ZLinkFlowContext.run(
                                    actorFlow,
                                    () -> {
                                        if (error == null) {
                                            ZLinkMessageFlowOutcome phase =
                                                    actorIsRequest
                                                            ? ZLinkMessageFlowOutcome.REPLIED
                                                            : ZLinkMessageFlowOutcome.COMPLETED;
                                            traceActorFlow(
                                                    phase,
                                                    actorKind,
                                                    actorPacketName,
                                                    packetHeader.requestSeq(),
                                                    actorId);
                                        }
                                    });
                        });
    }

    private CompletionStage<Void> deliverRelocatedActorReply(
            String meshName,
            String actorId,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            boolean noBindRequest,
            List<byte[]> parts) {
        if (parts.size() != 1) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "relocated Actor reply requires one payload part"));
        }
        return sendActorReplyFrame(
                meshName,
                actorId,
                actorRef,
                sourceNodeRid,
                sourceSessionRid,
                requestId,
                flags,
                noBindRequest,
                parts.getFirst());
    }

    /** Delivers an Actor request's error terminal on its original reply route. */
    private CompletionStage<Void> failActorReply(
            String meshName,
            String actorId,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            boolean noBindRequest,
            ZLinkFrameworkException error) {
        byte[] frameBytes;
        try (Message frame = ActorPacketFrames.encodeError(packetHeader, error)) {
            frameBytes = frame.toByteArray();
        }
        return sendActorReplyFrame(
                meshName,
                actorId,
                actorRef,
                sourceNodeRid,
                sourceSessionRid,
                requestId,
                flags,
                noBindRequest,
                frameBytes);
    }

    private CompletionStage<Void> sendActorReplyFrame(
            String meshName,
            String actorId,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            boolean noBindRequest,
            byte[] frameBytes) {
        ZLinkInternalSpotNode actorNode = nodeByRid(meshName, actorRef.nodeRid());
        if (noBindRequest) {
            try (Message frame = Message.from(frameBytes)) {
                actorNode.replyActorNoBind(
                        actorRef,
                        sourceNodeRid,
                        sourceSessionRid,
                        requestId,
                        flags,
                        List.of(frame));
            }
            return CompletableFuture.completedFuture(null);
        }
        return sendActorBoundSessionWithRetry(
                actorNode, actorRef, actorId, frameBytes, "Actor bound Session reply failed");
    }

    private ZLinkStreamCodec streamCodecFor(Class<?> payloadType) {
        return ZLinkCodecRegistration.streamCodecForDeclaredType(
                serializer, payloadType, ZLinkStreamCodec.JSON);
    }

    private String contentTypeFor(ZLinkStreamCodec codec) {
        if (codec == ZLinkStreamCodec.RAW) {
            return null;
        }
        return frameworkRegistration.codecs().contentTypeForReceivedStreamCodec(codec);
    }

    private CompletionStage<Void> invokeActorSendHandler(
            SpotActorPacketHandlerRegistration registration,
            Object spotSurface,
            ZLinkActor actor,
            Message payload,
            String contentType,
            Map<String, String> metadata,
            Instant receivedAt) {
        return admitApplicationJob(
                () ->
                        spotHandlerInvoker.invokeActorSend(
                                registration,
                                spotSurface,
                                actor,
                                payload,
                                contentType,
                                metadata,
                                receivedAt,
                                handlerType ->
                                        systems.zlink.framework.runtime.internal.handlers
                                                .ZLinkActorHandlerInstances.instance(
                                                actor, handlerType),
                                "failed to invoke Spot actor send handler"));
    }

    private CompletionStage<Optional<Message>> invokeActorRequestHandler(
            SpotActorPacketHandlerRegistration registration,
            Object spotSurface,
            ZLinkActor actor,
            Message payload,
            String contentType,
            Map<String, String> metadata,
            Instant receivedAt) {
        return admitApplicationJob(
                () ->
                        spotHandlerInvoker.invokeActorRequest(
                                registration,
                                spotSurface,
                                actor,
                                payload,
                                contentType,
                                metadata,
                                receivedAt,
                                handlerType ->
                                        systems.zlink.framework.runtime.internal.handlers
                                                .ZLinkActorHandlerInstances.instance(
                                                actor, handlerType),
                                "failed to invoke Spot actor request handler"));
    }

    /** Runs the target OnJoinedActor; the Join waits for it. */
    CompletionStage<Void> notifySpotActorJoined(Object spotSurface, ZLinkActor actor) {
        return notifySpotActorJoined(spotSurface, actor, null);
    }

    /** Runs the target OnJoinedActor; the Join waits for it. */
    @SuppressWarnings({"rawtypes", "unchecked"})
    CompletionStage<Void> notifySpotActorJoined(
            Object spotSurface, ZLinkActor actor, UUID relocationId) {
        if (spotSurface instanceof ZLinkSpot spot) {
            if (!(spot.context() instanceof DefaultSpotContext context))
                return spotContextUnavailable(spot);
            Supplier<CompletionStage<Void>> joined =
                    () -> context.runJoined(actor, relocationId, () -> spot.onJoinedActor(actor));
            return context.enqueueLifecycle(
                    () -> withCurrentOutbound(context.dispatchOutbound(), joined));
        }
        if (spotSurface instanceof ZLinkEntrySpot entrySpot) {
            // Entry OnJoinedActor runs as the Actor's own lifecycle turn, so an Entry Spot that
            // destroys the returning Actor does not wait for that Actor to go idle.
            return actorSessions
                    .runtime()
                    .invokeActorLifecycle(
                            actor,
                            () ->
                                    ZLinkHandlerStages.fromStageSupplier(
                                            () -> entrySpot.onJoinedActor(actor)));
        }
        return CompletableFuture.completedFuture(null);
    }

    private static CompletionStage<Void> spotContextUnavailable(ZLinkSpot<?> spot) {
        return CompletableFuture.failedFuture(
                new ZLinkConfigurationException(
                        "Spot activation context is unavailable: " + spot.getClass().getName()));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private CompletionStage<Void> notifySpotActorDisconnected(ZLinkActor actor) {
        Object spotSurface = localActorSpotSurface(actor);
        if (!(spotSurface instanceof ZLinkSpotActorMembershipLifecycle lifecycle)) {
            return CompletableFuture.completedFuture(null);
        }
        Supplier<CompletionStage<Void>> callback =
                () ->
                        ZLinkHandlerStages.fromStageSupplier(
                                () -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    return lifecycle.onDisconnectActor(actor);
                                });
        if (spotSurface instanceof ZLinkSpot<?> spot
                && spot.context() instanceof DefaultSpotContext context) {
            return withCurrentOutbound(context.dispatchOutbound(), callback);
        }
        if (spotSurface instanceof ZLinkEntrySpot<?> entry
                && entry.context() instanceof DefaultEntrySpotContext context) {
            // The Actor turn waits here for the callback, which runs on the Spot gate. The queued
            // callback takes over the job permit of that turn and returns it when it starts.
            return context.enqueueLifecycle(
                    () -> actorSessions.runtime().invokeActorLifecycle(actor, callback));
        }
        return callback.get();
    }

    /**
     * Delivers the source Spot OnLeaveActor to the surface resolved while the Actor was still its
     * member. The membership commit ends that membership before this one-way notice, which runs in
     * a lifecycle turn of the source Spot (membership §4.1).
     */
    CompletionStage<Void> notifySourceActorLeft(Object spotSurface, ZLinkActor actor) {
        return notifySourceActorLeft(spotSurface, actor, null);
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private CompletionStage<Void> notifySourceActorLeft(
            Object spotSurface, ZLinkActor actor, CompletionStage<Void> joined) {
        if (spotSurface instanceof ZLinkSpot spot) {
            if (!(spot.context() instanceof DefaultSpotContext context))
                return spotContextUnavailable(spot);
            Supplier<CompletionStage<Void>> callback =
                    () ->
                            withCurrentOutbound(
                                    context.dispatchOutbound(),
                                    () ->
                                            ZLinkHandlerStages.fromStageSupplier(
                                                    () -> spot.onLeaveActor(actor)));
            if (joined == null) return context.postLifecycle(callback);
            return context.postLifecycle(
                    () ->
                            ZLinkSerialExecutionQueue.yieldCurrent(joined)
                                    .thenCompose(ignored -> callback.get()));
        }
        if (spotSurface instanceof ZLinkEntrySpot entrySpot) {
            return entrySpotActivationFor(entrySpot.context().spotId())
                    .context
                    .postLifecycle(
                            () ->
                                    ZLinkHandlerStages.fromStageSupplier(
                                            () -> entrySpot.onLeaveActor(actor)));
        }
        return CompletableFuture.completedFuture(null);
    }

    private void submitSourceLeaveAfterLocalMove(
            ZLinkActor actor, Object sourceSurface, CompletionStage<Void> joined) {
        ZLinkHandlerStages.fromStageSupplier(
                        () -> notifySourceActorLeft(sourceSurface, actor, joined))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                String sourceSpotId =
                                        sourceSurface instanceof ZLinkSpot<?> source
                                                ? source.context().spotId()
                                                : ((ZLinkEntrySpot<?>) sourceSurface)
                                                        .context()
                                                        .spotId();
                                reportDispatchError(
                                        DispatchFailureReport.of(
                                                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                                                ZLinkDispatchMessageKind.CONTROL,
                                                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                                                ZLinkDispatchErrorAction.DROP)
                                                .spotId(sourceSpotId)
                                                .actorId(actor.context().actorId())
                                                .error(failure));
                            }
                        });
    }

    private CompletionStage<ZLinkActorCreateResponse> notifyEntrySpotActorCreated(
            RoutingId nodeRid,
            ZLinkActor actor,
            ZLinkMessage createRequest,
            Object createContext,
            long deadlineUnixMs) {
        return spotLifecycle.notifyEntrySpotActorCreated(
                nodeRid, actor, createRequest, createContext, deadlineUnixMs);
    }

    ZLinkSpot<?> spotFor(String spotId) {
        return spotLifecycle.spotFor(spotId);
    }

    String meshNameForSpot(String spotId) {
        ZLinkInstanceSpotActivation instance = instanceSpotActivations.get(spotId);
        if (instance != null) {
            return instance.context.meshName();
        }
        SpotActivation user = spotLifecycle.spotActivationFor(spotId);
        if (user != null) {
            return user.meshName();
        }
        EntrySpotActivation entry = spotLifecycle.entrySpotActivationFor(spotId);
        return entry == null ? null : entry.meshName();
    }

    Object spotSurfaceFor(String spotId) {
        return spotLifecycle.spotSurfaceFor(spotId);
    }

    EntrySpotActivation entrySpotActivationFor(String spotId) {
        return spotLifecycle.entrySpotActivationFor(spotId);
    }

    private void recordLocalMove(
            ZLinkActor actor, ZLinkBackendActorRef actorRef, String targetSpotId) {
        ZLinkInternalSpotNode node =
                routeMeshNodesByName.get(actor.context().meshName()).spotNode();
        long epoch = node.actorMembershipEpoch(actor.context().actorId());
        node.registerTransferredActor(
                actorRef,
                targetSpotId,
                epoch == Long.MAX_VALUE ? Long.MAX_VALUE : Math.max(1L, epoch + 1L));
    }

    /**
     * Moves an Actor of this node to another local Spot. Every same-node move, also the return to
     * the Entry Spot, has this order: admission, membership commit, target OnJoinedActor, one-way
     * source OnLeaveActor. The commit decides the result: when the node record or the target
     * callback fails after it, the failure is reported and the move stays accepted with its source
     * notice (membership §4). Without the commit there is no notice.
     */
    private CompletionStage<ZLinkSpotActorJoinResult> joinLocalActor(
            ZLinkActor actor,
            String targetSpotId,
            Message requestPart,
            String contentType,
            long deadlineNanos) {
        return joinLocalActor(actor, targetSpotId, requestPart, contentType, deadlineNanos, null);
    }

    private record Leave(
            String source,
            boolean joining,
            Supplier<UUID> joiningRelocationId,
            CompletableFuture<Void> committed) {}

    @SuppressWarnings({"rawtypes", "unchecked"})
    private CompletionStage<ZLinkSpotActorJoinResult> joinLocalActor(
            ZLinkActor actor,
            String targetSpotId,
            Message requestPart,
            String contentType,
            long deadlineNanos,
            Leave leave) {
        var resolvedTarget = spotLifecycle.actorJoinTarget(targetSpotId);
        SpotActivation targetActivation =
                resolvedTarget instanceof SpotActivation user ? user : null;
        EntrySpotActivation targetEntry =
                resolvedTarget instanceof EntrySpotActivation entry ? entry : null;
        Object targetSurface = resolvedTarget.spotSurface;
        // An Actor that is already there has no admission. The source of the move is read below.
        if (localActorSpotSurface(actor) == targetSurface) {
            return CompletableFuture.completedFuture(ZLinkSpotActorJoinResult.accept());
        }
        ZLinkMessage request =
                ZLinkReceivedPayload.fromEncoded(
                        ZLinkEncodedPayload.from(requestPart.toByteArray()),
                        serializerForSpot(),
                        contentType);
        ZLinkActorRuntime runtime = actorSessions.runtime();
        // An Actor has one move at a time; only the call that began it may fail it.
        AtomicBoolean moveBegun = new AtomicBoolean();
        Supplier<CompletionStage<ZLinkSpotActorJoinResult>> operation =
                () -> {
                    CompletionStage<ZLinkSpotActorJoinResult> admission;
                    if (targetSurface instanceof ZLinkSpot<?> target) {
                        admission =
                                runWithOutbound(
                                        targetActivation.context.dispatchOutbound(),
                                        () ->
                                                ZLinkHandlerStages.fromStageSupplier(
                                                        () ->
                                                                target.onActorJoin(
                                                                        actor.context().actorId(),
                                                                        request)));
                    } else {
                        admission =
                                CompletableFuture.completedFuture(
                                        ZLinkSpotActorJoinResult.accept());
                    }
                    return ZLinkSerialExecutionQueue.manageCurrent(admission)
                            .thenCompose(
                                    response -> {
                                        ZLinkSpotActorJoinResult result =
                                                response == null
                                                        ? ZLinkSpotActorJoinResult.reject()
                                                        : response;
                                        if (!result.accepted()) {
                                            return CompletableFuture.completedFuture(result);
                                        }
                                        if (leave == null || !leave.joining()) {
                                            runtime.beginLocalMove(actor);
                                            moveBegun.set(true);
                                        }
                                        Object sourceSurface = localActorSpotSurface(actor);
                                        if (sourceSurface == targetSurface) {
                                            return CompletableFuture.completedFuture(result);
                                        }
                                        if (leave != null
                                                && leave.source() != null
                                                && (!(sourceSurface instanceof ZLinkSpot<?> source)
                                                        || !source.context()
                                                                .spotId()
                                                                .equals(leave.source()))) {
                                            return CompletableFuture.failedFuture(
                                                    new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind.NOT_FOUND,
                                                            "Actor is not a member of this Spot"));
                                        }
                                        ZLinkBackendActorRef actorRef = runtime.currentRef(actor);
                                        CompletionStage<Void> commit;
                                        if (targetSurface instanceof ZLinkSpot<?> target) {
                                            commit =
                                                    runtime.commitJoinedLocation(
                                                                    actor,
                                                                    actorRef,
                                                                    targetSpotId,
                                                                    deadlineNanos)
                                                            .thenRun(
                                                                    () ->
                                                                            runtime
                                                                                    .markRelocatedActorJoined(
                                                                                            actor,
                                                                                            actorRef,
                                                                                            targetSpotId,
                                                                                            target));
                                        } else {
                                            var entry =
                                                    ((ZLinkEntrySpot<?>) targetSurface).context();
                                            commit =
                                                    runtime.commitEntryLocation(
                                                            actor,
                                                            entry.nodeRid(),
                                                            entry.spotId(),
                                                            routeMeshNodesByName
                                                                    .get(actor.context().meshName())
                                                                    .lifecycleGeneration(),
                                                            deadlineNanos,
                                                            leave == null
                                                                    ? null
                                                                    : leave.joiningRelocationId());
                                        }
                                        return ZLinkSerialExecutionQueue.yieldCurrent(commit)
                                                .thenCompose(
                                                        ignored ->
                                                                finishLocalMove(
                                                                        actor,
                                                                        actorRef,
                                                                        targetSpotId,
                                                                        targetSurface,
                                                                        sourceSurface,
                                                                        result,
                                                                        leave));
                                    });
                };
        CompletionStage<ZLinkSpotActorJoinResult> targetStage;
        if (targetSurface instanceof ZLinkSpot<?>) {
            targetStage = targetActivation.admitActorJoin(operation);
        } else {
            CompletableFuture<ZLinkSpotActorJoinResult> response = new CompletableFuture<>();
            targetStage =
                    targetEntry
                            .context
                            .enqueueDispatch(() -> operation.get().thenAccept(response::complete))
                            .thenCompose(ignored -> response);
        }
        return targetStage.whenComplete(
                (ignored, failure) -> {
                    if (!moveBegun.get()) return;
                    if (failure == null) runtime.completeRemoteMove(actor);
                    else runtime.failRemoteMove(actor, failure);
                });
    }

    private CompletionStage<ZLinkSpotActorJoinResult> finishLocalMove(
            ZLinkActor actor,
            ZLinkBackendActorRef actorRef,
            String targetSpotId,
            Object targetSurface,
            Object sourceSurface,
            ZLinkSpotActorJoinResult result,
            Leave leave) {
        // The Entry gate already owns this turn. Reserve the source callback
        // before waking a caller that may immediately close the source.
        var joined = leave == null ? null : new CompletableFuture<Void>();
        if (joined != null) submitSourceLeaveAfterLocalMove(actor, sourceSurface, joined);
        return ZLinkHandlerStages.fromStageSupplier(
                        () -> {
                            try {
                                recordLocalMove(actor, actorRef, targetSpotId);
                            } finally {
                                if (leave != null) leave.committed().complete(null);
                            }
                            return notifySpotActorJoined(targetSurface, actor);
                        })
                .handle(
                        (ignored, failure) -> {
                            try {
                                if (failure != null)
                                    reportSpotLifecycleFailure(targetSpotId, failure);
                            } finally {
                                if (joined != null) joined.complete(null);
                            }
                            if (joined == null)
                                submitSourceLeaveAfterLocalMove(actor, sourceSurface, null);
                            return result;
                        });
    }

    /**
     * Receives the canonical actorJoin(28) body after the raw service boundary has selected it over
     * the private transfer dialect. The Store-backed actor fence/type check remains owned by {@link
     * ZLinkActorSpotAdmission}; this adapter only restores the canonical payload and selects the
     * already-active target surface.
     */
    public CompletionStage<ZLinkSpotActorJoinResult> admitCanonicalActorJoin(
            ServiceWireV1.ActorJoin join, RoutingId sourcePeerRid, byte[] payload) {
        Objects.requireNonNull(join, "join");
        ZLinkActivationAdmission.Permit admission;
        try {
            admission =
                    membershipAdmissions.acquire(
                            "Inbound Actor join '" + join.getActor().getActorId() + "'");
        } catch (ZLinkFrameworkException refused) {
            return CompletableFuture.failedFuture(refused);
        }
        try {
            var target = join.getTargetSpot();
            RoutingId targetNode = RoutingId.from(target.getTargetNodeRid().toByteArray());
            String targetMeshName = meshNameForSpot(target.getSpotId());
            if (targetMeshName == null) {
                admission.close();
                return CompletableFuture.failedFuture(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "canonical actor Join target Mesh is not available"));
            }
            ZLinkInternalMeshNode targetMesh = routeMeshNodesByName.get(targetMeshName);
            boolean localTargetMesh =
                    targetMesh != null && targetNode.equals(targetMesh.routingId());
            if (!localTargetMesh) {
                admission.close();
                return CompletableFuture.failedFuture(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                "canonical actor Join target fence is not local"));
            }
            ZLinkActorSpotRoutePackets.TransferRequest request =
                    canonicalActorJoinRequest(join, sourcePeerRid, defaultRequestTimeout);
            CompletionStage<ZLinkSpotActorJoinResult> stage =
                    ZLinkHandlerStages.fromStageSupplier(
                            () -> {
                                var activation = spotLifecycle.actorJoinTarget(target.getSpotId());
                                if (activation.backendSpot.lifecycleGeneration()
                                                != target.getSpotObjectGeneration()
                                        || (join.getEntry()
                                                ? !(activation instanceof EntrySpotActivation)
                                                : !(activation instanceof SpotActivation))) {
                                    return CompletableFuture.failedFuture(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "canonical actor Join target fence is"
                                                            + " unavailable: "
                                                            + target.getSpotId()));
                                }
                                byte[] raw = payload == null ? new byte[0] : payload;
                                if (activation instanceof EntrySpotActivation entry) {
                                    return entry.admitCanonicalActorJoin(
                                            request, join, raw, admission);
                                }
                                return ((SpotActivation) activation)
                                        .admitCanonicalActorJoin(request, join, raw, admission);
                            });
            var result = new CompletableFuture<ZLinkSpotActorJoinResult>();
            stage.whenComplete(
                    (value, failure) -> {
                        admission.closeIfUntransferred();
                        if (failure == null) result.complete(value);
                        else result.completeExceptionally(failure);
                    });
            return result;
        } catch (RuntimeException | Error failure) {
            admission.close();
            throw failure;
        }
    }

    /**
     * Converts an admitted canonical Join into the reply payload ownership expected by the raw
     * service boundary. The transfer bookkeeping stays local; only the optional application reply
     * is carried after the canonical command-20 actorJoin tail.
     */
    public CompletionStage<ZLinkInternalMeshNode.CanonicalActorJoinResponse>
            admitCanonicalActorJoinForServiceWire(
                    ServiceWireV1.ActorJoin join, RoutingId sourcePeerRid, byte[] payload) {
        return admitCanonicalActorJoin(join, sourcePeerRid, payload)
                .thenApply(
                        result -> {
                            List<Message> reply =
                                    result.reply() == null
                                            ? List.of()
                                            : List.of(
                                                    ZLinkMessagePayloads.message(
                                                            result.reply(), serializerForSpot()));
                            return new ZLinkInternalMeshNode.CanonicalActorJoinResponse(
                                    result.accepted(), result.accepted() ? 1L : 0L, reply);
                        });
    }

    static ZLinkActorSpotRoutePackets.TransferRequest canonicalActorJoinRequest(
            ServiceWireV1.ActorJoin join, RoutingId sourcePeerRid, Duration timeout) {
        var actor = join.getActor();
        byte[] actorRid = actor.getTargetNodeRid().toByteArray();
        RoutingId actorNode = RoutingId.from(actorRid);
        UUID handoffId =
                ZLinkActorJoinRecoveryCodec.canonicalHandoffId(
                        actorRid,
                        actor.getActorId(),
                        actor.getActorObjectGeneration(),
                        actor.getTargetNodeGeneration(),
                        join.getCorrelation());
        return new ZLinkActorSpotRoutePackets.TransferRequest(
                ZLinkActorSpotRoutePackets.ADMISSION_PHASE,
                handoffId.toString(),
                timeout.toMillis(),
                actor.getActorId(),
                "",
                actorNode,
                actor.getActorObjectGeneration(),
                sourcePeerRid == null ? actorNode : sourcePeerRid,
                "canonical",
                "canonical",
                sourcePeerRid,
                null,
                null,
                0,
                false,
                0L,
                0L,
                0L,
                0L,
                0L,
                0L,
                new byte[0],
                actor.getTargetNodeGeneration(),
                actor.getExpectedAuthorityOwnerGeneration(),
                actor.getExpectedOwnerLeaseGeneration());
    }

    Object localActorSpotSurface(ZLinkActor actor) {
        return actorSessions.spotSurface(
                actor, this::spotSurfaceFor, spotLifecycle::firstEntrySpot);
    }

    private CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot> actorDispatchTargetFor(
            String actorId) {
        return dispatchSnapshot(
                actorSessions, actorId, this::spotSurfaceFor, spotLifecycle::firstEntrySpot);
    }

    static CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot> dispatchSnapshot(
            ZLinkActorSessionCoordinator sessions,
            String actorId,
            Function<String, Object> resolver,
            Supplier<Object> fallback) {
        return sessions.dispatchLocationAsync(actorId)
                .thenApply(
                        location -> {
                            if (location == null) {
                                return new ZLinkActorDispatchTarget.ActivationSnapshot(null, null);
                            }
                            Object surface = resolver.apply(location.spotId());
                            return new ZLinkActorDispatchTarget.ActivationSnapshot(
                                    dispatchTargetForSurface(
                                            surface == null ? fallback.get() : surface),
                                    location.incarnation());
                        });
    }

    private ZLinkActorDispatchTarget currentActorDispatchTarget(ZLinkActor actor) {
        return dispatchTargetForSurface(localActorSpotSurface(actor));
    }

    private static ZLinkActorDispatchTarget dispatchTargetForSurface(Object surface) {
        if (surface instanceof ZLinkSpot<?> spot
                && spot.context() instanceof DefaultSpotContext context) {
            return context.actorDispatchTarget();
        }
        if (surface instanceof ZLinkEntrySpot<?> entry
                && entry.context() instanceof DefaultEntrySpotContext context) {
            return context.actorDispatchTarget();
        }
        return null;
    }

    byte[] freezeActorTimerRelocationEnvelope(String actorId) {
        ZLinkActor actor =
                actorSessions
                        .localActor(actorId)
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Actor timer owner is unavailable: " + actorId));
        Object surface = localActorSpotSurface(actor);
        if (surface instanceof ZLinkSpot<?> spot
                && spot.context() instanceof DefaultSpotContext context) {
            return context.freezeActorTimerRelocationEnvelope(actorId);
        }
        if (surface instanceof ZLinkEntrySpot<?> entry
                && entry.context() instanceof DefaultEntrySpotContext context) {
            return context.freezeActorTimerRelocationEnvelope(actorId);
        }
        return ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of());
    }

    void resumeActorTimersAfterRelocationAbort(String actorId) {
        actorTimerContext(actorId, false)
                .ifPresent(
                        context -> {
                            if (context instanceof DefaultSpotContext spot) {
                                spot.resumeActorTimersAfterRelocationAbort(actorId);
                            } else {
                                ((DefaultEntrySpotContext) context)
                                        .resumeActorTimersAfterRelocationAbort(actorId);
                            }
                        });
    }

    void closeActorTimers(String actorId) {
        actorTimerContext(actorId, false)
                .ifPresent(
                        context -> {
                            if (context instanceof DefaultSpotContext spot) {
                                spot.closeActorTimers(actorId);
                            } else {
                                ((DefaultEntrySpotContext) context).closeActorTimers(actorId);
                            }
                        });
    }

    void stageEntryActorTimerRelocationEnvelope(
            String targetSpotId, String actorId, byte[] envelope) {
        ZLinkSpot<?> userSpot = spotFor(targetSpotId);
        if (userSpot != null && userSpot.context() instanceof DefaultSpotContext context) {
            context.stageActorTimerRelocationEnvelope(actorId, envelope);
            return;
        }
        EntrySpotActivation activation = entrySpotActivationFor(targetSpotId);
        if (activation == null) {
            throw new IllegalStateException(
                    "target Entry Spot timer owner is unavailable: " + targetSpotId);
        }
        activation.context.stageActorTimerRelocationEnvelope(actorId, envelope);
    }

    void publishEntryActorTimerRelocation(String targetSpotId, String actorId) {
        ZLinkSpot<?> userSpot = spotFor(targetSpotId);
        if (userSpot != null && userSpot.context() instanceof DefaultSpotContext context) {
            context.publishStagedActorTimerRelocation(actorId);
            return;
        }
        EntrySpotActivation activation = entrySpotActivationFor(targetSpotId);
        if (activation == null) {
            throw new IllegalStateException(
                    "target Entry Spot timer owner is unavailable: " + targetSpotId);
        }
        activation.context.publishStagedActorTimerRelocation(actorId);
    }

    void discardEntryActorTimerRelocation(String targetSpotId, String actorId) {
        ZLinkSpot<?> userSpot = spotFor(targetSpotId);
        if (userSpot != null && userSpot.context() instanceof DefaultSpotContext context) {
            context.closeActorTimers(actorId);
            return;
        }
        EntrySpotActivation activation = entrySpotActivationFor(targetSpotId);
        if (activation != null) {
            activation.context.closeActorTimers(actorId);
        }
    }

    private Optional<Object> actorTimerContext(String actorId, boolean required) {
        var location = actorSessions.dispatchLocation(actorId);
        if (location == null) {
            if (required) {
                throw new IllegalStateException("Actor timer owner is unavailable: " + actorId);
            }
            return Optional.empty();
        }
        Object surface = spotSurfaceFor(location.spotId());
        if (surface == null) surface = spotLifecycle.firstEntrySpot();
        if (surface instanceof ZLinkSpot<?> spot
                && spot.context() instanceof DefaultSpotContext context) {
            return Optional.of(context);
        }
        if (surface instanceof ZLinkEntrySpot<?> entry
                && entry.context() instanceof DefaultEntrySpotContext context) {
            return Optional.of(context);
        }
        if (required) {
            throw new IllegalStateException("Actor timer context is unavailable: " + actorId);
        }
        return Optional.empty();
    }

    private SpotActorPacketHandlerRegistration resolveActorPacketHandler(
            String packetName, Object spotSurface, ZLinkScannedHandlerKind kind) {
        SpotDispatchLine dispatchLine = SpotDispatchLine.from(spotSurface);
        if (dispatchLine == null) return null;
        List<SpotActorPacketHandlerRegistration> handlers =
                dispatchLine.handlerCatalog().actorPacketHandlers(packetName);
        if (handlers.isEmpty()) {
            return null;
        }
        Class<?> spotType = spotSurface == null ? null : spotSurface.getClass();
        SpotActorPacketHandlerRegistration fallback = null;
        for (SpotActorPacketHandlerRegistration handler : handlers) {
            if (handler.kind() != kind) {
                continue;
            }
            if (handler.spotType() == null) {
                if (fallback == null) {
                    fallback = handler;
                }
                continue;
            }
            if (spotType != null) {
                if (handler.spotType() == spotType) {
                    return handler;
                }
                continue;
            }
            if (fallback == null) {
                fallback = handler;
            }
        }
        return fallback;
    }

    private CompletionStage<Optional<LocalActorReply>> dispatchLocalSessionActorPacket(
            SpotActorPacketHandlerRegistration registration,
            Object spotSurface,
            ZLinkActor actor,
            Message payload,
            String contentType,
            Map<String, String> metadata,
            Instant receivedAt) {
        if (registration.kind() == ZLinkScannedHandlerKind.ACTOR_REQUEST) {
            return invokeLocalActorRequestHandler(
                    registration, spotSurface, actor, payload, contentType, metadata, receivedAt);
        }
        CompletionStage<Void> send =
                ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                invokeActorSendHandler(
                                        registration,
                                        spotSurface,
                                        actor,
                                        payload,
                                        contentType,
                                        metadata,
                                        receivedAt));
        if (dispatchErrors.errorsEnabled()) {
            var flow = ZLinkFlowContext.current();
            send =
                    send.whenComplete(
                            (ignored, failure) -> {
                                if (failure != null && dispatchErrors.errorsEnabled()) {
                                    ZLinkFlowContext.run(
                                            flow,
                                            () ->
                                                    reportDispatchError(
                                                            DispatchFailureReport.of(
                                                                            ZLinkDispatchErrorSurface
                                                                                    .SPOT_ACTOR,
                                                                            ZLinkDispatchMessageKind
                                                                                    .ACTOR_SEND,
                                                                            ZLinkDispatchErrorReason
                                                                                    .HANDLER_EXCEPTION,
                                                                            ZLinkDispatchErrorAction
                                                                                    .DROP)
                                                                    .packetName(
                                                                            registration
                                                                                    .packetName())
                                                                    .actorId(
                                                                            actor.context()
                                                                                    .actorId())
                                                                    .error(failure)));
                                }
                            });
        }
        return send.thenApply(ignored -> Optional.empty());
    }

    private CompletionStage<Optional<LocalActorReply>> invokeLocalActorRequestHandler(
            SpotActorPacketHandlerRegistration registration,
            Object spotSurface,
            ZLinkActor actor,
            Message payload,
            String contentType,
            Map<String, String> metadata,
            Instant receivedAt) {
        return admitApplicationJob(
                        () ->
                                spotHandlerInvoker.invokeActorRequest(
                                        registration,
                                        spotSurface,
                                        actor,
                                        payload,
                                        contentType,
                                        metadata,
                                        receivedAt,
                                        handlerType ->
                                                systems.zlink.framework.runtime.internal.handlers
                                                        .ZLinkActorHandlerInstances.instance(
                                                        actor, handlerType),
                                        "failed to invoke local session actor request handler"))
                .thenApply(
                        reply ->
                                reply.map(
                                        payloadReply ->
                                                new LocalActorReply(
                                                        payloadReply,
                                                        streamCodecFor(registration.replyType()))));
    }

    <T> CompletionStage<T> admitApplicationJob(Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(operation, "operation");
        if (systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.current()
                .isPresent()) {
            return operation.get();
        }
        return admitNewApplicationJob(operation);
    }

    CompletionStage<java.util.List<CompletableFuture<Void>>> admitActorRelocationPrefix(
            ZLinkActorSessionCoordinator actors,
            ZLinkActorRuntime.PreparedTransferredActor prepared,
            String targetSpotId,
            List<ZLinkQueuedWireRecord> records,
            java.util.function.BiFunction<
                            ZLinkQueuedWireRecord,
                            CompletableFuture<Void>,
                            java.util.function.Supplier<CompletionStage<Void>>>
                    replay) {
        Object surface = spotSurfaceFor(targetSpotId);
        ZLinkActorDispatchTarget target;
        if (surface instanceof ZLinkSpot<?> spot
                && spot.context() instanceof DefaultSpotContext context)
            target = context.actorDispatchTarget();
        else if (surface instanceof ZLinkEntrySpot<?> entry
                && entry.context() instanceof DefaultEntrySpotContext context)
            target = context.actorDispatchTarget();
        else
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "target execution Spot is unavailable: " + targetSpotId));
        return actors.admitRelocationPrefix(prepared, target, records, replay, applicationJobQueue);
    }

    <T> CompletionStage<T> admitNewApplicationJob(Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(operation, "operation");
        var acquisition =
                applicationJobQueue
                        .acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                        .toCompletableFuture();
        CompletableFuture<T> completion =
                new CompletableFuture<>() {
                    @Override
                    public boolean cancel(boolean mayInterruptIfRunning) {
                        return acquisition.cancel(mayInterruptIfRunning);
                    }
                };
        acquisition
                .thenCompose(permit -> publishApplicationJob(permit, operation))
                .whenComplete(
                        (value, failure) -> {
                            if (failure == null) completion.complete(value);
                            else completion.completeExceptionally(failure);
                        });
        return completion;
    }

    <T> CompletionStage<T> admitNewApplicationJob(
            SpotDispatchLine destination, Supplier<CompletionStage<T>> operation) {
        return admitNewApplicationJob(
                destination, ZLinkApplicationJobQueue.Origin.LOCAL, 0L, operation);
    }

    <T> CompletionStage<T> admitNewApplicationJob(
            SpotDispatchLine destination,
            ZLinkApplicationJobQueue.Origin origin,
            Supplier<CompletionStage<T>> operation) {
        return admitNewApplicationJob(destination, origin, 0L, operation);
    }

    <T> CompletionStage<T> admitNewApplicationJob(
            SpotDispatchLine destination,
            ZLinkApplicationJobQueue.Origin origin,
            long payloadBytes,
            Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(operation, "operation");
        try {
            ensureOwnerAdmissionOpen();
        } catch (ZLinkFrameworkException rejection) {
            return CompletableFuture.failedFuture(rejection);
        }
        return applicationJobQueue.acquireAndPublish(
                origin,
                payloadBytes,
                task ->
                        destination.enqueueInfrastructureDispatch(
                                () -> {
                                    task.run();
                                    return CompletableFuture.completedFuture(null);
                                }),
                permit ->
                        publishApplicationJob(
                                permit,
                                () -> {
                                    ensureOwnerAdmissionOpen();
                                    return operation.get();
                                }));
    }

    /**
     * Reuses a transferable ingress permit already carried in {@link
     * systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext} to avoid double
     * accounting; otherwise acquires a new permit for {@code origin}.
     */
    <T> CompletionStage<T> admitExistingOrNewApplicationJob(
            SpotDispatchLine destination,
            ZLinkApplicationJobQueue.Origin origin,
            long payloadBytes,
            Supplier<CompletionStage<T>> operation) {
        if (systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                .hasTransferableQueuedOwnership()) {
            var existing =
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .transferToQueuedJob();
            return runQueuedApplicationJob(
                    existing,
                    () -> {
                        ensureOwnerAdmissionOpen();
                        return operation.get();
                    });
        }
        return admitNewApplicationJob(destination, origin, payloadBytes, operation);
    }

    /**
     * Admits already-in-memory work (the 2nd..Nth of 1:N fanout, the record that activates an
     * Instance Spot) in this turn, without waiting, while still accounting in queued jobs, job
     * memory, and (when unpausable) {@code unpausableInUse}.
     */
    <T> CompletionStage<T> admitImmediateApplicationJob(
            SpotDispatchLine destination,
            ZLinkApplicationJobQueue.Origin origin,
            long payloadBytes,
            Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(operation, "operation");
        try {
            ensureOwnerAdmissionOpen();
        } catch (ZLinkFrameworkException rejection) {
            return CompletableFuture.failedFuture(rejection);
        }
        ZLinkApplicationJobQueue.Permit permit;
        try {
            permit = applicationJobQueue.acquireImmediate(origin);
        } catch (RuntimeException closed) {
            return CompletableFuture.failedFuture(closed);
        }
        permit.setPayloadBytes(payloadBytes);
        return publishApplicationJob(
                permit,
                () -> {
                    ensureOwnerAdmissionOpen();
                    return operation.get();
                });
    }

    private <T> CompletionStage<T> publishApplicationJob(
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue.Permit
                    permit,
            Supplier<CompletionStage<T>> operation) {
        try (var ignored =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.enter(
                        permit)) {
            return runQueuedApplicationJob(
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .transferToQueuedJob(),
                    operation);
        }
    }

    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue.Permit
            reserveApplicationJob() {
        return reserveApplicationJob(ZLinkApplicationJobQueue.Origin.REMOTE);
    }

    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue.Permit
            reserveApplicationJob(ZLinkApplicationJobQueue.Origin origin) {
        try {
            return applicationJobQueue.acquireBlocking(origin);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return null;
        } catch (java.util.concurrent.CancellationException closed) {
            return null;
        }
    }

    <T> CompletionStage<T> runQueuedApplicationJob(
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .QueuedOwnership
                    ownership,
            Supplier<CompletionStage<T>> operation) {
        CompletionStage<T> result;
        try (var ignored =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                        .enterQueued(ownership)) {
            result = Objects.requireNonNull(operation.get(), "application job result");
        } catch (RuntimeException | Error failure) {
            ownership.close();
            return CompletableFuture.failedFuture(failure);
        }
        // Close the ownership before callers observe completion; cancellation still reaches the
        // held operation directly.
        CompletableFuture<T> closed =
                systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                        .newCancellationFuture();
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                closed, result);
        result.whenComplete(
                (value, failure) -> {
                    ownership.close();
                    if (failure == null) closed.complete(value);
                    else closed.completeExceptionally(failure);
                });
        return closed;
    }

    private void attachRouteMeshSpotBridges(
            Map<String, ZLinkInternalSpotNode> routeBridgeNodesByName) {
        if (channels == null || routeMeshChannels.isEmpty() || routeBridgeNodesByName.isEmpty()) {
            return;
        }
        for (ChannelRegistration routeMeshChannel : routeMeshChannels) {
            ZLinkInternalSpotNode routeBridgeNode =
                    routeBridgeNodesByName.get(routeMeshChannel.name());
            if (routeBridgeNode == null && routeMeshChannel.routeRoutingId() != null) {
                for (ZLinkInternalSpotNode candidate : routeBridgeNodesByName.values()) {
                    if (routeMeshChannel.routeRoutingId().equals(candidate.routingId())) {
                        routeBridgeNode = candidate;
                        break;
                    }
                }
            }
            if (routeBridgeNode == null && routeBridgeNodesByName.size() == 1) {
                routeBridgeNode = routeBridgeNodesByName.values().iterator().next();
            }
            if (routeBridgeNode != null) {
                channels.attachSpotRouteBridgeToServer(routeMeshChannel.name(), routeBridgeNode);
            }
        }
    }

    boolean dispatchSpotRouteBridgePacket(ZLinkBackendReceived received) {
        return channels != null && channels.dispatchSpotRouteBridgePacket(received);
    }

    CompletionStage<Void> replyActorDispatchError(
            String meshName,
            SpotDispatchLine dispatchLine,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            String actorId,
            Throwable error) {
        return replyActorDispatchError(
                meshName, dispatchLine, packetHeader, headerPart, actorId, error, false);
    }

    private CompletionStage<Void> replyActorDispatchError(
            String meshName,
            SpotDispatchLine dispatchLine,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            String actorId,
            Throwable error,
            boolean actorTurnEntered) {
        if (isRemoteBoundActorRequest(packetHeader, headerPart)) {
            Throwable terminal = actorTurnEntered ? error : new ZLinkPreTurnRequestException(error);
            headerPart.close();
            return CompletableFuture.failedFuture(terminal);
        }
        return replyActorDispatch(
                meshName,
                dispatchLine,
                packetHeader,
                headerPart,
                actorId,
                () -> ActorPacketFrames.encodeError(packetHeader, error));
    }

    private boolean isRemoteBoundActorRequest(
            ActorPacketFrames.Header packetHeader, ZLinkBackendActorReceived headerPart) {
        return packetHeader.requestSeq().isPresent()
                && headerPart.requestId() != 0
                && headerPart.sourceSessionRid() != null
                && !headerPart.sourceNodeRid().equals(primaryNode.routingId())
                && !isNoBindActorRequest(packetHeader, headerPart);
    }

    /** A dropped disconnect notification still succeeds, with no body (binding §7). */
    void replyDroppedActorDisconnect(
            String meshName,
            SpotDispatchLine dispatchLine,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            String actorId) {
        replyActorDispatch(
                meshName,
                dispatchLine,
                packetHeader,
                headerPart,
                actorId,
                () -> {
                    try (Message payload = Message.from(new byte[0])) {
                        return ActorPacketFrames.encodeReply(
                                packetHeader,
                                payload,
                                packetHeader.packetName(),
                                ZLinkStreamCodec.RAW);
                    }
                });
    }

    private CompletionStage<Void> replyActorDispatch(
            String meshName,
            SpotDispatchLine dispatchLine,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            String actorId,
            Supplier<Message> reply) {
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        byte[] frameBytes;
        try (Message frame = reply.get()) {
            frameBytes = frame.toByteArray();
        } catch (RuntimeException ex) {
            headerPart.close();
            return CompletableFuture.failedFuture(ex);
        }
        return dispatchLine.enqueueDispatch(
                () ->
                        ZLinkHandlerStages.fromStageSupplier(
                                        () ->
                                                sendActorReplyFrame(
                                                        meshName,
                                                        actorId,
                                                        headerPart.actor(),
                                                        headerPart.sourceNodeRid(),
                                                        headerPart.sourceSessionRid(),
                                                        headerPart.requestId(),
                                                        headerPart.flags(),
                                                        isNoBindActorRequest(
                                                                packetHeader, headerPart),
                                                        frameBytes))
                                .whenComplete((ignored, sendError) -> headerPart.close()));
    }

    @Override
    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution(
            DefaultSpotContext context) {
        if (userSpotLocationRuntime == null) return null;
        return userSpotLocationRuntime.executionAsyncWithDetach(
                () ->
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                context.spotId()),
                context::steady,
                () -> false,
                () -> null,
                // Detach local and native registration first and signal completion without waiting
                // for member handlers, lane quiescence, or serials.closeAsync() (§5.1). Discard
                // local members both before and after awaitAllLanes so a late-committing Join is
                // not left behind on the discarded Spot.
                markDetached -> {
                    var current = spotLifecycle.spotActivationFor(context.spotId());
                    if (relocationDiscardedSpots != null
                            && current != null
                            && current.context == context
                            && !ZLinkSpotCloseCallAccess.relocated(context.serials.spotQueue)) {
                        recordSpotDiscard(current);
                    }
                    return ZLinkHandlerStages.completeAll(
                            List.of(
                                    () ->
                                            ZLinkHandlerStages.completeAll(
                                                            List.of(
                                                                    () ->
                                                                            actorAdmissions
                                                                                    .discardTargetJoins(
                                                                                            context
                                                                                                    .spot()),
                                                                    () ->
                                                                            spotLifecycle
                                                                                    .detachExecution(
                                                                                            context)))
                                                    .whenComplete(
                                                            (ignored, failure) ->
                                                                    markDetached.accept(failure)),
                                    () ->
                                            ZLinkHandlerStages.completeAll(
                                                    List.of(
                                                            context.serials::discardApplications,
                                                            () ->
                                                                    actorAdmissions
                                                                            .discardLocalMembers(
                                                                                    context.spot()),
                                                            () ->
                                                                    context.awaitAllLanes(
                                                                            ZLinkSerialExecutionQueue
                                                                                    .Quiescence
                                                                                    .ALL),
                                                            () ->
                                                                    actorAdmissions
                                                                            .discardLocalMembers(
                                                                                    context.spot()),
                                                            context::closeSerialsAsync))));
                });
    }

    @Override
    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution(
            DefaultInstanceSpotContext context) {
        if (userSpotLocationRuntime == null) return null;
        return userSpotLocationRuntime.executionAsyncWithDetach(
                () ->
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                context.spotId()),
                context.ownerQueue()::steady,
                () -> false,
                () -> null,
                markDetached -> {
                    var current = instanceSpotActivations.get(context.spotId());
                    if (relocationDiscardedSpots != null
                            && current != null
                            && current.context == context
                            && !ZLinkSpotCloseCallAccess.relocated(context.ownerQueue())) {
                        recordSpotDiscard(current);
                    }
                    context.sealTimerAdmission();
                    return context.ownerQueue()
                            .discardApplications()
                            .thenCompose(
                                    ignored ->
                                            ZLinkHandlerStages.completeAll(
                                                    List.of(
                                                            () -> {
                                                                ZLinkInstanceSpotActivation
                                                                        activation =
                                                                                instanceSpotActivations
                                                                                        .get(
                                                                                                context
                                                                                                        .spotId());
                                                                return (activation != null
                                                                                        && activation
                                                                                                        .context
                                                                                                == context
                                                                                ? detachInstanceSpotActivation(
                                                                                        activation)
                                                                                : context
                                                                                        .detachResourcesAsync())
                                                                        .whenComplete(
                                                                                (done, failure) ->
                                                                                        markDetached
                                                                                                .accept(
                                                                                                        failure));
                                                            },
                                                            () ->
                                                                    ZLinkHandlerStages.completeAll(
                                                                            List.of(
                                                                                    () ->
                                                                                            context.ownerQueue()
                                                                                                    .awaitQuiescence(
                                                                                                            ZLinkSerialExecutionQueue
                                                                                                                    .Quiescence
                                                                                                                    .APPLICATION),
                                                                                    context
                                                                                            ::finishDetachedCloseAsync)))));
                });
    }

    /** Before this host uses the record of a Spot whose creation ended here (§10). */
    private CompletionStage<Void> settleEndedSpotCreation(String spotId) {
        var key = systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(spotId);
        return userSpotLocationRuntime == null
                ? spotLocations.settleEndedCreation(key)
                : userSpotLocationRuntime.settleEndedCreation(key);
    }

    void rememberRecoveredSpot(
            systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot snapshot,
            String spotId) {
        var allocation = snapshot.allocation();
        ZLinkInternalMeshNode node = routeMeshNodesByName.get(allocation.descriptor().meshName());
        if (node != null)
            node.rememberSpotAuthority(
                    new ZLinkInternalMeshNode.SpotAuthorityRoute(
                            spotId,
                            snapshot.objectGeneration(),
                            allocation.descriptor().rid(),
                            allocation.descriptorLifecycleGeneration(),
                            snapshot.authorityOwnerGeneration(),
                            snapshot.ownerLeaseGeneration(),
                            snapshot.ownerId(),
                            allocation.descriptor().meshName(),
                            snapshot.storeVersion()));
    }

    /** Keeps the recovery record of a tracked object current after this host's own write. */
    CompletionStage<Void> recordAuthorityWrite(
            String key, Supplier<ZLinkAuthoritySnapshot> written) {
        return userSpotLocationRuntime == null
                ? CompletableFuture.completedFuture(null)
                : userSpotLocationRuntime.recordAuthorityWrite(key, written);
    }

    private CompletionStage<Void> recordInstanceClosing(
            ZLinkInstanceSpotActivation activation, String key, ZLinkAuthoritySnapshot closing) {
        activation.markSealedStoreVersion(closing.storeVersion());
        return recordAuthorityWrite(key, () -> closing);
    }

    @Override
    void ensureOwnerAdmissionOpen() {
        if (userSpotLocationRuntime != null) {
            userSpotLocationRuntime.ensureOwnerAdmissionOpen();
        }
    }

    @Override
    Executor serialExecutor() {
        return frameworkRegistration.serialExecutor();
    }

    @Override
    Executor infrastructureExecutor() {
        return infrastructureExecutor;
    }

    @Override
    DefaultSpotOutbound createContextOutbound(
            String meshName, ZLinkBackendSpot backendSpot, RoutingId nodeRid) {
        return createSpotOutbound(
                backendSpot, meshName, spotLocations.publisherChannelName(meshName));
    }

    @Override
    ZLinkSpotTimerRegistry createTimerRegistry(
            String spotId,
            ZLinkHandlerInstanceOwner handlers,
            ZLinkSpotTimerRegistry.Dispatch dispatch) {
        return new ZLinkSpotTimerRegistry(
                spotId,
                timerExecutor,
                handlers,
                suspendHandlerInvokers,
                primaryNodeSourceName,
                new ZLinkSpotTimerRegistry.Dispatch() {
                    @Override
                    public boolean paused() {
                        return dispatch.paused();
                    }

                    @Override
                    public CompletionStage<Void> enqueue(
                            String timerName, Supplier<CompletionStage<Void>> operation) {
                        return dispatch.enqueue(
                                timerName,
                                () -> {
                                    //  Spec 27 §4: a timer callback starts a new flow at every
                                    //  diagnostics level except Off.
                                    if (!flowCaptureEnabled()) {
                                        return operation.get();
                                    }
                                    ZLinkFlowContext.State timerFlow =
                                            ZLinkFlowContext.create(ZLinkFlowOrigin.TIMER);
                                    try (ZLinkFlowContext.Scope ignored =
                                            ZLinkFlowContext.enter(timerFlow)) {
                                        return operation.get();
                                    }
                                });
                    }
                },
                timerStateLaneFactory.get(),
                telemetryHost());
    }

    @Override
    ZLinkTelemetryOwner.Host telemetryHost() {
        return relocationFlow().telemetryHost();
    }

    @Override
    ZLinkHandlerInstanceOwner createHandlerInstances() {
        return new systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner(
                handlerFactory);
    }

    @Override
    CompletionStage<Void> destroyActorFromEntry(RoutingId nodeRid, ZLinkActor actor) {
        return actorAdmissions.destroyFromEntry(nodeRid, actor);
    }

    @Override
    CompletionStage<Void> leaveActor(
            ZLinkActor actor, String source, boolean joining, Supplier<UUID> joiningRelocationId) {
        if (actor == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("actor is required"));
        }
        ZLinkActivationAdmission.Permit admission;
        try {
            admission =
                    membershipAdmissions.acquire("Actor leave '" + actor.context().actorId() + "'");
        } catch (ZLinkFrameworkException refused) {
            return CompletableFuture.failedFuture(refused);
        }
        EntrySpotActivation entry =
                entrySpotActivationFor(
                        spotNodeForMesh(actor.context().meshName()).entrySpot().spotId());
        if (entry == null) {
            admission.close();
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "Entry Spot activation is not available for actor leave"));
        }
        try {
            // The Actor returns to the Entry Spot of this node through the same-node Join path,
            // also when it was created on another node.
            boolean insideJoin = joining && actorSessions.runtime().isMoving(actor);
            Leave leave =
                    new Leave(
                            source,
                            insideJoin,
                            insideJoin ? joiningRelocationId : null,
                            new CompletableFuture<>());
            try (Message request = Message.from(new byte[0]);
                    var ignored = ZLinkSuspendInvocationContext.enterApplicationExecution(null)) {
                var move =
                        joinLocalActor(
                                actor,
                                entry.context.spotId(),
                                request,
                                null,
                                System.nanoTime() + defaultRequestTimeout.toNanos(),
                                leave);
                if (insideJoin) actorSessions.runtime().retainJoinedLeave(actor, move);
                ZLinkActivationAdmission.releaseWhenDone(admission, move)
                        .whenComplete(
                                (result, failure) -> {
                                    if (failure != null)
                                        leave.committed().completeExceptionally(failure);
                                    else leave.committed().complete(null);
                                });
            }
            return ZLinkSerialExecutionQueue.yieldCurrent(leave.committed());
        } catch (RuntimeException ex) {
            admission.close();
            return CompletableFuture.failedFuture(ex);
        } catch (Error error) {
            admission.close();
            throw error;
        }
    }

    @Override
    CompletionStage<Boolean> closeInstanceSpot(String spotId, long objectGeneration) {
        ZLinkInstanceSpotActivation activation = instanceSpotActivations.get(spotId);
        if (activation != null && activation.context.objectGeneration() == objectGeneration) {
            return activation.closeExplicit();
        }
        var registration = retainedInstanceClose(spotId, objectGeneration);
        if (registration != null) {
            var joined = registration.getValue().coordinator().joinRunningClose();
            if (joined != null) return joined;
        }
        return requireUserSpotLocationStore()
                .read(
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                spotId),
                        () -> false)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthoritySnapshot snapshot) {
                                var authority = userSpotAuthorities.decode(snapshot.payload());
                                if (snapshot.objectGeneration() != objectGeneration
                                        || authority.isEmpty()
                                        || authority.get().state()
                                                != systems.zlink.framework.runtime.locations
                                                        .ZLinkServiceAuthorityPayloadCodec.State
                                                        .CLOSING) {
                                    closingCoordinators
                                            .entrySet()
                                            .removeIf(
                                                    entry ->
                                                            entry.getValue().commandFence() == null
                                                                    && entry.getKey()
                                                                            .spotId()
                                                                            .equals(spotId)
                                                                    && entry.getKey()
                                                                                    .objectGeneration()
                                                                            == objectGeneration
                                                                    && (snapshot.objectGeneration()
                                                                                    != objectGeneration
                                                                            || snapshot
                                                                                            .authorityOwnerGeneration()
                                                                                    != entry.getKey()
                                                                                            .ownerGeneration()
                                                                            || authority.isEmpty()
                                                                            || authority
                                                                                            .get()
                                                                                            .state()
                                                                                    != systems.zlink
                                                                                            .framework
                                                                                            .runtime
                                                                                            .locations
                                                                                            .ZLinkServiceAuthorityPayloadCodec
                                                                                            .State
                                                                                            .CLOSING));
                                    return CompletableFuture.completedFuture(false);
                                }
                                closingCoordinators
                                        .entrySet()
                                        .removeIf(
                                                entry ->
                                                        entry.getValue().commandFence() == null
                                                                && entry.getKey()
                                                                        .spotId()
                                                                        .equals(spotId)
                                                                && entry.getKey().objectGeneration()
                                                                        == objectGeneration
                                                                && entry.getKey().ownerGeneration()
                                                                        != snapshot
                                                                                .authorityOwnerGeneration());
                                ZLinkSpotCloseCoordinator retained =
                                        closingCoordinator(
                                                spotId,
                                                objectGeneration,
                                                snapshot.authorityOwnerGeneration());
                                return retained == null
                                        ? CompletableFuture.completedFuture(false)
                                        : resumeInstanceClose(
                                                new ClosingFence(
                                                        spotId,
                                                        objectGeneration,
                                                        snapshot.authorityOwnerGeneration()),
                                                retained);
                            }
                            if (read instanceof ZLinkAuthorityMissing) {
                                return registration != null
                                        ? resumeInstanceClose(
                                                registration.getKey(),
                                                registration.getValue().coordinator())
                                        : CompletableFuture.completedFuture(false);
                            }
                            return CompletableFuture.completedFuture(false);
                        });
    }

    private Map.Entry<ClosingFence, RetainedClose> retainedInstanceClose(
            String spotId, long objectGeneration) {
        var matching =
                closingCoordinators.entrySet().stream()
                        .filter(
                                entry ->
                                        entry.getValue().commandFence() == null
                                                && entry.getKey().spotId().equals(spotId)
                                                && entry.getKey().objectGeneration()
                                                        == objectGeneration)
                        .limit(2)
                        .toList();
        return matching.size() == 1 ? matching.getFirst() : null;
    }

    private CompletionStage<Boolean> resumeInstanceClose(
            ClosingFence fence, ZLinkSpotCloseCoordinator coordinator) {
        return coordinator
                .close()
                .whenComplete(
                        (closed, failure) -> {
                            if (coordinator.finished()) {
                                releaseClosingCoordinator(
                                        fence.spotId(),
                                        fence.objectGeneration(),
                                        fence.ownerGeneration(),
                                        coordinator);
                            }
                        });
    }

    void invalidateSpotRoute(String spotId) {
        var resolver = userSpotLocationResolvers;
        if (resolver != null) resolver.invalidateSpotRoute(spotId);
    }

    @Override
    void retainClosingCoordinator(
            String spotId,
            long objectGeneration,
            long ownerGeneration,
            ZLinkSpotCloseCoordinator coordinator) {
        retainClose(
                new ClosingFence(spotId, objectGeneration, ownerGeneration),
                new RetainedClose(coordinator, null, null, null));
    }

    RetainedClose retainUserClose(RetainedClose close, CompletableFuture<Boolean> registration) {
        var fence = close.commandFence();
        return retainClose(
                new ClosingFence(
                        fence.spotId(), fence.objectGeneration(), fence.authorityOwnerGeneration()),
                new RetainedClose(
                        close.coordinator(), fence, close.closingVersion(), registration));
    }

    private RetainedClose retainClose(ClosingFence fence, RetainedClose close) {
        return closingCoordinators.compute(
                fence,
                (key, previous) -> {
                    if (previous == null) return close;
                    boolean pending =
                            previous.registration() != null && !previous.registration().isDone();
                    if (!java.util.Objects.equals(previous.commandFence(), close.commandFence())
                            || (previous.coordinator() != close.coordinator()
                                    && (pending
                                            || previous.registration() == null
                                            || previous.coordinator().committed()))) {
                        throw new IllegalStateException(
                                "Close coordinator already owns this authority fence");
                    }
                    return pending || previous.equals(close) ? previous : close;
                });
    }

    ZLinkSpotCloseCoordinator closingCoordinator(
            String spotId, long objectGeneration, long ownerGeneration) {
        RetainedClose retained = retainedClose(spotId, objectGeneration, ownerGeneration);
        return retained != null && retained.commandFence() == null ? retained.coordinator() : null;
    }

    RetainedClose retainedClose(String spotId, long objectGeneration, long ownerGeneration) {
        return closingCoordinators.get(new ClosingFence(spotId, objectGeneration, ownerGeneration));
    }

    @Override
    void releaseClosingCoordinator(
            String spotId,
            long objectGeneration,
            long ownerGeneration,
            ZLinkSpotCloseCoordinator coordinator) {
        closingCoordinators.computeIfPresent(
                new ClosingFence(spotId, objectGeneration, ownerGeneration),
                (ignored, retained) -> retained.coordinator() == coordinator ? null : retained);
    }

    void releaseClosingCoordinator(RetainedClose close) {
        var fence = close.commandFence();
        closingCoordinators.remove(
                new ClosingFence(
                        fence.spotId(), fence.objectGeneration(), fence.authorityOwnerGeneration()),
                close);
    }

    void releaseClosingCoordinator(String spotId, ZLinkSpotCloseCoordinator coordinator) {
        closingCoordinators
                .entrySet()
                .removeIf(
                        entry ->
                                entry.getKey().spotId().equals(spotId)
                                        && entry.getValue().coordinator() == coordinator);
    }

    CompletionStage<Boolean> sealInstanceSpotAuthority(
            ZLinkInstanceSpotActivation activation, Runnable markCommitted) {
        var store = requireUserSpotLocationStore();
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        activation.context.spotId());
        return store.read(key, () -> false)
                .thenCompose(
                        read -> {
                            if (read
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkAuthorityMissing) {
                                return CompletableFuture.completedFuture(false);
                            }
                            if (!(read
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthoritySnapshot
                                            snapshot)) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var authority =
                                    userSpotAuthorities
                                            .decode(snapshot.payload())
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "invalid Instance Spot"
                                                                            + " authority"));
                            if (authority.instance().isEmpty()
                                    || !authority.spotId().equals(activation.context.spotId())
                                    || !authority.meshName().equals(activation.context.meshName())
                                    || !authority.nodeRid().equals(activation.context.nodeRid())
                                    || (activation.hasExpectedNodeGeneration()
                                            && authority.nodeGeneration()
                                                    != activation.expectedNodeGeneration())
                                    || snapshot.objectGeneration()
                                            != activation.context.objectGeneration()
                                    || !activation.authorityFenceMatches(
                                            snapshot.ownerId(),
                                            snapshot.ownerLeaseGeneration(),
                                            snapshot.authorityOwnerGeneration())
                                    || snapshot.allocation().state()
                                            != systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.allocation().objectKind()
                                            != systems.zlink.framework.locations
                                                    .ZLinkPlacementObjectKind.INSTANCE_SPOT) {
                                return CompletableFuture.completedFuture(false);
                            }
                            if (authority.state()
                                    == systems.zlink.framework.runtime.locations
                                            .ZLinkServiceAuthorityPayloadCodec.State.CLOSING) {
                                return recordInstanceClosing(activation, key, snapshot)
                                        .thenApply(ignored -> true);
                            }
                            if (authority.state()
                                    != systems.zlink.framework.runtime.locations
                                            .ZLinkServiceAuthorityPayloadCodec.State.READY) {
                                return CompletableFuture.completedFuture(false);
                            }
                            byte[] closing =
                                    userSpotAuthorities.encodeInstance(
                                            systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec.State
                                                    .CLOSING,
                                            authority.stableType(),
                                            authority.spotId(),
                                            snapshot.ownerId(),
                                            snapshot.ownerLeaseGeneration(),
                                            authority.meshName(),
                                            authority.nodeRid(),
                                            authority.nodeGeneration());
                            return store.compareExchange(
                                            key,
                                            new systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthorityExpectFound(
                                                    snapshot.storeVersion()),
                                            new systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthorityPut(closing),
                                            () -> false)
                                    .thenCompose(
                                            result -> {
                                                if (result
                                                        instanceof
                                                        systems.zlink.framework.runtime.internal
                                                                        .locations
                                                                        .ZLinkAuthorityStored
                                                                stored) {
                                                    return recordInstanceClosing(
                                                                    activation,
                                                                    key,
                                                                    stored.snapshot(key))
                                                            .thenApply(ignored -> true);
                                                }
                                                return CompletableFuture.completedFuture(false);
                                            })
                                    .exceptionallyCompose(
                                            failure ->
                                                    store.read(key, () -> false)
                                                            .handle(
                                                                    (current, readFailure) -> {
                                                                        if (readFailure != null) {
                                                                            throw new ZLinkSpotCloseCoordinator
                                                                                    .UncertainCommitFailure(
                                                                                    failure,
                                                                                    readFailure);
                                                                        }
                                                                        return current;
                                                                    })
                                                            .thenCompose(
                                                                    current -> {
                                                                        if (current
                                                                                        instanceof
                                                                                        ZLinkAuthoritySnapshot
                                                                                                committed
                                                                                && committed
                                                                                                .objectGeneration()
                                                                                        == activation
                                                                                                .context
                                                                                                .objectGeneration()
                                                                                && committed
                                                                                                .authorityOwnerGeneration()
                                                                                        == snapshot
                                                                                                .authorityOwnerGeneration()
                                                                                && java.util.Arrays
                                                                                        .equals(
                                                                                                committed
                                                                                                        .payload(),
                                                                                                closing)) {
                                                                            return recordInstanceClosing(
                                                                                            activation,
                                                                                            key,
                                                                                            committed)
                                                                                    .thenCompose(
                                                                                            ignored -> {
                                                                                                markCommitted
                                                                                                        .run();
                                                                                                return CompletableFuture
                                                                                                        .failedFuture(
                                                                                                                failure);
                                                                                            });
                                                                        }
                                                                        return CompletableFuture
                                                                                .failedFuture(
                                                                                        failure);
                                                                    }));
                        });
    }

    @Override
    CompletionStage<UncertainClosingOutcome> reconcileUncertainInstanceSpotClose(
            ZLinkInstanceSpotActivation activation,
            ZLinkSpotCloseCoordinator coordinator,
            CompletableFuture<Boolean> failedDecision) {
        var store = userSpotLocationRuntime == null ? null : requireUserSpotLocationStore();
        if (store == null) {
            return CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN);
        }
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        activation.context.spotId());
        java.util.function.Predicate<ZLinkAuthoritySnapshot> extraMatch =
                snapshot -> {
                    var authority = userSpotAuthorities.decode(snapshot.payload()).orElse(null);
                    return authority != null
                            && authority.instance().isPresent()
                            && authority.spotId().equals(activation.context.spotId())
                            && activation.authorityFenceMatches(
                                    snapshot.ownerId(),
                                    snapshot.ownerLeaseGeneration(),
                                    snapshot.authorityOwnerGeneration());
                };
        long nodeGeneration =
                activation.hasExpectedNodeGeneration() ? activation.expectedNodeGeneration() : 0L;
        return ZLinkRelocationClosingRace.resolveUncertainClosing(
                        () -> store.read(key, () -> false),
                        current ->
                                ZLinkRelocationClosingRace.isClosingOrMissing(
                                        systems.zlink.framework.locations.ZLinkPlacementObjectKind
                                                .INSTANCE_SPOT,
                                        activation.context.spotId(),
                                        activation.context.objectGeneration(),
                                        activation.context.meshName(),
                                        activation.context.nodeRid(),
                                        nodeGeneration,
                                        false,
                                        extraMatch,
                                        current),
                        current ->
                                ZLinkRelocationClosingRace.isReadySameIncarnation(
                                        systems.zlink.framework.locations.ZLinkPlacementObjectKind
                                                .INSTANCE_SPOT,
                                        activation.context.spotId(),
                                        activation.context.objectGeneration(),
                                        activation.context.meshName(),
                                        activation.context.nodeRid(),
                                        nodeGeneration,
                                        extraMatch,
                                        current))
                .thenCompose(
                        resolution -> {
                            switch (resolution.outcome()) {
                                case CLOSING -> {
                                    if (coordinator.isDiscarded()) {
                                        return CompletableFuture.completedFuture(
                                                UncertainClosingOutcome.STILL_UNCERTAIN);
                                    }
                                    return recordInstanceClosing(
                                                    activation, key, resolution.snapshot())
                                            .thenApply(
                                                    ignored -> {
                                                        if (!coordinator.markCommitted()) {
                                                            return UncertainClosingOutcome
                                                                    .STILL_UNCERTAIN;
                                                        }
                                                        activation.resumeCommittedClose(
                                                                coordinator);
                                                        return systems.zlink.framework.runtime
                                                                .internal.relocation
                                                                .ZLinkRelocationClosingRace
                                                                .UncertainClosingOutcome.CLOSING;
                                                    });
                                }
                                case READY -> {
                                    if (coordinator.clearUncertainDecision(failedDecision)) {
                                        activation.releaseUncommittedCloseIfIdle(coordinator);
                                    }
                                    return CompletableFuture.completedFuture(
                                            UncertainClosingOutcome.READY);
                                }
                                case STILL_UNCERTAIN -> {
                                    return CompletableFuture.completedFuture(
                                            UncertainClosingOutcome.STILL_UNCERTAIN);
                                }
                            }
                            throw new IllegalStateException();
                        });
    }

    @Override
    CompletionStage<Boolean> completeInstanceSpotClose(ZLinkInstanceSpotActivation activation) {
        return activation
                .context
                .ownerQueue()
                .retainsPendingOrSealClosingAdmission()
                .thenCompose(hasIntent -> completeInstanceSpotClose(activation, hasIntent));
    }

    private CompletionStage<Boolean> completeInstanceSpotClose(
            ZLinkInstanceSpotActivation activation, boolean hasIntent) {
        ZLinkActivationAdmission.Permit reincarnation = null;
        if (hasIntent && instanceCloseReleaseFailure() == null) {
            try {
                reincarnation =
                        instanceReincarnations.acquire(
                                "Instance Spot '" + activation.context.spotId() + "'");
            } catch (ZLinkFrameworkException relocationStarted) {
                // The retained requests end like those of a Close during relocation.
            }
        }
        if (reincarnation == null) {
            return releaseInstanceSpotAuthority(activation)
                    .thenApply(
                            released -> {
                                if (released) retireReleasedInstanceSpot(activation);
                                return released;
                            });
        }
        var admitted = reincarnation;
        CompletionStage<Boolean> stage;
        try {
            stage = reincarnateClosedInstanceSpot(activation);
        } catch (RuntimeException | Error failure) {
            admitted.close();
            throw failure;
        }
        return ZLinkActivationAdmission.releaseWhenDone(admitted, stage);
    }

    private CompletionStage<Boolean> reincarnateClosedInstanceSpot(
            ZLinkInstanceSpotActivation activation) {
        var store = requireUserSpotLocationStore();
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        activation.context.spotId());
        return systems.zlink.framework.execution.ZLinkSerialExecutionQueue.yieldCurrent(
                        store.read(key, () -> false))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || !snapshot.storeVersion()
                                            .equals(activation.sealedStoreVersion())) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var authority =
                                    userSpotAuthorities.decode(snapshot.payload()).orElseThrow();
                            var factory =
                                    frameworkRegistration.meshNodes().stream()
                                            .filter(
                                                    node ->
                                                            node.meshName()
                                                                    .equals(authority.meshName()))
                                            .map(
                                                    node ->
                                                            node.relocatableInstanceSpotFactories()
                                                                    .get(authority.stableType()))
                                            .filter(Objects::nonNull)
                                            .findFirst()
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "Instance Spot factory is not"
                                                                            + " registered"));
                            if (instanceCloseReleaseFailure() != null) {
                                return releaseInstanceSpotAuthority(activation)
                                        .thenApply(
                                                released -> {
                                                    if (released)
                                                        retireReleasedInstanceSpot(activation);
                                                    return released;
                                                });
                            }
                            byte[] creating =
                                    userSpotAuthorities.encodeInstance(
                                            systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec.State
                                                    .CREATING,
                                            authority.stableType(),
                                            authority.spotId(),
                                            snapshot.ownerId(),
                                            snapshot.ownerLeaseGeneration(),
                                            authority.meshName(),
                                            authority.nodeRid(),
                                            authority.nodeGeneration());
                            return systems.zlink.framework.execution.ZLinkSerialExecutionQueue
                                    .yieldCurrent(
                                            store.compareExchange(
                                                    key,
                                                    new systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkAuthorityExpectFound(
                                                            snapshot.storeVersion()),
                                                    systems.zlink.framework.runtime.internal
                                                            .locations.ZLinkAuthorityMutation
                                                            .reincarnate(creating),
                                                    () -> false))
                                    .thenCompose(
                                            write -> {
                                                if (!(write
                                                        instanceof
                                                        systems.zlink.framework.runtime.internal
                                                                        .locations
                                                                        .ZLinkAuthorityStored
                                                                reincarnated)) {
                                                    return CompletableFuture.completedFuture(false);
                                                }
                                                var route =
                                                        new systems.zlink.framework.runtime.internal
                                                                .service.ZLinkServiceM6BWireCodec
                                                                .InstanceRouteFence(
                                                                authority.nodeRid(),
                                                                authority.nodeGeneration(),
                                                                authority.spotId(),
                                                                reincarnated.objectGeneration(),
                                                                reincarnated.ownerId(),
                                                                reincarnated
                                                                        .authorityOwnerGeneration(),
                                                                reincarnated.ownerLeaseGeneration(),
                                                                reincarnated.storeVersion());
                                                var mesh =
                                                        routeMeshNodesByName.get(
                                                                authority.meshName());
                                                return CompletableFuture.completedFuture(
                                                                (Void) null)
                                                        .thenCompose(
                                                                ignored -> {
                                                                    mesh.registerInstanceIntent(
                                                                            authority.stableType(),
                                                                            route);
                                                                    ZLinkBackendSpot backend =
                                                                            nodeByRid(
                                                                                            authority
                                                                                                    .meshName(),
                                                                                            authority
                                                                                                    .nodeRid())
                                                                                    .createSpot(
                                                                                            authority
                                                                                                    .spotId(),
                                                                                            reincarnated
                                                                                                    .objectGeneration());
                                                                    CompletionStage<
                                                                                    ZLinkInstanceSpotActivation>
                                                                            initialized;
                                                                    try {
                                                                        initialized =
                                                                                activationFactory
                                                                                        .activateInstance(
                                                                                                authority
                                                                                                        .meshName(),
                                                                                                authority
                                                                                                        .nodeRid(),
                                                                                                factory
                                                                                                        .spotType(),
                                                                                                backend,
                                                                                                activation
                                                                                                        .context
                                                                                                        .ownerQueue());
                                                                    } catch (RuntimeException
                                                                            | Error failure) {
                                                                        backend.close();
                                                                        return CompletableFuture
                                                                                .failedFuture(
                                                                                        failure);
                                                                    }
                                                                    return initialized.thenCompose(
                                                                            fresh -> {
                                                                                byte[] ready =
                                                                                        userSpotAuthorities
                                                                                                .encodeInstance(
                                                                                                        systems
                                                                                                                .zlink
                                                                                                                .framework
                                                                                                                .runtime
                                                                                                                .locations
                                                                                                                .ZLinkServiceAuthorityPayloadCodec
                                                                                                                .State
                                                                                                                .READY,
                                                                                                        authority
                                                                                                                .stableType(),
                                                                                                        authority
                                                                                                                .spotId(),
                                                                                                        reincarnated
                                                                                                                .ownerId(),
                                                                                                        reincarnated
                                                                                                                .ownerLeaseGeneration(),
                                                                                                        authority
                                                                                                                .meshName(),
                                                                                                        authority
                                                                                                                .nodeRid(),
                                                                                                        authority
                                                                                                                .nodeGeneration());
                                                                                return systems.zlink
                                                                                        .framework
                                                                                        .execution
                                                                                        .ZLinkSerialExecutionQueue
                                                                                        .yieldCurrent(
                                                                                                store
                                                                                                        .compareExchange(
                                                                                                                key,
                                                                                                                new systems
                                                                                                                        .zlink
                                                                                                                        .framework
                                                                                                                        .runtime
                                                                                                                        .internal
                                                                                                                        .locations
                                                                                                                        .ZLinkAuthorityExpectFound(
                                                                                                                        reincarnated
                                                                                                                                .storeVersion()),
                                                                                                                new systems
                                                                                                                        .zlink
                                                                                                                        .framework
                                                                                                                        .runtime
                                                                                                                        .internal
                                                                                                                        .locations
                                                                                                                        .ZLinkAuthorityPut(
                                                                                                                        ready),
                                                                                                                () ->
                                                                                                                        false))
                                                                                        .thenApply(
                                                                                                published -> {
                                                                                                    if (!(published
                                                                                                            instanceof
                                                                                                            systems
                                                                                                                            .zlink
                                                                                                                            .framework
                                                                                                                            .runtime
                                                                                                                            .internal
                                                                                                                            .locations
                                                                                                                            .ZLinkAuthorityStored
                                                                                                                    stored)) {
                                                                                                        throw new IllegalStateException(
                                                                                                                "Instance"
                                                                                                                        + " Spot"
                                                                                                                        + " Reincarnate"
                                                                                                                        + " Ready"
                                                                                                                        + " fence"
                                                                                                                        + " changed");
                                                                                                    }
                                                                                                    var
                                                                                                            publishedRoute =
                                                                                                                    new systems
                                                                                                                            .zlink
                                                                                                                            .framework
                                                                                                                            .runtime
                                                                                                                            .internal
                                                                                                                            .service
                                                                                                                            .ZLinkServiceM6BWireCodec
                                                                                                                            .InstanceRouteFence(
                                                                                                                            authority
                                                                                                                                    .nodeRid(),
                                                                                                                            authority
                                                                                                                                    .nodeGeneration(),
                                                                                                                            authority
                                                                                                                                    .spotId(),
                                                                                                                            stored
                                                                                                                                    .objectGeneration(),
                                                                                                                            stored
                                                                                                                                    .ownerId(),
                                                                                                                            stored
                                                                                                                                    .authorityOwnerGeneration(),
                                                                                                                            stored
                                                                                                                                    .ownerLeaseGeneration(),
                                                                                                                            stored
                                                                                                                                    .storeVersion());
                                                                                                    fresh
                                                                                                            .setAuthorityFence(
                                                                                                                    publishedRoute);
                                                                                                    instanceSpotActivations
                                                                                                            .put(
                                                                                                                    authority
                                                                                                                            .spotId(),
                                                                                                                    fresh);
                                                                                                    mesh
                                                                                                            .registerInstanceIntent(
                                                                                                                    authority
                                                                                                                            .stableType(),
                                                                                                                    publishedRoute);
                                                                                                    fresh
                                                                                                            .startIdleEviction(
                                                                                                                    instanceSpotIdleTimeouts
                                                                                                                            .getOrDefault(
                                                                                                                                    authority
                                                                                                                                            .meshName(),
                                                                                                                                    Duration
                                                                                                                                            .ZERO));
                                                                                                    return true;
                                                                                                })
                                                                                        .exceptionallyCompose(
                                                                                                failure ->
                                                                                                        SpotActivationBase
                                                                                                                .finishCleanup(
                                                                                                                        failure,
                                                                                                                        systems
                                                                                                                                .zlink
                                                                                                                                .framework
                                                                                                                                .execution
                                                                                                                                .ZLinkSerialExecutionQueue
                                                                                                                                .yieldCurrent(
                                                                                                                                        fresh
                                                                                                                                                .closeResourcesAsync()))
                                                                                                                .thenApply(
                                                                                                                        done ->
                                                                                                                                false));
                                                                            });
                                                                })
                                                        .exceptionallyCompose(
                                                                failure ->
                                                                        SpotActivationBase
                                                                                .finishCleanup(
                                                                                        failure,
                                                                                        systems
                                                                                                .zlink
                                                                                                .framework
                                                                                                .execution
                                                                                                .ZLinkSerialExecutionQueue
                                                                                                .yieldCurrent(
                                                                                                        store
                                                                                                                .read(
                                                                                                                        key,
                                                                                                                        () ->
                                                                                                                                false))
                                                                                                .thenCompose(
                                                                                                        current -> {
                                                                                                            if (!(current
                                                                                                                            instanceof
                                                                                                                            ZLinkAuthoritySnapshot
                                                                                                                                    failedGeneration)
                                                                                                                    || failedGeneration
                                                                                                                                    .objectGeneration()
                                                                                                                            != reincarnated
                                                                                                                                    .objectGeneration()
                                                                                                                    || failedGeneration
                                                                                                                                    .authorityOwnerGeneration()
                                                                                                                            != reincarnated
                                                                                                                                    .authorityOwnerGeneration()
                                                                                                                    || !failedGeneration
                                                                                                                            .ownerId()
                                                                                                                            .equals(
                                                                                                                                    reincarnated
                                                                                                                                            .ownerId())
                                                                                                                    || failedGeneration
                                                                                                                                    .ownerLeaseGeneration()
                                                                                                                            != reincarnated
                                                                                                                                    .ownerLeaseGeneration()) {
                                                                                                                return CompletableFuture
                                                                                                                        .failedFuture(
                                                                                                                                new IllegalStateException(
                                                                                                                                        "Instance"
                                                                                                                                                + " Spot"
                                                                                                                                                + " Reincarnate"
                                                                                                                                                + " failure"
                                                                                                                                                + " cleanup"
                                                                                                                                                + " fence"
                                                                                                                                                + " changed"));
                                                                                                            }
                                                                                                            var
                                                                                                                    currentActivation =
                                                                                                                            instanceSpotActivations
                                                                                                                                    .get(
                                                                                                                                            authority
                                                                                                                                                    .spotId());
                                                                                                            if (currentActivation
                                                                                                                            == activation
                                                                                                                    || (currentActivation
                                                                                                                                    != null
                                                                                                                            && currentActivation
                                                                                                                                            .context
                                                                                                                                            .objectGeneration()
                                                                                                                                    == reincarnated
                                                                                                                                            .objectGeneration())) {
                                                                                                                instanceSpotActivations
                                                                                                                        .remove(
                                                                                                                                authority
                                                                                                                                        .spotId(),
                                                                                                                                currentActivation);
                                                                                                            }
                                                                                                            mesh
                                                                                                                    .forgetInstanceIntent(
                                                                                                                            new systems
                                                                                                                                    .zlink
                                                                                                                                    .framework
                                                                                                                                    .runtime
                                                                                                                                    .internal
                                                                                                                                    .service
                                                                                                                                    .ZLinkServiceM6BWireCodec
                                                                                                                                    .InstanceRouteFence(
                                                                                                                                    authority
                                                                                                                                            .nodeRid(),
                                                                                                                                    authority
                                                                                                                                            .nodeGeneration(),
                                                                                                                                    authority
                                                                                                                                            .spotId(),
                                                                                                                                    failedGeneration
                                                                                                                                            .objectGeneration(),
                                                                                                                                    failedGeneration
                                                                                                                                            .ownerId(),
                                                                                                                                    failedGeneration
                                                                                                                                            .authorityOwnerGeneration(),
                                                                                                                                    failedGeneration
                                                                                                                                            .ownerLeaseGeneration(),
                                                                                                                                    failedGeneration
                                                                                                                                            .storeVersion()));
                                                                                                            return systems
                                                                                                                    .zlink
                                                                                                                    .framework
                                                                                                                    .execution
                                                                                                                    .ZLinkSerialExecutionQueue
                                                                                                                    .yieldCurrent(
                                                                                                                            store
                                                                                                                                    .compareExchange(
                                                                                                                                            key,
                                                                                                                                            new systems
                                                                                                                                                    .zlink
                                                                                                                                                    .framework
                                                                                                                                                    .runtime
                                                                                                                                                    .internal
                                                                                                                                                    .locations
                                                                                                                                                    .ZLinkAuthorityExpectFound(
                                                                                                                                                    failedGeneration
                                                                                                                                                            .storeVersion()),
                                                                                                                                            new systems
                                                                                                                                                    .zlink
                                                                                                                                                    .framework
                                                                                                                                                    .runtime
                                                                                                                                                    .internal
                                                                                                                                                    .locations
                                                                                                                                                    .ZLinkAuthorityDelete(),
                                                                                                                                            () ->
                                                                                                                                                    false))
                                                                                                                    .thenApply(
                                                                                                                            deleted -> {
                                                                                                                                if (!(deleted
                                                                                                                                        instanceof
                                                                                                                                        systems
                                                                                                                                                .zlink
                                                                                                                                                .framework
                                                                                                                                                .runtime
                                                                                                                                                .internal
                                                                                                                                                .locations
                                                                                                                                                .ZLinkAuthorityDeleted)) {
                                                                                                                                    throw new IllegalStateException(
                                                                                                                                            "Instance"
                                                                                                                                                    + " Spot"
                                                                                                                                                    + " Reincarnate"
                                                                                                                                                    + " failure"
                                                                                                                                                    + " Delete"
                                                                                                                                                    + " fence"
                                                                                                                                                    + " changed");
                                                                                                                                }
                                                                                                                                return false;
                                                                                                                            });
                                                                                                        })));
                                            });
                        });
    }

    CompletionStage<Void> dispatchQueuedInstanceMessage(
            ZLinkInstanceSpotActivation previous,
            ZLinkBackendReceived received,
            ZLinkFlowContext.State inboundFlow) {
        ZLinkInstanceSpotActivation fresh = instanceSpotActivations.get(previous.context.spotId());
        if (fresh == null) {
            ZLinkFrameworkErrorKind releaseFailure =
                    received.activationMessage().isPresent() ? instanceCloseReleaseFailure() : null;
            ZLinkFrameworkException failure =
                    ZLinkFrameworkErrorOrigin.closedSpot(
                            releaseFailure == null
                                    ? ZLinkFrameworkErrorKind.NOT_FOUND
                                    : releaseFailure);
            received.close();
            return CompletableFuture.failedFuture(failure);
        }
        return fresh.replayMessage(received, inboundFlow);
    }

    private ZLinkFrameworkErrorKind instanceCloseReleaseFailure() {
        return ZLinkActivationAdmission.closedKind(
                instanceReincarnations.isShuttingDown() || draining || closing, relocating);
    }

    void retireInstanceSpotActivation(ZLinkInstanceSpotActivation activation) {
        String spotId = activation.context.spotId();
        if (instanceSpotActivations.get(spotId) != activation) {
            throw new IllegalStateException("Instance Spot changed during Close cleanup");
        }
    }

    private void recordInstanceCount(ZLinkInstanceSpotActivation activation, long delta) {
        spotLifecycle.recordSpotCount(
                activation.context.meshName(), ZLinkRuntimeMetrics.SpotKind.INSTANCE, delta);
    }

    private static void recordInstanceConflict(
            ZLinkInstanceActivationRequest envelope, String reason) {
        ZLinkRuntimeMetrics.increment(
                ZLinkRuntimeMetrics.Metric.INSTANCE_SPOT_CLAIM_CONFLICTS.metricName(),
                Map.of(
                        ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                        envelope.targetMeshName(),
                        ZLinkRuntimeMetrics.Tag.INSTANCE_SPOT_TYPE.wire(),
                        envelope.stableType(),
                        ZLinkRuntimeMetrics.Tag.REASON.wire(),
                        reason));
    }

    private void retireReleasedInstanceSpot(ZLinkInstanceSpotActivation activation) {
        if (instanceSpotActivations.remove(activation.context.spotId(), activation)) {
            recordInstanceCount(activation, -1);
            signalCountChanged();
        }
        ZLinkInternalMeshNode routeNode = routeMeshNodesByName.get(activation.context.meshName());
        if (routeNode != null) {
            routeNode.forgetInstanceIntent(activation.authorityRouteFence());
        }
    }

    private void removeInstanceSpotActivation(ZLinkInstanceSpotActivation activation) {
        if (instanceSpotActivations.remove(activation.context.spotId(), activation)) {
            recordInstanceCount(activation, -1);
            signalCountChanged();
        }
        activation.discardCloseCoordinator();
    }

    CompletionStage<Void> detachInstanceSpotActivation(ZLinkInstanceSpotActivation activation) {
        removeInstanceSpotActivation(activation);
        return activation
                .detachResourcesAsync()
                .whenComplete((ignored, failure) -> forgetInstanceIntentIfExpected(activation));
    }

    private void forgetInstanceIntentIfExpected(ZLinkInstanceSpotActivation activation) {
        ZLinkInternalMeshNode routeNode = routeMeshNodesByName.get(activation.context.meshName());
        if (routeNode != null && activation.hasExpectedNodeGeneration()) {
            routeNode.forgetInstanceIntent(activation.authorityRouteFence());
        }
    }

    CompletionStage<Void> detachRelocatedInstanceSpotActivation(
            ZLinkInstanceSpotActivation activation) {
        removeInstanceSpotActivation(activation);
        return activation
                .context
                .closeTimersAsync()
                .whenComplete(
                        (ignored, failure) ->
                                trackDetachedRelocationCleanup(
                                        () ->
                                                activation
                                                        .closeAsync(
                                                                ZLinkSpotCloseReason.RELOCATION_OUT,
                                                                null)
                                                        .whenComplete(
                                                                (ignored2, failure2) ->
                                                                        forgetInstanceIntentIfExpected(
                                                                                activation))));
    }

    CompletionStage<Void> discardInstanceSpotActivation(ZLinkInstanceSpotActivation activation) {
        removeInstanceSpotActivation(activation);
        return activation
                .closeResourcesAsync()
                .whenComplete((ignored, failure) -> forgetInstanceIntentIfExpected(activation));
    }

    private CompletionStage<Void> discardInstanceSpotActivation(
            ZLinkInstanceSpotActivation activation, Throwable preparationFailure) {
        return discardInstanceSpotActivation(activation)
                .handle(
                        (ignored, cleanupFailure) ->
                                SpotActivationBase.finishCleanup(
                                        cleanupFailure,
                                        activation.context.failActivationPreparation(
                                                preparationFailure)))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Boolean> discardStaleInstanceSpotActivation(
            ZLinkInstanceSpotActivation activation) {
        return requireUserSpotLocationStore()
                .read(
                        systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                                activation.context.spotId()),
                        () -> false)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthoritySnapshot snapshot) {
                                var authority = userSpotAuthorities.decode(snapshot.payload());
                                if (authority.isPresent()
                                        && authority.get().instance().isPresent()
                                        && authority.get().state()
                                                == systems.zlink.framework.runtime.locations
                                                        .ZLinkServiceAuthorityPayloadCodec.State
                                                        .READY
                                        && snapshot.objectGeneration()
                                                == activation.context.objectGeneration()
                                        && authority
                                                .get()
                                                .nodeRid()
                                                .equals(activation.context.nodeRid())
                                        && activation.authorityFenceMatches(
                                                snapshot.ownerId(),
                                                snapshot.ownerLeaseGeneration(),
                                                snapshot.authorityOwnerGeneration())) {
                                    return CompletableFuture.completedFuture(false);
                                }
                            }
                            if (activation.context.execution != null)
                                activation.context.execution.discard();
                            return discardInstanceSpotActivation(activation)
                                    .thenApply(ignored -> false);
                        });
    }

    private CompletionStage<Boolean> releaseInstanceSpotAuthority(
            ZLinkInstanceSpotActivation activation) {
        var store = requireUserSpotLocationStore();
        String key =
                systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec.spot(
                        activation.context.spotId());
        return store.read(key, () -> false)
                .thenCompose(
                        read -> {
                            if (read
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkAuthorityMissing) {
                                return CompletableFuture.completedFuture(true);
                            }
                            if (!(read
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthoritySnapshot
                                            snapshot)) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var authority =
                                    userSpotAuthorities
                                            .decode(snapshot.payload())
                                            .orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "invalid Instance Spot"
                                                                            + " authority"));
                            if (authority.instance().isEmpty()
                                    || authority.state()
                                            != systems.zlink.framework.runtime.locations
                                                    .ZLinkServiceAuthorityPayloadCodec.State.CLOSING
                                    || !authority.spotId().equals(activation.context.spotId())
                                    || !authority.meshName().equals(activation.context.meshName())
                                    || !authority.nodeRid().equals(activation.context.nodeRid())
                                    || (activation.hasExpectedNodeGeneration()
                                            && authority.nodeGeneration()
                                                    != activation.expectedNodeGeneration())
                                    || snapshot.objectGeneration()
                                            != activation.context.objectGeneration()
                                    || (activation.sealedStoreVersion() != null
                                            && !activation
                                                    .sealedStoreVersion()
                                                    .equals(snapshot.storeVersion()))
                                    || !activation.authorityFenceMatches(
                                            snapshot.ownerId(),
                                            snapshot.ownerLeaseGeneration(),
                                            snapshot.authorityOwnerGeneration())
                                    || snapshot.allocation().state()
                                            != systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.allocation().objectKind()
                                            != systems.zlink.framework.locations
                                                    .ZLinkPlacementObjectKind.INSTANCE_SPOT) {
                                return CompletableFuture.completedFuture(false);
                            }
                            return store.compareExchange(
                                            key,
                                            new systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthorityExpectFound(
                                                    snapshot.storeVersion()),
                                            new systems.zlink.framework.runtime.internal.locations
                                                    .ZLinkAuthorityDelete(),
                                            () -> false)
                                    .thenApply(
                                            result -> {
                                                return result
                                                        instanceof
                                                        systems.zlink.framework.runtime.internal
                                                                .locations.ZLinkAuthorityDeleted;
                                            });
                        });
    }

    @Override
    boolean isActorMember(String spotId, String actorId) {
        return actorSessions.isActorMember(spotId, actorId);
    }

    @Override
    boolean isActorAtSpot(String actorId, String spotId) {
        return actorAdmissions.isActorAtSpot(actorId, spotId);
    }

    @Override
    Object deferredActorJoinRuntimeScope() {
        return actorAdmissions.deferredJoinRuntimeScope();
    }

    @Override
    <T> CompletionStage<T> runWithOutbound(
            DefaultSpotOutbound outbound, Supplier<CompletionStage<T>> operation) {
        return withCurrentOutbound(outbound, operation);
    }

    @Override
    CompletionStage<Void> runEntryDispatch(
            Object entryContext, Supplier<CompletionStage<Void>> operation) {
        try (ZLinkSuspendInvocationContext.Scope ignored =
                ZLinkSuspendInvocationContext.enterEntrySpotDispatch(entryContext)) {
            return operation.get();
        }
    }

    @Override
    CompletionStage<Void> runActorTimerDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation) {
        return actorSessions.runtime().runActorDispatchTurn(target, actorId, operation);
    }

    @Override
    CompletionStage<Void> enqueueActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        return actorSessions
                .runtime()
                .submitActorDispatch(
                        target, actorId, operation, release, admission, header, payload);
    }

    @Override
    CompletionStage<Void> enqueueActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        return actorSessions
                .runtime()
                .submitActorDispatchLazyRecord(
                        target,
                        actorId,
                        acceptedJournalRecord,
                        acceptedJournalRecordSizeHint,
                        operation,
                        relocationRelease,
                        admission,
                        header,
                        payload);
    }

    private DefaultSpotOutbound createSpotOutbound(
            ZLinkBackendSpot backendSpot, String meshName, String publisherChannelName) {
        var sourceNode = nodesByName.get(meshName);
        var operations =
                channels != null
                        ? channels.spotRequestOperations()
                        : sourceNode == null ? null : sourceNode.operationRegistry();
        return new DefaultSpotOutbound(
                backendSpot,
                meshName,
                publisherChannelName,
                serializer,
                frameworkRegistration.codecs()::contentTypeFor,
                routedOutbound,
                directOutbound,
                publishers,
                channels,
                operations,
                channels != null && !routeMeshChannels.isEmpty(),
                defaultRequestTimeout,
                () ->
                        (SpotTransportAddressResolver)
                                handlerFactory.create(SpotTransportAddressResolver.class),
                instanceSpotCalls());
    }

    CompletionStage<Void> sendActorBoundSessionWithRetry(
            ZLinkInternalSpotNode node,
            ZLinkBackendActorRef actor,
            String actorId,
            byte[] frameBytes,
            String failureMessage) {
        return boundSessionSender.send(node, actor, actorId, frameBytes, failureMessage);
    }

    static ActorMessageRead readActorMessage(
            List<ZLinkBackendActorReceived> actorMessages,
            int index,
            ZLinkBackendActorReceived pendingActorHeader) {
        boolean fromPendingHeader = pendingActorHeader != null;
        ZLinkBackendActorReceived headerPart =
                fromPendingHeader ? pendingActorHeader : actorMessages.get(index++);
        ZLinkBackendActorReceived bodyPart =
                headerPart.hasMore() && index < actorMessages.size()
                        ? actorMessages.get(index++)
                        : null;
        if (headerPart.hasMore() && bodyPart == null) {
            return new ActorMessageRead(
                    false,
                    fromPendingHeader,
                    headerPart,
                    null,
                    fromPendingHeader ? pendingActorHeader : copyActorReceived(headerPart),
                    index);
        }
        return new ActorMessageRead(true, fromPendingHeader, headerPart, bodyPart, null, index);
    }

    CompletionStage<Void> dispatchActorControlPacket(
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            ZLinkBackendActorReceived bodyPart,
            ZLinkActor actor,
            boolean pendingHeader) {
        if (!ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME.equals(
                packetHeader.packetName())) {
            return null;
        }
        boolean request = packetHeader.requestSeq().isPresent();
        systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected identity = null;
        try {
            identity =
                    systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected.decode(
                            bodyPart == null ? new byte[0] : bodyPart.message().toByteArray());
        } catch (ZLinkFrameworkException malformed) {
            if (dispatchErrors.errorsEnabled()) {
                reportDispatchError(
                        DispatchFailureReport.of(
                                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                        // Dropped with a successful reply (binding §7), so the
                                        // one-way severity policy applies (Warning).
                                        ZLinkDispatchMessageKind.ACTOR_SEND,
                                        ZLinkDispatchErrorReason.INVALID_FRAME,
                                        ZLinkDispatchErrorAction.DROP)
                                .packetName(packetHeader.packetName())
                                .actorId(actor.context().actorId())
                                .sourceRid(headerPart.sourceNodeRid())
                                .error(malformed));
            }
        }
        CompletionStage<Void> notification =
                identity == null
                        ? CompletableFuture.completedFuture(null)
                        : actorSessions.runtime().notifyDisconnected(actor, identity);
        return notification
                .handle(
                        (ignored, error) -> {
                            if (error != null && dispatchErrors.errorsEnabled()) {
                                reportDispatchError(
                                        DispatchFailureReport.of(
                                                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                                        request
                                                                ? ZLinkDispatchMessageKind
                                                                        .ACTOR_REQUEST
                                                                : ZLinkDispatchMessageKind
                                                                        .ACTOR_SEND,
                                                        ZLinkDispatchErrorReporter.reasonFrom(
                                                                unwrapCompletion(error),
                                                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE),
                                                        request
                                                                ? ZLinkDispatchErrorAction
                                                                        .REPLY_ERROR
                                                                : ZLinkDispatchErrorAction.DROP)
                                                .packetName(packetHeader.packetName())
                                                .actorId(actor.context().actorId())
                                                .sourceRid(headerPart.sourceNodeRid())
                                                .error(error));
                            }
                            if (!request) return CompletableFuture.<Void>completedFuture(null);
                            try (Message payload = Message.from(new byte[0]);
                                    Message frame =
                                            error == null
                                                    ? ActorPacketFrames.encodeReply(
                                                            packetHeader,
                                                            payload,
                                                            packetHeader.packetName(),
                                                            ZLinkStreamCodec.RAW)
                                                    : ActorPacketFrames.encodeError(
                                                            packetHeader, error)) {
                                return sendActorReplyFrame(
                                        actor.context().meshName(),
                                        actor.context().actorId(),
                                        headerPart.actor(),
                                        headerPart.sourceNodeRid(),
                                        headerPart.sourceSessionRid(),
                                        headerPart.requestId(),
                                        headerPart.flags(),
                                        isNoBindActorRequest(packetHeader, headerPart),
                                        frame.toByteArray());
                            }
                        })
                .thenCompose(stage -> stage)
                .whenComplete(
                        (ignored, error) -> closePendingActorHeader(headerPart, pendingHeader));
    }

    boolean isActorInfrastructureControl(List<ZLinkBackendActorReceived> actorMessages) {
        if (actorMessages == null || actorMessages.isEmpty()) {
            return false;
        }
        try {
            String packetName = ActorPacketFrames.decode(actorMessages.get(0)).packetName();
            return ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME.equals(packetName);
        } catch (RuntimeException malformed) {
            return false;
        }
    }

    CompletionStage<Void> dispatchLocalActorPacket(
            SpotDispatchLine dispatchLine,
            ZLinkActor actor,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerPart,
            ZLinkBackendActorReceived bodyPart,
            boolean pendingHeader,
            CompletableFuture<Void> requestAdmission) {
        ZLinkBackendActorReceived headerCopy = pendingHeader ? headerPart : headerPart.copy();
        Message payloadCopy =
                bodyPart == null ? Message.from(new byte[0]) : Message.from(bodyPart.message());
        Runnable release =
                () -> {
                    payloadCopy.close();
                    headerCopy.close();
                };
        CompletableFuture<Void> admission = new CompletableFuture<>();
        admission.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) release.run();
                    if (requestAdmission == null) return;
                    // The receiver settles sealed ingress on the packet's own reply or drop path.
                    if (failure == null
                            || unwrapCompletion(failure)
                                    instanceof ZLinkActorJoinCompletionSealedException) {
                        requestAdmission.complete(null);
                    } else {
                        requestAdmission.completeExceptionally(failure);
                    }
                });
        CompletionStage<Void> queued =
                enqueueLocalActorPacket(
                        dispatchLine,
                        actor,
                        packetHeader,
                        headerCopy,
                        payloadCopy,
                        admission,
                        release);
        queued.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) admission.completeExceptionally(failure);
                });
        return queued;
    }

    /**
     * Reads the inbound actor packet header flow pair for context install. Observation-only guard
     * (spec 27 §3 format): a pair whose flow id is not a canonical UUIDv7 — or that carries only
     * one of the two fields — would pollute downstream traces, so it is discarded and a fresh flow
     * starts instead. The frame itself is never rejected for this.
     */
    private static ZLinkFlowContext.State actorPacketHeaderFlowPair(
            ActorPacketFrames.Header packetHeader, RoutingId sourceSessionRid) {
        ZLinkFlowContext.State flow = null;
        if (packetHeader.flowId().isPresent() && packetHeader.flowOrigin().isPresent()) {
            String flowId = packetHeader.flowId().orElseThrow();
            if (ZLinkFlowContext.isValidFlowId(flowId)) {
                flow =
                        new ZLinkFlowContext.State(
                                flowId, packetHeader.flowOrigin().orElseThrow(), null);
            }
        }
        if (flow == null) {
            flow = ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND);
        }
        return sourceSessionRid == null
                ? flow
                : new ZLinkFlowContext.State(
                        flow.flowId(), flow.origin(), sourceSessionRid.toHex());
    }

    private CompletionStage<Void> enqueueLocalActorPacket(
            SpotDispatchLine dispatchLine,
            ZLinkActor actor,
            ActorPacketFrames.Header packetHeader,
            ZLinkBackendActorReceived headerCopy,
            Message payloadCopy,
            CompletableFuture<Void> requestAdmission,
            Runnable release) {
        String actorMeshName = actor.context().meshName();
        ZLinkSpotRelocationReplyRoutes.LazyRegistration relocationReply = null;
        try {
            boolean noBindRequest = isNoBindActorRequest(packetHeader, headerCopy);
            relocationReply =
                    !headerCopy.hasAcceptedJournalRecord()
                            ? null
                            : relocationReplyRoutes.registerActorLazy(
                                    headerCopy::acceptedJournalRecord,
                                    actor.context().actorId(),
                                    headerCopy.actor().generation(),
                                    parts ->
                                            deliverRelocatedActorReply(
                                                    actorMeshName,
                                                    actor.context().actorId(),
                                                    headerCopy.actor(),
                                                    headerCopy.sourceNodeRid(),
                                                    headerCopy.sourceSessionRid(),
                                                    headerCopy.requestId(),
                                                    headerCopy.flags(),
                                                    noBindRequest,
                                                    parts),
                                    error ->
                                            failActorReply(
                                                    actorMeshName,
                                                    actor.context().actorId(),
                                                    packetHeader,
                                                    headerCopy.actor(),
                                                    headerCopy.sourceNodeRid(),
                                                    headerCopy.sourceSessionRid(),
                                                    headerCopy.requestId(),
                                                    headerCopy.flags(),
                                                    noBindRequest,
                                                    error),
                                    () -> {});
            ZLinkSpotRelocationReplyRoutes.LazyRegistration registered = relocationReply;
            Supplier<CompletionStage<Void>> operation =
                    () -> {
                        //  Spec 27 §4: install the inbound flow pair (or start a
                        //  new flow) only while capture is enabled; at Off suppress
                        //  flow state instead of reading the header fields.
                        try (var ignored =
                                flowCaptureEnabled()
                                        ? ZLinkFlowContext.enter(
                                                actorPacketHeaderFlowPair(
                                                        packetHeader,
                                                        headerCopy.sourceSessionRid()))
                                        : ZLinkFlowContext.suppress()) {
                            Object currentSurface = localActorSpotSurface(actor);
                            SpotDispatchLine currentDispatchLine =
                                    (SpotDispatchLine)
                                            (currentSurface instanceof ZLinkSpot<?> spot
                                                    ? spot.context()
                                                    : ((ZLinkEntrySpot<?>) currentSurface)
                                                            .context());
                            SpotActorPacketHandlerRegistration handler =
                                    resolveActorPacketHandler(
                                            packetHeader.packetName(),
                                            currentSurface,
                                            packetHeader.requestSeq().isPresent()
                                                    ? ZLinkScannedHandlerKind.ACTOR_REQUEST
                                                    : ZLinkScannedHandlerKind.ACTOR_SEND);
                            if (handler == null) {
                                boolean request = packetHeader.requestSeq().isPresent();
                                reportSpotActorDispatchFailure(
                                        packetHeader,
                                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                                        currentDispatchLine.spotId(),
                                        actor.context().actorId(),
                                        headerCopy.sourceNodeRid(),
                                        null);
                                if (registered != null) {
                                    registered.completeLocal();
                                }
                                if (request) {
                                    return replyActorDispatchError(
                                            actor.context().meshName(),
                                            currentDispatchLine,
                                            packetHeader,
                                            copyActorReceived(headerCopy),
                                            actor.context().actorId(),
                                            new ZLinkConfigurationException(
                                                    "No SPOT actor request handler is registered"
                                                            + " for '"
                                                            + packetHeader.packetName()
                                                            + "'."),
                                            true);
                                }
                                return CompletableFuture.completedFuture(null);
                            }
                            if (!handler.actorType().isInstance(actor)) {
                                if (registered != null) {
                                    registered.completeLocal();
                                }
                                return CompletableFuture.completedFuture(null);
                            }
                            return dispatchActorPacketToHandler(
                                    currentDispatchLine.dispatchOutbound(),
                                    handler,
                                    currentSurface,
                                    actor,
                                    packetHeader,
                                    headerCopy,
                                    payloadCopy,
                                    registered);
                        }
                    };
            Supplier<CompletionStage<Void>> ownedOperation =
                    () ->
                            ZLinkHandlerStages.fromStageSupplier(operation)
                                    .whenComplete((ignored, failure) -> release.run());
            CompletionStage<Void> queued =
                    relocationReply == null
                            ? dispatchLine.enqueueActorDispatch(
                                    actor.context().actorId(),
                                    ownedOperation,
                                    release,
                                    requestAdmission,
                                    headerCopy,
                                    payloadCopy)
                            : dispatchLine.enqueueActorDispatch(
                                    actor.context().actorId(),
                                    relocationReply::record,
                                    headerCopy.message().size()
                                            + ACTOR_JOURNAL_SIZE_HINT_OVERHEAD_BYTES,
                                    ownedOperation,
                                    () -> {
                                        try {
                                            registered.releaseForRelocation();
                                        } finally {
                                            release.run();
                                        }
                                    },
                                    requestAdmission,
                                    headerCopy,
                                    payloadCopy);
            CompletableFuture<Void> settled =
                    queued.exceptionallyCompose(
                                    failure -> {
                                        var cause = unwrapCompletion(failure);
                                        // The Actor can leave while this arrival awaits lookup.
                                        // Never relay an error from an admitted handler.
                                        if (!requestAdmission.isDone()
                                                && actorLookupLostOwner(cause)
                                                && headerCopy.tryRedirect(payloadCopy)) {
                                            if (registered != null) registered.discardLocal();
                                            requestAdmission.complete(null);
                                            release.run();
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        if (!(cause
                                                instanceof
                                                ZLinkActorJoinCompletionSealedException sealed)) {
                                            return CompletableFuture.failedFuture(failure);
                                        }
                                        if (registered != null) registered.discardLocal();
                                        String actorId = headerCopy.actor().actorId();
                                        try (var ignored =
                                                flowCaptureEnabled()
                                                        ? ZLinkFlowContext.enter(
                                                                actorPacketHeaderFlowPair(
                                                                        packetHeader,
                                                                        headerCopy
                                                                                .sourceSessionRid()))
                                                        : ZLinkFlowContext.suppress()) {
                                            reportSpotActorDispatchFailure(
                                                    packetHeader,
                                                    ZLinkDispatchErrorReason.STALE_TARGET,
                                                    dispatchLine.spotId(),
                                                    actorId,
                                                    headerCopy.sourceNodeRid(),
                                                    sealed);
                                        }
                                        if (packetHeader.requestSeq().isEmpty()) {
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        return replyActorDispatchError(
                                                actorMeshName,
                                                dispatchLine,
                                                packetHeader,
                                                headerCopy,
                                                actorId,
                                                sealed);
                                    })
                            .toCompletableFuture();
            ZLinkCompletionBridge.forwardCancellation(settled, queued);
            if (noBindRequest && headerCopy.sourceSessionRid() != null && registered != null) {
                // An unstarted item is also released on a rejected enqueue. Only a successful
                // transfer of ownership may acknowledge the original Core request.
                queued.thenRun(
                        () -> {
                            if (registered.releaseTransferredRoute()) {
                                primaryNode.releaseTransferredBoundRequest(headerCopy.requestId());
                            }
                        });
            }
            return settled;
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static boolean actorLookupLostOwner(Throwable cause) {
        // An unmanaged Actor fails lookup before the generation check can report NOT_FOUND.
        return cause instanceof ZLinkConfigurationException
                || (cause instanceof ZLinkFrameworkException error
                        && error.kind() == ZLinkFrameworkErrorKind.NOT_FOUND)
                || ZLinkRelocatedOwnerFailure.matches(cause);
    }

    static void closePendingActorHeader(
            ZLinkBackendActorReceived headerPart, boolean pendingHeader) {
        if (pendingHeader) {
            headerPart.close();
        }
    }

    static ZLinkBackendActorReceived copyActorReceived(ZLinkBackendActorReceived received) {
        return received.copy();
    }

    static boolean isNoBindActorRequest(
            ActorPacketFrames.Header packetHeader, ZLinkBackendActorReceived headerPart) {
        return packetHeader.requestSeq().isPresent()
                && headerPart.requestId() != 0
                && isNoBindActorPacket(headerPart);
    }

    static boolean isNoBindActorPacket(ZLinkBackendActorReceived headerPart) {
        return (headerPart.flags() & ACTOR_RECV_INFO_NO_BIND) != 0;
    }

    /** Spec 27 §4 capture gate shared by the spot/actor ingress points. */
    boolean flowCaptureEnabled() {
        return dispatchErrors.flow().captureEnabled();
    }

    ZLinkMessageFlowTracer relocationFlow() {
        return dispatchErrors.flow();
    }

    boolean dispatchErrorsEnabled() {
        return dispatchErrors.errorsEnabled();
    }

    /** Spec 26 §4 spot-actor trace: strings are built only after the gate. */
    private void traceActorFlow(
            ZLinkMessageFlowOutcome outcome,
            ZLinkDispatchMessageKind messageKind,
            String packetName,
            Optional<Long> requestSeq,
            String actorId) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = dispatchErrors.flow().begin(outcome);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        outcome,
                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                        messageKind,
                        packetName,
                        null,
                        null,
                        requestSeq.map(String::valueOf).orElse(null),
                        null,
                        null,
                        actorId,
                        null));
    }

    /** Spec 26 §4 spot-route trace: strings are built only after the gate. */
    void traceSpotRouteFlow(
            ZLinkMessageFlowOutcome outcome,
            ZLinkDispatchMessageKind messageKind,
            String packetName,
            Optional<Long> requestSeq,
            Object spotId) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = dispatchErrors.flow().begin(outcome);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        outcome,
                        ZLinkDispatchErrorSurface.SPOT_ROUTE,
                        messageKind,
                        packetName,
                        null,
                        null,
                        requestSeq.map(String::valueOf).orElse(null),
                        null,
                        spotId == null ? null : spotId.toString(),
                        null,
                        null));
    }

    void reportDispatchError(DispatchFailureReport failure) {
        dispatchErrors.report(
                failure.surface,
                failure.messageKind,
                failure.reason,
                failure.action,
                failure.packetName == null || failure.packetName.isBlank()
                        ? null
                        : failure.packetName,
                failure.channelName,
                failure.topic,
                failure.spotId,
                failure.actorId,
                failure.sourceRid,
                failure.correlationId,
                failure.error);
    }

    void reportSpotLifecycleFailure(String spotId, Throwable failure) {
        reportDispatchError(
                DispatchFailureReport.of(
                                ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                ZLinkDispatchMessageKind.CONTROL,
                                ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                ZLinkDispatchErrorAction.FAIL_CALLER)
                        .spotId(spotId)
                        .error(failure));
    }

    void recordSpotDrop(String spotId, String reason) {
        if (ZLinkRuntimeMetrics.enabled()) {
            ZLinkMeshMessageMetrics.forMesh(meshNameForSpot(spotId))
                    .dropped(
                            instanceSpotActivations.containsKey(spotId) ? "instance_spot" : "spot",
                            reason);
        }
    }

    void reportSpotRouteSendDropped(
            ZLinkBackendReceived received, String packetName, String spotId) {
        recordSpotDrop(spotId, "no_handler");
        reportDispatchError(
                DispatchFailureReport.of(
                                ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                ZLinkDispatchMessageKind.SEND,
                                ZLinkDispatchErrorReason.HANDLER_MISSING,
                                ZLinkDispatchErrorAction.DROP)
                        .packetName(packetName)
                        .spotId(spotId)
                        .sourceRid(received.routingId().orElse(null)));
    }

    /** Spec 27 §3: a malformed one-way route envelope is dropped as invalid_frame. */
    void reportSpotRouteInvalidFrameDropped(
            ZLinkBackendReceived received, String packetName, String spotId, Throwable error) {
        recordSpotDrop(spotId, "decode_error");
        reportDispatchError(
                DispatchFailureReport.of(
                                ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                ZLinkDispatchMessageKind.SEND,
                                ZLinkDispatchErrorReason.INVALID_FRAME,
                                ZLinkDispatchErrorAction.DROP)
                        .packetName(packetName)
                        .spotId(spotId)
                        .sourceRid(received.routingId().orElse(null))
                        .error(error));
    }

    void reportSpotSubscriptionDropped(
            String topic,
            String packetName,
            String spotId,
            ZLinkDispatchErrorReason reason,
            Throwable failure) {
        reportDispatchError(
                DispatchFailureReport.of(
                                ZLinkDispatchErrorSurface.SPOT_SUBSCRIPTION,
                                ZLinkDispatchMessageKind.PUBLISH,
                                reason,
                                ZLinkDispatchErrorAction.DROP)
                        .packetName(packetName)
                        .topic(topic)
                        .spotId(spotId)
                        .error(failure));
    }

    void reportSpotActorDispatchFailure(
            ActorPacketFrames.Header packetHeader,
            ZLinkDispatchErrorReason reason,
            String spotId,
            String actorId,
            RoutingId sourceRid,
            Throwable failure) {
        boolean request = packetHeader.requestSeq().isPresent();
        if (!request && ZLinkRuntimeMetrics.enabled()) {
            ZLinkMeshMessageMetrics.forMesh(meshNameForSpot(spotId))
                    .dropped("actor", reason.traceName());
        }
        reportDispatchError(
                DispatchFailureReport.of(
                                ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                request
                                        ? ZLinkDispatchMessageKind.ACTOR_REQUEST
                                        : ZLinkDispatchMessageKind.ACTOR_SEND,
                                reason,
                                request
                                        ? ZLinkDispatchErrorAction.REPLY_ERROR
                                        : ZLinkDispatchErrorAction.DROP)
                        .packetName(packetHeader.packetName())
                        .spotId(spotId)
                        .actorId(actorId)
                        .sourceRid(sourceRid)
                        .correlationId(packetHeader.requestSeq().map(Object::toString).orElse(null))
                        .error(failure));
    }

    void replySpotRouteDispatchError(
            ZLinkBackendReceived received,
            String packetName,
            String spotId,
            ZLinkDispatchErrorReason reason,
            Throwable error) {
        replySpotRouteDispatchError(received, packetName, null, spotId, reason, error);
    }

    void replySpotRouteDispatchError(
            ZLinkBackendReceived received,
            String packetName,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader,
            String spotId,
            ZLinkDispatchErrorReason reason,
            Throwable error) {
        Throwable cause = unwrapCompletion(error);
        //  The public kind the failure carries is preserved in full. That is
        //  safe because stale-route control no longer keys on a bare NOT_FOUND
        //  kind: only framework-generated errors (never application handler
        //  errors) carry the reply metadata marker zlink.origin=framework, and
        //  callers require kind + marker before treating a reply as stale.
        ZLinkFrameworkErrorKind kind =
                cause instanceof ZLinkFrameworkException frameworkCause
                        ? frameworkCause.kind()
                        : ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
        boolean frameworkOrigin =
                reason != ZLinkDispatchErrorReason.HANDLER_EXCEPTION
                        || ZLinkFrameworkErrorOrigin.isFramework(cause);
        List<Message> reply =
                ZLinkFrameworkErrorReply.create(
                        requestHeader,
                        kind,
                        errorText(reason, packetName, cause),
                        frameworkOrigin ? ZLinkFrameworkErrorOrigin.frameworkMetadata() : Map.of());
        try {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            received.reply(reply);
        } finally {
            reportDispatchError(
                    DispatchFailureReport.of(
                                    ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                    ZLinkDispatchMessageKind.REQUEST,
                                    reason,
                                    ZLinkDispatchErrorAction.REPLY_ERROR)
                            .packetName(packetName)
                            .spotId(spotId)
                            .sourceRid(received.routingId().orElse(null))
                            .correlationId(received.requestSeq().map(Object::toString).orElse(null))
                            .error(cause));
        }
    }

    private static Throwable unwrapCompletion(Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        return error;
    }

    private static String errorText(
            ZLinkDispatchErrorReason reason, String packetName, Throwable error) {
        if (error != null) {
            return systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply
                    .remoteErrorMessage(error);
        }
        return reason + " for packet '" + packetName + "'";
    }

    /** Parses an inbound SPOT route message from its ChannelHeader. */
    static ParsedPacket parsePacket(List<Message> parts) {
        return parsePacket(parts, false);
    }

    static ParsedPacket parsePacket(List<Message> parts, boolean captureFlow) {
        if (parts.size() < 2) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "SPOT route envelope payload is missing");
        }
        var decoded =
                systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.decodeDispatchHeader(
                        parts, captureFlow);
        return new ParsedPacket(decoded.messageName(), parts.get(1), decoded);
    }

    static boolean isProbeFrame(List<Message> parts) {
        return parts.isEmpty() || parts.get(0).size() == 0;
    }
}
