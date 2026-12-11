package systems.zlink.framework.runtime.binding;

import com.google.protobuf.ByteString;
import zlink.framework.service.v1.ServiceWireV1;
import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;
import static systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.ACCEPTED_RECORD_OVERHEAD_BYTES;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.monitoring.ZLinkMeshPeerSnapshot;
import systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkUserSpotOperationException;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeMonitor;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeStatus;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerSource;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.binding.spot.OperationKind;
import systems.zlink.framework.runtime.internal.binding.spot.OwnerKind;
import systems.zlink.framework.runtime.internal.binding.spot.PeerChannels;
import systems.zlink.framework.runtime.internal.binding.spot.ReadyDomain;
import systems.zlink.framework.runtime.internal.binding.spot.ReadyRecord;
import systems.zlink.framework.runtime.internal.binding.spot.ReceiveRecord;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestCalls;
import systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchFailure;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowResult;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkTraceEventId;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.metrics.ZLinkMeshMessageMetrics;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkCanonicalActorJoinReplyCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceAdmissionGuard;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress.InstanceReply;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceWireFrame;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration.RouterSocketConfig;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.runtime.protocol.ServiceWirePilotCodec;
import systems.zlink.framework.runtime.spots.ZLinkSpotFlowFrame;
import systems.zlink.framework.streams.ZLinkStreamCodec;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

/**
 * Raw-binding RouteMesh owner. Service topology and application dispatch are implemented in
 * Framework code; the binding only owns ROUTER transport.
 */
final class ZLinkJavaRawMeshNode implements ZLinkInternalMeshNode {
    private static final Logger LOGGER = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
    final List<StateObserver> stateListeners = new CopyOnWriteArrayList<>();
    private static final int PREFIX_BYTES = 5;
    private static final int MAX_INFRASTRUCTURE_CONTROL_PARTS = 64;
    private static final int MAX_INGRESS_BATCH = 64;
    private static final long MAX_INGRESS_BATCH_BYTES = 4L * 1024 * 1024;
    private static final long MAX_INGRESS_BATCH_NANOS = 2_000_000L;
    private static final long MAX_INFRASTRUCTURE_CONTROL_BYTES = 256L * 1024;
    private static final long MAX_INFRASTRUCTURE_PAYLOAD_BYTES = 4_294_966_774L;
    private static final byte[] RELOCATION_CONTROL_PACKET =
            "zlink.internal.spot.relocation.control.v1".getBytes(StandardCharsets.UTF_8);
    // Session·Actor binding §4: a request whose sender has no live descriptor ends Unavailable.
    private static final int[] SOURCE_OWNER_UNAVAILABLE =
            ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.UNAVAILABLE);
    private static final long USER_SPOT_TERMINAL_RETENTION_NANOS = Duration.ofMinutes(5).toNanos();

    final ZLinkTelemetryOwner.Host telemetryHost;
    private final String meshName;
    private final ZLinkMeshMessageMetrics messageMetrics;
    private volatile ZLinkDispatchErrorReporter dispatchErrorReporter;
    private final java.util.function.BiConsumer<
                    String, ZLinkServiceTopologyRegistry.ChannelSelectionFailure>
            selectionFailureObserver = this::recordChannelSelectionFailure;
    final ZLinkJavaRawServicePort port;
    private final LongSupplier currentTimeMillis;
    final LongSupplier nanoTime;
    private final Supplier<Runnable> pumpManagement;
    private final Map<String, Integer> channelWeights = new ConcurrentHashMap<>();
    private final Map<Long, PeerIntent> peerIntents = new ConcurrentSkipListMap<>();
    private final Map<RoutingId, PeerAdmissionExpectation> peerAdmissionExpectations =
            new ConcurrentHashMap<>();
    final Map<RoutingId, Map<String, Integer>> knownPeerChannels = new ConcurrentHashMap<>();
    private final Set<RoutingId> notRequiredPeers = ConcurrentHashMap.newKeySet();
    final Set<RoutingId> rejectedPeers = ConcurrentHashMap.newKeySet();
    private final Set<Long> closedPeerIntents = ConcurrentHashMap.newKeySet();
    private final Set<Long> closeRequestedPeerIntents = ConcurrentHashMap.newKeySet();
    final Map<Long, RoutingId> peerIntentRoutingIds = new ConcurrentHashMap<>();
    private final Map<RoutingId, AutomaticNotRequiredPeer> automaticNotRequiredPeers =
            new ConcurrentSkipListMap<>(
                    (left, right) -> Arrays.compareUnsigned(left.toBytes(), right.toBytes()));
    private final AtomicLong nextIntent = new AtomicLong(1);
    private final AtomicLong nextCorrelation = new AtomicLong(1);
    private final long preStartBindingGenerationSeed = positiveRandomLong();
    private final AtomicReference<LogicalCloseOperation> logicalClose = new AtomicReference<>();
    private final ZLinkStateLane transportStateLane;
    final Map<String, OrderedActorRelay> orderedActorRelayTails = new HashMap<>();
    // Descriptor mutation and deferred-ready state are one C2 group.
    final ZLinkStateLane descriptorStateLane = new ZLinkStateLane();
    // User operation slots and their retention sweep form one C2 group.
    private final ZLinkStateLane userSpotTerminalStateLane = new ZLinkStateLane();
    private final ZLinkServiceM6AWireCodec wire = new ZLinkServiceM6AWireCodec();
    private final ZLinkServiceM6BWireCodec statefulWire = new ZLinkServiceM6BWireCodec();
    final ZLinkServiceLivenessRegistry liveness;
    private final Executor applicationDispatch;
    private final ZLinkServiceOperationRegistry operations;
    private final BiFunction<
                    ZLinkServiceNodeDescriptor, ZLinkStateLane, ZLinkServiceTopologyRegistry>
            topologyFactory;
    private final ConcurrentLinkedQueue<PeerCloseRequest> pendingPeerCloseRequests =
            new ConcurrentLinkedQueue<>();
    // RID -> route generation Core selected, as last observed by the receive pump (the ROUTER's
    // one route observer, Core ROUTER §10.1). Only that thread replaces this immutable copy while
    // the pump runs.
    volatile Map<RoutingId, Long> selectedRoutes = Map.of();

    // The transport state lane owns the admission retained for Core-buffered application records.
    private final Map<RoutingId, EndedAdmission> endedAdmissions = new HashMap<>();

    private record EndedAdmission(long routeGeneration, long lifecycleGeneration) {}

    private record PeerObservationRoot(
            ZLinkServiceNodeDescriptor local,
            Map<RoutingId, ZLinkServiceTopologyRegistry.Peer> peers,
            Set<RoutingId> ready,
            Map<RoutingId, Long> selectedRoutes,
            Map<String, Long> readyChannelCounts,
            Map<RoutingId, PeerAdmissionExpectation> expectations) {}

    private volatile PeerObservationRoot peerObservation =
            new PeerObservationRoot(null, Map.of(), Set.of(), Map.of(), null, Map.of());

    /** Publishes the single observation of committed topology and selected-route facts. */
    void publishPeerObservation() {
        Map<RoutingId, ZLinkServiceTopologyRegistry.Peer> peers = new java.util.LinkedHashMap<>();
        Set<RoutingId> ready = new java.util.HashSet<>();
        Map<String, Long> counts = new HashMap<>();
        var current = topology;
        if (current != null) {
            for (var peer : current.peers()) {
                RoutingId rid = peer.descriptor().nodeRoutingId();
                peers.put(
                        rid,
                        new ZLinkServiceTopologyRegistry.Peer(
                                peer.descriptor(), peer.connectionId()));
                if (current.isReady(peer)) ready.add(rid);
                for (var channel : peer.descriptor().channels()) {
                    counts.computeIfAbsent(channel.name(), current::readyChannelMemberCount);
                }
            }
        }
        wire.prepareChannelNames(counts.keySet());
        peerObservation =
                new PeerObservationRoot(
                        current == null ? localDescriptor : current.localDescriptor(),
                        java.util.Collections.unmodifiableMap(peers),
                        Set.copyOf(ready),
                        selectedRoutes,
                        current == null ? null : Map.copyOf(counts),
                        Map.copyOf(peerAdmissionExpectations));
    }

    /** Owns the route's first outbound admission snapshot and HELLO submission until ADMIT. */
    static final class HelloExchange {
        // Carries the map key to the existing descriptor submission after the owner commit.
        private final RoutingId target;
        private final long routeGeneration;
        private final CompletableFuture<Void> submission;
        // Written once in the descriptor lane, retained until the exchange ends.
        private ZLinkServiceNodeDescriptor snapshot;
        private CompletableFuture<Void> admitSubmission;

        HelloExchange(
                RoutingId target,
                long routeGeneration,
                CompletableFuture<Void> submission,
                ZLinkServiceNodeDescriptor snapshot) {
            this.target = target;
            this.routeGeneration = routeGeneration;
            this.submission = submission;
            this.snapshot = snapshot;
        }

        long routeGeneration() {
            return routeGeneration;
        }

        CompletableFuture<Void> submission() {
            return submission;
        }
    }

    final Map<RoutingId, HelloExchange> helloExchanges = new ConcurrentHashMap<>();
    private volatile RoutingId routingId;
    private volatile String bindEndpoint;
    private volatile String advertiseHost;
    volatile RouterSocket router;
    private volatile MeshNodeState state = MeshNodeState.CREATED;
    private volatile Consumer<ZLinkMeshDispatchRecord> receiver = ZLinkMeshDispatchRecord::close;
    private volatile ZLinkMeshApplicationReceiver applicationReceiver;
    private volatile ZLinkApplicationJobQueue applicationJobQueue;
    private volatile systems.zlink.framework.runtime.internal.dispatch
                    .ZLinkApplicationJobReceiveFlowController.Registration
            receiveFlowRegistration = () -> {};
    private final ZLinkJavaRawSpotNode spotNode;
    private volatile ExecutorService pump;
    // The pump's next rotation, built once per pump start.
    private volatile Runnable pumpRotation;
    private final List<ClaimedRecord> ingressRecords = new ArrayList<>(MAX_INGRESS_BATCH);
    // The pump's receive turn, built once with the pump socket like pumpRotation.
    private Supplier<ClaimedRecord> pumpClaim;
    private final AtomicReference<CompletableFuture<ZLinkApplicationJobQueue.Permit>>
            pendingReceiveAcquire = new AtomicReference<>();

    ExecutorService pumpForTest() {
        return pump;
    }

    void pumpForTest(ExecutorService value) {
        pump = value;
    }

    @SuppressWarnings("unchecked")
    void pumpClaimForTest(Supplier<?> value) {
        pumpClaim = (Supplier<ClaimedRecord>) value;
    }

    // The pump executor alone reads and writes it; close reads it after the pump terminates.
    private RawMulticastFanout pendingRawMulticast;
    // Pump-confined: the source connection whose receive this rotation already recorded.
    private ZLinkServiceTopologyRegistry.Peer rotationReceivePeer;
    private long rotationReceiveGeneration;
    private RouterSocketConfig routerSocketConfig = new RouterSocketConfig();
    private volatile Duration routerReceiveTimeout;
    private volatile int placementWeight = 100;
    private volatile ZLinkServiceNodeDescriptor.ObjectRole objectRole =
            ZLinkServiceNodeDescriptor.ObjectRole.NONE;
    volatile ZLinkServiceTopologyRegistry topology;
    volatile ZLinkServiceNodeDescriptor localDescriptor;
    private boolean deferServiceReadyPublication;
    volatile java.util.function.BooleanSupplier peerAdmissionSealed = () -> false;
    private volatile ZLinkInternalMeshNode.UserSpotOperationHandler userSpotOperationHandler;
    private volatile Function<ZLinkServiceM6BWireCodec.ActorRouteFence, CompletionStage<Void>>
            actorDestroyHandler;
    private volatile ZLinkInternalMeshNode.ActorCreateOperationHandler actorCreateOperationHandler;
    private volatile ZLinkInternalMeshNode.CanonicalActorJoinHandler canonicalActorJoinHandler;
    private volatile ZLinkInternalMeshNode.PeerAuthorityResolver peerAuthorityResolver;
    private volatile ZLinkInternalMeshNode.PeerAuthorityFence localAuthorityFence;
    private volatile ZLinkInternalMeshNode.RelocationControlHandler relocationControlHandler;
    private volatile Consumer<RoutingId> peerReconcileRequester = peer -> {};
    private volatile ZLinkInternalMeshNode.CanonicalRelocationControlHandler
            canonicalRelocationControlHandler;
    private volatile ZLinkInternalMeshNode.ActorLeftHandler actorLeftHandler;
    private volatile ZLinkInternalMeshNode.MessageFollowHandler messageFollowHandler;
    private volatile Function<String, Optional<ZLinkStreamCodec>> applicationStreamCodecResolver =
            ZLinkJavaRawMeshNode::defaultApplicationStreamCodec;
    private final Map<ReplyRelayPendingKey, ReplyRelayPending> pendingReplyRelays =
            new ConcurrentHashMap<>();
    private volatile ZLinkInternalMeshNode.SessionRelocationRouteHandler
            sessionRelocationRouteHandler;
    private volatile ZLinkInternalMeshNode.SessionActorFenceHandler sessionActorFenceHandler;
    private volatile ZLinkInternalMeshNode.SessionRelocationSealHandler
            sessionRelocationSealHandler;
    private volatile ZLinkInternalMeshNode.BoundSessionSendHandler boundSessionSendHandler;
    private volatile ZLinkInternalMeshNode.BoundSessionReplacedHandler boundSessionReplacedHandler;
    private final Map<UserSpotOperationKey, UserSpotTerminalSlot> userSpotTerminals =
            new HashMap<>();

    ZLinkJavaRawMeshNode(Context context, String meshName) {
        this(
                context,
                meshName,
                System::currentTimeMillis,
                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT);
    }

    ZLinkJavaRawMeshNode(Context context, String meshName, ZLinkStateLane spotStateLane) {
        this(context, meshName, spotStateLane, null);
    }

    ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            ZLinkStateLane spotStateLane,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this(
                context,
                meshName,
                System::currentTimeMillis,
                System::nanoTime,
                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT,
                ZLinkJavaRawServicePort.DEFAULT_RECEIVE_POLLER,
                spotStateLane,
                telemetryHost);
    }

    ZLinkJavaRawMeshNode(Context context, String meshName, LongSupplier currentTimeMillis) {
        this(
                context,
                meshName,
                currentTimeMillis,
                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT);
    }

    ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            LongSupplier currentTimeMillis,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout) {
        this(
                context,
                meshName,
                currentTimeMillis,
                System::nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout);
    }

    ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout) {
        this(
                context,
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                ZLinkJavaRawServicePort.DEFAULT_RECEIVE_POLLER);
    }

    ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            BiFunction<RouterSocket, Boolean, ZLinkJavaSocketReceivePoller> receivePollerFactory) {
        this(
                context,
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                receivePollerFactory,
                null);
    }

    ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            BiFunction<RouterSocket, Boolean, ZLinkJavaSocketReceivePoller> receivePollerFactory,
            ZLinkStateLane spotStateLane) {
        this(
                context,
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                receivePollerFactory,
                spotStateLane,
                null);
    }

    private ZLinkJavaRawMeshNode(
            Context context,
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            BiFunction<RouterSocket, Boolean, ZLinkJavaSocketReceivePoller> receivePollerFactory,
            ZLinkStateLane spotStateLane,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this(
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                createPort(context, nanoTime, receivePollerFactory),
                ZLinkProcessExecutionLanes.applicationLane(telemetryHost),
                null,
                null,
                null,
                Map.of(),
                ZLinkServiceTopologyRegistry::new,
                spotStateLane,
                telemetryHost);
    }

    private static ZLinkJavaRawServicePort createPort(
            Context context,
            LongSupplier nanoTime,
            BiFunction<RouterSocket, Boolean, ZLinkJavaSocketReceivePoller> receivePollerFactory) {
        var lane = new ZLinkStateLane();
        var operations =
                new ZLinkServiceOperationRegistry(
                        lane,
                        ZLinkOneWayCalls.failureForStatus(ZLinkOneWayCalls.SHUTDOWN),
                        () ->
                                requestFailure(
                                        new java.util.concurrent.TimeoutException(
                                                "service operation timed out")),
                        nanoTime);
        return new ZLinkJavaRawServicePort(context, lane, operations, receivePollerFactory);
    }

    ZLinkJavaRawMeshNode(
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            ZLinkJavaRawServicePort port,
            Executor applicationDispatch,
            RouterSocket router,
            ZLinkServiceNodeDescriptor localDescriptor,
            ZLinkServiceTopologyRegistry topology,
            Map<RoutingId, Long> selectedRoutes) {
        this(
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                port,
                applicationDispatch,
                router,
                localDescriptor,
                topology,
                selectedRoutes,
                ZLinkServiceTopologyRegistry::new);
    }

    ZLinkJavaRawMeshNode(
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            ZLinkJavaRawServicePort port,
            Executor applicationDispatch,
            RouterSocket router,
            ZLinkServiceNodeDescriptor localDescriptor,
            ZLinkServiceTopologyRegistry topology,
            Map<RoutingId, Long> selectedRoutes,
            BiFunction<ZLinkServiceNodeDescriptor, ZLinkStateLane, ZLinkServiceTopologyRegistry>
                    topologyFactory) {
        this(
                meshName,
                currentTimeMillis,
                nanoTime,
                livenessProbeInterval,
                livenessPeerTimeout,
                port,
                applicationDispatch,
                router,
                localDescriptor,
                topology,
                selectedRoutes,
                topologyFactory,
                null,
                null);
    }

    ZLinkJavaRawMeshNode(
            String meshName,
            LongSupplier currentTimeMillis,
            LongSupplier nanoTime,
            Duration livenessProbeInterval,
            Duration livenessPeerTimeout,
            ZLinkJavaRawServicePort port,
            Executor applicationDispatch,
            RouterSocket router,
            ZLinkServiceNodeDescriptor localDescriptor,
            ZLinkServiceTopologyRegistry topology,
            Map<RoutingId, Long> selectedRoutes,
            BiFunction<ZLinkServiceNodeDescriptor, ZLinkStateLane, ZLinkServiceTopologyRegistry>
                    topologyFactory,
            ZLinkStateLane spotStateLane,
            ZLinkTelemetryOwner.Host telemetryHost) {
        this.telemetryHost = telemetryHost;
        if (meshName == null || meshName.isBlank())
            throw new IllegalArgumentException("meshName is required");
        this.meshName = meshName;
        this.messageMetrics = ZLinkMeshMessageMetrics.forMesh(meshName);
        this.currentTimeMillis = Objects.requireNonNull(currentTimeMillis, "currentTimeMillis");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        this.port = Objects.requireNonNull(port, "port");
        this.transportStateLane = port.stateLane();
        this.operations = port.operationRegistry();
        this.applicationDispatch =
                Objects.requireNonNull(applicationDispatch, "applicationDispatch");
        this.router = router;
        this.localDescriptor = localDescriptor;
        this.topology = topology;
        this.topologyFactory = Objects.requireNonNull(topologyFactory, "topologyFactory");
        this.selectedRoutes = Map.copyOf(selectedRoutes);
        this.liveness =
                new ZLinkServiceLivenessRegistry(
                        livenessProbeInterval, livenessPeerTimeout, transportStateLane);
        this.pumpManagement = () -> tickLivenessOnLane(this.nanoTime.getAsLong());
        this.port.setReceiveSource(liveness::connectionFromOwner);
        if (topology != null) {
            port.inStateLane(
                    () -> {
                        topology.observeChanges(this::publishPeerObservation);
                        return null;
                    });
        } else {
            peerObservation =
                    new PeerObservationRoot(
                            localDescriptor,
                            Map.of(),
                            Set.of(),
                            this.selectedRoutes,
                            null,
                            Map.of());
        }
        this.spotNode =
                new ZLinkJavaRawSpotNode(
                        this, spotStateLane == null ? new ZLinkStateLane() : spotStateLane);
    }

    ZLinkServiceOperationRegistry operationRegistry() {
        return operations;
    }

    ZLinkStateLane sourceTransportLane() {
        return transportStateLane;
    }

    <T> CompletionStage<T> inSourceTurn(
            java.util.function.Supplier<CompletionStage<T>> submission) {
        if (transportStateLane.isOnLane()) return submission.get();
        var flow = ZLinkFlowContext.current();
        if (ZLinkBlockingCalls.mayWaitForLaneTurn()) {
            return transportStateLane.awaitResult(() -> ZLinkFlowContext.call(flow, submission));
        }
        return transportStateLane
                .runAsync(() -> ZLinkFlowContext.call(flow, submission))
                .thenCompose(stage -> stage);
    }

    @Override
    public String name() {
        return meshName;
    }

    @Override
    public void setDispatchErrorReporter(ZLinkDispatchErrorReporter reporter) {
        dispatchErrorReporter = Objects.requireNonNull(reporter, "reporter");
    }

    @Override
    public int[] actorCreateFailure(String actorId, RoutingId sourceRid, Throwable failure) {
        int[] terminal =
                ZLinkInternalMeshNode.super.actorCreateFailure(actorId, sourceRid, failure);
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        if (reporter != null
                && ZLinkRequestFailureMapping.incoming(terminal[1])
                        == ZLinkFrameworkErrorKind.INTERNAL_FAILURE) {
            reporter.report(
                    ZLinkDispatchErrorSurface.SPOT_ACTOR,
                    ZLinkDispatchMessageKind.ACTOR_REQUEST,
                    ZLinkDispatchErrorReporter.reasonFrom(failure, terminal[1]),
                    ZLinkDispatchErrorAction.REPLY_ERROR,
                    "zlink.actor-create",
                    null,
                    null,
                    null,
                    actorId,
                    sourceRid,
                    null,
                    unwrap(failure));
        }
        return terminal;
    }

    void reportStaleBoundSessionRelay(
            String actorId,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            String packetName,
            String correlationId,
            boolean request,
            ZLinkFrameworkException failure) {
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        if (reporter == null) return;
        if (request) {
            if (reporter.errorsEnabled()) {
                reporter.report(
                        new ZLinkDispatchFailure(
                                ZLinkDispatchErrorSurface.STREAM_SESSION,
                                ZLinkDispatchMessageKind.REQUEST,
                                ZLinkDispatchErrorReason.STALE_TARGET,
                                ZLinkDispatchErrorAction.REPLY_ERROR,
                                packetName,
                                null,
                                null,
                                null,
                                actorId,
                                sourceNodeRid.toString(),
                                correlationId,
                                null,
                                null,
                                null,
                                null,
                                failure,
                                sourceSessionRid.toString()));
            }
            return;
        }
        var point = reporter.flow().begin(ZLinkMessageFlowOutcome.DROPPED);
        if (point == null) return;
        point.trace(
                new ZLinkMessageFlowEvent(
                        ZLinkTraceEventId.MESSAGE_FLOW,
                        ZLinkMessageFlowOutcome.DROPPED,
                        ZLinkMessageFlowResult.DROPPED,
                        ZLinkDispatchErrorSurface.STREAM_SESSION,
                        ZLinkDispatchMessageKind.SEND,
                        packetName,
                        null,
                        null,
                        null,
                        null,
                        correlationId,
                        sourceNodeRid.toString(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        actorId,
                        null,
                        null,
                        ZLinkDispatchErrorReason.STALE_TARGET,
                        null,
                        failure.getClass().getSimpleName(),
                        failure.getMessage(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        sourceSessionRid.toString()));
    }

    @Override
    public void setPeerAuthorityResolver(ZLinkInternalMeshNode.PeerAuthorityResolver resolver) {
        peerAuthorityResolver = Objects.requireNonNull(resolver, "resolver");
    }

    @Override
    public void confirmLocalOwnerFence(ZLinkInternalMeshNode.PeerAuthorityFence confirmed) {
        var descriptor = localDescriptor;
        var current = localAuthorityFence;
        if (descriptor != null
                && descriptor.nodeRoutingId().equals(confirmed.sourceNodeRid())
                && descriptor.lifecycleGeneration() == confirmed.sourceNodeGeneration()
                && (current == null
                        || current.ownerId().equals(confirmed.ownerId())
                                && current.ownerLeaseGeneration()
                                        <= confirmed.ownerLeaseGeneration()))
            localAuthorityFence = confirmed;
    }

    @Override
    public CompletionStage<Void> refreshLocalAuthorityFence() {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (resolver == null || descriptor == null || routingId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("local MeshNode authority resolver is unavailable"));
        }
        return resolver.resolve(meshName, routingId, descriptor.lifecycleGeneration())
                .thenAccept(
                        resolved ->
                                confirmLocalOwnerFence(
                                        resolved.orElseThrow(
                                                () ->
                                                        new IllegalStateException(
                                                                "local MeshNode authority"
                                                                        + " descriptor is not live"))));
    }

    ZLinkInternalMeshNode.PeerAuthorityFence localAuthorityFence() {
        return localAuthorityFence;
    }

    @Override
    public long localAuthorityLeaseGeneration() {
        ZLinkInternalMeshNode.PeerAuthorityFence local = localAuthorityFence;
        // A raw MeshNode without a configured durable authority resolver is
        // the in-process backend used by the focused runtime tests. It still
        // needs a nonzero wire fence; the durable Framework integration
        // replaces this value when the local authority fence is refreshed.
        return local == null ? 1L : local.ownerLeaseGeneration();
    }

    byte[] encodeLocalSpotAccepted(
            String sourceSpotId,
            String targetSpotId,
            long targetSpotGeneration,
            byte[] metadata,
            List<Message> parts,
            Long replyRouteId) {
        var message =
                localSpotMessage(
                        sourceSpotId, targetSpotId, targetSpotGeneration, metadata, replyRouteId);
        return message == null ? new byte[0] : encodeLocalSpotAccepted(message, metadata, parts);
    }

    byte[] encodeLocalSpotAccepted(
            ZLinkServiceM6BWireCodec.SpotMessage message, byte[] metadata, List<Message> parts) {
        var local = localAuthorityFence;
        return ZLinkServiceFrozenRecordCodec.encodeSpot(
                local, local, message, metadata, wire.encodeFrameworkMultipartFrame(parts));
    }

    byte[] encodeAcceptedInstanceSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            ZLinkServiceM6BWireCodec.InstanceRouteFence target,
            byte[] metadata,
            List<Message> parts) {
        return ZLinkServiceFrozenRecordCodec.encodeInstanceSpot(
                source, header, target, metadata, wire.encodeFrameworkMultipartFrame(parts));
    }

    ZLinkServiceM6BWireCodec.SpotMessage localSpotMessage(
            String sourceSpotId,
            String targetSpotId,
            long targetSpotGeneration,
            byte[] metadata,
            Long replyRouteId) {
        return localSpotMessage(
                sourceSpotId,
                targetSpotId,
                targetSpotGeneration,
                metadata,
                replyRouteId,
                UUID.randomUUID());
    }

    ZLinkServiceM6BWireCodec.SpotMessage localSpotMessage(
            String sourceSpotId,
            String targetSpotId,
            long targetSpotGeneration,
            byte[] metadata,
            Long replyRouteId,
            UUID operation) {
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long ownerGeneration =
                spots.spotAuthorityOwnerGeneration(routingId, targetSpotId, targetSpotGeneration);
        long ownerLeaseGeneration =
                spots.spotAuthorityOwnerLeaseGeneration(
                        routingId, targetSpotId, targetSpotGeneration);
        if (localAuthorityFence == null
                || descriptor == null
                || ownerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            return null;
        }
        return new ZLinkServiceM6BWireCodec.SpotMessage(
                replyRouteId != null,
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA,
                replyRouteId,
                operation.getMostSignificantBits(),
                operation.getLeastSignificantBits(),
                0,
                sourceSpotId,
                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                        targetSpotId,
                        targetSpotGeneration,
                        routingId,
                        descriptor.lifecycleGeneration(),
                        ownerGeneration,
                        ownerLeaseGeneration));
    }

    ZLinkServiceM6BWireCodec.ActorMessage localActorMessage(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestId,
            UUID operationId) {
        if (localAuthorityFence == null) {
            return null;
        }
        var target =
                localActorMessageTarget(
                        actor,
                        sourceNodeRid,
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence);
        if (target == null) return null;
        return localActorMessage(
                target,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                requestId,
                operationId);
    }

    ZLinkServiceM6BWireCodec.ActorMessage localActorMessage(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestId) {
        return localActorMessage(
                target,
                sourceSessionRid,
                sourceBindingGeneration,
                sourceSessionSequence,
                requestId,
                UUID.randomUUID());
    }

    ZLinkServiceM6BWireCodec.ActorMessage localActorMessage(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestId,
            UUID operation) {
        var boundSession =
                sourceSessionRid == null
                        ? null
                        : new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                sourceSessionRid, sourceBindingGeneration, sourceSessionSequence);
        return new ZLinkServiceM6BWireCodec.ActorMessage(
                requestId != 0,
                0,
                requestId == 0 ? null : requestId,
                operation.getMostSignificantBits(),
                operation.getLeastSignificantBits(),
                0,
                null,
                target,
                boundSession);
    }

    byte[] encodeLocalActorAccepted(
            ZLinkServiceM6BWireCodec.ActorMessage message, List<Message> parts) {
        if (message == null) return new byte[0];
        ZLinkInternalMeshNode.PeerAuthorityFence local = localAuthorityFence;
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                local, local, message, Map.of(), wire.encodeFrameworkMultipartFrame(parts));
    }

    byte[] encodeLocalActorAccepted(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestId,
            String packetName,
            Map<String, String> metadata,
            byte[] payload) {
        ZLinkInternalMeshNode.PeerAuthorityFence local = localAuthorityFence;
        if (local == null) {
            return new byte[0];
        }
        var target =
                localActorMessageTarget(
                        actor,
                        sourceNodeRid,
                        sourceSessionRid,
                        sourceBindingGeneration,
                        sourceSessionSequence);
        if (target == null) return new byte[0];
        UUID operation = UUID.randomUUID();
        var message =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        requestId != 0,
                        metadata == null || metadata.isEmpty()
                                ? 0
                                : ServiceWireConstants.FLAG_METADATA,
                        requestId == 0 ? null : requestId,
                        operation.getMostSignificantBits(),
                        operation.getLeastSignificantBits(),
                        0,
                        null,
                        target,
                        sourceSessionRid == null
                                ? null
                                : new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                        sourceSessionRid,
                                        sourceBindingGeneration,
                                        sourceSessionSequence));
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                local,
                local,
                message,
                metadata == null ? Map.of() : metadata,
                wire.encodeApplicationPayload(
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                packetName, LEGACY_JSON_CONTENT_TYPE, payload)));
    }

    private ZLinkServiceM6BWireCodec.ActorRouteFence localActorMessageTarget(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence) {
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (descriptor == null
                || sourceNodeRid == null
                || sourceSessionRid == null && !routingId.equals(sourceNodeRid)
                || sourceSessionRid != null
                        && (sourceBindingGeneration <= 0 || sourceSessionSequence <= 0)) {
            return null;
        }
        return ((ZLinkJavaRawSpotNode) spotNode())
                .localActorRoute(actor, descriptor.lifecycleGeneration());
    }

    @Override
    public void setBind(String endpoint) {
        requireCreated();
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalArgumentException("bind endpoint is required");
        }
        bindEndpoint = endpoint;
    }

    @Override
    public void setAdvertiseHost(String host) {
        requireCreated();
        advertiseHost = host == null || host.isBlank() ? null : host;
    }

    @Override
    public void addChannel(String channelName) {
        requireCreated();
        channelWeights.putIfAbsent(requireChannel(channelName), 100);
    }

    @Override
    public void setChannelWeight(String channelName, int weight) {
        inDescriptorStateLane(
                () -> {
                    setChannelWeightCore(channelName, weight);
                    return null;
                });
    }

    private void setChannelWeightCore(String channelName, int weight) {
        if (weight < 0 || weight > 10_000) {
            throw new IllegalArgumentException("channel weight must be in 0..10000");
        }
        String validatedChannel = requireChannel(channelName);
        if (!channelWeights.containsKey(validatedChannel)) {
            throw new IllegalArgumentException("channel is not registered: " + validatedChannel);
        }
        Integer previous = channelWeights.put(validatedChannel, weight);
        ZLinkServiceNodeDescriptor current = localDescriptor;
        if (current == null || previous == weight) {
            return;
        }
        List<ZLinkServiceNodeDescriptor.Channel> channels =
                channelWeights.entrySet().stream()
                        .sorted(Map.Entry.comparingByKey())
                        .map(
                                entry ->
                                        new ZLinkServiceNodeDescriptor.Channel(
                                                entry.getKey(), entry.getValue()))
                        .toList();
        ZLinkServiceNodeDescriptor updated =
                descriptor(
                        current.lifecycleGeneration(),
                        Math.addExact(current.descriptorRevision(), 1),
                        channels,
                        current.state());
        publishLocalDescriptor(updated);
    }

    @Override
    public Map<String, Integer> channelWeights() {
        return Map.copyOf(channelWeights);
    }

    @Override
    public int placementWeight() {
        return placementWeight;
    }

    @Override
    public void setPlacementWeight(int weight) {
        inDescriptorStateLane(
                () -> {
                    setPlacementWeightCore(weight);
                    return null;
                });
    }

    private void setPlacementWeightCore(int weight) {
        if (weight < 0 || weight > 10_000) {
            throw new IllegalArgumentException("placement weight must be in 0..10000");
        }
        int previous = placementWeight;
        placementWeight = weight;
        ZLinkServiceNodeDescriptor current = localDescriptor;
        if (current == null || previous == weight) {
            return;
        }
        ZLinkServiceNodeDescriptor updated =
                descriptor(
                        current.lifecycleGeneration(),
                        Math.addExact(current.descriptorRevision(), 1),
                        current.channels(),
                        current.state());
        publishLocalDescriptor(updated);
    }

    @Override
    public void setObjectRole(ZLinkMeshNodeObjectRole role) {
        requireCreated();
        objectRole =
                switch (Objects.requireNonNull(role, "role")) {
                    case NONE -> ZLinkServiceNodeDescriptor.ObjectRole.NONE;
                    case CLIENT -> ZLinkServiceNodeDescriptor.ObjectRole.CLIENT;
                    case SERVER -> ZLinkServiceNodeDescriptor.ObjectRole.SERVER;
                };
    }

    @Override
    public void setRoutingId(RoutingId value) {
        requireCreated();
        routingId = Objects.requireNonNull(value, "routingId");
    }

    @Override
    public void setRouterSocketConfig(RouterSocketConfig config) {
        routerSocketConfig = Objects.requireNonNull(config, "config");
    }

    @Override
    public void setRouterReceiveTimeout(Duration value) {
        routerReceiveTimeout = Objects.requireNonNull(value, "value");
    }

    @Override
    public void start() {
        requireCreated();
        if (bindEndpoint == null) {
            throw new IllegalStateException("bind endpoint is required");
        }
        if (routingId == null) {
            routingId = RoutingId.from(UUID.randomUUID());
        }
        // The receive pump is this ROUTER's one route observer (Core ROUTER §10.1).
        RouterSocket opened = port.openRouter(routingId, true);
        try {
            ZLinkJavaSocketOptions.applyRouterHighWaterMarks(opened, routerSocketConfig);
            if (routerReceiveTimeout != null) {
                opened.options().recvTimeout(routerReceiveTimeout);
            }
            // RouteMesh admission is peer-initiated when automatic discovery
            // chooses the other node as the deterministic dialer. Enable the
            // ZMTP probe on this ROUTER before bind so that an inbound,
            // store-expected connection is promoted to a usable route and
            // its HELLO reaches this node's admission pump. Node configures
            // the same option on every raw mesh router.
            opened.options().probe(true);
            // A reconnect of a fixed RID completes through connection
            // handover (mesh-node §7.1): the new pipe takes over the RID's
            // selected route and Core reports a new route generation. The
            // .NET, C++ and Node mesh routers use the same policy.
            opened.options().handover(true);
            // Closing this ROUTER discards its unsent output, as the .NET, C++ and Node mesh
            // routers do. The Core default linger (-1) keeps the socket open for a reply queued
            // to a peer that has already shut down, and context termination then waits for it.
            opened.options().linger(Duration.ZERO);
            var queue = applicationJobQueue;
            if (queue != null) {
                // Apply the host's current absolute receive-flow state before
                // this ROUTER becomes visible through bind or its receive
                // poller. A failed initial application aborts startup.
                receiveFlowRegistration =
                        queue.registerReceiveFlowTarget(opened.options()::receiveFlowState);
            }
            opened.bind(bindEndpoint);
            String boundEndpoint = opened.options().lastEndpoint();
            if (boundEndpoint != null && !boundEndpoint.isBlank()) {
                // Location discovery must advertise the actual listener when
                // the caller requested an ephemeral port. Otherwise a peer
                // selected as the connection initiator dials :0 and the
                // RouteMesh never reaches channel admission.
                bindEndpoint = boundEndpoint;
            }
            // Register the single Framework-owned receive/completion poller
            // after the socket is configured and before the mesh can submit
            // any request. This is the same lifecycle boundary as the .NET
            // raw service's Start method.
            port.ensureReceivePollerRegistered(opened);
            router = opened;
            long lifecycle = positiveRandomLong();
            List<ZLinkServiceNodeDescriptor.Channel> descriptorChannels =
                    channelWeights.entrySet().stream()
                            .sorted(Map.Entry.comparingByKey())
                            .map(
                                    entry ->
                                            new ZLinkServiceNodeDescriptor.Channel(
                                                    entry.getKey(), entry.getValue()))
                            .toList();
            localDescriptor =
                    descriptor(
                            lifecycle,
                            1,
                            descriptorChannels,
                            ZLinkServiceNodeDescriptor.State.PREPARING);
            topology = topologyFactory.apply(localDescriptor, transportStateLane);
            port.inStateLane(
                    () -> {
                        topology.observeChanges(this::publishPeerObservation);
                        return null;
                    });
            state = MeshNodeState.STARTED;
            state = MeshNodeState.READY;
            signalStateChanged();
            startPump();
            if (!deferServiceReadyPublication) {
                markServiceReady();
            }
        } catch (RuntimeException failure) {
            // The service-port owner closes the opened ROUTER. Its close path
            // first removes the receive-flow target, so a late queue
            // transition cannot call a socket that failed to start.
            try {
                close();
            } catch (RuntimeException cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            state = MeshNodeState.ERROR;
            signalLifecycleEnded();
            throw failure;
        }
    }

    @Override
    public void deferServiceReadyPublication() {
        inDescriptorStateLane(
                () -> {
                    requireCreated();
                    deferServiceReadyPublication = true;
                    return null;
                });
    }

    @Override
    public void markServiceReady() {
        inDescriptorStateLane(
                () -> {
                    markServiceReadyCore();
                    return null;
                });
    }

    private void markServiceReadyCore() {
        if (state != MeshNodeState.READY) {
            throw new IllegalStateException(
                    "raw MeshNode must be READY before service readiness is published");
        }
        ZLinkServiceNodeDescriptor current = localDescriptor;
        if (current == null || current.state() == ZLinkServiceNodeDescriptor.State.SERVING) {
            return;
        }
        if (current.state() != ZLinkServiceNodeDescriptor.State.PREPARING) {
            throw new IllegalStateException(
                    "raw MeshNode has an invalid descriptor state: " + current.state());
        }
        ZLinkServiceNodeDescriptor updated =
                descriptor(
                        current.lifecycleGeneration(),
                        Math.addExact(current.descriptorRevision(), 1),
                        current.channels(),
                        ZLinkServiceNodeDescriptor.State.SERVING);
        publishLocalDescriptor(updated);
    }

    @Override
    public void setPeerAdmissionSealGate(java.util.function.BooleanSupplier gate) {
        peerAdmissionSealed = Objects.requireNonNull(gate, "gate");
    }

    @Override
    public void markServiceDraining() {
        inDescriptorStateLane(
                () -> {
                    ZLinkServiceNodeDescriptor current = localDescriptor;
                    if (current != null
                            && state != MeshNodeState.STOPPED
                            && current.state() != ZLinkServiceNodeDescriptor.State.DRAINING) {
                        state = MeshNodeState.DRAINING;
                        publishLocalDescriptor(
                                descriptor(
                                        current.lifecycleGeneration(),
                                        Math.addExact(current.descriptorRevision(), 1),
                                        current.channels(),
                                        ZLinkServiceNodeDescriptor.State.DRAINING));
                    }
                    return null;
                });
    }

    void publishLocalDescriptor(ZLinkServiceNodeDescriptor updated) {
        localDescriptor = updated;
        var targets =
                port.inStateLane(
                        () -> {
                            topology.publishLocal(updated);
                            return topology.peers().stream()
                                    .map(peer -> peer.descriptor().nodeRoutingId())
                                    .toList();
                        });
        signalStateChanged();
        byte[] update = wire.encodeAdmission(ServiceWireConstants.COMMAND_UPDATE, updated);
        for (RoutingId target : targets) {
            var exchange = helloExchanges.get(target);
            if (exchange == null) {
                trySendAdmissionControl(target, List.of(update));
            }
        }
    }

    @Override
    public long connectPeer(String endpoint) {
        return connectPeer(endpoint, null);
    }

    @Override
    public long connectPeer(String endpoint, RoutingId expectedRoutingId) {
        //  A declared peer routing id fences the endpoint and the transport
        //  security identity, not the routing id twice: the descriptor's
        //  securityIdentity is the plaintext placeholder every language
        //  encodes. Expecting the routing id here rejected every non-Java
        //  peer. An endpoint-only intent keeps "no constraint" (null).
        return connectPeer(
                endpoint,
                expectedRoutingId,
                0,
                expectedRoutingId == null
                        ? null
                        : ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
    }

    @Override
    public long connectPeer(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity) {
        if (!descriptorStateLane.isOnLane()) {
            return inDescriptorStateLane(
                    () ->
                            connectPeer(
                                    endpoint,
                                    expectedRoutingId,
                                    expectedLifecycleGeneration,
                                    expectedSecurityIdentity));
        }
        return replacePeerConnection(
                endpoint, expectedRoutingId, expectedLifecycleGeneration, expectedSecurityIdentity);
    }

    private long createPeerConnection(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity) {
        RouterSocket current = requireStarted();
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalArgumentException("peer endpoint is required");
        }
        //  Write-time normalization (endpoint notation policy §2.3): the
        //  acceptance point for a manually connected peer endpoint.
        String normalizedEndpoint = ZLinkEndpointNotation.normalize(endpoint);
        //  0 means "no lifecycle constraint"; every other 64-bit pattern is
        //  a valid opaque CSPRNG generation token, including the ~50% that
        //  read back as a negative long (spec 13 §7.1 -- the token is never
        //  judged by numeric magnitude).
        long intent = nextIntent.getAndIncrement();
        peerIntents.put(
                intent,
                new PeerIntent(
                        normalizedEndpoint,
                        expectedRoutingId,
                        expectedLifecycleGeneration,
                        expectedSecurityIdentity,
                        System.currentTimeMillis()));
        closedPeerIntents.remove(intent);
        closeRequestedPeerIntents.remove(intent);
        peerIntentRoutingIds.remove(intent);
        if (expectedRoutingId != null) {
            rejectedPeers.remove(expectedRoutingId);
        }
        try {
            // Publish the intent and its admission fence before native
            // connect can deliver an inproc HELLO/ADMIT. Registering after
            // connect lets the caller-side initialization erase a rejection
            // that already arrived on the pump thread.
            current.connect(normalizedEndpoint);
        } catch (RuntimeException failure) {
            peerIntents.remove(intent);
            closedPeerIntents.remove(intent);
            closeRequestedPeerIntents.remove(intent);
            peerIntentRoutingIds.remove(intent);
            signalStateChanged(expectedRoutingId);
            throw failure;
        }
        signalStateChanged(expectedRoutingId);
        return intent;
    }

    @Override
    public long replacePeerConnection(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity) {
        if (!descriptorStateLane.isOnLane()) {
            return inDescriptorStateLane(
                    () ->
                            replacePeerConnection(
                                    endpoint,
                                    expectedRoutingId,
                                    expectedLifecycleGeneration,
                                    expectedSecurityIdentity));
        }
        requireStarted();
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalArgumentException("peer endpoint is required");
        }
        //  Write-time normalization (endpoint notation policy §2.3): keep
        //  the staleIntentIds lookup below and the connectPeer() call it
        //  delegates to comparing on the same normalized form.
        String normalizedEndpoint = ZLinkEndpointNotation.normalize(endpoint);
        // Channel topology §8: an unchanged descriptor keeps its current intent.
        Long matching =
                peerIntents.entrySet().stream()
                        .filter(
                                entry ->
                                        normalizedEndpoint.equals(entry.getValue().endpoint())
                                                && Objects.equals(
                                                        expectedRoutingId,
                                                        entry.getValue().expectedRoutingId())
                                                && expectedLifecycleGeneration
                                                        == entry.getValue()
                                                                .expectedLifecycleGeneration()
                                                && Objects.equals(
                                                        expectedSecurityIdentity,
                                                        entry.getValue().expectedSecurityIdentity())
                                                && !closeRequestedPeerIntents.contains(
                                                        entry.getKey())
                                                && !closedPeerIntents.contains(entry.getKey()))
                        .map(Map.Entry::getKey)
                        .findFirst()
                        .orElse(null);
        if (matching != null) return matching;
        //  See the opaque-token note on connectPeer above: 0 is "no
        //  constraint", any other 64-bit pattern is a valid generation.
        List<Long> staleIntentIds =
                peerIntents.entrySet().stream()
                        .filter(entry -> normalizedEndpoint.equals(entry.getValue().endpoint()))
                        .map(Map.Entry::getKey)
                        .toList();
        for (long staleIntentId : staleIntentIds) {
            if (!peerIntentIsClosed(staleIntentId)) {
                requestPeerIntentClose(staleIntentId);
                throw new systems.zlink.framework.runtime.internal.backend
                        .ZLinkPeerIntentClosePendingException();
            }
        }
        // requestPeerIntentClose already terminated the shared endpoint. Do
        // not issue the same endpoint termination once per stale intent; an
        // endpoint may have both a startup intent and a descriptor intent.
        staleIntentIds.forEach(intentId -> removePeerConnection(intentId, false));
        return createPeerConnection(
                normalizedEndpoint,
                expectedRoutingId,
                expectedLifecycleGeneration,
                expectedSecurityIdentity);
    }

    boolean peerIntentIsClosed(long connectionIntentId) {
        PeerIntent intent = peerIntents.get(connectionIntentId);
        return intent == null || closedPeerIntents.contains(connectionIntentId);
    }

    boolean hasLivePeerIntent(String endpoint) {
        return peerIntents.entrySet().stream()
                .filter(entry -> endpoint.equals(entry.getValue().endpoint()))
                .anyMatch(
                        entry ->
                                !closedPeerIntents.contains(entry.getKey())
                                        && intentHasSelectedRoute(
                                                entry.getKey(), entry.getValue()));
    }

    @Override
    public boolean isPeerConnectionClosing(long connectionIntentId) {
        return closeRequestedPeerIntents.contains(connectionIntentId);
    }

    private void requestPeerIntentClose(long connectionIntentId) {
        PeerIntent intent = peerIntents.get(connectionIntentId);
        if (intent == null
                || router == null
                || !closeRequestedPeerIntents.add(connectionIntentId)) {
            return;
        }
        pendingPeerCloseRequests.add(new PeerCloseRequest(connectionIntentId, intent.endpoint()));
        port.signalReceiveOwner(router);
        signalStateChanged(intent.expectedRoutingId());
    }

    void drainPeerCloseRequests() {
        PeerCloseRequest request = pendingPeerCloseRequests.poll();
        if (request == null) return;
        do {
            PeerIntent intent = peerIntents.get(request.connectionIntentId());
            RouterSocket current = router;
            if (intent == null
                    || current == null
                    || !closeRequestedPeerIntents.contains(request.connectionIntentId())) {
                continue;
            }
            try {
                current.disconnect(request.endpoint());
            } catch (RuntimeException failure) {
                if (!request.endpoint().startsWith("inproc://")) {
                    closeRequestedPeerIntents.remove(request.connectionIntentId());
                }
                // An inproc peer can disappear before this pump reaches the
                // exact close. Keep its request until Core reports no selected
                // route for the intent's peer. A non-inproc transport retries
                // from a later descriptor observation.
            }
        } while ((request = pendingPeerCloseRequests.poll()) != null);
        // Selected-route changes already settle outstanding closes in observeSelectedRoutes.
        // Without a new close request or route snapshot, that decision has no new input.
        finishRequestedIntentCloses();
    }

    @Override
    public void removePeerConnection(long connectionIntentId) {
        removePeerConnection(connectionIntentId, true);
    }

    private void removePeerConnection(long connectionIntentId, boolean disconnectEndpoint) {
        if (!descriptorStateLane.isOnLane()) {
            inDescriptorStateLane(
                    () -> {
                        removePeerConnection(connectionIntentId, disconnectEndpoint);
                        return null;
                    });
            return;
        }
        PeerIntent removed = peerIntents.remove(connectionIntentId);
        closedPeerIntents.remove(connectionIntentId);
        closeRequestedPeerIntents.remove(connectionIntentId);
        RoutingId learnedRoutingId = peerIntentRoutingIds.remove(connectionIntentId);
        if (removed == null) return;
        RoutingId target =
                removed.expectedRoutingId() == null
                        ? learnedRoutingId
                        : removed.expectedRoutingId();
        if (target != null) {
            notRequiredPeers.remove(target);
            rejectedPeers.remove(target);
        }
        if (router != null && disconnectEndpoint) {
            router.disconnect(removed.endpoint());
        }
        retireUnownedPeer(target);
    }

    @Override
    public CompletionStage<Void> observePeerAdmissionExpectation(
            RoutingId peerRid,
            String endpoint,
            long lifecycleGeneration,
            String securityIdentity,
            ZLinkMeshNodeObjectRole objectRole) {
        return runDescriptorTurn(
                () ->
                        port.stateLane()
                                .runNowOrQueue(
                                        () -> {
                                            peerAdmissionExpectations.put(
                                                    Objects.requireNonNull(peerRid, "peerRid"),
                                                    new PeerAdmissionExpectation(
                                                            endpoint,
                                                            lifecycleGeneration,
                                                            securityIdentity,
                                                            objectRole));
                                            discardEndedAdmissionFromPreviousLifecycle(
                                                    peerRid, lifecycleGeneration);
                                            publishPeerObservation();
                                            return null;
                                        })
                                .thenCompose(
                                        ignored ->
                                                runDescriptorTurn(
                                                        () -> {
                                                            signalStateChanged(peerRid);
                                                            return CompletableFuture.completedStage(
                                                                    null);
                                                        })));
    }

    @Override
    public CompletionStage<Void> refreshSessionFences(
            List<ZLinkAutoConnectPeer> descriptors, ZLinkLocationRepository repository) {
        return runDescriptorTurn(
                        () ->
                                port.stateLane()
                                        .runNowOrQueue(
                                                () -> {
                                                    for (var row : descriptors) {
                                                        if (row.nodeRid().equals(routingId()))
                                                            continue;
                                                        peerAdmissionExpectations.computeIfPresent(
                                                                row.nodeRid(),
                                                                (rid, old) -> {
                                                                    discardEndedAdmissionFromPreviousLifecycle(
                                                                            rid, row.generation());
                                                                    return new PeerAdmissionExpectation(
                                                                            old.endpoint(),
                                                                            row.generation(),
                                                                            old.securityIdentity(),
                                                                            old.objectRole(),
                                                                            row.ownerId(),
                                                                            row
                                                                                    .ownerLeaseGeneration());
                                                                });
                                                    }
                                                    publishPeerObservation();
                                                    return null;
                                                })
                                        .thenCompose(
                                                ignored ->
                                                        runDescriptorTurn(
                                                                () -> {
                                                                    for (var row : descriptors) {
                                                                        if (!row.nodeRid()
                                                                                .equals(
                                                                                        routingId()))
                                                                            signalStateChanged(
                                                                                    row.nodeRid());
                                                                    }
                                                                    return CompletableFuture
                                                                            .completedStage(null);
                                                                })))
                .thenCompose(
                        ignored ->
                                ((ZLinkJavaRawSpotNode) spotNode())
                                        .refreshSessionFences(descriptors, repository));
    }

    private static <T> CompletionStage<T> unconfirmedSessionFence() {
        return CompletableFuture.failedFuture(
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Session fence awaits Location polling confirmation"));
    }

    boolean sessionFenceCurrent(RoutingId rid, long lifecycle, String ownerId, long generation) {
        if (rid.equals(routingId())) {
            var local = localAuthorityFence;
            return local == null || local.identifies(rid, lifecycle, ownerId, generation);
        }
        var observed = peerAdmissionExpectations.get(rid);
        return observed == null
                || observed.ownerId() == null
                || observed.lifecycleGeneration() == lifecycle
                        && observed.ownerId().equals(ownerId)
                        && observed.leaseGeneration() == generation;
    }

    @Override
    public CompletionStage<Void> forgetPeerAdmissionExpectation(RoutingId peerRid) {
        return runDescriptorTurn(
                () -> {
                    if (peerAdmissionExpectations.remove(peerRid) != null) {
                        publishPeerObservation();
                        return retireUnownedPeer(peerRid);
                    }
                    return CompletableFuture.completedStage(null);
                });
    }

    private CompletionStage<Void> retireUnownedPeer(RoutingId target) {
        if (target == null || hasPeerExpectation(target)) {
            signalStateChanged(target);
            return CompletableFuture.completedStage(null);
        }
        knownPeerChannels.remove(target);
        return port.stateLane()
                .runNowOrQueue(
                        () -> {
                            endedAdmissions.remove(target);
                            disconnectAdmitted(target, admittedConnectionId(target));
                            return topology == null || topology.peer(target).isEmpty();
                        })
                .thenCompose(
                        absent ->
                                runDescriptorTurn(
                                        () -> {
                                            if (absent) signalLifecycleEnded(target);
                                            return CompletableFuture.completedStage(null);
                                        }));
    }

    private record StateObserver(
            RoutingId target, Runnable routeChanged, Runnable lifecycleEnded) {}

    @Override
    public AutoCloseable onStateChanged(Runnable listener) {
        return observeState(null, listener, listener);
    }

    @Override
    public AutoCloseable onPeerStateChanged(
            RoutingId target, Runnable routeChanged, Runnable lifecycleEnded) {
        return observeState(Objects.requireNonNull(target, "target"), routeChanged, lifecycleEnded);
    }

    private AutoCloseable observeState(
            RoutingId target, Runnable routeChanged, Runnable lifecycleEnded) {
        var observer =
                new StateObserver(
                        target,
                        Objects.requireNonNull(routeChanged, "routeChanged"),
                        Objects.requireNonNull(lifecycleEnded, "lifecycleEnded"));
        stateListeners.add(observer);
        deliverStateSignal(() -> notifyStateChanged(observer));
        return () -> stateListeners.removeIf(current -> current == observer);
    }

    /** Local descriptor changes are observations, not target route progress. */
    void signalStateChanged() {
        signalStateChanged(null);
    }

    private void signalStateChanged(RoutingId target) {
        publishStateChanged(
                observer -> observer.target() == null || observer.target().equals(target));
    }

    private void publishStateChanged(Predicate<StateObserver> matches) {
        if (stateListeners.isEmpty()) return;
        deliverStateSignal(
                () -> stateListeners.stream().filter(matches).forEach(this::notifyStateChanged));
    }

    ZLinkStateLane descriptorStateLaneForTest() {
        return descriptorStateLane;
    }

    private void signalLifecycleEnded() {
        signalLifecycleEnded(null);
    }

    CompletionStage<Void> signalLifecycleEnded(RoutingId target) {
        var observers =
                stateListeners.stream()
                        .filter(
                                observer ->
                                        target == null
                                                || observer.target() == null
                                                || observer.target().equals(target))
                        .toList();
        if (observers.isEmpty()) return CompletableFuture.completedFuture(null);
        return deliverStateSignal(
                () ->
                        observers.forEach(
                                observer ->
                                        notifyStateListener(observer, observer.lifecycleEnded())));
    }

    private CompletionStage<Void> deliverStateSignal(Runnable signal) {
        // Enter after the publishing turn. Callbacks may enter another owner
        // and must never occupy the shared deadline executor.
        return CompletableFuture.completedStage(null)
                .thenComposeAsync(
                        unused -> descriptorStateLane.runAsync(() -> null),
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .thenRunAsync(signal, ZLinkExecutionSubmission.infrastructureExecutor())
                .whenComplete(
                        (unused, failure) -> {
                            if (failure != null)
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "MeshNode state publication failed",
                                        failure);
                        });
    }

    private void notifyStateChanged(StateObserver observer) {
        if (observer.target() != null && rejectedPeers.contains(observer.target()))
            notifyStateListener(observer, observer.lifecycleEnded());
        notifyStateListener(observer, observer.routeChanged());
    }

    private void notifyStateListener(StateObserver observer, Runnable callback) {
        if (stateListeners.stream().noneMatch(current -> current == observer)) return;
        try {
            callback.run();
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "MeshNode state observer failed",
                    failure);
        }
    }

    @Override
    public CompletionStage<Void> preparePeerConnectionAsync(
            String endpoint,
            RoutingId peerRid,
            long lifecycleGeneration,
            String securityIdentity,
            Duration timeout) {
        String normalized = ZLinkEndpointNotation.normalize(endpoint);
        var admitted = new CompletableFuture<Void>();
        var selectedIntent = new CompletableFuture<Long>();
        long started = System.nanoTime();
        Runnable inspect =
                () ->
                        descriptorStateLane
                                .runAsync(
                                        () -> {
                                            if (admitted.isDone()) return null;
                                            try {
                                                if (!selectedIntent.isDone()) {
                                                    try {
                                                        selectedIntent.complete(
                                                                replacePeerConnection(
                                                                        normalized,
                                                                        peerRid,
                                                                        lifecycleGeneration,
                                                                        securityIdentity));
                                                    } catch (
                                                            systems.zlink.framework.runtime.internal
                                                                            .backend
                                                                            .ZLinkPeerIntentClosePendingException
                                                                    pending) {
                                                        return null;
                                                    }
                                                }
                                                long intent = selectedIntent.getNow(null);
                                                PeerIntent selected = peerIntents.get(intent);
                                                if (selected == null
                                                        || closeRequestedPeerIntents.contains(
                                                                intent)
                                                        || closedPeerIntents.contains(intent)) {
                                                    admitted.completeExceptionally(
                                                            new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .UNAVAILABLE,
                                                                    "peer connection intent"
                                                                            + " ended"));
                                                    return null;
                                                }
                                                if (isReadyPeer(selected)) admitted.complete(null);
                                            } catch (RuntimeException failure) {
                                                admitted.completeExceptionally(failure);
                                            }
                                            return null;
                                        })
                                .whenComplete(
                                        (unused, failure) -> {
                                            if (failure != null)
                                                admitted.completeExceptionally(failure);
                                        });
        AutoCloseable registration = onStateChanged(inspect);
        var result =
                ZLinkExecutionSubmission.orTimeout(
                                admitted,
                                Math.max(0, timeout.toNanos() - (System.nanoTime() - started)),
                                TimeUnit.NANOSECONDS)
                        .exceptionally(
                                failure -> {
                                    if (unwrap(failure) instanceof TimeoutException)
                                        throw new CompletionException(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                                        "peer admission deadline exceeded",
                                                        failure));
                                    throw new CompletionException(unwrap(failure));
                                })
                        .toCompletableFuture();
        ZLinkCompletionBridge.forwardCancellation(result, admitted);
        result.whenComplete(
                (unused, failure) -> {
                    try {
                        registration.close();
                    } catch (Exception cleanupFailure) {
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () -> "peer admission observer cleanup failed",
                                cleanupFailure);
                    }
                });
        return result;
    }

    @Override
    public MeshNodeStatus status() {
        PeerObservationRoot observation = peerObservation;
        ZLinkServiceNodeDescriptor descriptor = observation.local();
        return new MeshNodeStatus(
                state,
                routingId,
                meshName,
                bindEndpoint,
                descriptor == null ? 0 : descriptor.lifecycleGeneration(),
                descriptor == null ? 0 : descriptor.descriptorRevision(),
                channelWeights.size(),
                peerIntents.size(),
                Math.toIntExact(observation.ready().size()),
                0,
                0,
                0,
                0,
                0,
                System.currentTimeMillis());
    }

    @Override
    public List<MeshPeerEntry> peers() {
        List<MeshPeerEntry> peers = new ArrayList<>();
        visitPeers(
                peerObservation,
                (rid, peerState, descriptor, intentId, intent, automatic) -> {
                    if (descriptor != null) {
                        var matchingIntent = findExpectedPeer(rid, descriptor.advertisedEndpoint());
                        peers.add(
                                new MeshPeerEntry(
                                        rid,
                                        matchingIntent == null
                                                ? descriptor.advertisedEndpoint()
                                                : matchingIntent.getValue().endpoint(),
                                        matchingIntent == null ? 0 : matchingIntent.getKey(),
                                        matchingIntent == null
                                                ? MeshPeerSource.DISCOVERY
                                                : MeshPeerSource.MANUAL,
                                        peerState,
                                        descriptor.lifecycleGeneration(),
                                        descriptor.descriptorRevision(),
                                        descriptor.channels().size(),
                                        0,
                                        currentTimeMillis.getAsLong()));
                    } else if (intent != null) {
                        peers.add(
                                new MeshPeerEntry(
                                        rid,
                                        intent.endpoint(),
                                        intentId,
                                        MeshPeerSource.MANUAL,
                                        peerState,
                                        0,
                                        0,
                                        0,
                                        0,
                                        intent.createdAtMs()));
                    } else {
                        peers.add(
                                new MeshPeerEntry(
                                        rid,
                                        automatic.endpoint(),
                                        0,
                                        MeshPeerSource.DISCOVERY,
                                        peerState,
                                        automatic.lifecycleGeneration(),
                                        0,
                                        0,
                                        0,
                                        automatic.observedAtMs()));
                    }
                });
        return List.copyOf(peers);
    }

    @Override
    public RouteMeshTopology readRouteMeshTopology(
            List<ZLinkMeshPeerSnapshot> previousPeers, List<String> channelNames) {
        // No lane: the observation root is a volatile immutable value, and the intent,
        // not-required,
        // rejected and closed sets are concurrent collections written from the descriptor lane, the
        // transport lane and caller threads. No single lane owns them, so this reads them the same
        // way peers() does.
        var topology = new RouteMeshTopology.Builder(previousPeers, channelNames.size());
        visitPeers(
                peerObservation,
                (rid, peerState, descriptor, ignoredId, ignoredIntent, ignoredAutomatic) -> {
                    topology.addPeer(rid, peerState);
                    if (peerState == MeshPeerState.ADMITTED) {
                        var channels = descriptor.channels();
                        for (int index = 0; index < channelNames.size(); index++) {
                            String name = channelNames.get(index);
                            for (int channelIndex = 0;
                                    channelIndex < channels.size();
                                    channelIndex++) {
                                var channel = channels.get(channelIndex);
                                if (channel.name().equals(name)) {
                                    if (channel.weight() > 0) topology.addReadyTarget(index);
                                    break;
                                }
                            }
                        }
                    }
                });
        return topology.finish(state);
    }

    @FunctionalInterface
    private interface PeerVisitor {
        void accept(
                RoutingId rid,
                MeshPeerState state,
                ZLinkServiceNodeDescriptor descriptor,
                long intentId,
                PeerIntent intent,
                AutomaticNotRequiredPeer automatic);
    }

    private void visitPeers(PeerObservationRoot observation, PeerVisitor visitor) {
        for (var peer : observation.peers().values()) {
            var descriptor = peer.descriptor();
            var rid = descriptor.nodeRoutingId();
            visitor.accept(
                    rid,
                    observation.ready().contains(rid)
                            ? MeshPeerState.ADMITTED
                            : MeshPeerState.CONNECTING,
                    descriptor,
                    0,
                    null,
                    null);
        }
        // The intent and automatic maps retain the public list's existing sort orders.
        peerIntents.forEach(
                (id, intent) -> {
                    var rid = intent.expectedRoutingId();
                    if (rid != null && !observation.peers().containsKey(rid)) {
                        visitor.accept(rid, unadmittedPeerState(rid, id), null, id, intent, null);
                    }
                });
        automaticNotRequiredPeers.forEach(
                (rid, peer) -> {
                    if (!observation.peers().containsKey(rid) && !hasExpectedPeer(rid)) {
                        visitor.accept(rid, MeshPeerState.NOT_REQUIRED, null, 0, null, peer);
                    }
                });
    }

    private MeshPeerState unadmittedPeerState(RoutingId rid, Long intentId) {
        if (notRequiredPeers.contains(rid)) return MeshPeerState.NOT_REQUIRED;
        if (rejectedPeers.contains(rid)) return MeshPeerState.ERROR;
        // CLOSED records intent closure (mesh-node §7.1), not route absence.
        return closedPeerIntents.contains(intentId)
                ? MeshPeerState.CLOSED
                : MeshPeerState.CONNECTING;
    }

    private boolean hasExpectedPeer(RoutingId rid) {
        if (peerIntents.isEmpty()) return false;
        for (var intent : peerIntents.values()) {
            if (rid.equals(intent.expectedRoutingId())) return true;
        }
        return false;
    }

    Optional<Integer> classifyNodeSendTarget(RoutingId targetNodeRid) {
        // An admitted peer is a sendable target unless, without an intent, it is marked not
        // required. The common case reads the topology once and leaves the intent scan to the
        // other targets; the decisions below stay the same.
        ZLinkServiceTopologyRegistry admitted = topology;
        if (admitted != null
                && !automaticNotRequiredPeers.containsKey(targetNodeRid)
                && admitted.peerOrNullFromOwner(targetNodeRid) != null) {
            return Optional.empty();
        }
        Map.Entry<Long, PeerIntent> selectedIntent = null;
        for (Map.Entry<Long, PeerIntent> entry : peerIntents.entrySet()) {
            if (targetNodeRid.equals(entry.getValue().expectedRoutingId())
                    && (selectedIntent == null || entry.getKey() < selectedIntent.getKey())) {
                selectedIntent = entry;
            }
        }
        if (selectedIntent != null) {
            PeerIntent intent = selectedIntent.getValue();
            if (isReadyPeer(intent)
                    || (topology != null && topology.peerOrNullFromOwner(targetNodeRid) != null)) {
                return Optional.empty();
            }
            if (notRequiredPeers.contains(targetNodeRid)) {
                return Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND);
            }
            if (rejectedPeers.contains(targetNodeRid)
                    || closedPeerIntents.contains(selectedIntent.getKey())) {
                return Optional.of(ZLinkOneWayCalls.ROUTE_NOT_CONNECTED);
            }
            return Optional.empty();
        }
        if (automaticNotRequiredPeers.containsKey(targetNodeRid)) {
            return Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        }
        ZLinkServiceTopologyRegistry current = topology;
        return current != null && current.peerOrNullFromOwner(targetNodeRid) != null
                ? Optional.empty()
                : Optional.of(ZLinkOneWayCalls.TARGET_NOT_FOUND);
    }

    void requireNodeRequestTarget(RoutingId targetNodeRid) {
        if (!isObjectClientNodeDirectTarget(targetNodeRid)) {
            if (routingId.equals(targetNodeRid)) return;
            var classification = classifyNodeSendTarget(targetNodeRid);
            if (classification.isEmpty()) return;
            // This status is recorded only after local admission rejection or intent closure.
            // An intent still connecting or waiting for ADMIT enters durable request admission.
            if (classification.orElseThrow() == ZLinkOneWayCalls.ROUTE_NOT_CONNECTED) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "RouteMesh node request route is not connected: " + targetNodeRid);
            }
            // The reconciler can publish a descriptor before issuing the connection intent.
            if (peerAdmissionExpectations.containsKey(targetNodeRid)) return;
        }
        throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NOT_FOUND,
                "RouteMesh node request target was not found: " + targetNodeRid);
    }

    @Override
    public boolean isCanonicalRelocationTargetAdmitted(
            RoutingId peerRid, long lifecycleGeneration) {
        PeerObservationRoot observation = peerObservation;
        var peer = observation.peers().get(peerRid);
        return peer != null
                && peer.descriptor().lifecycleGeneration() == lifecycleGeneration
                && observation.ready().contains(peerRid);
    }

    @Override
    public void markPeerConnectionNotRequired(
            RoutingId peerRid, String endpoint, long lifecycleGeneration) {
        knownPeerChannels.remove(peerRid);
        automaticNotRequiredPeers.put(
                peerRid,
                new AutomaticNotRequiredPeer(
                        endpoint, lifecycleGeneration, currentTimeMillis.getAsLong()));
        signalStateChanged(peerRid);
    }

    @Override
    public void clearPeerConnectionNotRequired(RoutingId peerRid) {
        automaticNotRequiredPeers.remove(peerRid);
        signalStateChanged(peerRid);
    }

    @Override
    public PeerChannels peerChannels(RoutingId peerRid, long lifecycleGeneration) {
        PeerObservationRoot observation = peerObservation;
        var peer = observation.peers().get(peerRid);
        List<ZLinkServiceNodeDescriptor.Channel> ordered =
                (peer == null
                                ? List.<ZLinkServiceNodeDescriptor.Channel>of()
                                : peer.descriptor().channels())
                        .stream()
                                .sorted(
                                        Comparator.comparing(
                                                ZLinkServiceNodeDescriptor.Channel::name))
                                .toList();
        return new PeerChannels(
                ordered.stream().map(ZLinkServiceNodeDescriptor.Channel::name).toList(),
                ordered.stream().map(ZLinkServiceNodeDescriptor.Channel::weight).toList());
    }

    @Override
    public MeshNodeMonitor openMonitor() {
        return new ZLinkJavaRawMeshMonitor(this::status);
    }

    @Override
    public List<RoutingId> configuredPeerIds() {
        Set<RoutingId> peers = new java.util.HashSet<>(peerAdmissionExpectations.keySet());
        peers.addAll(automaticNotRequiredPeers.keySet());
        peerIntents.forEach(
                (id, intent) -> {
                    RoutingId peer =
                            intent.expectedRoutingId() != null
                                    ? intent.expectedRoutingId()
                                    : peerIntentRoutingIds.get(id);
                    if (peer != null) {
                        peers.add(peer);
                    }
                });
        PeerObservationRoot observation = peerObservation;
        peers.addAll(observation.peers().keySet());
        peers.remove(routingId);
        return List.copyOf(peers);
    }

    @Override
    public boolean isPeerTransportConnected(RoutingId peerRid) {
        // peers.connected counts the RIDs that have a Core-selected route.
        return peerObservation.selectedRoutes().containsKey(peerRid);
    }

    @Override
    public long readyPeerCount() {
        PeerObservationRoot observation = peerObservation;
        return observation.peers().values().stream()
                .filter(
                        peer ->
                                peer.descriptor().state()
                                        == ZLinkServiceNodeDescriptor.State.SERVING)
                .filter(peer -> observation.ready().contains(peer.descriptor().nodeRoutingId()))
                .count();
    }

    @Override
    public long readyChannelMemberCount(String channelName) {
        PeerObservationRoot observation = peerObservation;
        var counts = observation.readyChannelCounts();
        return counts == null ? 0 : counts.getOrDefault(requireChannel(channelName), 0L);
    }

    @Override
    public List<Long> connectionIntentIds() {
        return peerIntents.keySet().stream().sorted().toList();
    }

    @Override
    public void startDispatch(Consumer<ZLinkMeshDispatchRecord> value) {
        receiver = Objects.requireNonNull(value, "receiver");
    }

    @Override
    public void setApplicationReceiver(ZLinkMeshApplicationReceiver value) {
        ZLinkMeshApplicationReceiver receiver =
                Objects.requireNonNull(value, "applicationReceiver");
        applicationReceiver = receiver;
        spotNode.setApplicationReceiver(receiver);
    }

    @Override
    public void setApplicationJobQueue(ZLinkApplicationJobQueue value) {
        applicationJobQueue = Objects.requireNonNull(value, "applicationJobQueue");
    }

    void executeApplication(Runnable task) {
        applicationDispatch.execute(Objects.requireNonNull(task, "task"));
    }

    @Override
    public ZLinkInternalSpotNode spotNode() {
        return spotNode;
    }

    @Override
    public Optional<RoutingId> selectPlacementTarget() {
        ZLinkServiceTopologyRegistry current = topology;
        return current == null
                ? Optional.empty()
                : current.selectPlacement(this::isReadyPeer)
                        .map(peer -> peer.descriptor().nodeRoutingId());
    }

    @Override
    public RoutingId routingId() {
        return routingId;
    }

    private boolean isReadyPeer(PeerIntent intent) {
        ZLinkServiceTopologyRegistry current = topology;
        if (current == null || intent.expectedRoutingId() == null) {
            return false;
        }
        return current.peerFromOwner(intent.expectedRoutingId())
                .filter(
                        peer ->
                                ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                                        intent.endpoint(),
                                        intent.expectedSecurityIdentity(),
                                        intent.expectedLifecycleGeneration(),
                                        peer.descriptor()))
                .map(this::isReadyPeer)
                .orElse(false);
    }

    private boolean isReadyPeer(ZLinkServiceTopologyRegistry.Peer peer) {
        return topology.isReady(peer);
    }

    private boolean isRouteReady(RoutingId peerRid) {
        var current = topology;
        return current != null && current.isReady(peerRid);
    }

    boolean canRequestCanonicalActorJoin(ZLinkInternalMeshNode.CanonicalActorJoinRequest request) {
        Objects.requireNonNull(request, "request");
        if (!hasCompleteCanonicalActorJoinFence(request)) {
            return false;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> peer =
                topology == null
                        ? Optional.empty()
                        : topology.peerFromOwner(request.targetNodeRid());
        // Route selection only. The receiving Spot owner alone checks the Spot
        // authority and lease fence carried by command 28 (design principles
        // "제어 결정과 요청 수락의 소유", Actor membership §4).
        return peer.isPresent()
                && peer.orElseThrow().descriptor().lifecycleGeneration()
                        == request.targetNodeGeneration()
                && peer.orElseThrow()
                        .descriptor()
                        .protocolCapabilities()
                        .contains(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.CanonicalActorJoinReply> requestCanonicalActorJoin(
            ZLinkInternalMeshNode.CanonicalActorJoinRequest request, Duration timeout) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(timeout, "timeout");
        final long correlation = allocateCorrelation();
        final List<byte[]> frames;
        try {
            byte[] payload = request.applicationPayload();
            var join = ServiceWireV1.ActorJoin.newBuilder()
                    .setCorrelation(correlation)
                    .setActor(ServiceWireV1.ActorRouteFence.newBuilder()
                            .setActorId(request.actor().actorId())
                            .setActorObjectGeneration(request.actor().generation())
                            .setTargetNodeRid(ByteString.copyFrom(request.actor().nodeRid().toBytes()))
                            .setTargetNodeGeneration(request.actorNodeGeneration())
                            .setExpectedAuthorityOwnerGeneration(request.actorAuthorityOwnerGeneration())
                            .setExpectedOwnerLeaseGeneration(request.actorOwnerLeaseGeneration()))
                    .setEntry(request.entry())
                    .setTargetSpot(ServiceWireV1.SpotRouteFence.newBuilder()
                            .setSpotId(request.targetSpotId())
                            .setSpotObjectGeneration(request.targetSpotGeneration())
                            .setTargetNodeRid(ByteString.copyFrom(request.targetNodeRid().toBytes()))
                            .setTargetNodeGeneration(request.targetNodeGeneration())
                            .setExpectedAuthorityOwnerGeneration(request.targetAuthorityOwnerGeneration())
                            .setExpectedOwnerLeaseGeneration(request.targetOwnerLeaseGeneration()))
                    .setPayloadDescriptor(ServiceWireV1.PayloadDescriptor.newBuilder()
                            .setPacketName(request.packetName()).setContentType(request.contentType()));
            var record = ServiceWireV1.ServiceRecord.newBuilder().setActorJoin(join).build();
            ZLinkServiceM6AWireCodec.validateRecord(record, 2, payload.length);
            frames = List.of(record.toByteArray(), payload);
        } catch (IllegalArgumentException invalid) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "canonical actorJoin request is invalid",
                            invalid));
        }
        PeerAdmissionExpectation target = observePeerRoute(request.targetNodeRid()).expectation();
        if (request.entry()
                && target != null
                && target.lifecycleGeneration() != request.targetNodeGeneration())
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Entry Spot descriptor lifecycle changed"));
        var caller =
                ZLinkServiceOperationRegistry
                        .<ZLinkInternalMeshNode.CanonicalActorJoinReply>prepareRequestOperation(
                                ZLinkServiceOperationIds.next());
        caller.requestProgress()
                .routeSelected(
                        meshName,
                        request.targetNodeRid(),
                        correlation,
                        request.targetNodeGeneration(),
                        false);
        return requestDurable(
                request.targetNodeRid(),
                () -> canRequestCanonicalActorJoin(request) ? frames : null,
                timeout,
                reply ->
                        decodeCanonicalActorJoinReply(
                                correlation,
                                request,
                                reply.stream().map(Message::toByteArray).toList()),
                null,
                request.targetNodeGeneration(),
                caller);
    }

    private static boolean hasCompleteCanonicalActorJoinFence(
            ZLinkInternalMeshNode.CanonicalActorJoinRequest request) {
        // Object/authority/lease generations are bounded counters. Lifecycle
        // generations are opaque full-range tokens, where only zero is absent.
        return request.actor().generation() > 0
                && request.actorNodeGeneration() != 0
                && request.actorAuthorityOwnerGeneration() > 0
                && request.actorOwnerLeaseGeneration() > 0
                && (request.entry()
                        ? request.targetSpotGeneration() != 0
                        : request.targetSpotGeneration() > 0)
                && request.targetNodeGeneration() != 0
                && (request.entry()
                        ? request.targetAuthorityOwnerGeneration() != 0
                        : request.targetAuthorityOwnerGeneration() > 0)
                && request.targetOwnerLeaseGeneration() > 0;
    }

    private ZLinkInternalMeshNode.CanonicalActorJoinReply decodeCanonicalActorJoinReply(
            long correlation,
            ZLinkInternalMeshNode.CanonicalActorJoinRequest request,
            List<byte[]> frames) {
        if (frames.isEmpty() || frames.size() > 2) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "canonical actorJoin reply frame count is invalid");
        }
        // A rejected Store admission is still a command-20 typed terminal.
        // Preserve its established framework mapping instead of mistaking the
        // shorter no-tail failure reply for malformed canonical success.
        if (frames.getFirst().length == 21) {
            ZLinkServiceM6AWireCodec.Reply terminal = wire.decodeReplyHeader(frames.getFirst());
            if (terminal.correlation() != correlation
                    || terminal.terminalResult() == 0
                    || frames.size() != 1) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "canonical actorJoin terminal reply is invalid");
            }
            ZLinkBackendRequestResult result = backendResult(terminal.terminalResult());
            throw ZLinkRequestFailureMapping.receivedFailure(
                    result.toFrameworkErrorKind(terminal.failureCode()),
                    "canonical actorJoin rejected by target terminal="
                            + terminal.terminalResult()
                            + " failureCode="
                            + terminal.failureCode(),
                    terminal.failureCode(),
                    ZLinkFrameworkErrorOrigin.frameworkMetadata());
        }
        final ZLinkCanonicalActorJoinReplyCodec.ActorJoinReply reply;
        try {
            reply = new ZLinkCanonicalActorJoinReplyCodec().decode(frames.getFirst());
        } catch (RuntimeException invalid) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "canonical actorJoin reply is invalid",
                    invalid);
        }
        if (reply.correlation() != correlation) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "canonical actorJoin reply correlation does not match");
        }
        ZLinkServiceM6AWireCodec.ApplicationPayload application =
                frames.size() == 2 ? wire.decodeApplicationPayload(frames.get(1)) : null;
        List<Message> applicationReply =
                application == null ? List.of() : decodeApplicationMessages(application);
        return new ZLinkInternalMeshNode.CanonicalActorJoinReply(
                reply.accepted(),
                reply.receiveChunkLimitBytes() == null ? 0L : reply.receiveChunkLimitBytes(),
                applicationReply,
                ZLinkActorJoinRecoveryCodec.canonicalHandoffId(
                        request.actor().nodeRid().toBytes(),
                        request.actor().actorId(),
                        request.actor().generation(),
                        request.actorNodeGeneration(),
                        correlation));
    }

    @Override
    public long lifecycleGeneration() {
        ZLinkServiceNodeDescriptor current = localDescriptor;
        if (current == null) {
            throw new IllegalStateException("raw MeshNode is not started");
        }
        return current.lifecycleGeneration();
    }

    @Override
    public Optional<ZLinkInternalMeshNode.PeerAuthorityFence> localSessionOwner() {
        return Optional.ofNullable(localAuthorityFence);
    }

    @Override
    public boolean matchesLocalSessionOwner(
            RoutingId rid, long lifecycle, String ownerId, long generation) {
        var current = localAuthorityFence;
        var resolver = peerAuthorityResolver;
        return current != null
                && current.sourceNodeRid().equals(rid)
                && current.sourceNodeGeneration() == lifecycle
                && current.ownerId().equals(ownerId)
                && (resolver == null
                        ? current.ownerLeaseGeneration() == generation
                        : resolver.acceptsSessionOwnerLease(current, ownerId, generation));
    }

    long bindingGenerationSeed() {
        ZLinkServiceNodeDescriptor current = localDescriptor;
        return current == null ? preStartBindingGenerationSeed : current.lifecycleGeneration();
    }

    long nodeLifecycleGeneration(RoutingId nodeRid) {
        if (routingId().equals(nodeRid)) {
            return lifecycleGeneration();
        }
        ZLinkServiceTopologyRegistry current = topology;
        ZLinkServiceTopologyRegistry.Peer peer =
                current == null ? null : current.peerOrNullFromOwner(nodeRid);
        return peer == null ? 0L : peer.descriptor().lifecycleGeneration();
    }

    CompletionStage<Void> sendNode(RoutingId target, byte[] metadata, List<Message> parts) {
        RouterSocket router = requireStarted();
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        List<Message> frames =
                encodeApplicationFrames(wire.encodeNodeSendHeader(flags), metadata, parts);
        try {
            if (topology == null || !topology.isReady(target)) {
                return CompletableFuture.failedFuture(
                        new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
            }
            return port.sendMessages(router, target, frames);
        } finally {
            Message.closeAll(frames);
        }
    }

    CompletionStage<Void> sendChannel(String channelName, byte[] metadata, List<Message> parts) {
        String selectedChannel = requireChannel(channelName);
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        RouterSocket router = requireStarted();
        List<Message> frames =
                encodeApplicationFrames(
                        wire.encodeChannelSendHeader(selectedChannel, flags), metadata, parts);
        try {
            ZLinkServiceTopologyRegistry currentTopology = topology;
            ZLinkServiceTopologyRegistry.Peer target =
                    currentTopology == null
                            ? null
                            : currentTopology.selectReadyChannelPeerFromOwner(
                                    selectedChannel,
                                    ZLinkRuntimeMetrics.enabled()
                                            ? selectionFailureObserver
                                            : null);
            if (target == null) {
                if (currentTopology == null) {
                    recordChannelSelectionFailure(
                            selectedChannel,
                            ZLinkServiceTopologyRegistry.ChannelSelectionFailure.NO_MEMBER);
                }
                return CompletableFuture.failedFuture(
                        ZLinkOneWayCalls.failureForStatus(
                                unavailableChannelStatus(selectedChannel)));
            }
            return port.sendMessages(router, target.descriptor().nodeRoutingId(), frames);
        } finally {
            Message.closeAll(frames);
        }
    }

    CompletionStage<Void> publishLogicalMulticast(
            ZLinkJavaRawSpot source,
            String channelName,
            String topic,
            byte[] metadata,
            List<Message> parts) {
        String selectedChannel = requireChannel(channelName);
        ZLinkJavaRawSpotNode currentSpots = (ZLinkJavaRawSpotNode) spotNode();
        currentSpots.enqueueLogicalMulticast(
                selectedChannel,
                topic,
                routingId,
                metadata,
                ZLinkChannelContentTypeFrame.decode(parts),
                parts);
        List<ZLinkServiceTopologyRegistry.Peer> targets =
                topology == null
                        ? List.of()
                        : topology.peers().stream()
                                .filter(
                                        peer ->
                                                isReadyLogicalMulticastTarget(
                                                        peer, selectedChannel))
                                .toList();
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        List<byte[]> frames = new ArrayList<>();
        frames.add(
                statefulWire.encodeLogicalMulticastHeader(
                        flags,
                        selectedChannel,
                        topic,
                        source == null ? routingId.toString() : source.spotId()));
        if (flags != 0) {
            frames.add(metadata.clone());
        }
        frames.add(wire.encodeFrameworkMultipartFrame(parts));
        CompletableFuture<?>[] submissions =
                targets.stream()
                        .map(
                                target ->
                                        submitLogicalMulticastTarget(
                                                target, frames, selectedChannel, topic))
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(submissions);
    }

    private boolean isReadyLogicalMulticastTarget(
            ZLinkServiceTopologyRegistry.Peer peer, String channelName) {
        return peer.descriptor().serves(channelName) && isReadyPeer(peer);
    }

    private CompletableFuture<Void> submitLogicalMulticastTarget(
            ZLinkServiceTopologyRegistry.Peer target,
            List<byte[]> frames,
            String channelName,
            String topic) {
        RoutingId targetRid = target.descriptor().nodeRoutingId();
        CompletionStage<Void> submission;
        try {
            submission = port.send(requireStarted(), targetRid, frames);
        } catch (RuntimeException failure) {
            submission = CompletableFuture.failedFuture(failure);
        }
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        if (reporter == null || !reporter.errorsEnabled()) {
            return submission.toCompletableFuture();
        }
        CompletionStage<Void> observed =
                submission.whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                reportLogicalMulticastFailure(
                                        reporter,
                                        channelName,
                                        topic,
                                        targetRid,
                                        unwrapCompletionFailure(failure));
                            }
                        });
        return observed.toCompletableFuture();
    }

    private void reportLogicalMulticastFailure(
            ZLinkDispatchErrorReporter reporter,
            String channelName,
            String topic,
            RoutingId targetRid,
            Throwable failure) {
        reporter.report(
                new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.SPOT_ROUTE,
                        ZLinkDispatchMessageKind.SEND,
                        logicalMulticastReason(failure),
                        ZLinkDispatchErrorAction.DROP,
                        null,
                        channelName,
                        topic,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        meshName,
                        targetRid.toString(),
                        failure));
    }

    private static ZLinkDispatchErrorReason logicalMulticastReason(Throwable failure) {
        if (failure instanceof ZlinkSubmitException submit) {
            return switch (submit.getResult()) {
                case BACKPRESSURED -> ZLinkDispatchErrorReason.BACKPRESSURE;
                case TERMINATED -> ZLinkDispatchErrorReason.SHUTDOWN;
                default -> ZLinkDispatchErrorReason.STALE_TARGET;
            };
        }
        return ZLinkDispatchErrorReason.STALE_TARGET;
    }

    private static Throwable unwrapCompletionFailure(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException
                        || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    CompletionStage<ZLinkBackendReceived> requestNode(
            RoutingId target,
            byte[] metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission) {
        return requestNode(
                target,
                metadata,
                parts,
                timeout,
                operationOwner,
                operationId,
                requestAdmission,
                ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                        operationId == null ? ZLinkServiceOperationIds.next() : operationId));
    }

    <R> CompletionStage<R> requestNode(
            RoutingId target,
            byte[] metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        RouterSocket router = requireStarted();
        long correlation = allocateCorrelation();
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        List<Message> frames =
                encodeApplicationFrames(
                        wire.encodeNodeRequestMessage(correlation, flags), metadata, parts);
        try {
            return request(
                    router,
                    target,
                    frames,
                    timeout,
                    correlation,
                    operationOwner,
                    operationId,
                    null,
                    requestAdmission,
                    receiver);
        } catch (RuntimeException | Error failure) {
            Message.closeAll(frames);
            throw failure;
        }
    }

    CompletionStage<ZLinkBackendReceived> requestChannel(
            String channelName,
            byte[] metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission) {
        return requestChannel(
                channelName,
                metadata,
                parts,
                timeout,
                operationOwner,
                operationId,
                requestAdmission,
                ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                        operationId == null ? ZLinkServiceOperationIds.next() : operationId));
    }

    <R> CompletionStage<R> requestChannel(
            String channelName,
            byte[] metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        String selectedChannel = requireChannel(channelName);
        RouterSocket router = requireStarted();
        long correlation = allocateCorrelation();
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        List<Message> frames =
                encodeApplicationFrames(
                        wire.encodeChannelRequestMessage(correlation, selectedChannel, flags),
                        metadata,
                        parts);
        try {
            ZLinkServiceTopologyRegistry currentTopology = topology;
            Optional<ZLinkServiceTopologyRegistry.Peer> target =
                    currentTopology == null
                            ? Optional.empty()
                            : currentTopology.selectReadyChannelFromOwner(
                                    selectedChannel,
                                    ZLinkRuntimeMetrics.enabled()
                                            ? selectionFailureObserver
                                            : null);
            if (target.isEmpty()) {
                Message.closeAll(frames);
                if (currentTopology == null) {
                    recordChannelSelectionFailure(
                            selectedChannel,
                            ZLinkServiceTopologyRegistry.ChannelSelectionFailure.NO_MEMBER);
                }
                receiver.rejectSubmission(
                        ZLinkOneWayCalls.failureForStatus(
                                unavailableChannelStatus(selectedChannel)));
                return receiver;
            }
            return request(
                    router,
                    target.orElseThrow().descriptor().nodeRoutingId(),
                    frames,
                    timeout,
                    correlation,
                    operationOwner,
                    operationId,
                    target.orElseThrow().liveness(),
                    requestAdmission,
                    receiver);
        } catch (RuntimeException | Error failure) {
            Message.closeAll(frames);
            throw failure;
        }
    }

    Optional<Integer> classifyChannelTarget(String channelName) {
        String selectedChannel = requireChannel(channelName);
        ZLinkServiceTopologyRegistry currentTopology = topology;
        if (currentTopology != null && currentTopology.hasReadyChannel(selectedChannel)) {
            return Optional.empty();
        }
        return Optional.of(unavailableChannelStatus(selectedChannel));
    }

    private int unavailableChannelStatus(String channelName) {
        boolean knownDisconnectedTarget =
                knownPeerChannels.values().stream()
                        .anyMatch(channels -> channels.containsKey(channelName));
        return knownDisconnectedTarget
                ? ZLinkOneWayCalls.ROUTE_NOT_CONNECTED
                : ZLinkOneWayCalls.TARGET_NOT_FOUND;
    }

    private void recordChannelSelectionFailure(
            String channelName, ZLinkServiceTopologyRegistry.ChannelSelectionFailure failure) {
        if (!ZLinkRuntimeMetrics.enabled()) {
            return;
        }
        String reason =
                switch (failure) {
                    case NO_MEMBER ->
                            unavailableChannelStatus(channelName)
                                            == ZLinkOneWayCalls.ROUTE_NOT_CONNECTED
                                    ? "not_ready"
                                    : "no_member";
                    case NOT_READY -> "not_ready";
                    case DRAINING -> "draining";
                };
        messageMetrics.selectionFailed(channelName, reason);
    }

    CompletionStage<Void> sendSpot(
            String sourceSpotId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            byte[] metadata,
            List<Message> parts) {
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long authorityOwnerGeneration =
                spots.spotAuthorityOwnerGeneration(
                        targetNodeRid, targetSpotId, targetSpotGeneration);
        long ownerLeaseGeneration =
                spots.spotAuthorityOwnerLeaseGeneration(
                        targetNodeRid, targetSpotId, targetSpotGeneration);
        if (targetSpotGeneration <= 0
                || authorityOwnerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND));
        }
        if (!readyTargetPeer(targetNodeRid, targetNodeGeneration)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        UUID operation = UUID.randomUUID();
        byte[] header =
                statefulWire.encodeSpotHeader(
                        false,
                        flags,
                        null,
                        operation.getMostSignificantBits(),
                        operation.getLeastSignificantBits(),
                        0,
                        sourceSpotId,
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                targetSpotId,
                                targetSpotGeneration,
                                targetNodeRid,
                                targetNodeGeneration,
                                authorityOwnerGeneration,
                                ownerLeaseGeneration));
        return port.sendMessages(
                requireStarted(), targetNodeRid, encodeApplicationFrames(header, metadata, parts));
    }

    CompletionStage<ZLinkBackendReceived> requestSpot(
            String sourceSpotId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            byte[] metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            CompletableFuture<Void> requestAdmission) {
        UUID operationId = operation.id();
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long authorityOwnerGeneration =
                spots.spotAuthorityOwnerGeneration(
                        targetNodeRid, targetSpotId, targetSpotGeneration);
        long ownerLeaseGeneration =
                spots.spotAuthorityOwnerLeaseGeneration(
                        targetNodeRid, targetSpotId, targetSpotGeneration);
        if (targetNodeGeneration == 0
                || targetSpotGeneration <= 0
                || authorityOwnerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new ZlinkRequestException(RequestResult.NOT_CONNECTED));
        }
        Message applicationFrame = wire.encodeFrameworkMultipartMessage(parts);
        long correlation = allocateCorrelation();
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        List<Message> frames = new ArrayList<>();
        try {
            frames.add(
                    Message.from(
                            statefulWire.encodeSpotHeader(
                                    true,
                                    flags,
                                    correlation,
                                    operationId.getMostSignificantBits(),
                                    operationId.getLeastSignificantBits(),
                                    0,
                                    sourceSpotId,
                                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                            targetSpotId,
                                            targetSpotGeneration,
                                            targetNodeRid,
                                            targetNodeGeneration,
                                            authorityOwnerGeneration,
                                            ownerLeaseGeneration))));
            if (flags != 0) {
                frames.add(Message.from(metadata));
            }
            frames.add(applicationFrame);
            var completion = new CompletableFuture<ZLinkBackendReceived>();
            ZLinkCompletionBridge.forwardCancellation(operation.completion(), completion);
            BiConsumer<ZLinkBackendReceived, Throwable> terminal =
                    (reply, failure) -> {
                        if (failure != null) completion.completeExceptionally(failure);
                        else
                            ZLinkCompletionBridge.completeOrDiscard(
                                    completion, reply, ZLinkBackendReceived::close);
                    };
            runAdmissionTurn(
                            () -> {
                                registerRelocationReply(
                                        operationOwner,
                                        castSpotRequestOperation(operation),
                                        correlation,
                                        reply ->
                                                relocatedSpotReply(
                                                        targetNodeRid,
                                                        targetSpotId,
                                                        correlation,
                                                        reply));
                                admitRequest(
                                        targetNodeRid,
                                        operationOwner,
                                        operation,
                                        terminal,
                                        frames,
                                        requestAdmission,
                                        (admittedTimeout, progress) ->
                                                port.requestMessagesTo(
                                                        requireStarted(),
                                                        targetNodeRid,
                                                        frames,
                                                        admittedTimeout,
                                                        replyFrames ->
                                                                completeSpotRequest(
                                                                        targetNodeRid,
                                                                        targetSpotId,
                                                                        correlation,
                                                                        RequestResult.OK,
                                                                        replyFrames),
                                                        failure ->
                                                                completeSpotRequest(
                                                                        targetNodeRid,
                                                                        targetSpotId,
                                                                        correlation,
                                                                        requestTerminal(failure),
                                                                        List.of()),
                                                        terminal,
                                                        null,
                                                        requestAdmission),
                                        targetNodeGeneration);
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    Message.closeAll(frames);
                                    completion.completeExceptionally(failure);
                                }
                            });
            return completion;
        } catch (RuntimeException | Error failure) {
            Message.closeAll(frames);
            applicationFrame.close();
            throw failure;
        }
    }

    private ZLinkBackendReceived completeSpotRequest(
            RoutingId targetNodeRid,
            String targetSpotId,
            long correlation,
            RequestResult result,
            List<Message> frames) {
        if (result != RequestResult.OK) {
            return new ZLinkBackendReceived(
                    backendResult(result),
                    Optional.of(targetNodeRid),
                    Optional.of(targetSpotId),
                    Optional.of(correlation),
                    List.of());
        }
        try {
            if (frames.isEmpty() || frames.size() > 2) {
                throw new IllegalArgumentException("invalid Spot reply frame count");
            }
            ZLinkServiceM6AWireCodec.Reply header =
                    wire.decodeReplyHeader(frames.getFirst().dataBuffer());
            if (header.correlation() != correlation
                    || (header.terminalResult() == 0) != (frames.size() == 2)) {
                throw new IllegalArgumentException("Spot reply terminal mismatch");
            }
            List<Message> replyParts =
                    header.terminalResult() == 0
                            ? ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrame(
                                    frames.get(1).dataBuffer())
                            : List.of();
            return new ZLinkBackendReceived(
                    header.terminalResult() == 0
                            ? ZLinkBackendRequestResult.OK
                            : backendResult(header.terminalResult()),
                    header.failureCode(),
                    Optional.of(targetNodeRid),
                    Optional.of(targetSpotId),
                    Optional.of(correlation),
                    replyParts);
        } catch (RuntimeException failure) {
            return new ZLinkBackendReceived(
                    ZLinkBackendRequestResult.PROTOCOL_ERROR,
                    Optional.of(targetNodeRid),
                    Optional.of(targetSpotId),
                    Optional.of(correlation),
                    List.of());
        }
    }

    CompletionStage<Void> sendActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target, List<Message> parts) {
        ZLinkBackendActorRef actor = target.actor();
        if (!readyTargetPeer(actor.nodeRid(), target.targetNodeGeneration())) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        UUID operation = UUID.randomUUID();
        List<byte[]> frames =
                List.of(
                        statefulWire.encodeActorHeader(
                                false,
                                0,
                                null,
                                operation.getMostSignificantBits(),
                                operation.getLeastSignificantBits(),
                                0,
                                null,
                                target),
                        wire.encodeFrameworkMultipartFrame(parts));
        return port.send(requireStarted(), actor.nodeRid(), frames);
    }

    boolean forwardRelocationSpot(
            ZLinkServiceM6BWireCodec.SpotMessage stale,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            byte[] metadata,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        Objects.requireNonNull(stale, "stale");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(parts, "parts");
        Consumer<Throwable> onFailure = failure == null ? ignored -> {} : failure;
        if (spotForwardRejection(stale.messageFollowHopCount(), target) != null) {
            return false;
        }
        List<byte[]> frames = new ArrayList<>();
        frames.add(
                statefulWire.encodeSpotHeader(
                        stale.request(),
                        stale.flags(),
                        stale.correlation(),
                        stale.operationHigh(),
                        stale.operationLow(),
                        stale.messageFollowHopCount() + 1,
                        stale.sourceSpotId(),
                        target));
        if ((stale.flags() & ServiceWireConstants.FLAG_METADATA) != 0) {
            frames.add(Objects.requireNonNull(metadata, "metadata").clone());
        }
        frames.add(wire.encodeFrameworkMultipartFrame(parts));
        if (stale.request()) {
            port.request(
                            requireStarted(),
                            target.targetNodeRid(),
                            frames,
                            Duration.ofSeconds(30),
                            null)
                    .whenComplete(
                            (replyFrames, requestFailure) ->
                                    forwardRelocationReply(
                                            stale.correlation(),
                                            requestTerminal(requestFailure),
                                            replyFrames == null ? List.of() : replyFrames,
                                            reply,
                                            onFailure));
        } else {
            port.send(requireStarted(), target.targetNodeRid(), frames)
                    .whenComplete(
                            (ignored, sendFailure) -> {
                                if (sendFailure != null) {
                                    onFailure.accept(unwrap(sendFailure));
                                }
                            });
        }
        parts.forEach(Message::close);
        return true;
    }

    CompletionStage<List<Message>> forwardMessageFollowActor(
            ZLinkServiceM6BWireCodec.ActorMessage stale,
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts) {
        Objects.requireNonNull(stale, "stale");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(parts, "parts");
        if (stale.messageFollowHopCount() >= ZLinkServiceMessageFollowWireCodec.MAX_HOP_COUNT) {
            parts.forEach(Message::close);
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Message Follow hop limit exceeded"));
        }
        if (!readyTargetPeer(target.actor().nodeRid(), target.targetNodeGeneration())) {
            parts.forEach(Message::close);
            return CompletableFuture.failedFuture(
                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Message Follow target route is unavailable"));
        }
        ZLinkBackendActorRef sourceActor =
                stale.sourceActor() == null
                        ? null
                        : new ZLinkBackendActorRef(
                                routingId,
                                stale.sourceActor().actorId(),
                                stale.sourceActor().generation());
        List<byte[]> frames =
                List.of(
                        statefulWire.encodeActorHeader(
                                stale.request(),
                                stale.flags(),
                                stale.correlation(),
                                stale.operationHigh(),
                                stale.operationLow(),
                                stale.messageFollowHopCount() + 1,
                                sourceActor,
                                target,
                                stale.boundSession()),
                        wire.encodeFrameworkMultipartFrame(parts));
        CompletionStage<List<Message>> forwarded;
        if (stale.request()) {
            forwarded =
                    port.request(
                                    requireStarted(),
                                    target.actor().nodeRid(),
                                    frames,
                                    Duration.ofSeconds(30),
                                    null)
                            .thenApply(
                                    replyFrames ->
                                            decodeForwardedActorReply(
                                                    stale.correlation(), replyFrames));
        } else {
            forwarded =
                    port.send(requireStarted(), target.actor().nodeRid(), frames)
                            .thenApply(ignored -> List.of());
        }
        parts.forEach(Message::close);
        return forwarded;
    }

    private List<Message> decodeForwardedActorReply(long correlation, List<byte[]> replyFrames) {
        if (replyFrames == null || replyFrames.isEmpty() || replyFrames.size() > 2) {
            throw new IllegalArgumentException("invalid Message Follow reply frame count");
        }
        ZLinkServiceM6AWireCodec.Reply replyHeader = wire.decodeReplyHeader(replyFrames.getFirst());
        if (replyHeader.correlation() != correlation) {
            throw new systems.zlink.framework.errors.ZLinkFrameworkException(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "Message Follow reply correlation does not match");
        }
        if ((replyHeader.terminalResult() == 0) != (replyFrames.size() == 2)) {
            throw new IllegalArgumentException("Message Follow reply terminal differs");
        }
        if (replyHeader.terminalResult() != 0) {
            throw new ZLinkRelayedReplyTerminalException(
                    replyHeader.terminalResult(), replyHeader.failureCode());
        }
        return replyFrames.size() < 2 ? List.of() : decodeApplicationMessages(replyFrames.get(1));
    }

    private ZLinkFrameworkErrorKind spotForwardRejection(
            int hop, ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        return hop >= ZLinkServiceMessageFollowWireCodec.MAX_HOP_COUNT
                ? ZLinkFrameworkErrorKind.UNAVAILABLE
                : peerFenceRejection(target.targetNodeRid(), target.targetNodeGeneration());
    }

    private boolean readyTargetPeer(RoutingId targetNodeRid, long targetNodeGeneration) {
        return peerFenceRejection(targetNodeRid, targetNodeGeneration) == null;
    }

    private ZLinkFrameworkErrorKind peerFenceRejection(
            RoutingId targetNodeRid, long targetNodeGeneration) {
        var current = topology;
        var peer = current == null ? null : current.peerOrNullFromOwner(targetNodeRid);
        if (peer == null || !current.isReady(peer)) {
            return ZLinkFrameworkErrorKind.UNAVAILABLE;
        }
        return peer.descriptor().lifecycleGeneration() == targetNodeGeneration
                ? null
                : ZLinkFrameworkErrorKind.INVALID_OPERATION;
    }

    /**
     * Carries the exact (terminalResult, failureCode) pair received from the relocation-forward
     * target so the relay reply preserves it (spec 32-framework-error-model:83-92).
     */
    static final class ZLinkRelayedReplyTerminalException extends RuntimeException {
        final int terminalResult;
        final int failureCode;

        ZLinkRelayedReplyTerminalException(int terminalResult, int failureCode) {
            super(
                    "relocation-forward reply terminal="
                            + terminalResult
                            + " failureCode="
                            + failureCode);
            this.terminalResult = terminalResult;
            this.failureCode = failureCode;
        }
    }

    /**
     * Maps a relocation-forward failure to the schema-valid wire pair the relay reply encodes. A
     * received terminal relays unchanged (it was validated on decode); a transport failure relays
     * its boundary terminal with none; a malformed forwarded reply relays
     * protocolError+requestProtocolError (spec 32:91-92; the schema terminal-failure-integrity rule
     * requires typed terminals to carry their exact fine code, so a bare 104+0 would itself be
     * invalid); anything else relays internalError+requestFailed (spec 32:119-120).
     */
    static int[] relayedFailurePair(Throwable relayFailure) {
        while ((relayFailure instanceof java.util.concurrent.CompletionException
                        || relayFailure instanceof java.util.concurrent.ExecutionException)
                && relayFailure.getCause() != null) {
            relayFailure = relayFailure.getCause();
        }
        if (relayFailure instanceof ZLinkRelayedReplyTerminalException relayed) {
            return new int[] {relayed.terminalResult, relayed.failureCode};
        }
        if (relayFailure instanceof ZlinkRequestException transport
                && ServiceWireConstants.validTerminalFailure(transport.getResult().value(), 0)) {
            return new int[] {
                transport.getResult().value(), (int) ServiceWireConstants.FRAMEWORK_ERROR_NONE
            };
        }
        if (relayFailure instanceof IllegalArgumentException) {
            return new int[] {
                RequestResult.PROTOCOL_ERROR.value(),
                (int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR
            };
        }
        return ZLinkRequestFailureMapping.outgoing(relayFailure);
    }

    private void forwardRelocationReply(
            Long correlation,
            RequestResult result,
            List<byte[]> replyFrames,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        if (result != RequestResult.OK) {
            failure.accept(new ZlinkRequestException(result));
            return;
        }
        try {
            if (replyFrames.isEmpty() || replyFrames.size() > 2) {
                throw new IllegalArgumentException("invalid relocation-forward reply frame count");
            }
            ZLinkServiceM6AWireCodec.Reply response =
                    wire.decodeReplyHeader(replyFrames.getFirst());
            if (!Objects.equals(response.correlation(), correlation)
                    || (response.terminalResult() == 0) != (replyFrames.size() == 2)) {
                throw new IllegalArgumentException("relocation-forward reply terminal differs");
            }
            if (response.terminalResult() != 0) {
                //  Spec 32-framework-error-model:83-92 — preserve the received
                //  terminal AND fine failure code so the relay re-encodes the
                //  real pair instead of collapsing every forwarded failure
                //  (the old path discarded response.failureCode()).
                failure.accept(
                        new ZLinkRelayedReplyTerminalException(
                                response.terminalResult(), response.failureCode()));
                return;
            }
            List<Message> decoded = decodeApplicationMessages(replyFrames.get(1));
            try {
                if (reply == null) {
                    decoded.forEach(Message::close);
                } else {
                    reply.accept(decoded);
                }
            } catch (RuntimeException callbackFailure) {
                decoded.forEach(Message::close);
                throw callbackFailure;
            }
        } catch (RuntimeException invalid) {
            failure.accept(invalid);
        }
    }

    CompletionStage<Void> sendBoundActor(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            List<Message> parts) {
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long authorityOwnerGeneration = spots.actorAuthorityOwnerGeneration(actor);
        long ownerLeaseGeneration = spots.actorAuthorityOwnerLeaseGeneration(actor);
        if (actor.generation() <= 0 || authorityOwnerGeneration <= 0 || ownerLeaseGeneration <= 0) {
            return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND));
        }
        long targetNodeGeneration = spots.actorAuthorityNodeGeneration(actor);
        if (!readyTargetPeer(actor.nodeRid(), targetNodeGeneration)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        int boundFlags =
                ServiceWireConstants.FLAG_BOUND_SESSION | ServiceWireConstants.FLAG_SOURCE_SPOT_ID;
        UUID operation = UUID.randomUUID();
        List<byte[]> frames =
                List.of(
                        statefulWire.encodeActorHeader(
                                false,
                                boundFlags,
                                null,
                                operation.getMostSignificantBits(),
                                operation.getLeastSignificantBits(),
                                0,
                                null,
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        actor,
                                        targetNodeGeneration,
                                        authorityOwnerGeneration,
                                        ownerLeaseGeneration),
                                new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                        sourceSessionRid,
                                        sourceBindingGeneration,
                                        sourceSessionSequence)),
                        wire.encodeFrameworkMultipartFrame(parts));
        return port.send(requireStarted(), actor.nodeRid(), frames);
    }

    CompletionStage<List<Message>> requestBoundActorAsync(
            ZLinkBackendActorRef actor,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long streamRequestSequence,
            List<Message> parts,
            Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("bound Actor request timeout must be positive"));
        }
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long authorityOwnerGeneration = spots.actorAuthorityOwnerGeneration(actor);
        long ownerLeaseGeneration = spots.actorAuthorityOwnerLeaseGeneration(actor);
        if (spots.actorAuthorityNodeGeneration(actor) == 0
                || actor.generation() <= 0
                || authorityOwnerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new ZlinkRequestException(RequestResult.NOT_CONNECTED));
        }
        int boundFlags =
                ServiceWireConstants.FLAG_BOUND_SESSION | ServiceWireConstants.FLAG_SOURCE_SPOT_ID;
        if (streamRequestSequence <= 0) {
            throw new IllegalArgumentException("STREAM request sequence must be positive");
        }
        long correlation = streamRequestSequence;
        UUID operation = UUID.randomUUID();
        List<byte[]> frames =
                List.of(
                        statefulWire.encodeActorHeader(
                                true,
                                boundFlags,
                                correlation,
                                operation.getMostSignificantBits(),
                                operation.getLeastSignificantBits(),
                                0,
                                null,
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        actor,
                                        spots.actorAuthorityNodeGeneration(actor),
                                        authorityOwnerGeneration,
                                        ownerLeaseGeneration),
                                new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                        sourceSessionRid,
                                        sourceBindingGeneration,
                                        sourceSessionSequence)),
                        wire.encodeFrameworkMultipartFrame(parts));
        return requestDurable(
                        actor.nodeRid(),
                        () -> frames,
                        timeout,
                        messages -> messages.stream().map(Message::toByteArray).toList(),
                        null,
                        spots.actorAuthorityNodeGeneration(actor))
                .thenApply(
                        replyFrames -> {
                            try {
                                if (replyFrames.isEmpty() || replyFrames.size() > 2) {
                                    //  Spec 32-framework-error-model:91-92 — a reply whose
                                    //  shape can't be processed is ProtocolError.
                                    throw new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                            "invalid bound Actor request reply frame count");
                                }
                                ZLinkServiceM6AWireCodec.Reply response =
                                        wire.decodeReplyHeader(replyFrames.getFirst());
                                if (response.correlation() != correlation
                                        || (response.terminalResult() == 0)
                                                != (replyFrames.size() == 2)) {
                                    throw new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                            "bound Actor request reply terminal mismatch");
                                }
                                if (response.terminalResult() != 0) {
                                    //  Classify the carried terminal + fine failure code
                                    //  via the authoritative ownership-aware translator
                                    //  instead of discarding the fine code
                                    //  (spec 32-framework-error-model:83-118). The raw
                                    //  request exception stays as the cause so upstream
                                    //  terminal-shape probes keep working.
                                    throw ZLinkRequestFailureMapping.receivedFailure(
                                            ZLinkBackendRequestResult.fromWireTerminal(
                                                            response.terminalResult())
                                                    .toFrameworkErrorKind(response.failureCode()),
                                            "bound Actor request failed: terminal="
                                                    + response.terminalResult()
                                                    + " failureCode="
                                                    + response.failureCode(),
                                            response.failureCode(),
                                            java.util.Map.of(),
                                            new ZlinkRequestException(
                                                    RequestResult.fromValue(
                                                            response.terminalResult())));
                                }
                                return decodeApplicationMessages(replyFrames.get(1));
                            } catch (ZLinkFrameworkException failure) {
                                throw failure;
                            } catch (IllegalArgumentException failure) {
                                //  A codec/malformed-wire failure (ZLinkServiceWireException
                                //  derives from IllegalArgumentException) means the reply
                                //  can't be processed -> ProtocolError
                                //  (spec 32-framework-error-model:91-92).
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "bound Actor request reply could not be processed",
                                        failure);
                            }
                        });
    }

    private boolean isReadyInstanceTarget(ZLinkServiceM6BWireCodec.InstanceRoute route) {
        // MeshNode §7.1: application records use the admitted selected route.
        // A Core route can exist before the service HELLO/ADMIT exchange.
        Optional<ZLinkServiceTopologyRegistry.Peer> peer =
                topology == null ? Optional.empty() : topology.peerFromOwner(route.targetNodeRid());
        return localDescriptor != null
                && peer.isPresent()
                && isReadyPeer(peer.orElseThrow())
                && peer.orElseThrow().descriptor().lifecycleGeneration()
                        == route.targetNodeGeneration();
    }

    CompletionStage<Void> sendInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            byte[] metadata,
            List<Message> parts) {
        if (!isReadyInstanceTarget(route)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        int flags =
                metadata == null || metadata.length == 0 ? 0 : ServiceWireConstants.FLAG_METADATA;
        java.util.UUID identity =
                route instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation
                        ? java.util.UUID.randomUUID()
                        : null;
        List<byte[]> frames = new ArrayList<>();
        frames.add(
                statefulWire.encodeInstanceSpotHeader(
                        new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                flags,
                                route,
                                true,
                                localDescriptor.lifecycleGeneration(),
                                routingId,
                                sourceSpotId,
                                false,
                                identity == null ? 0 : identity.getMostSignificantBits(),
                                identity == null ? 0 : identity.getLeastSignificantBits(),
                                null)));
        if (flags != 0) {
            frames.add(metadata.clone());
        }
        frames.add(wire.encodeFrameworkMultipartFrame(parts));
        return sendApplication(route.targetNodeRid(), frames);
    }

    @Override
    public CompletionStage<Void> submitInstanceSpotSend(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            byte[] metadata,
            List<Message> parts) {
        Objects.requireNonNull(route, "route");
        Objects.requireNonNull(parts, "parts");
        if (route.targetNodeRid().equals(routingId)) {
            return dispatchLocalInstanceSpot(
                            route,
                            stableType,
                            sourceSpotId,
                            metadata,
                            parts,
                            null,
                            null,
                            null,
                            null,
                            null)
                    .thenAccept(replyParts -> replyParts.forEach(Message::close));
        }
        return sendInstanceSpot(route, stableType, sourceSpotId, metadata, parts);
    }

    @Override
    public CompletionStage<List<Message>> requestInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            byte[] metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<List<Message>, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        Objects.requireNonNull(route, "route");
        Objects.requireNonNull(parts, "parts");
        Objects.requireNonNull(operation, "operation");
        var completion = new CompletableFuture<List<Message>>();
        operation.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) completion.completeExceptionally(failure);
                    else completion.complete(null);
                });
        if (route.targetNodeRid().equals(routingId)) {
            return dispatchLocalInstanceSpot(
                    route,
                    stableType,
                    sourceSpotId,
                    metadata,
                    parts,
                    operationOwner,
                    operation,
                    replyDecoder,
                    completion,
                    requestAdmission);
        }
        byte[] encodedPayload = wire.encodeFrameworkMultipartFrame(parts);
        byte[] ownedMetadata = metadata == null ? null : metadata.clone();
        return inSourceTurn(
                () -> {
                    if (logicalClose.get() != null) {
                        return CompletableFuture.failedFuture(
                                ZLinkFrameworkErrorOrigin.framework(
                                        ZLinkBackendRequestResult.TERMINATED.toFrameworkErrorKind(),
                                        "remote Instance Spot request cannot start"));
                    }
                    long correlation = allocateCorrelation();
                    operation
                            .requestProgress()
                            .routeSelected(
                                    meshName,
                                    route.targetNodeRid(),
                                    correlation,
                                    route.targetNodeGeneration(),
                                    false);
                    registerInstanceRelocationReply(
                            operationOwner, operation, correlation, replyDecoder);
                    UUID operationId = operation.id();
                    admitRequest(
                            route.targetNodeRid(),
                            operationOwner,
                            operation,
                            (List<Message> reply, Throwable failure) -> {
                                if (failure != null) completion.completeExceptionally(failure);
                                else
                                    ZLinkCompletionBridge.completeOrDiscard(
                                            completion, reply, Message::closeAll);
                            },
                            List.of(),
                            requestAdmission,
                            (admittedTimeout, progress) -> {
                                BiConsumer<List<byte[]>, Throwable> finished =
                                        (replyFrames, failure) ->
                                                finishInstanceSpotRequest(
                                                        completion,
                                                        correlation,
                                                        replyFrames,
                                                        failure);
                                CompletionStage<?> submitted;
                                try {
                                    int flags =
                                            ownedMetadata == null || ownedMetadata.length == 0
                                                    ? 0
                                                    : ServiceWireConstants.FLAG_METADATA;
                                    List<byte[]> frames = new ArrayList<>();
                                    frames.add(
                                            statefulWire.encodeInstanceSpotHeader(
                                                    new ZLinkServiceM6BWireCodec
                                                            .InstanceSpotMessage(
                                                            flags,
                                                            route,
                                                            true,
                                                            localDescriptor.lifecycleGeneration(),
                                                            routingId,
                                                            sourceSpotId,
                                                            true,
                                                            operationId.getMostSignificantBits(),
                                                            operationId.getLeastSignificantBits(),
                                                            correlation)));
                                    if (flags != 0) {
                                        frames.add(ownedMetadata);
                                    }
                                    frames.add(encodedPayload);
                                    submitted =
                                            port.requestTo(
                                                    requireStarted(),
                                                    route.targetNodeRid(),
                                                    frames,
                                                    admittedTimeout,
                                                    requestAdmission,
                                                    finished,
                                                    progress);
                                } catch (RuntimeException | Error failure) {
                                    finished.accept(null, failure);
                                    submitted = CompletableFuture.completedStage(null);
                                }

                                return submitted;
                            },
                            route.targetNodeGeneration());
                    return completion;
                });
    }

    @SuppressWarnings("unchecked")
    private void registerInstanceRelocationReply(
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> sourceOperation,
            long replyRoute,
            Function<List<Message>, ?> replyDecoder) {
        var operation = (ZLinkServiceOperationRegistry.Operation<Object>) sourceOperation;
        registerRelocationReply(
                operationOwner,
                operation,
                replyRoute,
                reply -> {
                    operation.requestProgress().replyReceived();
                    if (reply.relay().terminalResult() != 0) {
                        throw instanceReplyFailure(
                                reply.relay().terminalResult(), reply.relay().failureCode());
                    }
                    return replyDecoder.apply(decodeRelocationReplyParts(reply));
                });
    }

    private static RuntimeException instanceReplyFailure(int terminalResult, int failureCode) {
        return ZLinkRequestFailureMapping.receivedFailure(
                backendResult(terminalResult).toFrameworkErrorKind(failureCode),
                "remote Instance Spot request failed: terminal="
                        + terminalResult
                        + " failureCode="
                        + failureCode,
                failureCode,
                failureCode == ServiceWireConstants.FRAMEWORK_ERROR_SPOT_MOVING
                        ? ZLinkFrameworkErrorOrigin.frameworkMetadata()
                        : Map.of());
    }

    private void finishInstanceSpotRequest(
            CompletableFuture<List<Message>> completion,
            long correlation,
            List<byte[]> replyFrames,
            Throwable failure) {
        if (failure != null) {
            completion.completeExceptionally(requestFailure(failure));
            return;
        }
        if (replyFrames == null || replyFrames.isEmpty()) {
            completion.completeExceptionally(
                    ZLinkFrameworkErrorOrigin.framework(
                            ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                            "remote Instance Spot request completed without a reply"));
            return;
        }
        try {
            var header = wire.decodeReplyHeader(replyFrames.getFirst());
            if (header.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "Instance Spot request correlation mismatch");
            }
            if (header.terminalResult() != 0 || header.failureCode() != 0) {
                //  Spec 51-internal-service-wire-protocol:97 — a
                //  failed reply carries exactly the header frame; an
                //  attached tail is rejected as a protocol error
                //  before the carried terminal is honored.
                if (replyFrames.size() != 1) {
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "invalid Instance Spot failed reply frame" + " count");
                }
                //  Classify the carried terminal + fine failure code
                //  via the authoritative ownership-aware translator
                //  instead of collapsing to a generic rejection
                //  (spec 32-framework-error-model:81-118, 99-108).
                // spotMoving is a Framework admission control result. Its
                // failed reply has no metadata frame, so preserve that
                // origin locally.
                throw instanceReplyFailure(header.terminalResult(), header.failureCode());
            }
            if (replyFrames.size() != 2) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "invalid Instance Spot request reply frame count");
            }
            var payload = wire.decodeApplicationPayload(replyFrames.get(1));
            List<Message> replyParts = decodeApplicationMessages(payload);
            ZLinkCompletionBridge.completeOrDiscard(completion, replyParts, Message::closeAll);
        } catch (ZLinkFrameworkException decodeFailure) {
            completion.completeExceptionally(decodeFailure);
        } catch (IllegalArgumentException decodeFailure) {
            //  A codec/malformed-wire failure (ZLinkServiceWireException and
            //  friends derive from IllegalArgumentException) means the reply
            //  can't be processed -> ProtocolError
            //  (spec 32-framework-error-model:91-92).
            completion.completeExceptionally(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "remote Instance Spot request reply could not" + " be processed",
                            decodeFailure));
        } catch (RuntimeException decodeFailure) {
            completion.completeExceptionally(decodeFailure);
        }
    }

    /**
     * Delivers an Instance Spot message whose target is this MeshNode, like Actor and User Spot
     * create do for a local target. The message takes the same activation path as a remote one
     * (Location runtime §7.1). A send completes once the Instance Spot accepts it; a request
     * completes with its reply.
     */
    private CompletionStage<List<Message>> dispatchLocalInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            byte[] metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<List<Message>, ?> replyDecoder,
            CompletableFuture<List<Message>> completion,
            CompletableFuture<Void> requestAdmission) {
        if (logicalClose.get() != null
                || localDescriptor == null
                || route.targetNodeGeneration() != localDescriptor.lifecycleGeneration()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("local Instance Spot target is not available"));
        }
        return new LocalInstanceSubmission(
                        route,
                        sourceSpotId,
                        metadata,
                        parts,
                        operationOwner,
                        operation,
                        replyDecoder,
                        completion,
                        requestAdmission)
                .submit();
    }

    final class LocalInstanceSubmission
            implements Supplier<CompletionStage<CompletionStage<List<Message>>>> {
        private final ZLinkServiceM6BWireCodec.InstanceRoute route;
        private final String sourceSpotId;
        private final boolean request;
        private final ZLinkServiceOperationRegistry operationOwner;
        private final ZLinkServiceOperationRegistry.Operation<?> operation;
        private final Function<List<Message>, ?> replyDecoder;
        private final CompletableFuture<List<Message>> completion;
        private final CompletableFuture<Void> requestAdmission;
        private final int flags;
        private final long correlation;
        private final List<Message> messages;
        private final String contentType;
        private final ZLinkFlowContext.State activationFlow;
        private final byte[] ownedMetadata;

        LocalInstanceSubmission(
                ZLinkServiceM6BWireCodec.InstanceRoute route,
                String sourceSpotId,
                byte[] metadata,
                List<Message> parts,
                ZLinkServiceOperationRegistry operationOwner,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                Function<List<Message>, ?> replyDecoder,
                CompletableFuture<List<Message>> completion,
                CompletableFuture<Void> requestAdmission) {
            this.route = route;
            this.sourceSpotId = sourceSpotId;
            this.request = operation != null;
            this.operationOwner = operationOwner;
            this.operation = operation;
            this.replyDecoder = replyDecoder;
            this.completion = completion;
            this.requestAdmission = requestAdmission;
            this.flags =
                    metadata == null || metadata.length == 0
                            ? 0
                            : ServiceWireConstants.FLAG_METADATA;
            this.correlation = allocateCorrelation();
            this.messages = new ArrayList<>(parts.size());
            try {
                for (Message part : parts) messages.add(Message.from(part.toByteArray()));
                this.contentType = applicationContentType(messages);
                this.activationFlow = request ? null : captureInstanceActivationFlow(messages);
                this.ownedMetadata = metadata == null ? null : metadata.clone();
            } catch (RuntimeException | Error failure) {
                Message.closeAll(messages);
                throw failure;
            }
        }

        List<Message> copiedMessagesForTest() {
            return List.copyOf(messages);
        }

        CompletionStage<List<Message>> submit() {
            try {
                return ZLinkJavaRawMeshNode.this
                        .<CompletionStage<List<Message>>>inSourceTurn(this)
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure != null) Message.closeAll(messages);
                                })
                        .thenCompose(completion -> completion);
            } catch (RuntimeException | Error failure) {
                Message.closeAll(messages);
                throw failure;
            }
        }

        @Override
        public CompletionStage<CompletionStage<List<Message>>> get() {
            if (request && operationOwner.remainingTimeout(operation.id()).isZero()) {
                return CompletableFuture.failedFuture(
                        new TimeoutException("Instance Spot request deadline expired"));
            }
            UUID identity;
            InstanceReply reply;
            if (operation != null) {
                registerInstanceRelocationReply(
                        operationOwner, operation, correlation, replyDecoder);
                identity = operation.id();
                var progress = operation.requestProgress();
                progress.routeSelected(
                        meshName,
                        route.targetNodeRid(),
                        correlation,
                        route.targetNodeGeneration(),
                        true);
                reply =
                        progress.localReply(
                                parts ->
                                        ZLinkCompletionBridge.completeOrDiscard(
                                                completion, parts, Message::closeAll));
            } else {
                identity =
                        route instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation
                                ? UUID.randomUUID()
                                : null;
                reply = InstanceReply.DISCARD;
            }
            var header =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            flags,
                            route,
                            true,
                            localDescriptor.lifecycleGeneration(),
                            routingId,
                            sourceSpotId,
                            request,
                            identity == null ? 0 : identity.getMostSignificantBits(),
                            identity == null ? 0 : identity.getLeastSignificantBits(),
                            request ? correlation : null);
            CompletionStage<CompletionStage<List<Message>>> acceptedSubmission =
                    CompletableFuture.completedFuture(
                            request ? completion : CompletableFuture.completedFuture(List.of()));
            boolean accepted;
            try {
                accepted =
                        ((ZLinkJavaRawSpotNode) spotNode())
                                .enqueueRemoteInstanceSpot(
                                        routingId,
                                        header,
                                        flags == 0 ? new byte[0] : ownedMetadata,
                                        messages,
                                        contentType,
                                        reply,
                                        failure -> {
                                            recordInstanceActivationFailure(
                                                    header.route().targetSpotId(),
                                                    header.sourceNodeRid(),
                                                    failure,
                                                    request,
                                                    header.replyRouteId(),
                                                    request
                                                            ? ZLinkDispatchErrorAction.FAIL_CALLER
                                                            : ZLinkDispatchErrorAction.DROP,
                                                    activationFlow);
                                            if (request)
                                                completion.completeExceptionally(unwrap(failure));
                                        });
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
            if (!accepted) {
                var failure =
                        ZLinkFrameworkErrorOrigin.framework(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                "local Instance Spot target is not" + " materialized");
                recordInstanceActivationFailure(
                        header.route().targetSpotId(),
                        header.sourceNodeRid(),
                        failure,
                        request,
                        header.replyRouteId(),
                        request
                                ? ZLinkDispatchErrorAction.FAIL_CALLER
                                : ZLinkDispatchErrorAction.DROP,
                        activationFlow);
                return CompletableFuture.failedFuture(failure);
            }
            if (requestAdmission != null) requestAdmission.complete(null);
            return acceptedSubmission;
        }
    }

    CompletionStage<List<Message>> requestExactActor(
            ZLinkBackendActorRef actor,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        long authorityOwnerGeneration = spots.actorAuthorityOwnerGeneration(actor);
        long ownerLeaseGeneration = spots.actorAuthorityOwnerLeaseGeneration(actor);
        if (spots.actorAuthorityNodeGeneration(actor) == 0
                || actor.generation() <= 0
                || authorityOwnerGeneration <= 0
                || ownerLeaseGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "remote Actor route is not connected"));
        }
        return requestActor(
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        actor,
                        spots.actorAuthorityNodeGeneration(actor),
                        authorityOwnerGeneration,
                        ownerLeaseGeneration),
                parts,
                timeout,
                requestAdmission);
    }

    void observeLocalActorRoute(
            ZLinkServiceOperationRegistry.Operation<?> operation, long generation) {
        operation
                .requestProgress()
                .routeSelected(
                        meshName,
                        routingId,
                        operation.id().getLeastSignificantBits(),
                        generation,
                        true);
    }

    CompletionStage<List<Message>> requestActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        var completion =
                ZLinkServiceOperationRegistry.<List<Message>>prepareRequestOperation(
                        ZLinkServiceOperationIds.next());
        var retained = ZLinkJavaRawSpot.copy(parts);
        operations
                .<List<Message>>submitTerminal(
                        completion.id(),
                        timeout,
                        terminal -> {
                            requestActor(
                                    target,
                                    retained,
                                    timeout,
                                    requestAdmission,
                                    Function.identity(),
                                    Message::closeAll,
                                    Function.identity(),
                                    completion);
                            return completion;
                        },
                        Message::closeAll,
                        completion)
                .whenComplete((accepted, failure) -> Message.closeAll(retained));
        return completion;
    }

    <T> void requestActor(
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            Function<List<Message>, T> decodeReply,
            Consumer<T> discardReply,
            Function<Throwable, Throwable> mapFailure,
            ZLinkServiceOperationRegistry.Operation<T> completion) {
        ZLinkBackendActorRef actor = target.actor();
        long correlation = allocateCorrelation();
        completion
                .requestProgress()
                .routeSelected(
                        meshName,
                        actor.nodeRid(),
                        correlation,
                        target.targetNodeGeneration(),
                        false);
        UUID operationId = completion.id();
        RouterSocket current = requireStarted();
        List<Message> frames =
                encodeApplicationFrames(
                        statefulWire.encodeActorHeader(
                                true,
                                0,
                                correlation,
                                operationId.getMostSignificantBits(),
                                operationId.getLeastSignificantBits(),
                                0,
                                null,
                                target),
                        null,
                        parts);
        try {
            inSourceTurn(
                            () -> {
                                operations
                                        .submitRegistered(
                                                operationId,
                                                terminal -> {
                                                    registerActorRelocationReply(
                                                            completion,
                                                            correlation,
                                                            completion
                                                                    .requestProgress()
                                                                    .replyDecoder(decodeReply),
                                                            mapFailure);
                                                    BiConsumer<T, Throwable> receiver =
                                                            (value, failure) ->
                                                                    terminal.accept(
                                                                            value,
                                                                            failure == null
                                                                                    ? null
                                                                                    : mapFailure
                                                                                            .apply(
                                                                                                    failure));
                                                    return admitRequest(
                                                            actor.nodeRid(),
                                                            operations,
                                                            completion,
                                                            receiver,
                                                            frames,
                                                            requestAdmission,
                                                            (admittedTimeout, progress) ->
                                                                    port.requestMessagesTo(
                                                                            current,
                                                                            actor.nodeRid(),
                                                                            frames,
                                                                            admittedTimeout,
                                                                            replyFrames ->
                                                                                    decodeReply
                                                                                            .apply(
                                                                                                    decodeActorReply(
                                                                                                            correlation,
                                                                                                            replyFrames)),
                                                                            null,
                                                                            receiver,
                                                                            null,
                                                                            requestAdmission,
                                                                            progress),
                                                            target.targetNodeGeneration());
                                                },
                                                discardReply)
                                        .whenComplete(
                                                (accepted, failure) -> {
                                                    if (failure != null || !accepted)
                                                        Message.closeAll(frames);
                                                });
                                return CompletableFuture.<Void>completedFuture(null);
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    Message.closeAll(frames);
                                    operations.completeExceptionally(
                                            operationId, mapFailure.apply(failure));
                                }
                            });
        } catch (RuntimeException | Error failure) {
            Message.closeAll(frames);
            throw failure;
        }
    }

    CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bindRemoteStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long bindingGeneration,
            boolean active,
            Duration timeout) {
        if (actor.generation() <= 0 || bindingGeneration == 0 || authorityOwnerGeneration <= 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("remote Actor binding fence is invalid"));
        }
        long correlation = allocateCorrelation();
        return requestDurable(
                actor.nodeRid(),
                () -> {
                    long ownerLeaseGeneration =
                            ((ZLinkJavaRawSpotNode) spotNode())
                                    .actorAuthorityOwnerLeaseGeneration(actor);
                    if (ownerLeaseGeneration <= 0) {
                        return null;
                    }
                    var observed = peerAdmissionExpectations.get(actor.nodeRid());
                    if (observed != null
                            && observed.ownerId() != null
                            && !sessionFenceCurrent(
                                    actor.nodeRid(),
                                    targetNodeGeneration,
                                    observed.ownerId(),
                                    ownerLeaseGeneration)) return null;
                    return List.of(
                            statefulWire.encodeBoundSessionBindHeader(
                                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                            correlation,
                                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                    actor,
                                                    targetNodeGeneration,
                                                    authorityOwnerGeneration,
                                                    ownerLeaseGeneration),
                                            sessionRid,
                                            active,
                                            bindingGeneration)));
                },
                timeout,
                replies -> {
                    if (replies.size() != 1) {
                        throw new IllegalArgumentException(
                                "bound session binding reply frame count");
                    }
                    ZLinkServiceM6BWireCodec.BoundSessionBindReply reply =
                            statefulWire.decodeBoundSessionBindReply(
                                    replies.getFirst().toByteArray(), active);
                    if (reply.correlation() != correlation) {
                        throw new IllegalArgumentException(
                                "bound session binding reply correlation");
                    }
                    if (reply.terminalResult() != 0 || reply.failureCode() != 0) {
                        throw ZLinkRequestFailureMapping.receivedFailure(
                                ZLinkBackendRequestResult.fromWireTerminal(reply.terminalResult())
                                        .toFrameworkErrorKind(reply.failureCode()),
                                reply.rejectionMessage().isEmpty()
                                        ? "bound session binding was rejected"
                                        : reply.rejectionMessage(),
                                reply.failureCode(),
                                java.util.Map.of());
                    }
                    return reply;
                },
                null,
                targetNodeGeneration);
    }

    @Override
    public void setUserSpotOperationHandler(
            ZLinkInternalMeshNode.UserSpotOperationHandler handler) {
        userSpotOperationHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setActorDestroyHandler(
            Function<ZLinkServiceM6BWireCodec.ActorRouteFence, CompletionStage<Void>> handler) {
        actorDestroyHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendActorDestroy(ZLinkServiceM6BWireCodec.ActorRouteFence actor) {
        return inSourceTurn(
                () -> {
                    var socket = requireStarted();
                    var target = actor.actor().nodeRid();
                    if (!observePeerRoute(target, actor.targetNodeGeneration()).ready()) {
                        return CompletableFuture.failedFuture(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "Actor destroy owner route is unavailable"));
                    }
                    return port.send(
                            socket,
                            target,
                            List.of(statefulWire.encodeActorDestroy(allocateCorrelation(), actor)));
                });
    }

    @Override
    public void setActorCreateOperationHandler(
            ZLinkInternalMeshNode.ActorCreateOperationHandler handler) {
        actorCreateOperationHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setCanonicalActorJoinHandler(
            ZLinkInternalMeshNode.CanonicalActorJoinHandler handler) {
        canonicalActorJoinHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setApplicationStreamCodecResolver(
            Function<String, Optional<ZLinkStreamCodec>> resolver) {
        applicationStreamCodecResolver = Objects.requireNonNull(resolver, "resolver");
    }

    @Override
    public void setRelocationControlHandler(
            ZLinkInternalMeshNode.RelocationControlHandler handler) {
        relocationControlHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<byte[]> requestRelocationControl(
            RoutingId targetNodeRid, byte[] command, Duration timeout) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        byte[] payload = Objects.requireNonNull(command, "command").clone();
        Objects.requireNonNull(timeout, "timeout");
        if (payload.length == 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("relocation command payload is required"));
        }
        if (targetNodeRid.equals(routingId)) {
            var handler = relocationControlHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local relocation command handler is unavailable"));
            }
            return handler.handle(routingId, payload).thenApply(byte[]::clone);
        }
        List<Message> parts =
                List.of(Message.from(RELOCATION_CONTROL_PACKET), Message.from(payload));
        CompletionStage<ZLinkBackendReceived> request;
        try {
            request = requestNode(targetNodeRid, new byte[0], parts, timeout, null, null, null);
        } finally {
            parts.forEach(Message::close);
        }
        return request.thenApply(
                received -> {
                    try {
                        if (received.result() != ZLinkBackendRequestResult.OK
                                || received.parts().size() != 1) {
                            throw new IllegalStateException(
                                    "remote relocation command failed: " + received.result());
                        }
                        return received.parts().getFirst().toByteArray();
                    } finally {
                        received.close();
                    }
                });
    }

    @Override
    public void setCanonicalRelocationControlHandler(
            ZLinkInternalMeshNode.CanonicalRelocationControlHandler handler) {
        canonicalRelocationControlHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendCanonicalRelocationControl(
            RoutingId targetNodeRid, List<byte[]> frames) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        var record = parseCanonicalRelocationControl(frames);
        if (record.hasRelocationPrepare()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("canonical relocation prepare requires a request"));
        }
        if (targetNodeRid.equals(routingId)) {
            var handler = canonicalRelocationControlHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("local canonical relocation handler is unavailable"));
            }
            try {
                return handler.handleRecord(routingId, record, frames.size() == 2 ? frames.get(1) : null)
                        .thenApply(ignored -> null);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        return port.send(requireStarted(), targetNodeRid, frames);
    }

    @Override
    public CompletionStage<byte[]> requestCanonicalRelocationPrepare(
            RoutingId targetNodeRid,
            byte[] command,
            Duration timeout,
            CompletableFuture<Void> admission,
            long targetNodeGeneration) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        byte[] record = Objects.requireNonNull(command, "command").clone();
        Objects.requireNonNull(timeout, "timeout");
        var wireRecord = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(record));
        ZLinkServiceM6AWireCodec.validateRecord(wireRecord, 1, -1);
        if (!wireRecord.hasRelocationPrepare()) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "only canonical relocation prepare is request/reply"));
        }
        if (targetNodeRid.equals(routingId)) {
            var completion =
                    ZLinkServiceOperationRegistry.<byte[]>prepareOperation(
                            ZLinkServiceOperationIds.next());
            if (admission != null)
                completion.whenComplete(
                        (value, failure) -> {
                            if (failure != null) admission.completeExceptionally(failure);
                        });
            operations.submitTerminal(
                    completion.id(),
                    timeout,
                    terminal -> {
                        var handler = canonicalRelocationControlHandler;
                        if (handler == null)
                            throw new IllegalStateException(
                                    "local canonical relocation handler is unavailable");
                        var physical =
                                Objects.requireNonNull(
                                        handler.claimPrepare(routingId, 1L, wireRecord.getRelocationPrepare(), null),
                                        "canonical relocation handler returned null");
                        if (admission != null) admission.complete(null);
                        physical.whenComplete(
                                (reply, failure) -> {
                                    if (failure != null) {
                                        terminal.accept(null, requestFailure(failure));
                                        return;
                                    }
                                    byte[] decoded;
                                    try {
                                        decoded = canonicalPrepareReply(reply);
                                    } catch (RuntimeException | Error error) {
                                        terminal.accept(null, error);
                                        return;
                                    }
                                    terminal.accept(decoded, null);
                                });
                        return physical;
                    },
                    ignored -> {},
                    completion);
            return completion;
        }
        return requestDurable(
                targetNodeRid,
                () -> List.of(record),
                timeout,
                parts -> {
                    if (parts.size() != 1)
                        throw new IllegalStateException(
                                "canonical relocation prepare reply is invalid");
                    return canonicalPrepareReply(parts.getFirst().toByteArray());
                },
                admission,
                targetNodeGeneration);
    }

    @Override
    public void setActorLeftHandler(ZLinkInternalMeshNode.ActorLeftHandler handler) {
        actorLeftHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendActorLeft(
            RoutingId sourceNodeRid, ZLinkServiceM6BWireCodec.ActorLeft left) {
        Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
        ZLinkServiceM6BWireCodec.ActorLeft command = Objects.requireNonNull(left, "left");
        if (sourceNodeRid.equals(routingId)) {
            var handler = actorLeftHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("local Actor Left handler is unavailable"));
            }
            try {
                var descriptor = localDescriptor;
                long senderGeneration = descriptor == null ? 0L : descriptor.lifecycleGeneration();
                CompletionStage<Void> started =
                        Objects.requireNonNull(
                                handler.handle(routingId, senderGeneration, command),
                                "Actor Left handler returned null");
                observeActorLeftCompletion(started);
                return CompletableFuture.completedFuture(null);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        requireStarted();
        return port.send(
                requireStarted(), sourceNodeRid, List.of(statefulWire.encodeActorLeft(command)));
    }

    @Override
    public void setMessageFollowHandler(ZLinkInternalMeshNode.MessageFollowHandler handler) {
        messageFollowHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendMessageFollow(
            RoutingId targetNodeRid, ZLinkServiceMessageFollowWireCodec.Notice notice) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        byte[] record =
                new ZLinkServiceMessageFollowWireCodec()
                        .encode(Objects.requireNonNull(notice, "notice"));
        if (targetNodeRid.equals(routingId)) {
            var handler = messageFollowHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("local Message Follow handler is unavailable"));
            }
            try {
                handler.handle(routingId, notice);
                return CompletableFuture.completedFuture(null);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        requireStarted();
        return port.send(requireStarted(), targetNodeRid, List.of(record));
    }

    private volatile BiFunction<
                    ZLinkServiceM6BWireCodec.BoundSessionClose,
                    BooleanSupplier,
                    CompletionStage<Void>>
            boundSessionCloseHandler;

    @Override
    public void setBoundSessionCloseHandler(
            BiFunction<
                            ZLinkServiceM6BWireCodec.BoundSessionClose,
                            BooleanSupplier,
                            CompletionStage<Void>>
                    handler) {
        boundSessionCloseHandler = Objects.requireNonNull(handler);
    }

    @Override
    public CompletionStage<Void> requestBoundSessionClose(
            ZLinkServiceM6BWireCodec.BoundSessionClose request, Duration timeout) {
        var session = request.session();
        if (!sessionFenceCurrent(
                session.sessionOwnerNodeRid(),
                session.sessionOwnerNodeGeneration(),
                session.sessionOwnerId(),
                session.sessionOwnerLeaseGeneration())) return unconfirmedSessionFence();
        byte[] encoded = statefulWire.encodeBoundSessionClose(request);
        if (request.session().sessionOwnerNodeRid().equals(routingId)) {
            var requestTerminal = new CompletableFuture<Void>();
            acceptBoundSessionClose(
                            statefulWire.decodeBoundSessionClose(encoded),
                            () -> !requestTerminal.isDone())
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) requestTerminal.complete(null);
                                else requestTerminal.completeExceptionally(failure);
                            });
            return ZLinkExecutionSubmission.orTimeout(
                            requestTerminal, timeout.toNanos(), TimeUnit.NANOSECONDS)
                    .handle(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    var result =
                                            relayedFailurePair(unwrapCompletionFailure(failure));
                                    throw ZLinkRequestFailureMapping.receivedFailure(
                                            ZLinkBackendRequestResult.fromWireTerminal(result[0])
                                                    .toFrameworkErrorKind(result[1]),
                                            "Bound Session close failed",
                                            result[1],
                                            Map.of());
                                }
                                return (Void) null;
                            });
        }
        var submitted =
                requestApplication(
                        request.session().sessionOwnerNodeRid(), List.of(encoded), timeout, null);
        var terminal =
                submitted.thenApply(
                        frames -> {
                            if (frames.size() != 1)
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "Invalid Session close reply");
                            final ZLinkServiceM6AWireCodec.Reply reply;
                            try {
                                reply =
                                        statefulWire.decodeBoundSessionCloseReply(
                                                frames.getFirst());
                            } catch (IllegalArgumentException failure) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "Session close reply could not be processed",
                                        failure);
                            }
                            if (reply.correlation() != request.correlation())
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "Session close correlation mismatch");
                            if (reply.terminalResult() != RequestResult.OK.value()
                                    || reply.failureCode()
                                            != ServiceWireConstants.FRAMEWORK_ERROR_NONE)
                                throw ZLinkRequestFailureMapping.receivedFailure(
                                        ZLinkBackendRequestResult.fromWireTerminal(
                                                        reply.terminalResult())
                                                .toFrameworkErrorKind(reply.failureCode()),
                                        "Bound Session close failed",
                                        reply.failureCode(),
                                        Map.of());
                            return (Void) null;
                        });
        ZLinkCompletionBridge.forwardCancellation(terminal.toCompletableFuture(), submitted);
        return terminal;
    }

    private CompletionStage<Void> acceptBoundSessionClose(
            ZLinkServiceM6BWireCodec.BoundSessionClose request, BooleanSupplier requestPending) {
        var handler = boundSessionCloseHandler;
        if (handler == null)
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE, "Session owner is unavailable"));
        try {
            return handler.apply(request, requestPending);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void dispatchBoundSessionClose(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() == null) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        final ZLinkServiceM6BWireCodec.BoundSessionClose request;
        try {
            request = statefulWire.decodeBoundSessionClose(inbound.frames().getFirst());
        } catch (IllegalArgumentException invalidHeader) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        acceptBoundSessionClose(request, () -> true)
                .whenComplete(
                        (ignored, failure) -> {
                            int[] result =
                                    failure == null
                                            ? new int[] {
                                                RequestResult.OK.value(),
                                                (int) ServiceWireConstants.FRAMEWORK_ERROR_NONE
                                            }
                                            : relayedFailurePair(unwrapCompletionFailure(failure));
                            port.reply(
                                    requireStarted(),
                                    inbound.source(),
                                    inbound.requestSequence(),
                                    List.of(
                                            wire.encodeReplyHeader(
                                                    request.correlation(), result[0], result[1])));
                        });
    }

    @Override
    public void setBoundSessionReplacedHandler(
            ZLinkInternalMeshNode.BoundSessionReplacedHandler handler) {
        boundSessionReplacedHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendBoundSessionReplaced(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        var session = Objects.requireNonNull(replacement, "replacement").retiredSession();
        if (!sessionFenceCurrent(
                session.sessionOwnerNodeRid(),
                session.sessionOwnerNodeGeneration(),
                session.sessionOwnerId(),
                session.sessionOwnerLeaseGeneration())) return unconfirmedSessionFence();
        byte[] record =
                statefulWire.encodeBoundSessionReplaced(
                        Objects.requireNonNull(replacement, "replacement"));
        if (sessionOwnerNodeRid.equals(routingId)) {
            var handler = boundSessionReplacedHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local bound Session replacement handler is unavailable"));
            }
            try {
                handler.handle(routingId, statefulWire.decodeBoundSessionReplaced(record));
                return CompletableFuture.completedFuture(null);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        requireStarted();
        return port.send(requireStarted(), sessionOwnerNodeRid, List.of(record));
    }

    @Override
    public CompletionStage<byte[]> requestRelocationReplyRelay(
            RoutingId requesterNodeRid,
            ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
            byte[] command33,
            List<byte[]> payload,
            Duration timeout) {
        Objects.requireNonNull(expectedSource, "expectedSource");
        if (!expectedSource.nodeRid().equals(requesterNodeRid)) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "command 33 destination differs from request source"));
        }
        List<byte[]> frames = new ArrayList<>(1 + payload.size());
        frames.add(command33.clone());
        frames.addAll(cloneFrames(payload, 0));
        var relocationWire = new ZLinkServiceRelocationWireCodec();
        var relay = relocationWire.decodeReplyRelayFrames(frames).relay();
        if (requesterNodeRid.equals(routingId)) {
            return acceptRelocationReply(routingId, null, frames, relocationWire)
                    .thenApply(
                            ack -> {
                                if (ack == null) {
                                    throw new CompletionException(
                                            new TimeoutException(
                                                    "command 46 ACK was not received"));
                                }
                                validateReplyRelayAck(relay, expectedSource, ack);
                                return relocationWire.encodeReplyRelayAck(ack);
                            })
                    .exceptionallyCompose(
                            failure -> CompletableFuture.failedFuture(requestFailure(failure)));
        }
        requireStarted();
        ReplyRelayPendingKey key = ReplyRelayPendingKey.from(requesterNodeRid, relay);
        var pending = new ReplyRelayPending(relay, expectedSource);
        if (pendingReplyRelays.putIfAbsent(key, pending) != null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("command 33 pending fence already exists"));
        }
        long timeoutNanos;
        try {
            timeoutNanos = timeout.toNanos();
        } catch (ArithmeticException overflow) {
            timeoutNanos = Long.MAX_VALUE;
        }
        try {
            pending.armTimeout(
                    ZLinkExecutionSubmission.scheduleAfter(
                            () -> {
                                if (pendingReplyRelays.remove(key, pending)) {
                                    pending.completion.completeExceptionally(
                                            new TimeoutException(
                                                    "command 46 ACK was not received"));
                                }
                            },
                            Math.max(0L, timeoutNanos),
                            TimeUnit.NANOSECONDS));
        } catch (RuntimeException rejected) {
            pendingReplyRelays.remove(key, pending);
            pending.cancelTimeout();
            pending.completion.completeExceptionally(rejected);
            return pending.completion;
        }
        try {
            port.send(requireStarted(), requesterNodeRid, frames)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    return;
                                }
                                if (pendingReplyRelays.remove(key, pending)) {
                                    pending.cancelTimeout();
                                    pending.completion.completeExceptionally(unwrap(failure));
                                }
                            });
        } catch (RuntimeException failure) {
            if (pendingReplyRelays.remove(key, pending)) {
                pending.cancelTimeout();
                pending.completion.completeExceptionally(failure);
            }
        }
        return pending.completion.exceptionallyCompose(
                failure -> CompletableFuture.failedFuture(requestFailure(failure)));
    }

    @Override
    public void setSessionRelocationRouteHandler(
            ZLinkInternalMeshNode.SessionRelocationRouteHandler handler) {
        sessionRelocationRouteHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setSessionActorFenceHandler(
            ZLinkInternalMeshNode.SessionActorFenceHandler handler) {
        sessionActorFenceHandler = Objects.requireNonNull(handler, "handler");
    }

    CompletionStage<java.util.OptionalLong> refreshSessionActorFence(
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long bindingGeneration,
            long leaseGeneration,
            java.util.function.BooleanSupplier publishBinding) {
        var handler = sessionActorFenceHandler;
        return handler == null
                ? ((ZLinkJavaRawSpotNode) spotNode())
                        .stateLane.runNowOrQueue(
                                () -> {
                                    publishBinding.getAsBoolean();
                                    return java.util.OptionalLong.of(
                                            ((ZLinkJavaRawSpotNode) spotNode())
                                                    .actorAuthorityOwnerLeaseGeneration(actor));
                                })
                : handler.refresh(
                        routingId(),
                        stream,
                        sessionRid,
                        actor,
                        bindingGeneration,
                        leaseGeneration,
                        publishBinding);
    }

    @Override
    public void setSessionRelocationSealHandler(
            ZLinkInternalMeshNode.SessionRelocationSealHandler handler) {
        sessionRelocationSealHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setBoundSessionSendHandler(ZLinkInternalMeshNode.BoundSessionSendHandler handler) {
        boundSessionSendHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<byte[]> requestSessionRelocationSeal(
            RoutingId sessionOwnerNodeRid, byte[] command42, Duration timeout) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        byte[] record = Objects.requireNonNull(command42, "command42").clone();
        Objects.requireNonNull(timeout, "timeout");
        var session = statefulWire.decodeSessionRelocationSeal(record).session();
        if (!sessionFenceCurrent(
                session.nodeRid(),
                session.nodeGeneration(),
                session.ownerId(),
                session.ownerLeaseGeneration())) return unconfirmedSessionFence();
        if (sessionOwnerNodeRid.equals(routingId)) {
            var handler = sessionRelocationSealHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local Session relocation seal handler is unavailable"));
            }
            var terminal =
                    ZLinkExecutionSubmission.orTimeout(
                            new CompletableFuture<byte[]>(),
                            timeout.toNanos(),
                            TimeUnit.NANOSECONDS);
            handler.handle(routingId, record)
                    .whenComplete(
                            (reply, failure) -> {
                                if (failure != null) {
                                    terminal.completeExceptionally(failure);
                                } else if (reply != null) {
                                    terminal.complete(reply);
                                }
                            });
            return terminal.exceptionally(
                            failure -> {
                                if (failure instanceof TimeoutException) {
                                    throw new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                            "Session relocation seal was not answered");
                                }
                                throw new CompletionException(failure);
                            })
                    .thenApply(
                            reply -> {
                                statefulWire.decodeSessionRelocationSealed(reply);
                                return reply.clone();
                            });
        }
        return requestApplication(sessionOwnerNodeRid, List.of(record), timeout, null)
                .thenApply(
                        reply -> {
                            if (reply.size() != 1) {
                                throw new IllegalArgumentException(
                                        "Session relocation seal reply frame count");
                            }
                            statefulWire.decodeSessionRelocationSealed(reply.getFirst());
                            return reply.getFirst().clone();
                        });
    }

    @Override
    public CompletionStage<Void> sendSessionRelocationRoute(
            RoutingId sessionOwnerNodeRid, byte[] command44) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        byte[] record = Objects.requireNonNull(command44, "command44").clone();
        statefulWire.decodeSessionRelocationRoute(record);
        if (sessionOwnerNodeRid.equals(routingId)) {
            var handler = sessionRelocationRouteHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local Session relocation route handler is unavailable"));
            }
            return handler.handle(routingId, record);
        }
        requireStarted();
        return port.send(requireStarted(), sessionOwnerNodeRid, List.of(record));
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> requestActorCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.ActorCreateIntent intent,
            Duration timeout) {
        return requestActorCreate(
                targetNodeRid, intent, timeout, intent.operationHigh(), intent.operationLow());
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> requestActorCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.ActorCreateIntent intent,
            Duration timeout,
            long operationHigh,
            long operationLow) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(intent, "intent");
        if (targetNodeRid.equals(routingId)) {
            long localGeneration = lifecycleGeneration();
            if (intent.reservation().targetNodeGeneration() != localGeneration
                    || actorCreateOperationHandler == null) {
                return CompletableFuture.failedFuture(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "local Actor create handler or lifecycle is unavailable"));
            }
            return actorCreateOperationHandler.create(
                    new ZLinkInternalMeshNode.ActorCreateRequest(
                            routingId, localGeneration, operationHigh, operationLow, intent));
        }
        long correlation = allocateCorrelation();
        return requestDurable(
                targetNodeRid,
                () -> {
                    if (localDescriptor == null
                            || !intent.reservation().targetNodeRid().equals(targetNodeRid)) {
                        return null;
                    }
                    var command =
                            new ZLinkServiceM6BWireCodec.ActorCreate(
                                    correlation,
                                    operationHigh,
                                    operationLow,
                                    routingId,
                                    localDescriptor.lifecycleGeneration(),
                                    intent.actorId(),
                                    intent.stableType(),
                                    intent.reservation(),
                                    intent.deadlineUnixMs());
                    return List.of(statefulWire.encodeActorCreateHeader(command));
                },
                timeout,
                frames ->
                        decodeActorCreate(
                                correlation, frames.stream().map(Message::toByteArray).toList()),
                null,
                intent.reservation().targetNodeGeneration());
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.UserSpotCreateIntent intent,
            Duration timeout) {
        return requestUserSpotCreate(targetNodeRid, intent, timeout, 0, allocateCorrelation());
    }

    CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.UserSpotCreateIntent intent,
            Duration timeout,
            long operationHigh,
            long operationLow) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(intent, "intent");
        if (targetNodeRid.equals(routingId)) {
            long localGeneration = lifecycleGeneration();
            if (intent.reservation().targetNodeGeneration() != localGeneration
                    || userSpotOperationHandler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local User Spot create handler or lifecycle is unavailable"
                                        + " [expectedGeneration="
                                        + intent.reservation().targetNodeGeneration()
                                        + ", localGeneration="
                                        + localGeneration
                                        + ", handler="
                                        + (userSpotOperationHandler != null)
                                        + "]"));
            }
            return userSpotOperationHandler
                    .create(
                            new ZLinkInternalMeshNode.UserSpotCreateRequest(
                                    routingId,
                                    localGeneration,
                                    operationHigh,
                                    operationLow,
                                    intent))
                    .exceptionallyCompose(
                            failure -> CompletableFuture.failedFuture(requestFailure(failure)));
        }
        long startedAt = System.nanoTime();
        return inSourceTurn(
                () -> {
                    Duration remainingTimeout =
                            ZLinkRequestCalls.remainingTimeout(
                                    timeout, startedAt, System::nanoTime);
                    if (localDescriptor == null) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException(
                                        "remote User Spot create target is not connected"));
                    }
                    if (!intent.reservation().targetNodeRid().equals(targetNodeRid)) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException(
                                        "remote User Spot create target is not connected"));
                    }
                    ZLinkServiceOperationRegistry.Operation<
                                    ZLinkInternalMeshNode.UserSpotCreateResponse>
                            operation = operations.registerOnOwner(remainingTimeout);
                    long attemptCorrelation = allocateCorrelation();
                    ZLinkServiceM6BWireCodec.UserSpotCreate command =
                            new ZLinkServiceM6BWireCodec.UserSpotCreate(
                                    attemptCorrelation,
                                    operationHigh,
                                    operationLow,
                                    routingId,
                                    localDescriptor.lifecycleGeneration(),
                                    intent.spotId(),
                                    intent.stableType(),
                                    intent.reservation(),
                                    intent.deadlineUnixMs());
                    admitRequest(
                            targetNodeRid,
                            operations,
                            operation,
                            (value, failure) -> {
                                if (failure != null)
                                    operations.completeExceptionally(operation.id(), failure);
                                else operations.complete(operation.id(), value);
                            },
                            List.of(),
                            null,
                            (admittedTimeout, progress) ->
                                    port.requestTo(
                                            requireStarted(),
                                            targetNodeRid,
                                            List.of(
                                                    statefulWire.encodeUserSpotCreateHeader(
                                                            command)),
                                            admittedTimeout,
                                            null,
                                            (replyFrames, failure) -> {
                                                if (failure != null) {
                                                    operations.completeExceptionally(
                                                            operation.id(),
                                                            requestFailure(failure));
                                                    return;
                                                }
                                                completeUserSpotCreate(
                                                        operation.id(),
                                                        attemptCorrelation,
                                                        RequestResult.OK,
                                                        replyFrames == null
                                                                ? List.of()
                                                                : replyFrames);
                                            }),
                            intent.reservation().targetNodeGeneration());
                    return operation.completion();
                });
    }

    static RequestResult requestTerminal(Throwable failure) {
        RequestResult result = requestResult(failure);
        return result == null ? RequestResult.INTERNAL_ERROR : result;
    }

    /** Preserves a classified failure and projects each typed binding error once. */
    static Throwable requestFailure(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof ZLinkFrameworkException
                || cause instanceof java.util.concurrent.CancellationException
                || cause instanceof ZlinkConfigException
                || cause instanceof IllegalArgumentException
                || cause instanceof NullPointerException
                || cause instanceof IllegalStateException
                || cause instanceof UnsupportedOperationException) return cause;
        if (cause instanceof ZLinkUserSpotOperationException typed)
            return ZLinkRequestFailureMapping.userSpotFailure(
                    typed.terminalResult(), typed.failureCode(), cause);
        RequestResult terminal = requestResult(cause);
        return terminal == null
                ? new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE, "Request failed.", cause)
                : new ZLinkFrameworkException(
                        backendResult(terminal).toFrameworkErrorKind(),
                        terminal == RequestResult.BACKPRESSURED
                                ? "Operation failed because submission capacity is unavailable."
                                : cause.getMessage(),
                        cause);
    }

    static Throwable bindingRequestFailure(Throwable failure) {
        if (failure instanceof ZLinkFrameworkException framework
                && framework.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED
                && requestResult(framework.getCause()) == RequestResult.TIMED_OUT) {
            return new ZlinkRequestException(RequestResult.TIMED_OUT);
        }
        return failure;
    }

    /** Returns null when the original failure has no typed request projection. */
    static RequestResult requestResult(Throwable failure) {
        Throwable current = unwrap(failure);
        if (current == null) {
            return RequestResult.OK;
        }
        if (current instanceof ZLinkFrameworkException framework
                && framework.getCause() instanceof ZlinkSubmitException submit) {
            return ZLinkOneWayCalls.toRequestResult(submit.getResult());
        }
        if (current instanceof ZlinkRequestException requestFailure) {
            return requestFailure.getResult();
        }
        if (current instanceof ZlinkSubmitException submitFailure) {
            return ZLinkOneWayCalls.toRequestResult(submitFailure.getResult());
        }
        if (current instanceof TimeoutException) {
            return RequestResult.TIMED_OUT;
        }
        return null;
    }

    private static ZLinkTerminalWinner.Cause completionTerminalCause(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException || current instanceof ExecutionException) {
            current = current.getCause();
        }
        return current == null
                ? ZLinkTerminalWinner.Cause.RESPONSE
                : current instanceof TimeoutException
                        ? ZLinkTerminalWinner.Cause.TIMEOUT
                        : ZLinkTerminalWinner.Cause.FAILURE;
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> requestUserSpotClose(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.UserSpotCloseIntent intent,
            Duration timeout) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(intent, "intent");
        if (targetNodeRid.equals(routingId)) {
            long localGeneration = lifecycleGeneration();
            if (userSpotOperationHandler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("local User Spot close handler is unavailable"));
            }
            if (intent.target().targetNodeGeneration() != localGeneration) {
                return CompletableFuture.failedFuture(
                        userSpotCloseTargetMoved(
                                intent.target().targetNodeGeneration(), localGeneration));
            }
            long operation = allocateCorrelation();
            return userSpotOperationHandler
                    .close(
                            new ZLinkInternalMeshNode.UserSpotCloseRequest(
                                    routingId, localGeneration, 0, operation, intent))
                    .exceptionallyCompose(
                            failure -> {
                                UserSpotTerminalReply reply = terminalFailure(failure);
                                return CompletableFuture.failedFuture(
                                        ZLinkRequestFailureMapping.userSpotFailure(
                                                reply.terminalResult(),
                                                reply.failureCode(),
                                                unwrap(failure)));
                            });
        }
        long startedAt = System.nanoTime();
        return inSourceTurn(
                () -> {
                    Duration remainingTimeout =
                            ZLinkRequestCalls.remainingTimeout(
                                    timeout, startedAt, System::nanoTime);
                    if (localDescriptor == null
                            || !intent.target().targetNodeRid().equals(targetNodeRid)) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException(
                                        "remote User Spot close target is not connected"));
                    }
                    long correlation = allocateCorrelation();
                    ZLinkServiceOperationRegistry.Operation<
                                    ZLinkInternalMeshNode.UserSpotCloseResponse>
                            operation = operations.registerOnOwner(remainingTimeout);
                    ZLinkServiceM6BWireCodec.UserSpotClose command =
                            new ZLinkServiceM6BWireCodec.UserSpotClose(
                                    correlation,
                                    0,
                                    correlation,
                                    routingId,
                                    localDescriptor.lifecycleGeneration(),
                                    intent.target(),
                                    intent.deadlineUnixMs());
                    admitRequest(
                            targetNodeRid,
                            operations,
                            operation,
                            (value, failure) -> {
                                if (failure != null)
                                    operations.completeExceptionally(operation.id(), failure);
                                else operations.complete(operation.id(), value);
                            },
                            List.of(),
                            null,
                            (admittedTimeout, progress) ->
                                    port.requestTo(
                                            requireStarted(),
                                            targetNodeRid,
                                            List.of(
                                                    statefulWire.encodeUserSpotCloseHeader(
                                                            command)),
                                            admittedTimeout,
                                            null,
                                            (replyFrames, failure) -> {
                                                if (failure != null) {
                                                    operations.completeExceptionally(
                                                            operation.id(),
                                                            requestFailure(failure));
                                                    return;
                                                }
                                                completeUserSpotClose(
                                                        operation.id(),
                                                        correlation,
                                                        RequestResult.OK,
                                                        replyFrames == null
                                                                ? List.of()
                                                                : replyFrames);
                                            }),
                            intent.target().targetNodeGeneration());
                    return operation.completion();
                });
    }

    @Override
    public void rememberSpotAuthority(ZLinkInternalMeshNode.SpotAuthorityRoute route) {
        ((ZLinkJavaRawSpotNode) spotNode())
                .rememberSpotAuthority(
                        route.targetNodeRid(),
                        route.spotId(),
                        route.objectGeneration(),
                        route.authorityOwnerGeneration(),
                        route.ownerLeaseGeneration());
    }

    @Override
    public void forgetSpotAuthority(ZLinkInternalMeshNode.SpotAuthorityRoute route) {
        ((ZLinkJavaRawSpotNode) spotNode())
                .forgetSpotAuthority(
                        route.targetNodeRid(),
                        route.spotId(),
                        route.objectGeneration(),
                        route.authorityOwnerGeneration());
    }

    @Override
    public void registerInstanceIntent(
            String stableType, ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        ((ZLinkJavaRawSpotNode) spotNode()).reconcileInstanceSpotAuthority(stableType, route);
    }

    @Override
    public void setInstanceSpotActivationValidator(
            java.util.function.Function<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope,
                            CompletionStage<ZLinkAuthorityReadResult>>
                    validator) {
        ((ZLinkJavaRawSpotNode) spotNode()).setInstanceSpotActivationValidator(validator);
    }

    @Override
    public void registerInstanceSpotType(String stableType) {
        ((ZLinkJavaRawSpotNode) spotNode()).registerInstanceSpotType(stableType);
    }

    @Override
    public void registerInstanceSpotType(
            String stableType, ZLinkInternalMeshNode.InstanceSpotActivationHandler handler) {
        ((ZLinkJavaRawSpotNode) spotNode()).registerInstanceSpotType(stableType, handler);
    }

    @Override
    public void forgetInstanceIntent(ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        ((ZLinkJavaRawSpotNode) spotNode()).forgetInstanceSpotAuthority(route);
    }

    @Override
    public CompletionStage<Void> instanceActivationRecoveryCompleted(
            ZLinkServiceM6BWireCodec.InstanceRouteFence route, Throwable failure) {
        return ((ZLinkJavaRawSpotNode) spotNode())
                .instanceActivationRecoveryCompleted(route, failure);
    }

    @Override
    public CompletionStage<Void> recoverInstanceActivation(
            systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRecoveryCodec
                            .RecoveryEnvelope
                    envelope,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route) {
        ZLinkFlowContext.State activationFlow = null;
        ZLinkDispatchErrorReporter flowReporter = dispatchErrorReporter;
        if (!envelope.request() && flowReporter != null && flowReporter.flow().captureEnabled()) {
            var parts =
                    ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrame(
                            ByteBuffer.wrap(envelope.applicationPayloadFrame()));
            try {
                activationFlow = captureInstanceActivationFlow(parts);
            } finally {
                parts.forEach(Message::close);
            }
        }
        var capturedFlow = activationFlow;
        CompletionStage<Void> recovery =
                ((ZLinkJavaRawSpotNode) spotNode()).recoverInstanceSpot(envelope, route);
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        if ((!envelope.request() && !ZLinkRuntimeMetrics.enabled())
                && (reporter == null || !reporter.errorsEnabled())) return recovery;
        return recovery.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        recordInstanceActivationFailure(
                                envelope.targetSpotId(),
                                envelope.sourceNodeRid(),
                                failure,
                                envelope.request(),
                                envelope.replyRouteId(),
                                envelope.request()
                                        ? ZLinkDispatchErrorAction.FAIL_CALLER
                                        : ZLinkDispatchErrorAction.DROP,
                                capturedFlow);
                    }
                });
    }

    private void completeUserSpotCreate(
            UUID operationId, long correlation, RequestResult result, List<byte[]> frames) {
        if (result != RequestResult.OK) {
            operations.completeExceptionally(
                    operationId,
                    new IllegalStateException(
                            "remote User Spot create transport failed: " + result));
            return;
        }
        try {
            if (frames.isEmpty() || frames.size() > 2) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "invalid User Spot create reply frame count");
            }
            ZLinkServiceM6BWireCodec.UserSpotCreateReply reply =
                    statefulWire.decodeUserSpotCreateReply(frames.getFirst());
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot create correlation mismatch");
            }
            if (reply.terminalResult() != 0 || reply.failureCode() != 0) {
                //  Classify the carried terminal + fine failure code via the
                //  authoritative ownership-aware translator instead of
                //  collapsing to a generic rejection
                //  (spec 32-framework-error-model:81-118, 99-108).
                throw ZLinkRequestFailureMapping.userSpotFailure(
                        reply.terminalResult(), reply.failureCode(), null);
            }
            if (reply.success() == null
                    || (reply.success().result()
                                    == ZLinkServiceM6BWireCodec.UserSpotCreateResult.EXISTING
                            && frames.size() != 1)) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot create reply was malformed");
            }
            List<Message> applicationReply;
            if (frames.size() == 2) {
                applicationReply = decodeApplicationMessages(frames.get(1));
            } else {
                applicationReply = List.of();
            }
            ZLinkInternalMeshNode.UserSpotCreateResponse response =
                    new ZLinkInternalMeshNode.UserSpotCreateResponse(
                            reply.success().result(),
                            reply.success().spotId(),
                            reply.success().objectGeneration(),
                            applicationReply);
            if (!operations.complete(operationId, response)) {
                response.applicationReply().forEach(Message::close);
            }
        } catch (ZLinkFrameworkException failure) {
            operations.completeExceptionally(operationId, failure);
        } catch (IllegalArgumentException failure) {
            //  A codec/malformed-wire failure (ZLinkServiceWireException and
            //  friends derive from IllegalArgumentException) means the reply
            //  can't be processed -> ProtocolError
            //  (spec 32-framework-error-model:91-92).
            operations.completeExceptionally(
                    operationId,
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "remote User Spot create reply could not be processed",
                            failure));
        } catch (RuntimeException failure) {
            operations.completeExceptionally(operationId, failure);
        }
    }

    private ZLinkInternalMeshNode.ActorCreateResponse decodeActorCreate(
            long correlation, List<byte[]> frames) {
        try {
            if (frames.isEmpty() || frames.size() > 2) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "invalid Actor create reply frame count");
            }
            var reply = statefulWire.decodeActorCreateReply(frames.getFirst(), meshName);
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "Actor create correlation mismatch");
            }
            var terminal = reply.terminal();
            if (frames.size() == 2) {
                //  Spec 51-internal-service-wire-protocol:97 — a failed
                //  creation terminal carries no application payload tail; an
                //  attached second frame on a failed terminal is rejected as a
                //  protocol error instead of honoring the carried failure.
                if (terminal.terminalResult() != 0) {
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor create failed terminal carries a payload");
                }
                wire.decodeApplicationPayload(frames.get(1));
                terminal =
                        new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                terminal.terminalResult(),
                                terminal.failureCode(),
                                terminal.creation(),
                                frames.get(1));
            }
            return new ZLinkInternalMeshNode.ActorCreateResponse(
                    statefulWire.encodeCreationOperationTerminal(terminal));
        } catch (ZLinkFrameworkException failure) {
            throw failure;
        } catch (IllegalArgumentException failure) {
            //  A codec/malformed-wire failure (ZLinkServiceWireException and
            //  friends derive from IllegalArgumentException) means the reply
            //  can't be processed -> ProtocolError
            //  (spec 32-framework-error-model:91-92).
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "remote Actor create reply could not be processed",
                    failure);
        }
    }

    private void completeUserSpotClose(
            UUID operationId, long correlation, RequestResult result, List<byte[]> frames) {
        if (result != RequestResult.OK) {
            operations.completeExceptionally(
                    operationId,
                    new IllegalStateException(
                            "remote User Spot close transport failed: " + result));
            return;
        }
        try {
            if (frames.size() != 1) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "invalid User Spot close reply frame count");
            }
            ZLinkServiceM6BWireCodec.UserSpotCloseReply reply =
                    statefulWire.decodeUserSpotCloseReply(frames.getFirst());
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot close correlation mismatch");
            }
            if (reply.terminalResult() != 0 || reply.failureCode() != 0) {
                //  Classify the carried terminal + fine failure code via the
                //  authoritative ownership-aware translator instead of
                //  collapsing to a generic rejection
                //  (spec 32-framework-error-model:81-118, 99-108).
                throw ZLinkRequestFailureMapping.userSpotFailure(
                        reply.terminalResult(), reply.failureCode(), null);
            }
            if (reply.closed() == null) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot close reply was malformed");
            }
            operations.complete(
                    operationId, new ZLinkInternalMeshNode.UserSpotCloseResponse(reply.closed()));
        } catch (ZLinkFrameworkException failure) {
            operations.completeExceptionally(operationId, failure);
        } catch (IllegalArgumentException failure) {
            //  A codec/malformed-wire failure (ZLinkServiceWireException and
            //  friends derive from IllegalArgumentException) means the reply
            //  can't be processed -> ProtocolError
            //  (spec 32-framework-error-model:91-92).
            operations.completeExceptionally(
                    operationId,
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "remote User Spot close reply could not be processed",
                            failure));
        } catch (RuntimeException failure) {
            operations.completeExceptionally(operationId, failure);
        }
    }

    /**
     * A target lifecycle that differs from the Close fence is an owner fence change: SpotMoving
     * (terminal 107, failure 34), translated like every other User Spot Close terminal.
     */
    private static ZLinkFrameworkException userSpotCloseTargetMoved(
            long expectedGeneration, long currentGeneration) {
        return ZLinkRequestFailureMapping.userSpotFailure(
                107,
                34,
                new IllegalStateException(
                        "User Spot close target lifecycle changed [expectedGeneration="
                                + expectedGeneration
                                + ", currentGeneration="
                                + currentGeneration
                                + "]"));
    }

    CompletionStage<Void> sendBoundSession(
            ZLinkJavaRawSpotNode.ActorSessionBinding binding, List<Message> parts) {
        if (!sessionOwnerRouteReady(
                binding.sessionOwnerNodeRid(), binding.sessionOwnerNodeGeneration())) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        List<byte[]> frames =
                List.of(
                        statefulWire.encodeBoundSessionSendHeader(
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        binding.actor(),
                                        binding.targetNodeGeneration(),
                                        binding.authorityOwnerGeneration(),
                                        binding.actorOwnerLeaseGeneration()),
                                binding.bindingGeneration()),
                        wire.encodeFrameworkMultipartFrame(parts));
        CompletionStage<Void> submission =
                port.send(requireStarted(), binding.sessionOwnerNodeRid(), frames);
        return submission;
    }

    /**
     * The one ready condition for a route to a Session owner: the push submits on it, and a
     * relocation target waits for it before relay-ready (relocation §4.3).
     */
    private boolean sessionOwnerRouteReady(RoutingId sessionOwner, long sessionOwnerGeneration) {
        ZLinkServiceTopologyRegistry currentTopology = topology;
        ZLinkServiceTopologyRegistry.Peer peer =
                currentTopology == null
                        ? null
                        : currentTopology.peerFromOwner(sessionOwner).orElse(null);
        return peer != null
                && peer.descriptor().lifecycleGeneration() == sessionOwnerGeneration
                && isReadyPeer(peer);
    }

    @Override
    public CompletionStage<Void> secureSessionOwnerRoute(
            RoutingId sessionOwnerNodeRid, long sessionOwnerNodeGeneration) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        if (sessionOwnerRouteReady(sessionOwnerNodeRid, sessionOwnerNodeGeneration)) {
            return CompletableFuture.completedFuture(null);
        }
        var ready = new CompletableFuture<Void>();
        AutoCloseable registration =
                onPeerStateChanged(
                        sessionOwnerNodeRid,
                        () -> {
                            if (sessionOwnerRouteReady(
                                    sessionOwnerNodeRid, sessionOwnerNodeGeneration))
                                ready.complete(null);
                        },
                        // The relocation attempt owns termination and cancels this wait.
                        () -> {});
        ready.whenComplete(
                (unused, failure) -> {
                    try {
                        registration.close();
                    } catch (Exception cleanupFailure) {
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () -> "Session owner route observer cleanup failed",
                                cleanupFailure);
                    }
                });
        requestPeerReconcile(sessionOwnerNodeRid, sessionOwnerNodeGeneration);
        return ready;
    }

    @Override
    public void requestPeerReconcile(RoutingId peerRid, long peerGeneration) {
        if (!routingId.equals(peerRid) && !sessionOwnerRouteReady(peerRid, peerGeneration)) {
            peerReconcileRequester.accept(peerRid);
        }
    }

    @Override
    public void setPeerReconcileRequester(Consumer<RoutingId> requester) {
        peerReconcileRequester = Objects.requireNonNull(requester, "requester");
    }

    private List<Message> decodeActorReply(long correlation, List<Message> frames) {
        ZLinkServiceM6AWireCodec.Reply header;
        try {
            if (frames.isEmpty() || frames.size() > 2) {
                throw new IllegalArgumentException("invalid Actor reply frame count");
            }
            //  Generic application request-to-Actor completion path: not one
            //  of request-specific-tail's tail-bearing originalOperationKind
            //  cases, so the tail MUST be empty (schema "otherwise" branch).
            //  See decodeRequestReply() below for the full rationale.
            if (frames.getFirst().size() != PREFIX_BYTES + Long.BYTES + 2 * Integer.BYTES) {
                throw new IllegalArgumentException(
                        "generic Actor reply carries an operation-specific tail");
            }
            header = wire.decodeReplyHeader(frames.getFirst().dataBuffer());
            if (header.correlation() != correlation
                    || (header.terminalResult() == 0) != (frames.size() == 2)) {
                throw new IllegalArgumentException("Actor reply terminal mismatch");
            }
            if (header.terminalResult() == 0) {
                return ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrame(
                        frames.get(1).dataBuffer());
            }
        } catch (RuntimeException failure) {
            throw ZLinkRequestFailureMapping.receivedFailure(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "Invalid Actor reply.",
                    0,
                    java.util.Map.of());
        }
        throw actorReplyFailure(header.terminalResult(), header.failureCode());
    }

    private static RuntimeException actorReplyFailure(int terminalResult, int failureCode) {
        ZLinkBackendRequestResult result = backendResult(terminalResult);
        return ZLinkRequestFailureMapping.receivedFailure(
                result.toFrameworkErrorKind(failureCode),
                "Actor request failed: " + result,
                failureCode,
                java.util.Map.of());
    }

    private CompletionStage<ZLinkBackendReceived> request(
            RouterSocket router,
            RoutingId target,
            List<Message> frames,
            Duration timeout,
            long correlation,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            ZLinkServiceLivenessRegistry.PeerState admission,
            CompletableFuture<Void> requestAdmission) {
        return request(
                router,
                target,
                frames,
                timeout,
                correlation,
                operationOwner,
                operationId,
                admission,
                requestAdmission,
                ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                        operationId == null ? ZLinkServiceOperationIds.next() : operationId));
    }

    private <R> CompletionStage<R> request(
            RouterSocket router,
            RoutingId target,
            List<Message> frames,
            Duration timeout,
            long correlation,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            ZLinkServiceLivenessRegistry.PeerState admission,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<R> completion) {
        if (operationOwner == null) {
            operationOwner = operations;
            operationId = completion.id();
        }
        var registry = operationOwner;
        operationOwner
                .<ZLinkBackendReceived>submitTerminal(
                        operationId,
                        timeout,
                        terminal ->
                                admitRequest(
                                        target,
                                        registry,
                                        completion,
                                        terminal,
                                        frames,
                                        requestAdmission,
                                        (admittedTimeout, progress) ->
                                                port.requestMessagesTo(
                                                        router,
                                                        target,
                                                        frames,
                                                        admittedTimeout,
                                                        replyFrames ->
                                                                decodeRequestReply(
                                                                        target,
                                                                        correlation,
                                                                        RequestResult.OK,
                                                                        replyFrames),
                                                        failure ->
                                                                decodeRequestReply(
                                                                        target,
                                                                        correlation,
                                                                        requestTerminal(failure),
                                                                        List.of()),
                                                        terminal,
                                                        admission,
                                                        requestAdmission)),
                        ZLinkBackendReceived::close,
                        completion)
                .whenComplete(
                        (accepted, failure) -> {
                            if (failure != null || !accepted) Message.closeAll(frames);
                        });
        return completion;
    }

    private List<Message> encodeApplicationFrames(
            byte[] header, byte[] metadata, List<Message> parts) {
        return encodeApplicationFrames(Message.from(header), metadata, parts);
    }

    private List<Message> encodeApplicationFrames(
            Message headerFrame, byte[] metadata, List<Message> parts) {
        Message metadataFrame = null;
        Message bodyFrame = null;
        try {
            if (metadata != null && metadata.length != 0) {
                metadataFrame = Message.from(metadata);
                bodyFrame = wire.encodeFrameworkMultipartMessage(parts);
                return List.of(headerFrame, metadataFrame, bodyFrame);
            }
            bodyFrame = wire.encodeFrameworkMultipartMessage(parts);
            return List.of(headerFrame, bodyFrame);
        } catch (RuntimeException | Error failure) {
            Message.closeAll(new Message[] {headerFrame, metadataFrame, bodyFrame});
            throw failure;
        }
    }

    private ZLinkBackendReceived decodeRequestReply(
            RoutingId target, long correlation, RequestResult result, List<Message> frames) {
        if (result != RequestResult.OK) {
            return new ZLinkBackendReceived(
                    backendResult(result),
                    Optional.of(target),
                    Optional.empty(),
                    Optional.empty(),
                    List.of());
        }
        try {
            if (frames.isEmpty() || frames.size() > 2) {
                throw new IllegalArgumentException("invalid service reply frame count");
            }
            //  This is the generic requestToNode/requestToChannel completion
            //  path: its originalOperationKind is not one of
            //  request-specific-tail's tail-bearing cases
            //  (service-wire-v1.schema.json), so the schema's "otherwise"
            //  branch applies and the tail MUST be empty.
            //  decodeReplyHeader itself now permissively accepts
            //  tail-bearing frames (fix for the residual-convergence tail
            //  rejection bug), so this generic caller enforces the
            //  empty-tail contract explicitly, matching Node's
            //  raw-service-mesh-runtime.ts generic reply guard ("Generic
            //  node/channel reply carries an operation-specific tail.").
            if (frames.getFirst().size() != 21) {
                throw new IllegalArgumentException(
                        "generic service reply carries an operation-specific tail");
            }
            ZLinkServiceM6AWireCodec.Reply header =
                    wire.decodeReplyHeader(frames.getFirst().dataBuffer());
            if (header.correlation() != correlation
                    || (header.terminalResult() == 0) != (frames.size() == 2)) {
                throw new IllegalArgumentException("service reply terminal mismatch");
            }
            List<Message> parts = List.of();
            if (header.terminalResult() == 0) {
                // The reply keeps the received frame; its parts are read from it in place.
                Message frame = new Message();
                frames.get(1).move(frame);
                parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrameView(frame);
            }
            ZLinkBackendRequestResult terminal =
                    header.terminalResult() == 0
                            ? ZLinkBackendRequestResult.OK
                            : backendResult(header.terminalResult());
            return new ZLinkBackendReceived(
                    terminal,
                    header.failureCode(),
                    Optional.of(target),
                    Optional.empty(),
                    Optional.empty(),
                    parts);
        } catch (RuntimeException failure) {
            return new ZLinkBackendReceived(
                    ZLinkBackendRequestResult.PROTOCOL_ERROR,
                    Optional.of(target),
                    Optional.empty(),
                    Optional.empty(),
                    List.of());
        }
    }

    @Override
    public void cancelPendingOperations() {
        operations.cancelPendingOperations();
    }

    @Override
    public void close() {
        var operation = new LogicalCloseOperation();
        if (logicalClose.compareAndSet(null, operation)) {
            try {
                state = MeshNodeState.STOPPED;
                ZLinkApplicationJobQueue.cancelPendingAcquire(pendingReceiveAcquire);
                port.signalReceiveOwner(router);
                ExecutorService currentPump = pump;
                if (currentPump != null) {
                    currentPump.shutdownNow();
                    currentPump.close();
                }
                // The pump has stopped, so the children of its unfinished fanout end here.
                RawMulticastFanout fanout = pendingRawMulticast;
                pendingRawMulticast = null;
                if (fanout != null) {
                    fanout.close();
                }
                pendingReplyRelays
                        .values()
                        .forEach(
                                pending -> {
                                    pending.cancelTimeout();
                                    pending.completion.completeExceptionally(
                                            new IllegalStateException("MeshNode is closed"));
                                });
                pendingReplyRelays.clear();
                knownPeerChannels.clear();
                port.inStateLane(
                        () -> {
                            if (topology != null) {
                                for (var peer : topology.disconnectAll()) {
                                    liveness.disconnect(
                                            peer.descriptor().nodeRoutingId(), peer.connectionId());
                                }
                            }
                            var tails = List.copyOf(orderedActorRelayTails.values());
                            orderedActorRelayTails.clear();
                            tails.forEach(
                                    tail ->
                                            retireOrderedActorRelay(
                                                    tail,
                                                    new IllegalStateException(
                                                            "MeshNode is closed")));
                            helloExchanges.clear();
                            endedAdmissions.clear();
                            selectedRoutes = Map.of();
                            publishPeerObservation();
                            return null;
                        });
                operations.close();
                // Stop receiving queue transitions before the service port closes its
                // ROUTER. The controller waits for any in-flight apply on this socket.
                var currentReceiveFlowRegistration = receiveFlowRegistration;
                receiveFlowRegistration = () -> {};
                currentReceiveFlowRegistration.close();
                operation.complete();
            } catch (RuntimeException | Error failure) {
                operation.completeExceptionally(failure);
                throw failure;
            }
            try {
                port.close();
            } finally {
                signalLifecycleEnded();
            }
        } else {
            var current = logicalClose.get();
            if (current.isExecutingOnCurrentThread()) return;
            ZLinkCompletionBridge.await(current.completed);
            port.close();
        }
    }

    private static final class LogicalCloseOperation {
        private volatile Thread owner = Thread.currentThread();
        private final CompletableFuture<Void> completed = new CompletableFuture<>();

        private boolean isExecutingOnCurrentThread() {
            return owner == Thread.currentThread();
        }

        private void complete() {
            owner = null;
            completed.complete(null);
        }

        private void completeExceptionally(Throwable failure) {
            owner = null;
            completed.completeExceptionally(failure);
        }
    }

    void pumpTurnForTest(RouterSocket pumpSocket) {
        pumpTurn(pumpSocket);
    }

    private void startPump() {
        RouterSocket pumpSocket = requireStarted();
        // 수신 pump는 platform thread다. 가상 thread로 두면 blocking 수신에서 지연이 쌓인다.
        // 같은 커밋을 두 변형으로 잰 1-run 비교(1024 B, .artifacts/vt-compare/):
        //   send-saturation  가상 14,356 msg/s·지연 125.5 ms → platform 67,712 msg/s·지연 0.247 ms
        //   request-serial   가상  1,928 ops/s·지연 0.518 ms → platform  2,233 ops/s·지연 0.447 ms
        // 이 pump는 한 socket을 blocking으로 기다리는 전용 실행 단위이므로 가상 thread의
        // 이점(대기 중 carrier 반납)이 없고 비용만 남는다. Issue #75에 근거를 남겼다.
        pump =
                Executors.newSingleThreadExecutor(
                        Thread.ofPlatform().name("zlink-jvm-raw-mesh-" + meshName).factory());
        pumpRotation = () -> pumpTurn(pumpSocket);
        pumpClaim = () -> claimRecord(pumpSocket);
        pump.execute(pumpRotation);
    }

    private void resumeReceiveOwner(Runnable resume) {
        pump.execute(resume);
        port.signalReceiveOwner(router);
    }

    private void pumpTurn(RouterSocket pumpSocket) {
        // Spec 08 §4.1–4.2: readiness blocks between rotations on the same receive owner.
        // Yield to permit grants on this executor; completion and management keep progressing
        // on receive turns even when ordinary capacity is exhausted.
        do {
            if (logicalClose.get() != null) return;
            long waitStartedAt = nanoTime.getAsLong();
            int ready =
                    pendingRawMulticast != null && pendingReceiveAcquire.get() == null
                            ? port.waitForReady(pumpSocket, Duration.ZERO)
                            : port.waitForManagementReady(
                                    pumpSocket,
                                    managementDeadlineNanos(waitStartedAt),
                                    waitStartedAt);
            // The existing pump observes both snapshots before waking logical admission.
            if ((ready
                            & (ZLinkJavaSocketReceivePoller.ROUTE_CHANGED
                                    | ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED))
                    != 0) {
                observeTransportState(ready);
            }
            drainPeerCloseRequests();
            if ((ready & ZLinkJavaSocketReceivePoller.READABLE) != 0
                    || pendingRawMulticast != null) {
                drainIngressBatch(pumpSocket, null);
            } else {
                runPumpManagement(port.inStateLane(() -> managePump(pumpManagement)));
            }
        } while (pendingReceiveAcquire.get() == null);
        if (logicalClose.get() == null) {
            try {
                pump.execute(pumpRotation);
            } catch (RejectedExecutionException stopped) {
                if (logicalClose.get() == null) throw stopped;
            }
        }
    }

    private <T> T managePump(Supplier<T> action) {
        try {
            return action.get();
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "Service management failed",
                    failure);
            return null;
        }
    }

    private void runPumpManagement(Runnable afterManagement) {
        if (afterManagement != null) {
            managePump(
                    () -> {
                        afterManagement.run();
                        return null;
                    });
        }
    }

    void drainIngressBatchForTest(RouterSocket pumpSocket) {
        drainIngressBatch(pumpSocket, null);
    }

    private void drainIngressBatch(RouterSocket pumpSocket, ZLinkApplicationJobQueue.Permit grant) {
        // Spec 08 §4.1–4.2: manage and claim in one turn, then run actions and dispatch outside it.
        class Rotation implements AutoCloseable, Supplier<Runnable> {
            final long startedAt = nanoTime.getAsLong();
            final ZLinkApplicationJobQueue budgetQueue = applicationJobQueue;
            final List<ClaimedRecord> records = ingressRecords;
            ZLinkApplicationJobQueue.Permit nextPermit;
            long receivedBytes;
            int count;
            int budget;
            boolean budgetReserved;

            boolean exhausted() {
                return count >= MAX_INGRESS_BATCH
                        || (count > 0
                                && (receivedBytes >= MAX_INGRESS_BATCH_BYTES
                                        || nanoTime.getAsLong() - startedAt
                                                >= MAX_INGRESS_BATCH_NANOS))
                        || logicalClose.get() != null;
            }

            boolean acquirePermit() {
                var queue = applicationJobQueue;
                if (queue != null && queue == budgetQueue) {
                    if (!budgetReserved) {
                        budgetReserved = true;
                        budget =
                                queue.reserveRotationBudget(
                                        MAX_INGRESS_BATCH - count - (nextPermit == null ? 0 : 1));
                    }
                    if (nextPermit != null) return true;
                    if (budget > 0) {
                        nextPermit = queue.takeRotationPermit();
                        budget--;
                        return true;
                    }
                }
                if (nextPermit != null) return true;
                if (queue == null) return true;
                nextPermit =
                        queue.acquireOrResume(
                                ZLinkJavaRawMeshNode.this::resumeReceiveOwner,
                                permit -> drainIngressBatch(pumpSocket, permit),
                                pendingReceiveAcquire,
                                ZLinkApplicationJobQueue.Origin.REMOTE);
                if (logicalClose.get() != null) {
                    ZLinkApplicationJobQueue.cancelPendingAcquire(pendingReceiveAcquire);
                    return false;
                }
                return nextPermit != null;
            }

            void dispatchFanout() {
                while (pendingRawMulticast != null
                        && pendingReceiveAcquire.get() == null
                        && !exhausted()
                        && acquirePermit()) {
                    var permit = nextPermit;
                    nextPermit = null;
                    try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                        continueRawMulticast(pendingRawMulticast);
                    } finally {
                        if (permit != null) permit.abandonReservation();
                    }
                    count++;
                }
            }

            @Override
            public Runnable get() {
                Runnable afterManagement = grant == null ? managePump(pumpManagement) : null;
                try {
                    while (pendingRawMulticast == null
                            && !exhausted()
                            && (nextPermit != null || budget > 0 || applicationJobQueue == null)) {
                        if (nextPermit == null && budget > 0) {
                            nextPermit = budgetQueue.takeRotationPermit();
                            budget--;
                        }
                        var record = pumpClaim.get();
                        if (record == null) break;
                        records.add(record);
                        record.permit = nextPermit;
                        nextPermit = null;
                        receivedBytes =
                                Math.addExact(
                                        receivedBytes,
                                        retainedBytes(record.inbound.received().parts()));
                        count++;
                        // Dispatch creates fanout outside the lane, before the next native record.
                        if (record.header != null
                                && record.header.command()
                                        == ServiceWireConstants.COMMAND_LOGICAL_MULTICAST) break;
                    }
                } catch (RuntimeException failure) {
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () -> "Service record claim failed",
                            failure);
                }
                return afterManagement;
            }

            void dispatchClaimed() {
                for (int index = 0; index < records.size(); index++) {
                    if (logicalClose.get() != null) return;
                    var record = records.set(index, null);
                    var permit = record.permit;
                    ZLinkApplicationJobContext.Scope scope;
                    try {
                        scope =
                                permit == null
                                        ? () -> {}
                                        : ZLinkApplicationJobContext.enter(permit);
                    } catch (RuntimeException | Error failure) {
                        record.inbound.close();
                        if (permit != null) permit.abandonReservation();
                        throw failure;
                    }
                    try (scope) {
                        dispatch(record);
                    } catch (RuntimeException failure) {
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () -> "Service record settlement failed",
                                failure);
                    } finally {
                        if (permit != null) permit.abandonReservation();
                    }
                }
            }

            @Override
            public void close() {
                for (int index = 0; index < records.size(); index++) {
                    var record = records.get(index);
                    if (record != null) {
                        record.inbound.close();
                        if (record.permit != null) record.permit.abandonReservation();
                    }
                }
                if (nextPermit != null) nextPermit.abandonReservation();
                if (budget > 0) budgetQueue.abandonRotationBudget(budget);
                records.clear();
            }
        }
        rotationReceivePeer = null;
        try (var rotation = new Rotation()) {
            rotation.nextPermit = grant;
            if (pendingReceiveAcquire.get() == null
                    && logicalClose.get() == null
                    && pendingRawMulticast == null) rotation.acquirePermit();
            Runnable afterManagement = port.inStateLane(rotation);
            runPumpManagement(afterManagement);
            rotation.dispatchFanout();
            rotation.dispatchClaimed();
        }
    }

    /**
     * Spec 08 §4.2: liveness receive is recorded once per receive rotation for each source
     * connection, not for every record. Consecutive records of the same connection share the first
     * one's record; the pump alone calls this.
     */
    private void recordRotationReceive(ZLinkServiceTopologyRegistry.Peer peer, long generation) {
        if (peer == rotationReceivePeer && generation == rotationReceiveGeneration) {
            return;
        }
        rotationReceivePeer = peer;
        rotationReceiveGeneration = generation;
        // Dispatch already checked this admitted route and its liveness handle.
        peer.liveness().recordReceived(System.nanoTime());
    }

    private static long retainedBytes(List<Message> frames) {
        long bytes = 0;
        for (int index = 0; index < frames.size(); index++) {
            bytes = Math.addExact(bytes, frames.get(index).size());
        }
        return bytes;
    }

    static int ingressBatchLimit() {
        return MAX_INGRESS_BATCH;
    }

    static int allowedInfrastructureControlCommand(List<byte[]> parts) {
        if (parts == null || parts.isEmpty() || parts.size() > MAX_INFRASTRUCTURE_CONTROL_PARTS) {
            return -1;
        }
        byte[] head = parts.getFirst();
        if (head == null || head.length == 0) return -1;
        if (head[0] == (byte) ServiceWireConstants.MAGIC_0) {
            int command = allowedInfrastructureControlCommand(parts, head);
            return usesGeneratedRouteMeshHead(command) ? -1 : command;
        }
        try {
            var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(head));
            ZLinkServiceM6AWireCodec.validateRecord(record, parts.size(),
                    parts.size() == 2 ? parts.get(1).length : -1);
            int command = record.getCommandCase().getNumber();
            return usesGeneratedRouteMeshHead(command)
                    && isAllowedInfrastructureControlCommand(command) ? command : -1;
        } catch (IllegalArgumentException invalid) {
            return -1;
        }
    }

    private static int allowedInfrastructureControlCommand(List<byte[]> parts, byte[] head) {
        int command = allowedInfrastructureControlCommand(head);
        if (parts.size() > MAX_INFRASTRUCTURE_CONTROL_PARTS
                || !isValidInfrastructureControlShape(command, parts.size())) {
            return -1;
        }
        long maximumBytes =
                isPayloadBearingInfrastructureCommand(command)
                        ? MAX_INFRASTRUCTURE_PAYLOAD_BYTES
                        : MAX_INFRASTRUCTURE_CONTROL_BYTES;
        long totalBytes = 0;
        for (int index = 0; index < parts.size(); index++) {
            byte[] part = index == 0 ? head : parts.get(index);
            if (part == null) return -1;
            totalBytes += part.length;
            if (totalBytes > maximumBytes) return -1;
        }
        return command;
    }

    private static int allowedInfrastructureControlCommand(byte[] head) {
        if (head == null
                || head.length < PREFIX_BYTES
                || head[0] != (byte) ServiceWireConstants.MAGIC_0
                || head[1] != (byte) ServiceWireConstants.MAGIC_1
                || head[2] != (byte) ServiceWireConstants.WIRE_MAJOR) {
            return -1;
        }
        int command = Byte.toUnsignedInt(head[3]);
        return isAllowedInfrastructureControlCommand(command) ? command : -1;
    }

    private static boolean isAllowedInfrastructureControlCommand(int command) {
        return command == ServiceWireConstants.COMMAND_HELLO
                || command == ServiceWireConstants.COMMAND_ADMIT
                || command == ServiceWireConstants.COMMAND_REJECT
                || command == ServiceWireConstants.COMMAND_UPDATE
                || command == ServiceWireConstants.COMMAND_LIVENESS_PROBE
                || command == ServiceWireConstants.COMMAND_LIVENESS_ACK
                || command == ServiceWireConstants.COMMAND_ACTOR_LEFT
                || command == ServiceWireConstants.COMMAND_RELOCATION_READY
                || command == ServiceWireConstants.COMMAND_RELOCATION_FAILED
                || command == ServiceWireConstants.COMMAND_RELOCATION_DATA
                || command == ServiceWireConstants.COMMAND_REPLY_RELAY
                || command == ServiceWireConstants.COMMAND_RELOCATION_CUTOVER
                || command == ServiceWireConstants.COMMAND_RELOCATION_PREPARE
                || command == ServiceWireConstants.COMMAND_RELOCATION_STATE
                || command == ServiceWireConstants.COMMAND_REPLY_RELAY_ACK
                || command == ServiceWireConstants.COMMAND_MESSAGE_FOLLOW
                || command == ServiceWireConstants.COMMAND_BOUND_SESSION_REPLACED
                || command == ServiceWireConstants.COMMAND_BOUND_SESSION_CLOSE
                || command == ServiceWireConstants.COMMAND_SESSION_RELOCATION_SEAL
                || command == ServiceWireConstants.COMMAND_SESSION_RELOCATION_SEALED
                || command == ServiceWireConstants.COMMAND_SESSION_RELOCATION_ROUTE;
    }

    private static boolean isValidInfrastructureControlShape(int command, int partCount) {
        if (command < 0) {
            return false;
        }
        return switch (command) {
            case ServiceWireConstants.COMMAND_REPLY_RELAY -> partCount == 1 || partCount == 2;
            default -> partCount == 1;
        };
    }

    private static boolean isPayloadBearingInfrastructureCommand(int command) {
        return command == ServiceWireConstants.COMMAND_REPLY_RELAY
                || command == ServiceWireConstants.COMMAND_RELOCATION_DATA
                || command == ServiceWireConstants.COMMAND_RELOCATION_STATE;
    }

    /** A claimed inbound and its application reservation belong to the same rotation slot. */
    private static final class ClaimedRecord {
        final ZLinkJavaRawServicePort.Inbound inbound;
        final ZLinkServiceTopologyRegistry.Peer currentSource;
        final long applicationSourceLifecycle;
        final byte[] head;
        final ZLinkServiceM6AWireCodec.Header header;
        final ServiceWireV1.ServiceRecord wireRecord;
        final Runnable afterCommit;
        final RuntimeException claimFailure;
        ZLinkApplicationJobQueue.Permit permit;

        ClaimedRecord(
                ZLinkJavaRawServicePort.Inbound inbound,
                ZLinkServiceTopologyRegistry.Peer currentSource,
                long applicationSourceLifecycle,
                byte[] head,
                ZLinkServiceM6AWireCodec.Header header,
                ServiceWireV1.ServiceRecord wireRecord,
                Runnable afterCommit,
                RuntimeException claimFailure) {
            this.inbound = inbound;
            this.currentSource = currentSource;
            this.applicationSourceLifecycle = applicationSourceLifecycle;
            this.head = head;
            this.header = header;
            this.wireRecord = wireRecord;
            this.afterCommit = afterCommit;
            this.claimFailure = claimFailure;
        }
    }

    static Object claimedRecordForTest(
            ZLinkJavaRawServicePort.Inbound inbound,
            Optional<ZLinkServiceTopologyRegistry.Peer> source,
            byte[] head,
            ZLinkServiceM6AWireCodec.Header header,
            Runnable afterCommit) {
        return new ClaimedRecord(inbound, source.orElse(null), 0, head, header, null, afterCommit, null);
    }

    Object claimRecordForTest(ZLinkJavaRawServicePort.Inbound inbound) {
        return port.inStateLane(() -> claimRecord(inbound));
    }

    private ClaimedRecord claimRecord(RouterSocket pumpSocket) {
        var handler = canonicalRelocationControlHandler;
        return handler == null
                ? receiveRecord(pumpSocket, null)
                : handler.receiveCanonicalRecord(() -> receiveRecord(pumpSocket, handler));
    }

    private ClaimedRecord receiveRecord(
            RouterSocket pumpSocket,
            ZLinkInternalMeshNode.CanonicalRelocationControlHandler handler) {
        var inbound = port.receiveNow(pumpSocket);
        return inbound == null ? null : claimRecord(inbound, handler);
    }

    private ClaimedRecord claimRecord(ZLinkJavaRawServicePort.Inbound inbound) {
        var handler = canonicalRelocationControlHandler;
        return handler == null
                ? claimRecord(inbound, null)
                : handler.receiveCanonicalRecord(() -> claimRecord(inbound, handler));
    }

    private ClaimedRecord claimRecord(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkInternalMeshNode.CanonicalRelocationControlHandler handler) {
        ZLinkServiceTopologyRegistry.Peer currentSource = null;
        long applicationSourceLifecycle = 0;
        byte[] head = null;
        ZLinkServiceM6AWireCodec.Header header = null;
        ServiceWireV1.ServiceRecord wireRecord = null;
        try {
            List<byte[]> frames = inbound.frames();
            head = frames.isEmpty() ? null : frames.getFirst();
            RoutingId sourceRid = inbound.source();
            long generation = inbound.routeGeneration();
            if (topology != null) {
                var peer = topology.peerOrNullFromOwner(sourceRid);
                if (peer != null && Long.parseUnsignedLong(peer.connectionId(), 16) == generation)
                    currentSource = peer;
            }
            if (head != null && head.length != 0) {
                try {
                    if (head.length >= PREFIX_BYTES
                            && head[0] == (byte) ServiceWireConstants.MAGIC_0
                            && head[1] == (byte) ServiceWireConstants.MAGIC_1) {
                        int command = inbound.commandByte();
                        if (!usesGeneratedRouteMeshHead(command)) {
                            int infrastructure = allowedInfrastructureControlCommand(head);
                            if (infrastructure < 0
                                    || allowedInfrastructureControlCommand(frames, head) == command) {
                                header = wire.decodeHeader(head);
                            }
                        }
                    } else {
                        wireRecord = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(head));
                        ZLinkServiceM6AWireCodec.validateRecord(
                                wireRecord, frames.size(), inbound.payloadFrameSize());
                        int command = wireRecord.getCommandCase().getNumber();
                        if (usesGeneratedRouteMeshHead(command)
                                && (command == ServiceWireConstants.COMMAND_ACTOR_JOIN
                                        || command == ServiceWireConstants.COMMAND_RELOCATION_PREPARE)
                                        == (inbound.requestSequence() != null)) {
                            header = new ZLinkServiceM6AWireCodec.Header(command, 0);
                        }
                    }
                } catch (IllegalArgumentException invalid) {
                    // The parsed record, when present, owns the error reply correlation.
                }
                if (header == null && (currentSource != null || wireRecord != null)) {
                    rejectProtocolRecord(inbound, "node", wireRecord);
                }
            }
            Runnable afterCommit = null;
            if (header != null) {
                int command = header.command();
                if (isApplicationWireCommand(command)) {
                    if (currentSource != null) {
                        applicationSourceLifecycle =
                                currentSource.descriptor().lifecycleGeneration();
                    } else if (command != ServiceWireConstants.COMMAND_INSTANCE_SPOT_FOLLOW) {
                        var ended = endedAdmissions.get(sourceRid);
                        if (ended != null && ended.routeGeneration() == generation)
                            applicationSourceLifecycle = ended.lifecycleGeneration();
                    }
                    if (applicationSourceLifecycle == 0) header = null;
                } else if (currentSource == null
                        && command != ServiceWireConstants.COMMAND_HELLO
                        && command != ServiceWireConstants.COMMAND_ADMIT
                        && command != ServiceWireConstants.COMMAND_REJECT) {
                    header = null;
                }
                if (header != null) {
                    if (currentSource != null && currentSource.liveness() != null)
                        recordRotationReceive(currentSource, generation);
                    if (command == ServiceWireConstants.COMMAND_HELLO
                            || command == ServiceWireConstants.COMMAND_ADMIT
                            || command == ServiceWireConstants.COMMAND_UPDATE
                            || command == ServiceWireConstants.COMMAND_REJECT) {
                        afterCommit = dispatchAdmission(inbound, command, wireRecord);
                    } else if (command == ServiceWireConstants.COMMAND_RELOCATION_PREPARE
                            && handler != null) {
                        var claimed =
                                handler.claimPrepare(
                                        sourceRid,
                                        inbound.requestSequence() == null ? null : 1L,
                                        wireRecord.getRelocationPrepare(),
                                        handler.prepareArrivalTime());
                        afterCommit = () -> replyToCanonicalPrepare(inbound, claimed);
                    }
                }
            }
            return new ClaimedRecord(
                    inbound,
                    currentSource,
                    applicationSourceLifecycle,
                    head,
                    header,
                    wireRecord,
                    afterCommit,
                    null);
        } catch (RuntimeException failure) {
            return new ClaimedRecord(
                    inbound,
                    currentSource,
                    applicationSourceLifecycle,
                    head,
                    header,
                    wireRecord,
                    null,
                    failure);
        } catch (Error failure) {
            inbound.close();
            throw failure;
        }
    }

    private static boolean usesGeneratedRouteMeshHead(int command) {
        return switch (command) {
            case ServiceWireConstants.COMMAND_HELLO, ServiceWireConstants.COMMAND_ADMIT,
                    ServiceWireConstants.COMMAND_REJECT, ServiceWireConstants.COMMAND_UPDATE,
                    ServiceWireConstants.COMMAND_ACTOR_JOIN, ServiceWireConstants.COMMAND_RELOCATION_PREPARE,
                    ServiceWireConstants.COMMAND_RELOCATION_READY, ServiceWireConstants.COMMAND_RELOCATION_FAILED,
                    ServiceWireConstants.COMMAND_RELOCATION_CUTOVER, ServiceWireConstants.COMMAND_RELOCATION_STATE,
                    ServiceWireConstants.COMMAND_RELOCATION_DATA -> true;
            default -> false;
        };
    }

    // Application commands in wire protocol §3. Infrastructure keeps its current-route fence.
    private static boolean isApplicationWireCommand(int command) {
        return switch (command) {
            case ServiceWireConstants.COMMAND_NODE_SEND,
                    ServiceWireConstants.COMMAND_NODE_REQUEST,
                    ServiceWireConstants.COMMAND_CHANNEL_SEND,
                    ServiceWireConstants.COMMAND_CHANNEL_REQUEST,
                    ServiceWireConstants.COMMAND_SPOT_SEND,
                    ServiceWireConstants.COMMAND_SPOT_REQUEST,
                    ServiceWireConstants.COMMAND_LOGICAL_MULTICAST,
                    ServiceWireConstants.COMMAND_ACTOR_SEND,
                    ServiceWireConstants.COMMAND_ACTOR_REQUEST,
                    ServiceWireConstants.COMMAND_BOUND_SESSION_SEND,
                    ServiceWireConstants.COMMAND_INSTANCE_SPOT,
                    ServiceWireConstants.COMMAND_INSTANCE_SPOT_FOLLOW ->
                    true;
            default -> false;
        };
    }

    void dispatch(ZLinkJavaRawServicePort.Inbound inbound) {
        dispatch(port.inStateLane(() -> claimRecord(inbound)));
    }

    private void dispatch(ClaimedRecord record) {
        var inbound = record.inbound;
        long sourceLifecycle = record.applicationSourceLifecycle;
        boolean handedOff = false;
        RecordKind kind = null;
        Long correlation = null;
        AtomicBoolean replied = null;
        try {
            var header = record.header;
            if (header == null) {
                if (record.claimFailure != null) throw record.claimFailure;
                return;
            }
            List<byte[]> frames = inbound.frames();
            byte[] head = record.head;
            int command = header.command();
            int flags = header.flags();
            String channelName = null;
            ZLinkServiceM6BWireCodec.SpotMessage spotHeader = null;
            ZLinkServiceM6BWireCodec.ActorMessage actorHeader = null;
            if (command == ServiceWireConstants.COMMAND_NODE_SEND) {
                if (head.length != PREFIX_BYTES) {
                    messageMetrics.dropped("node", "decode_error");
                    return;
                }
                kind = RecordKind.NODE_SEND;
            } else if (command == ServiceWireConstants.COMMAND_NODE_REQUEST) {
                kind = RecordKind.NODE_REQUEST;
                correlation = wire.decodeNodeRequestHeader(head);
            } else if (command == ServiceWireConstants.COMMAND_CHANNEL_SEND) {
                kind = RecordKind.CHANNEL_SEND;
                channelName = wire.decodeChannelSendHeader(head);
            } else if (command == ServiceWireConstants.COMMAND_CHANNEL_REQUEST) {
                kind = RecordKind.CHANNEL_REQUEST;
                ZLinkServiceM6AWireCodec.ChannelRequest request =
                        wire.decodeChannelRequestHeader(head);
                correlation = request.correlation();
                channelName = request.channelName();
            } else if (command == ServiceWireConstants.COMMAND_SPOT_SEND
                    || command == ServiceWireConstants.COMMAND_SPOT_REQUEST) {
                try {
                    spotHeader = statefulWire.decodeSpotHeader(head);
                } catch (RuntimeException invalid) {
                    rejectProtocolRecord(inbound, "spot");
                    return;
                }
                correlation = spotHeader.correlation();
            } else if (command == ServiceWireConstants.COMMAND_ACTOR_SEND
                    || command == ServiceWireConstants.COMMAND_ACTOR_REQUEST) {
                try {
                    actorHeader = statefulWire.decodeActorHeader(head);
                } catch (RuntimeException invalid) {
                    rejectProtocolRecord(inbound, "actor");
                    return;
                }
                correlation = actorHeader.correlation();
            }
            if (record.claimFailure != null) throw record.claimFailure;
            if (command == ServiceWireConstants.COMMAND_HELLO
                    || command == ServiceWireConstants.COMMAND_ADMIT
                    || command == ServiceWireConstants.COMMAND_UPDATE
                    || command == ServiceWireConstants.COMMAND_REJECT) {
                record.afterCommit.run();
                return;
            }
            if (command == ServiceWireConstants.COMMAND_LIVENESS_PROBE
                    || command == ServiceWireConstants.COMMAND_LIVENESS_ACK) {
                dispatchLiveness(inbound, command);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_MESSAGE_FOLLOW) {
                dispatchMessageFollow(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_ACTOR_LEFT) {
                dispatchActorLeft(inbound, record.currentSource.descriptor().lifecycleGeneration());
                return;
            }
            if (isCanonicalRelocationControl(command)) {
                if (record.afterCommit != null) {
                    record.afterCommit.run();
                } else if (canonicalRelocationControlHandler != null
                        && command != ServiceWireConstants.COMMAND_RELOCATION_PREPARE) {
                    canonicalRelocationControlHandler.handleRecord(
                            inbound.source(), record.wireRecord, frames.size() == 2 ? frames.get(1) : null);
                }
                return;
            }
            if (command == ServiceWireConstants.COMMAND_REPLY_RELAY) {
                dispatchRelocationReplyRelay(record);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_REPLY_RELAY_ACK) {
                dispatchRelocationReplyRelayAck(record);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_SESSION_RELOCATION_ROUTE) {
                dispatchSessionRelocationRoute(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_SESSION_RELOCATION_SEAL) {
                dispatchSessionRelocationSeal(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_BOUND_SESSION_CLOSE) {
                dispatchBoundSessionClose(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_BOUND_SESSION_REPLACED) {
                dispatchBoundSessionReplaced(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_SPOT_SEND
                    || command == ServiceWireConstants.COMMAND_SPOT_REQUEST) {
                handedOff = dispatchSpot(inbound, flags, spotHeader, sourceLifecycle);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_LOGICAL_MULTICAST) {
                dispatchLogicalMulticast(inbound, flags);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_ACTOR_SEND
                    || command == ServiceWireConstants.COMMAND_ACTOR_REQUEST) {
                handedOff = dispatchActor(inbound, flags, actorHeader, sourceLifecycle);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_ACTOR_DESTROY) {
                dispatchActorDestroy(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_ACTOR_JOIN) {
                dispatchCanonicalActorJoin(inbound, record.wireRecord.getActorJoin());
                return;
            }
            if (command == ServiceWireConstants.COMMAND_INSTANCE_SPOT
                    || command == ServiceWireConstants.COMMAND_INSTANCE_SPOT_FOLLOW) {
                dispatchInstanceSpot(
                        inbound,
                        flags,
                        sourceLifecycle,
                        command == ServiceWireConstants.COMMAND_INSTANCE_SPOT_FOLLOW);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_USER_SPOT_CREATE) {
                dispatchUserSpotCreate(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_USER_SPOT_CLOSE) {
                dispatchUserSpotClose(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_ACTOR_CREATE) {
                dispatchActorCreate(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_BOUND_SESSION_BIND) {
                dispatchBoundSessionBind(inbound);
                return;
            }
            if (command == ServiceWireConstants.COMMAND_BOUND_SESSION_SEND) {
                dispatchBoundSessionSend(inbound, sourceLifecycle);
                return;
            }
            if (kind == null) return;
            int payloadOffset = (flags & ServiceWireConstants.FLAG_METADATA) == 0 ? 1 : 2;
            if (frames.size() != payloadOffset + 1
                    || (correlation != null && inbound.requestSequence() == null)) {
                rejectProtocolRecord(inbound, channelName == null ? "node" : "channel");
                return;
            }
            byte[] metadata = payloadOffset == 2 ? frames.get(1).clone() : new byte[0];
            ZLinkFrameworkMultipartView messages;
            try {
                messages =
                        ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrameView(
                                inbound.received().parts().get(payloadOffset).dataBuffer());
            } catch (RuntimeException invalid) {
                rejectProtocolRecord(inbound, channelName == null ? "node" : "channel");
                return;
            }
            boolean relocationControl =
                    channelName == null
                            && correlation != null
                            && messages.size() == 2
                            && ZLinkFrameworkMultipartView.buffer(messages, 0)
                                    .equals(ByteBuffer.wrap(RELOCATION_CONTROL_PACKET));
            if (relocationControl) {
                try {
                    if (record.currentSource != null) {
                        byte[] relocationCommand = messages.get(1).toByteArray();
                        dispatchRelocationControl(inbound, correlation, relocationCommand);
                    }
                } finally {
                    messages.close();
                }
                return;
            }
            String contentType;
            try {
                contentType = applicationContentType(messages);
            } catch (RuntimeException failure) {
                messages.close();
                throw failure;
            }
            ReceiveRecord receive =
                    new ReceiveRecord(
                            kind,
                            ReadyDomain.APPLICATION.value(),
                            inbound.source(),
                            null,
                            null,
                            null,
                            OperationKind.NONE,
                            null,
                            channelName,
                            null,
                            contentType,
                            correlation,
                            metadata,
                            0,
                            0,
                            0,
                            messages.size());
            Long requestCorrelation = correlation;
            var replyWinner = replied = new AtomicBoolean();
            Consumer<List<Message>> reply =
                    correlation == null
                            ? null
                            : replyParts -> {
                                if (!replyWinner.compareAndSet(false, true)) {
                                    ZLinkFrameworkMultipartView.closeAll(replyParts);
                                    throw new IllegalStateException(
                                            "service request already has a terminal reply");
                                }
                                try {
                                    port.replyMessages(
                                            requireStarted(),
                                            inbound.source(),
                                            inbound.requestSequence(),
                                            encodeApplicationFrames(
                                                    wire.encodeReplyMessage(
                                                            requestCorrelation, 0, 0),
                                                    null,
                                                    replyParts));
                                } finally {
                                    ZLinkFrameworkMultipartView.closeAll(replyParts);
                                }
                            };
            ZLinkMeshDispatchRecord dispatch =
                    new ZLinkMeshDispatchRecord(
                            new ReadyRecord(
                                    OwnerKind.NODE, ReadyDomain.APPLICATION.value(), null, null),
                            receive,
                            messages,
                            reply,
                            inbound::close);
            handedOff = true;
            ZLinkMeshApplicationReceiver directReceiver = applicationReceiver;
            if (directReceiver != null) {
                boolean accepted = false;
                try {
                    directReceiver.accept(dispatch);
                    accepted = true;
                } finally {
                    if (!accepted) {
                        dispatch.close();
                    }
                }
                return;
            }
            boolean scheduled = false;
            try {
                applicationDispatch.execute(
                        () -> {
                            boolean accepted = false;
                            try {
                                receiver.accept(dispatch);
                                accepted = true;
                            } finally {
                                if (!accepted) {
                                    dispatch.close();
                                }
                            }
                        });
                scheduled = true;
            } finally {
                if (!scheduled) {
                    dispatch.close();
                }
            }
        } catch (RuntimeException failure) {
            settleRecordFailure(
                    inbound,
                    correlation,
                    kind,
                    replied,
                    !handedOff && record.claimFailure == null,
                    record.claimFailure == null ? failure : record.claimFailure);
        } finally {
            if (!handedOff) {
                inbound.close();
            }
        }
    }

    private void settleRecordFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            Long correlation,
            RecordKind kind,
            AtomicBoolean replied,
            boolean decoding,
            RuntimeException failure) {
        // Spec 04:222: claim and dispatch failures settle only their own record.
        ZLinkTelemetryOwner.log(
                telemetryHost,
                LOGGER,
                Level.WARNING,
                () -> "Service record dispatch failed",
                failure);
        if (kind != null && decoding && failure instanceof IllegalArgumentException) {
            rejectProtocolRecord(
                    inbound,
                    kind == RecordKind.CHANNEL_SEND || kind == RecordKind.CHANNEL_REQUEST
                            ? "channel"
                            : "node");
        } else if (correlation != null
                && inbound.requestSequence() != null
                && (replied == null || replied.compareAndSet(false, true))) {
            int[] terminal = ZLinkRequestFailureMapping.outgoing(failure);
            port.reply(
                    requireStarted(),
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(wire.encodeReplyHeader(correlation, terminal[0], terminal[1])));
        }
    }

    // These are service-wire terminal facts, not guesses from a generic rejection.
    private enum OneWayFailureContext {
        WIRE_TERMINAL,
        INSTANCE_ACTIVATION
    }

    private void recordOneWayFailure(
            String surface, int terminalResult, int failureCode, OneWayFailureContext context) {
        String reason =
                switch (failureCode) {
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_HANDLER_NOT_FOUND,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_ROUTE_HANDLER_NOT_FOUND,
                            (int)
                                    ServiceWireConstants
                                            .FRAMEWORK_ERROR_ACTOR_DISPATCH_HANDLER_NOT_FOUND ->
                            "no_handler";
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_PAYLOAD_DECODE_FAILED,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR ->
                            "decode_error";
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_TYPE_MISMATCH,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_TYPE_MISMATCH ->
                            context == OneWayFailureContext.INSTANCE_ACTIVATION
                                    ? "stale_target"
                                    : null;
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_ROUTE_NOT_FOUND,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_ROUTE_NOT_FOUND,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_TARGET_NOT_FOUND,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_ACTOR_LOCATION_STALE,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_GENERATION_STALE,
                            (int) ServiceWireConstants.FRAMEWORK_ERROR_SPOT_MOVING ->
                            "stale_target";
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_ROUTE_NOT_CONNECTED ->
                            context == OneWayFailureContext.INSTANCE_ACTIVATION
                                    ? "no_handler"
                                    : "stale_target";
                    case (int) ServiceWireConstants.FRAMEWORK_ERROR_WORKER_QUEUE_FULL ->
                            "backpressure";
                    default ->
                            terminalResult == RequestResult.TERMINATED.value()
                                    ? "shutdown"
                                    : terminalResult == RequestResult.BACKPRESSURED.value()
                                            ? "backpressure"
                                            : context == OneWayFailureContext.INSTANCE_ACTIVATION
                                                    ? "no_handler"
                                                    : null;
                };
        if (reason != null) {
            messageMetrics.dropped(surface, reason);
        }
    }

    private ZLinkFlowContext.State captureInstanceActivationFlow(List<Message> parts) {
        var reporter = dispatchErrorReporter;
        if (reporter == null || !reporter.flow().captureEnabled()) return null;
        var header =
                systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.decodeDispatchHeader(
                        parts, true);
        return ZLinkSpotFlowFrame.fromEnvelopeHeader(header);
    }

    private int[] recordInstanceActivationFailure(
            String spotId,
            RoutingId sourceRid,
            Throwable failure,
            boolean request,
            Long correlation,
            ZLinkDispatchErrorAction action,
            ZLinkFlowContext.State activationFlow) {
        Throwable cause = unwrap(failure);
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        boolean captureEnabled = reporter != null && reporter.errorsEnabled();
        boolean metricsEnabled = !request && ZLinkRuntimeMetrics.enabled();
        if (action == ZLinkDispatchErrorAction.DROP && !metricsEnabled && !captureEnabled) {
            return null;
        }
        int[] pair = relayedFailurePair(cause);
        if (metricsEnabled) {
            recordOneWayFailure(
                    ZLinkDispatchErrorSurface.INSTANCE_SPOT.traceName(),
                    pair[0],
                    pair[1],
                    OneWayFailureContext.INSTANCE_ACTIVATION);
        }
        if (captureEnabled) {
            if (!request) {
                reporter.flow()
                        .traceInstanceActivationDrop(
                                spotId,
                                sourceRid,
                                cause,
                                (cause instanceof ZLinkFrameworkException typed
                                                        && typed.kind()
                                                                == ZLinkFrameworkErrorKind
                                                                        .DEADLINE_EXCEEDED)
                                                || cause instanceof TimeoutException
                                        ? ZLinkDispatchErrorReason.ACTIVATION_TIMEOUT
                                        : (cause instanceof ZLinkFrameworkException typed
                                                                && typed.kind()
                                                                        == ZLinkFrameworkErrorKind
                                                                                .SHUTTING_DOWN)
                                                        || cause
                                                                instanceof
                                                                java.util.concurrent
                                                                        .CancellationException
                                                ? ZLinkDispatchErrorReason.SHUTDOWN
                                                : ZLinkDispatchErrorReason.ACTIVATION_REJECTED,
                                activationFlow);
            }
            reporter.report(
                    ZLinkDispatchErrorSurface.INSTANCE_SPOT,
                    request ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND,
                    ZLinkDispatchErrorReporter.reasonFrom(cause, pair[1]),
                    action,
                    null,
                    null,
                    null,
                    spotId,
                    null,
                    sourceRid,
                    correlation,
                    cause);
        }
        return pair;
    }

    private void rejectProtocolRecord(
            ZLinkJavaRawServicePort.Inbound inbound, String surface, ServiceWireV1.ServiceRecord record) {
        if (record == null) {
            observeProtocolError(inbound, surface);
            return;
        }
        long correlation = switch (record.getCommandCase()) {
            case NODE_REQUEST -> record.getNodeRequest().getCorrelation();
            case CHANNEL_REQUEST -> record.getChannelRequest().getCorrelation();
            case SPOT_REQUEST -> record.getSpotRequest().getCorrelation();
            case ACTOR_REQUEST -> record.getActorRequest().getCorrelation();
            case ACTOR_LOOKUP -> record.getActorLookup().getCorrelation();
            case ACTOR_JOIN -> record.getActorJoin().getCorrelation();
            case BOUND_SESSION_BIND -> record.getBoundSessionBind().getCorrelation();
            case BOUND_SESSION_CLOSE -> record.getBoundSessionClose().getCorrelation();
            case USER_SPOT_CREATE -> record.getUserSpotCreate().getCorrelation();
            case USER_SPOT_CLOSE -> record.getUserSpotClose().getCorrelation();
            case ACTOR_CREATE -> record.getActorCreate().getCorrelation();
            case INSTANCE_SPOT -> record.getInstanceSpot().getReplyRoute().getReplyRouteId();
            default -> 0;
        };
        observeProtocolError(inbound, surface);
        if (inbound.requestSequence() != null && correlation > 0) {
            var reply = ServiceWireV1.Reply.newBuilder()
                    .setCorrelation(correlation)
                    .setTerminalResult(ServiceWireV1.RequestTerminalResult.REQUEST_TERMINAL_RESULT_PROTOCOL_ERROR)
                    .setFailureCode(ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR)
                    .setTail(ServiceWireV1.RequestSpecificTail.newBuilder()
                            .setOtherwiseCase(ServiceWireV1.RequestSpecificTail.OtherwiseCase.getDefaultInstance()));
            var terminal = ServiceWireV1.ServiceRecord.newBuilder().setReply(reply).build();
            // Every request uses the otherwise tail for a ProtocolError terminal.
            ZLinkServiceM6AWireCodec.validateRecord(terminal, 1, -1,
                    ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE);
            port.reply(requireStarted(), inbound.source(), inbound.requestSequence(),
                    List.of(terminal.toByteArray()));
        }
    }

    private void observeProtocolError(ZLinkJavaRawServicePort.Inbound inbound, String surface) {
        ZLinkTelemetryOwner.logParameters(telemetryHost, LOGGER, Level.WARNING,
                "ProtocolError: rejected service record from {0}", inbound.source());
        messageMetrics.dropped(surface, "decode_error");
    }

    private void rejectProtocolRecord(ZLinkJavaRawServicePort.Inbound inbound, String surface) {
        ZLinkTelemetryOwner.logParameters(
                telemetryHost,
                LOGGER,
                Level.WARNING,
                "ProtocolError: rejected service record from {0}",
                inbound.source());
        Long correlation =
                inbound.frames().isEmpty()
                        ? null
                        : ServiceWireConstants.recoverRequestCorrelation(
                                inbound.frames().getFirst());
        if (inbound.requestSequence() == null || correlation == null) {
            messageMetrics.dropped(surface, "decode_error");
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        wire.encodeReplyHeader(
                                correlation,
                                RequestResult.PROTOCOL_ERROR.value(),
                                (int)
                                        ServiceWireConstants
                                                .FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR)));
    }

    private void dispatchRelocationControl(
            ZLinkJavaRawServicePort.Inbound inbound, long correlation, byte[] command) {
        ZLinkInternalMeshNode.RelocationControlHandler handler = relocationControlHandler;
        if (handler == null || command.length == 0) {
            port.reply(
                    requireStarted(),
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(wire.encodeReplyHeader(correlation, 105, 2)));
            return;
        }
        CompletionStage<byte[]> completion;
        try {
            completion =
                    Objects.requireNonNull(
                            handler.handle(inbound.source(), command.clone()),
                            "relocation handler returned null");
        } catch (RuntimeException failure) {
            completion = CompletableFuture.failedFuture(failure);
        }
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        completion.whenComplete(
                (reply, failure) -> {
                    if (!terminal.tryWin(ZLinkTerminalWinner.Cause.RESPONSE)) {
                        return;
                    }
                    if (failure != null || reply == null || reply.length == 0) {
                        port.reply(
                                requireStarted(),
                                inbound.source(),
                                inbound.requestSequence(),
                                List.of(wire.encodeReplyHeader(correlation, 105, 2)));
                        return;
                    }
                    List<Message> replyParts = List.of(Message.from(reply));
                    try {
                        port.replyMessages(
                                requireStarted(),
                                inbound.source(),
                                inbound.requestSequence(),
                                encodeApplicationFrames(
                                        wire.encodeReplyMessage(correlation, 0, 0),
                                        null,
                                        replyParts));
                    } finally {
                        replyParts.forEach(Message::close);
                    }
                });
    }

    private void replyToCanonicalPrepare(
            ZLinkJavaRawServicePort.Inbound inbound, CompletionStage<byte[]> completion) {
        var sequence = inbound.requestSequence();
        if (sequence == null) return;
        var source = inbound.source();
        completion.whenComplete(
                (reply, failure) -> {
                    if (failure != null) return;
                    try {
                        port.reply(
                                requireStarted(),
                                source,
                                sequence,
                                List.of(canonicalPrepareReply(reply)));
                    } catch (RuntimeException rejected) {
                    }
                });
    }

    private void dispatchActorDestroy(ZLinkJavaRawServicePort.Inbound inbound) {
        var handler = actorDestroyHandler;
        if (handler == null || inbound.requestSequence() != null || inbound.frames().size() != 1) {
            return;
        }
        var actor = statefulWire.decodeActorDestroy(inbound.frames().getFirst());
        if (!actor.actor().nodeRid().equals(routingId)
                || actor.targetNodeGeneration() != status().lifecycleGeneration()) {
            return;
        }
        handler.apply(actor)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "Actor destroy command failed",
                                        unwrap(failure));
                            }
                        });
    }

    private void dispatchActorLeft(ZLinkJavaRawServicePort.Inbound inbound, long senderGeneration) {
        if (inbound.requestSequence() != null || inbound.frames().size() != 1) {
            return;
        }
        ZLinkServiceM6BWireCodec.ActorLeft left;
        try {
            left = statefulWire.decodeActorLeft(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            return;
        }
        var handler = actorLeftHandler;
        if (handler == null) {
            return;
        }
        try {
            CompletionStage<Void> completion =
                    Objects.requireNonNull(
                            handler.handle(inbound.source(), senderGeneration, left),
                            "Actor Left handler returned null");
            observeActorLeftCompletion(completion);
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "Actor Left handler failed to start: " + failure,
                    null);
        }
    }

    private void observeActorLeftCompletion(CompletionStage<Void> completion) {
        completion.exceptionally(
                failure -> {
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () -> "Actor Left handler failed:",
                            unwrap(failure));
                    return null;
                });
    }

    private void dispatchMessageFollow(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.requestSequence() != null || inbound.frames().size() != 1) {
            return;
        }
        ZLinkServiceMessageFollowWireCodec.Notice notice;
        try {
            notice = new ZLinkServiceMessageFollowWireCodec().decode(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            return;
        }
        ZLinkInternalMeshNode.MessageFollowHandler handler = messageFollowHandler;
        if (handler == null) {
            return;
        }
        try {
            handler.handle(inbound.source(), notice);
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "message follow maintenance handler failed",
                    failure);
        }
    }

    private void dispatchRelocationReplyRelay(ClaimedRecord record) {
        var inbound = record.inbound;
        if (inbound.requestSequence() != null) return;
        var relocationWire = new ZLinkServiceRelocationWireCodec();
        acceptRelocationReply(
                        inbound.source(), record.currentSource, inbound.frames(), relocationWire)
                .thenAccept(
                        ack -> {
                            if (ack != null) {
                                port.send(
                                        requireStarted(),
                                        inbound.source(),
                                        List.of(relocationWire.encodeReplyRelayAck(ack)));
                            }
                        });
    }

    private CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> acceptRelocationReply(
            RoutingId transportSource,
            ZLinkServiceTopologyRegistry.Peer peer,
            List<byte[]> frames,
            ZLinkServiceRelocationWireCodec codec) {
        var reply = codec.decodeReplyRelayFrames(frames);
        var coordinator = reply.relay().coordinator();
        var local = requestSourceFence();
        if (local == null
                || !coordinator.nodeRid().equals(transportSource)
                || !matchesRelocationCoordinator(
                        transportSource,
                        peer,
                        coordinator.nodeGeneration(),
                        coordinator.ownerId(),
                        coordinator.leaseGeneration())) {
            return CompletableFuture.completedFuture(null);
        }
        return operations.acceptRelocationReply(reply, local);
    }

    private boolean matchesRelocationCoordinator(
            RoutingId rid,
            ZLinkServiceTopologyRegistry.Peer peer,
            long generation,
            String ownerId,
            long lease) {
        if (rid.equals(routingId)) {
            var local = localAuthorityFence;
            return local != null && local.identifies(rid, generation, ownerId, lease);
        }
        var authority = peerAdmissionExpectations.get(rid);
        return peer != null
                && isReadyPeer(peer)
                && peer.descriptor().lifecycleGeneration() == generation
                && authority != null
                && authority.lifecycleGeneration() == generation
                && ownerId.equals(authority.ownerId())
                && authority.leaseGeneration() == lease;
    }

    <T> void registerRelocationReply(
            ZLinkServiceOperationRegistry registry,
            ZLinkServiceOperationRegistry.Operation<T> operation,
            long replyRoute,
            Function<ZLinkServiceRelocationWireCodec.StoredReply, T> decode) {
        operations.registerRelocationReply(registry, operation, replyRoute, decode);
    }

    @SuppressWarnings("unchecked")
    static ZLinkServiceOperationRegistry.Operation<ZLinkBackendReceived> castSpotRequestOperation(
            ZLinkServiceOperationRegistry.Operation<?> operation) {
        return (ZLinkServiceOperationRegistry.Operation<ZLinkBackendReceived>) operation;
    }

    <T> void registerActorRelocationReply(
            ZLinkServiceOperationRegistry.Operation<T> operation,
            long replyRoute,
            Function<List<Message>, T> decode,
            Function<Throwable, Throwable> mapFailure) {
        registerRelocationReply(
                operations,
                operation,
                replyRoute,
                reply -> {
                    try {
                        if (reply.relay().terminalResult() != 0) {
                            throw actorReplyFailure(
                                    reply.relay().terminalResult(), reply.relay().failureCode());
                        }
                        return decode.apply(decodeRelocationReplyParts(reply));
                    } catch (RuntimeException failure) {
                        var mapped = mapFailure.apply(failure);
                        if (mapped instanceof RuntimeException runtime) throw runtime;
                        throw new CompletionException(mapped);
                    }
                });
    }

    ZLinkBackendReceived relocatedSpotReply(
            RoutingId targetNodeRid,
            String targetSpotId,
            long correlation,
            ZLinkServiceRelocationWireCodec.StoredReply reply) {
        return new ZLinkBackendReceived(
                backendResult(reply.relay().terminalResult()),
                reply.relay().failureCode(),
                Optional.of(targetNodeRid),
                Optional.of(targetSpotId),
                Optional.of(correlation),
                decodeRelocationReplyParts(reply));
    }

    private static List<Message> decodeRelocationReplyParts(
            ZLinkServiceRelocationWireCodec.StoredReply reply) {
        var payload = reply.payload();
        if (payload == null) return List.of();
        if (!ServiceWireConstants.FRAMEWORK_MULTIPART_PACKET_NAME.equals(payload.packetName())
                || !ServiceWireConstants.FRAMEWORK_MULTIPART_CONTENT_TYPE.equals(
                        payload.contentType())) {
            return List.of(Message.from(payload.payload()));
        }
        return ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        payload.packetName(), payload.contentType(), payload.payload()));
    }

    private ZLinkServiceRelocationWireCodec.RequestSourceFence requestSourceFence() {
        var local = localAuthorityFence;
        return local == null
                ? null
                : new ZLinkServiceRelocationWireCodec.RequestSourceFence(
                        local.ownerId(),
                        local.ownerLeaseGeneration(),
                        local.sourceNodeRid(),
                        local.sourceNodeGeneration());
    }

    private void dispatchRelocationReplyRelayAck(ClaimedRecord record) {
        var inbound = record.inbound;
        if (inbound.requestSequence() != null || inbound.frames().size() != 1) return;
        byte[] encoded = inbound.frames().getFirst();
        var ack = new ZLinkServiceRelocationWireCodec().decodeReplyRelayAck(encoded);
        var source = ack.requestSource();
        var peer = record.currentSource;
        if (!source.nodeRid().equals(inbound.source())
                || peer == null
                || !isReadyPeer(peer)
                || peer.descriptor().lifecycleGeneration() != source.nodeGeneration()) {
            return;
        }
        ReplyRelayPendingKey key = ReplyRelayPendingKey.from(inbound.source(), ack);
        ReplyRelayPending pending = pendingReplyRelays.get(key);
        if (pending == null) {
            return;
        }
        try {
            validateReplyRelayAck(pending.relay, pending.expectedSource, ack);
            if (!pendingReplyRelays.remove(key, pending)) {
                return;
            }
            pending.cancelTimeout();
            pending.completion.complete(encoded.clone());
        } catch (RuntimeException invalid) {
            // A forged or stale ACK cannot close or poison a valid pending
            // relay. A later exact ACK may still complete it before timeout.
        }
    }

    private static void validateReplyRelayAck(
            ZLinkServiceRelocationWireCodec.ReplyRelay relay,
            ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
            ZLinkServiceRelocationWireCodec.ReplyRelayAck ack) {
        if (!ack.relocation().equals(relay.relocation())
                || !ack.coordinator().equals(relay.coordinator())
                || !ack.operation().equals(relay.operation())
                || ack.replyRouteId() != relay.replyRouteId()
                || !ack.requestSource().equals(expectedSource)) {
            throw new IllegalArgumentException(
                    "command 46 does not close the pending command 33 fence");
        }
    }

    private void dispatchSessionRelocationRoute(ZLinkJavaRawServicePort.Inbound inbound) {
        var handler = sessionRelocationRouteHandler;
        if (handler == null || inbound.requestSequence() != null || inbound.frames().size() != 1) {
            return;
        }
        byte[] command44 = inbound.frames().getFirst();
        try {
            statefulWire.decodeSessionRelocationRoute(command44);
        } catch (RuntimeException invalid) {
            return;
        }
        CompletionStage<Void> completion;
        try {
            completion =
                    Objects.requireNonNull(
                            handler.handle(inbound.source(), command44.clone()),
                            "Session relocation route handler returned null");
        } catch (RuntimeException failure) {
            completion = CompletableFuture.failedFuture(failure);
        }
        completion.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        Throwable cause = unwrap(failure);
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () ->
                                        "session-route-handler-failed source="
                                                + inbound.source()
                                                + " error="
                                                + cause.getClass().getSimpleName()
                                                + ": "
                                                + String.valueOf(cause.getMessage()),
                                null);
                    }
                });
    }

    private void dispatchSessionRelocationSeal(ZLinkJavaRawServicePort.Inbound inbound) {
        var handler = sessionRelocationSealHandler;
        if (handler == null) {
            return;
        }
        if (inbound.requestSequence() == null || inbound.frames().size() != 1) {
            //  A malformed command 42 (seal request) is a transport-boundary
            //  violation; drop it before the handler.
            return;
        }
        byte[] command42 = inbound.frames().getFirst();
        try {
            statefulWire.decodeSessionRelocationSeal(command42);
        } catch (RuntimeException invalid) {
            return;
        }
        CompletionStage<byte[]> completion;
        try {
            completion =
                    Objects.requireNonNull(
                            handler.handle(inbound.source(), command42.clone()),
                            "Session relocation seal handler returned null");
        } catch (RuntimeException failure) {
            completion = CompletableFuture.failedFuture(failure);
        }
        completion.whenComplete(
                (ack, failure) -> {
                    if (failure != null) {
                        Throwable cause = unwrap(failure);
                        ZLinkTelemetryOwner.log(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                () ->
                                        "session-seal-handler-failed source="
                                                + inbound.source()
                                                + " request="
                                                + inbound.requestSequence()
                                                + " error="
                                                + cause.getClass().getSimpleName()
                                                + ": "
                                                + cause.getMessage(),
                                null);
                        return;
                    }
                    if (ack == null) {
                        // The Session owner chose not to answer (Session-Actor binding §8.3).
                        return;
                    }
                    try {
                        statefulWire.decodeSessionRelocationSealed(ack);
                        port.reply(
                                requireStarted(),
                                inbound.source(),
                                inbound.requestSequence(),
                                List.of(ack));
                    } catch (RuntimeException invalid) {
                        // Invalid ACKs never cross the infrastructure boundary.
                    }
                });
    }

    private boolean dispatchSpot(
            ZLinkJavaRawServicePort.Inbound inbound,
            int flags,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            long sourceLifecycle) {
        List<byte[]> frames = inbound.frames();
        int payloadOffset = (flags & ServiceWireConstants.FLAG_METADATA) == 0 ? 1 : 2;
        if (frames.size() != payloadOffset + 1) {
            rejectProtocolRecord(inbound, "spot");
            return false;
        }
        ZLinkServiceM6AWireCodec.ApplicationPayload payload;
        try {
            payload =
                    wire.decodeApplicationPayload(
                            inbound.received().parts().get(payloadOffset).dataBuffer());
        } catch (RuntimeException invalidPayload) {
            replySpotFailure(inbound, header, 104, 12);
            return false;
        }
        if (header.request() != (inbound.requestSequence() != null)
                || !header.target().targetNodeRid().equals(routingId)
                || localDescriptor == null
                || header.target().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            replySpotFailure(inbound, header, 102, 1);
            return false;
        }
        byte[] metadata = payloadOffset == 2 ? frames.get(1).clone() : new byte[0];
        ZLinkApplicationJobContext.QueuedOwnership applicationJob =
                ZLinkApplicationJobContext.transferToQueuedJob();
        try {
            CompletionStage<Optional<AcceptedAuthorities>> acceptance;
            try {
                acceptance = resolveAcceptedAuthorities(inbound.source(), sourceLifecycle);
            } catch (RuntimeException failure) {
                acceptance = CompletableFuture.failedFuture(failure);
            }
            acceptance.whenCompleteAsync(
                    (authorities, failure) -> {
                        try (ZLinkApplicationJobContext.Scope ignored =
                                ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                            if (failure != null || authorities.isEmpty()) {
                                int[] pair =
                                        failure == null
                                                ? SOURCE_OWNER_UNAVAILABLE
                                                : ZLinkRequestFailureMapping.outgoing(failure);
                                replySpotFailure(inbound, header, pair[0], pair[1]);
                                inbound.close();
                                return;
                            }
                            AcceptedAuthorities acceptedAuthorities = authorities.orElseThrow();
                            List<Message> messages = null;
                            String contentType;
                            try {
                                messages = decodeApplicationMessages(payload);
                                contentType = applicationContentType(messages);
                            } catch (RuntimeException invalidPayload) {
                                if (messages != null) {
                                    messages.forEach(Message::close);
                                }
                                replySpotFailure(inbound, header, 104, 12);
                                inbound.close();
                                return;
                            }
                            ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
                            int acceptedRecordSizeHint =
                                    (int)
                                            Math.min(
                                                    Integer.MAX_VALUE,
                                                    applicationPayloadBytes(messages)
                                                            + metadata.length
                                                            + ACCEPTED_RECORD_OVERHEAD_BYTES);
                            boolean accepted =
                                    ((ZLinkJavaRawSpotNode) spotNode())
                                            .enqueueRemoteSpotLazy(
                                                    acceptedAuthorities.source(),
                                                    header,
                                                    metadata,
                                                    () ->
                                                            ZLinkServiceFrozenRecordCodec
                                                                    .encodeSpot(
                                                                            acceptedAuthorities
                                                                                    .source(),
                                                                            acceptedAuthorities
                                                                                    .targetOwner(),
                                                                            header,
                                                                            metadata,
                                                                            wire
                                                                                    .encodeApplicationPayload(
                                                                                            payload)),
                                                    acceptedRecordSizeHint,
                                                    messages,
                                                    contentType,
                                                    replyParts -> {
                                                        if (!terminal.tryWin(
                                                                ZLinkTerminalWinner.Cause
                                                                        .RESPONSE)) {
                                                            replyParts.forEach(Message::close);
                                                            return;
                                                        }
                                                        try {
                                                            port.replyMessages(
                                                                    requireStarted(),
                                                                    inbound.source(),
                                                                    inbound.requestSequence(),
                                                                    encodeApplicationFrames(
                                                                            wire.encodeReplyMessage(
                                                                                    header
                                                                                            .correlation(),
                                                                                    0,
                                                                                    0),
                                                                            null,
                                                                            replyParts));
                                                        } finally {
                                                            replyParts.forEach(Message::close);
                                                        }
                                                    },
                                                    relayFailure -> {
                                                        if (!terminal.tryWin(
                                                                ZLinkTerminalWinner.Cause
                                                                        .FAILURE)) {
                                                            return;
                                                        }
                                                        // Relay the received/classified
                                                        // pair instead of a fixed
                                                        // 102+1 (spec
                                                        // 32-framework-error-model:83-92).
                                                        int[] pair =
                                                                relayedFailurePair(relayFailure);
                                                        replySpotFailure(
                                                                inbound, header, pair[0], pair[1]);
                                                    },
                                                    inbound::close);
                            if (!accepted) {
                                messages.forEach(Message::close);
                                replySpotFailure(inbound, header, 102, 1);
                                inbound.close();
                            }
                        } finally {
                            if (applicationJob != null) {
                                applicationJob.close();
                            }
                        }
                    },
                    applicationDispatch);
        } catch (RuntimeException rejected) {
            if (applicationJob != null) {
                applicationJob.close();
            }
            throw rejected;
        }
        return true;
    }

    private void replySpotFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            int terminalResult,
            int failureCode) {
        if (!header.request()) {
            recordOneWayFailure(
                    "spot", terminalResult, failureCode, OneWayFailureContext.WIRE_TERMINAL);
            return;
        }
        if (inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(wire.encodeReplyHeader(header.correlation(), terminalResult, failureCode)));
    }

    private void dispatchLogicalMulticast(ZLinkJavaRawServicePort.Inbound inbound, int flags) {
        List<byte[]> frames = inbound.frames();
        int payloadOffset = (flags & ServiceWireConstants.FLAG_METADATA) == 0 ? 1 : 2;
        if (frames.size() != payloadOffset + 1 || inbound.requestSequence() != null) {
            return;
        }
        RawMulticastFanout fanout = null;
        try {
            ZLinkServiceM6BWireCodec.LogicalMulticast header =
                    statefulWire.decodeLogicalMulticastHeader(frames.getFirst());
            byte[] metadata = payloadOffset == 2 ? frames.get(1).clone() : new byte[0];
            ZLinkServiceM6AWireCodec.ApplicationPayload payload =
                    wire.decodeApplicationPayload(frames.get(payloadOffset));
            List<Message> messages = decodeApplicationMessages(payload);
            try {
                fanout =
                        new RawMulticastFanout(
                                ((ZLinkJavaRawSpotNode) spotNode())
                                        .logicalMulticastTargets(
                                                header.channelName(), header.topic()),
                                header.channelName(),
                                header.topic(),
                                inbound.source(),
                                metadata,
                                applicationContentType(messages),
                                messages);
            } finally {
                if (fanout == null) {
                    messages.forEach(Message::close);
                }
            }
        } catch (RuntimeException invalid) {
            return;
        }
        // The first child takes this record's receive permit.
        continueRawMulticast(fanout);
    }

    // Spec 04 application job queue: a 1:N fanout posts no more children than the permits it
    // holds. With an application job queue, each permit of this source posts one child. The rest
    // stay here while the source's single waiter obtains its next permit, and the source receives
    // nothing else until the last child is posted.
    private void continueRawMulticast(RawMulticastFanout fanout) {
        pendingRawMulticast = null;
        try {
            while (fanout.hasNext()) {
                fanout.postNext();
                if (applicationJobQueue != null) break;
            }
        } catch (RuntimeException | Error failed) {
            fanout.close();
            throw failed;
        }
        if (fanout.hasNext()) {
            pendingRawMulticast = fanout;
        } else {
            fanout.close();
        }
    }

    // A received Logical Multicast whose children are not all posted yet. It owns the decoded
    // payload until the last child is posted or the node closes.
    private static final class RawMulticastFanout implements AutoCloseable {
        private final List<ZLinkJavaRawSpot> targets;
        private final String channelName;
        private final String topic;
        private final RoutingId source;
        private final byte[] metadata;
        private final String contentType;
        private final List<Message> parts;
        private int next;

        private RawMulticastFanout(
                List<ZLinkJavaRawSpot> targets,
                String channelName,
                String topic,
                RoutingId source,
                byte[] metadata,
                String contentType,
                List<Message> parts) {
            this.targets = targets;
            this.channelName = channelName;
            this.topic = topic;
            this.source = source;
            this.metadata = metadata;
            this.contentType = contentType;
            this.parts = parts;
        }

        private boolean hasNext() {
            return next < targets.size();
        }

        private void postNext() {
            ZLinkJavaRawSpotNode.enqueueLogicalMulticast(
                    targets.get(next++), channelName, topic, source, metadata, contentType, parts);
        }

        @Override
        public void close() {
            parts.forEach(Message::close);
        }
    }

    private void dispatchInstanceSpot(
            ZLinkJavaRawServicePort.Inbound inbound,
            int flags,
            long sourceLifecycle,
            boolean followed) {
        List<byte[]> frames = inbound.frames();
        int payloadOffset = (flags & ServiceWireConstants.FLAG_METADATA) == 0 ? 1 : 2;
        ZLinkServiceM6BWireCodec.InstanceSpotFollow follow = null;
        ZLinkServiceM6BWireCodec.InstanceSpotMessage header = null;
        if (followed) {
            try {
                follow = statefulWire.decodeInstanceSpotFollow(frames);
            } catch (RuntimeException invalid) {
                rejectProtocolRecord(inbound, "instance_spot");
                return;
            }
            if (inbound.requestSequence() != null) {
                rejectProtocolRecord(inbound, "instance_spot");
                return;
            }
        } else {
            if (frames.size() != payloadOffset + 1) {
                return;
            }
            try {
                header = statefulWire.decodeInstanceSpotHeader(frames.getFirst());
            } catch (RuntimeException invalid) {
                return;
            }
        }
        byte[] payloadFrame;
        ZLinkServiceM6AWireCodec.ApplicationPayload payload;
        try {
            payloadFrame = frames.get(payloadOffset);
            payload = wire.decodeApplicationPayload(payloadFrame);
        } catch (RuntimeException invalidPayload) {
            if (header != null) replyInstanceFailure(inbound, header, 104, 12);
            else rejectProtocolRecord(inbound, "instance_spot");
            return;
        }
        ZLinkServiceM6BWireCodec.SpotRouteFence forwardTarget = null;
        if (header != null) {
            boolean validFence =
                    header.request() == (inbound.requestSequence() != null)
                            && header.sourceNodeRid().equals(inbound.source())
                            && sourceLifecycle == header.sourceNodeGeneration()
                            && matchesLocalInstanceSpotTarget(
                                    header.route().targetNodeRid(),
                                    header.route().targetNodeGeneration());
            if (!validFence) {
                replyInstanceFailure(inbound, header, 102, 1);
                return;
            }
            if (!header.request()
                    && header.route()
                            instanceof ZLinkServiceM6BWireCodec.InstanceRouteFence ready) {
                forwardTarget = spotNode.committedSpotForward(ready);
                if (forwardTarget != null) {
                    follow =
                            new ZLinkServiceM6BWireCodec.InstanceSpotFollow(
                                    flags,
                                    header.sourceNodeGeneration(),
                                    header.sourceNodeRid(),
                                    header.sourceSpotId(),
                                    0,
                                    ready.spotFence());
                }
            }
        }
        byte[] metadata = payloadOffset == 2 ? frames.get(1).clone() : new byte[0];
        List<Message> messages;
        try {
            messages = decodeApplicationMessages(payload);
        } catch (RuntimeException invalidPayload) {
            if (header != null) replyInstanceFailure(inbound, header, 104, 12);
            else rejectProtocolRecord(inbound, "instance_spot");
            return;
        }
        String contentType;
        ZLinkFlowContext.State activationFlow;
        try {
            contentType = applicationContentType(messages);
            activationFlow =
                    header != null && header.request()
                            ? null
                            : captureInstanceActivationFlow(messages);
        } catch (RuntimeException budgetFailure) {
            messages.forEach(Message::close);
            if (header != null) replyInstanceFailure(inbound, header, 104, 12);
            else rejectProtocolRecord(inbound, "instance_spot");
            return;
        }
        if (follow != null) {
            if (followed
                    && !matchesLocalInstanceSpotTarget(
                            follow.target().targetNodeRid(),
                            follow.target().targetNodeGeneration())) {
                messages.forEach(Message::close);
                dropInstanceFollow(
                        follow,
                        ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                "Instance Spot Follow node fence changed"),
                        activationFlow);
                return;
            }
            if (followed) {
                forwardTarget = spotNode.committedSpotForward(follow.target());
            }
            if (forwardTarget != null) {
                messages.forEach(Message::close);
                forwardInstanceSpot(follow, forwardTarget, metadata, payloadFrame, activationFlow);
                return;
            }
            if (followed) {
                header = spotNode.readyInstanceFollow(follow);
                if (header == null) {
                    admitStagedInstanceFollow(
                            inbound,
                            follow,
                            metadata,
                            payloadFrame,
                            messages,
                            contentType,
                            activationFlow);
                    return;
                }
            }
        }
        admitInstanceSpot(inbound, header, metadata, messages, contentType, activationFlow);
    }

    private void admitStagedInstanceFollow(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            byte[] metadata,
            byte[] payload,
            List<Message> messages,
            String contentType,
            ZLinkFlowContext.State activationFlow) {
        boolean staged;
        try {
            staged =
                    spotNode.enqueueStagedInstanceFollow(
                            follow,
                            metadata,
                            payload,
                            failure -> dropInstanceFollow(follow, failure, activationFlow));
        } catch (RuntimeException failure) {
            messages.forEach(Message::close);
            dropInstanceFollow(follow, failure, activationFlow);
            return;
        }
        if (staged) {
            messages.forEach(Message::close);
            return;
        }
        // Publication can finish after the initial Ready lookup.
        var published = spotNode.readyInstanceFollow(follow);
        if (published != null) {
            admitInstanceSpot(inbound, published, metadata, messages, contentType, activationFlow);
            return;
        }
        messages.forEach(Message::close);
        dropInstanceFollow(
                follow,
                ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        "Instance Spot Follow has no matching Ready fence"),
                activationFlow);
    }

    private boolean matchesLocalInstanceSpotTarget(RoutingId nodeRid, long nodeGeneration) {
        var local = localDescriptor;
        return nodeRid.equals(routingId)
                && local != null
                && nodeGeneration == local.lifecycleGeneration();
    }

    private void forwardInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            byte[] metadata,
            byte[] payload,
            ZLinkFlowContext.State activationFlow) {
        var rejection = spotForwardRejection(follow.hop(), target);
        if (rejection != null) {
            dropInstanceFollow(
                    follow,
                    ZLinkFrameworkErrorOrigin.framework(
                            rejection, "Instance Spot Follow rejected by hop or target peer fence"),
                    activationFlow);
            return;
        }
        try {
            sendApplication(
                            target.targetNodeRid(),
                            statefulWire.encodeInstanceSpotFollow(
                                    follow, target, metadata, payload))
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null)
                                    dropInstanceFollow(follow, failure, activationFlow);
                            });
        } catch (RuntimeException failure) {
            dropInstanceFollow(follow, failure, activationFlow);
        }
    }

    private void dropInstanceFollow(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            Throwable failure,
            ZLinkFlowContext.State activationFlow) {
        recordInstanceActivationFailure(
                follow.target().spotId(),
                follow.sourceNodeRid(),
                failure,
                false,
                null,
                ZLinkDispatchErrorAction.DROP,
                activationFlow);
    }

    private void admitInstanceSpot(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            byte[] metadata,
            List<Message> messages,
            String contentType,
            ZLinkFlowContext.State activationFlow) {
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        boolean accepted =
                spotNode.enqueueRemoteInstanceSpot(
                        header.sourceNodeRid(),
                        header,
                        metadata,
                        messages,
                        contentType,
                        replyParts -> {
                            if (!terminal.tryWin(ZLinkTerminalWinner.Cause.RESPONSE)) {
                                replyParts.forEach(Message::close);
                                return;
                            }
                            try {
                                port.replyMessages(
                                        requireStarted(),
                                        inbound.source(),
                                        inbound.requestSequence(),
                                        encodeApplicationFrames(
                                                wire.encodeReplyMessage(
                                                        header.replyRouteId(), 0, 0),
                                                null,
                                                replyParts));
                            } finally {
                                replyParts.forEach(Message::close);
                            }
                        },
                        failure -> {
                            if (terminal.tryWin(ZLinkTerminalWinner.Cause.FAILURE)) {
                                int[] pair =
                                        recordInstanceActivationFailure(
                                                header.route().targetSpotId(),
                                                header.sourceNodeRid(),
                                                failure,
                                                header.request(),
                                                header.replyRouteId(),
                                                header.request()
                                                        ? ZLinkDispatchErrorAction.REPLY_ERROR
                                                        : ZLinkDispatchErrorAction.DROP,
                                                activationFlow);
                                if (header.request()) {
                                    replyInstanceFailure(inbound, header, pair[0], pair[1]);
                                }
                            }
                        });
        if (!accepted) {
            messages.forEach(Message::close);
            if (terminal.tryWin(ZLinkTerminalWinner.Cause.FAILURE)) {
                var failure =
                        ZLinkFrameworkErrorOrigin.framework(
                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                "Instance Spot target is not materialized");
                int[] pair =
                        recordInstanceActivationFailure(
                                header.route().targetSpotId(),
                                header.sourceNodeRid(),
                                failure,
                                header.request(),
                                header.replyRouteId(),
                                header.request()
                                        ? ZLinkDispatchErrorAction.REPLY_ERROR
                                        : ZLinkDispatchErrorAction.DROP,
                                activationFlow);
                if (header.request()) replyInstanceFailure(inbound, header, pair[0], pair[1]);
            }
        }
    }

    private void dispatchUserSpotCreate(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() == null) {
            rejectProtocolRecord(inbound, "spot");
            return;
        }
        ZLinkServiceM6BWireCodec.UserSpotCreate command;
        try {
            command = statefulWire.decodeUserSpotCreateHeader(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            rejectProtocolRecord(inbound, "spot");
            return;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        ZLinkInternalMeshNode.UserSpotOperationHandler handler = userSpotOperationHandler;
        if (source.isEmpty()
                || handler == null
                || !command.sourceNodeRid().equals(inbound.source())
                || command.sourceNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()
                || localDescriptor == null
                || !command.reservation().targetNodeRid().equals(routingId)
                || command.reservation().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            replyUserSpotCreateFailure(inbound, command, 107, 33);
            return;
        }
        UserSpotOperationKey operationKey =
                new UserSpotOperationKey(
                        command.sourceNodeRid(),
                        command.sourceNodeGeneration(),
                        command.operationHigh(),
                        command.operationLow());
        UserSpotTerminalAdmission admission =
                admitUserSpotOperation(
                        operationKey,
                        fingerprint(
                                statefulWire.encodeUserSpotCreateHeader(
                                        new ZLinkServiceM6BWireCodec.UserSpotCreate(
                                                1,
                                                command.operationHigh(),
                                                command.operationLow(),
                                                command.sourceNodeRid(),
                                                command.sourceNodeGeneration(),
                                                command.spotId(),
                                                command.stableType(),
                                                command.reservation(),
                                                command.deadlineUnixMs()))),
                        command.deadlineUnixMs());
        if (admission.fingerprintMismatch()) {
            replyUserSpotCreateFailure(inbound, command, 110, 0);
            return;
        }
        if (admission.expiredNew()) {
            replyUserSpotCreateFailure(inbound, command, 101, 0);
            return;
        }
        if (admission.slot() == null) {
            replyUserSpotCreateFailure(inbound, command, 108, 0);
            return;
        }
        if (!admission.owner()) {
            admission
                    .slot()
                    .terminal
                    .whenComplete(
                            (reply, failure) ->
                                    sendUserSpotCreateTerminal(inbound, command, reply));
            return;
        }
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> completion;
        try {
            completion =
                    handler.create(
                            new ZLinkInternalMeshNode.UserSpotCreateRequest(
                                    command.sourceNodeRid(),
                                    command.sourceNodeGeneration(),
                                    command.operationHigh(),
                                    command.operationLow(),
                                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                                            command.spotId(),
                                            command.stableType(),
                                            command.reservation(),
                                            command.deadlineUnixMs())));
        } catch (RuntimeException failure) {
            completeUserSpotCreateTerminal(admission.slot(), inbound, command, null, failure);
            return;
        }
        completion.whenComplete(
                (result, failure) -> {
                    if (!terminal.tryWin(completionTerminalCause(failure))) {
                        closeUserSpotApplicationReply(result);
                        return;
                    }
                    if (failure != null
                            || result == null
                            || !result.spotId().equals(command.spotId())
                            || result.objectGeneration() != command.reservation().objectGeneration()
                            || (result.result()
                                            == ZLinkServiceM6BWireCodec.UserSpotCreateResult
                                                    .EXISTING
                                    && !result.applicationReply().isEmpty())) {
                        completeUserSpotCreateTerminal(
                                admission.slot(), inbound, command, result, failure);
                        return;
                    }
                    try {
                        byte[] applicationFrame = null;
                        if (!result.applicationReply().isEmpty()) {
                            applicationFrame =
                                    wire.encodeApplicationPayload(
                                            applicationPayload(result.applicationReply()));
                        }
                        UserSpotTerminalReply reply =
                                new UserSpotTerminalReply(
                                        0,
                                        0,
                                        new ZLinkServiceM6BWireCodec.UserSpotCreateTerminal(
                                                result.result(),
                                                result.spotId(),
                                                result.objectGeneration()),
                                        null,
                                        applicationFrame);
                        admission.slot().terminal.complete(reply);
                        sendUserSpotCreateTerminal(inbound, command, reply);
                    } finally {
                        closeUserSpotApplicationReply(result);
                    }
                });
    }

    private void dispatchActorCreate(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() == null) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        ZLinkServiceM6BWireCodec.ActorCreate command;
        try {
            command = statefulWire.decodeActorCreateHeader(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        var handler = actorCreateOperationHandler;
        if (source.isEmpty()
                || handler == null
                || !command.sourceNodeRid().equals(inbound.source())
                || command.sourceNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()
                || localDescriptor == null
                || !command.reservation().targetNodeRid().equals(routingId)
                || command.reservation().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            replyActorCreateFailure(
                    inbound,
                    command,
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Actor create target or source lifecycle is unavailable"));
            return;
        }
        CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> completion;
        try {
            completion =
                    Objects.requireNonNull(
                            handler.create(
                                    new ZLinkInternalMeshNode.ActorCreateRequest(
                                            command.sourceNodeRid(),
                                            command.sourceNodeGeneration(),
                                            command.operationHigh(),
                                            command.operationLow(),
                                            new ZLinkInternalMeshNode.ActorCreateIntent(
                                                    command.actorId(),
                                                    command.stableType(),
                                                    command.reservation(),
                                                    command.operationHigh(),
                                                    command.operationLow(),
                                                    command.deadlineUnixMs()))),
                            "Actor create handler returned no completion");
        } catch (RuntimeException failure) {
            replyActorCreateFailure(inbound, command, failure);
            return;
        }
        completion.whenComplete(
                (response, failure) -> {
                    if (failure != null || response == null) {
                        replyActorCreateFailure(
                                inbound,
                                command,
                                failure != null
                                        ? failure
                                        : new IllegalStateException(
                                                "Actor create handler returned no response"));
                        return;
                    }
                    sendActorCreateTerminal(inbound, command, response.terminalEnvelope());
                });
    }

    private void dispatchUserSpotClose(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() == null) {
            rejectProtocolRecord(inbound, "spot");
            return;
        }
        ZLinkServiceM6BWireCodec.UserSpotClose command;
        try {
            command = statefulWire.decodeUserSpotCloseHeader(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            rejectProtocolRecord(inbound, "spot");
            return;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        ZLinkInternalMeshNode.UserSpotOperationHandler handler = userSpotOperationHandler;
        if (source.isEmpty()
                || handler == null
                || !command.sourceNodeRid().equals(inbound.source())
                || command.sourceNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()
                || localDescriptor == null
                || !command.target().targetNodeRid().equals(routingId)
                || command.target().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            replyUserSpotCloseFailure(inbound, command, 107, 33);
            return;
        }
        UserSpotOperationKey operationKey =
                new UserSpotOperationKey(
                        command.sourceNodeRid(),
                        command.sourceNodeGeneration(),
                        command.operationHigh(),
                        command.operationLow());
        UserSpotTerminalAdmission admission =
                admitUserSpotOperation(
                        operationKey,
                        fingerprint(
                                statefulWire.encodeUserSpotCloseHeader(
                                        new ZLinkServiceM6BWireCodec.UserSpotClose(
                                                1,
                                                command.operationHigh(),
                                                command.operationLow(),
                                                command.sourceNodeRid(),
                                                command.sourceNodeGeneration(),
                                                command.target(),
                                                command.deadlineUnixMs()))),
                        command.deadlineUnixMs());
        if (admission.fingerprintMismatch()) {
            replyUserSpotCloseFailure(inbound, command, 110, 0);
            return;
        }
        if (admission.expiredNew()) {
            replyUserSpotCloseFailure(inbound, command, 101, 0);
            return;
        }
        if (admission.slot() == null) {
            replyUserSpotCloseFailure(inbound, command, 108, 0);
            return;
        }
        if (!admission.owner()) {
            admission
                    .slot()
                    .terminal
                    .whenComplete(
                            (reply, failure) -> sendUserSpotCloseTerminal(inbound, command, reply));
            return;
        }
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> completion;
        try {
            completion =
                    handler.close(
                            new ZLinkInternalMeshNode.UserSpotCloseRequest(
                                    command.sourceNodeRid(),
                                    command.sourceNodeGeneration(),
                                    command.operationHigh(),
                                    command.operationLow(),
                                    new ZLinkInternalMeshNode.UserSpotCloseIntent(
                                            command.target(), command.deadlineUnixMs())));
        } catch (RuntimeException failure) {
            UserSpotTerminalReply reply = terminalFailure(failure);
            admission.slot().terminal.complete(reply);
            sendUserSpotCloseTerminal(inbound, command, reply);
            return;
        }
        completion.whenComplete(
                (result, failure) -> {
                    if (!terminal.tryWin(completionTerminalCause(failure))) {
                        return;
                    }
                    if (failure != null || result == null) {
                        UserSpotTerminalReply reply = terminalFailure(failure);
                        admission.slot().terminal.complete(reply);
                        sendUserSpotCloseTerminal(inbound, command, reply);
                        return;
                    }
                    UserSpotTerminalReply reply =
                            new UserSpotTerminalReply(0, 0, null, result.closed(), null);
                    admission.slot().terminal.complete(reply);
                    sendUserSpotCloseTerminal(inbound, command, reply);
                });
    }

    private void replyUserSpotCreateFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command,
            int terminalResult,
            int failureCode) {
        if (inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        statefulWire.encodeUserSpotCreateReply(
                                command.correlation(), terminalResult, failureCode, null)));
    }

    private void replyActorCreateFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.ActorCreate command,
            Throwable failure) {
        int[] response = actorCreateFailure(command.actorId(), inbound.source(), failure);
        var terminal =
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        response[0], response[1], null, null);
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(statefulWire.encodeActorCreateReply(command.correlation(), terminal)));
    }

    private void sendActorCreateTerminal(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.ActorCreate command,
            byte[] terminalEnvelope) {
        if (inbound.requestSequence() == null) {
            return;
        }
        var terminal =
                statefulWire.decodeCreationOperationTerminal(
                        terminalEnvelope, meshName, routingId());
        List<byte[]> frames = new ArrayList<>();
        frames.add(statefulWire.encodeActorCreateReply(command.correlation(), terminal));
        if (terminal.applicationPayloadFrame() != null) {
            frames.add(terminal.applicationPayloadFrame());
        }
        port.reply(requireStarted(), inbound.source(), inbound.requestSequence(), frames);
    }

    private void completeUserSpotCreateTerminal(
            UserSpotTerminalSlot slot,
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command,
            ZLinkInternalMeshNode.UserSpotCreateResponse result,
            Throwable failure) {
        closeUserSpotApplicationReply(result);
        UserSpotTerminalReply reply = terminalFailure(failure);
        slot.terminal.complete(reply);
        sendUserSpotCreateTerminal(inbound, command, reply);
    }

    private static UserSpotTerminalReply terminalFailure(Throwable failure) {
        Throwable current = failure == null ? null : unwrap(failure);
        if (current instanceof ZLinkUserSpotOperationException typed) {
            return new UserSpotTerminalReply(
                    typed.terminalResult(), typed.failureCode(), null, null, null);
        }
        if (current instanceof ZLinkFrameworkException typed) {
            int[] terminal =
                    ZLinkRequestFailureMapping.outgoing(
                            typed.kind(), ZLinkRequestFailureMapping.causeCode(typed));
            return new UserSpotTerminalReply(terminal[0], terminal[1], null, null, null);
        }
        return new UserSpotTerminalReply(
                RequestResult.INTERNAL_ERROR.value(),
                (int) ServiceWireConstants.FRAMEWORK_ERROR_REQUEST_FAILED,
                null,
                null,
                null);
    }

    private void sendUserSpotCreateTerminal(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command,
            UserSpotTerminalReply reply) {
        if (reply == null || inbound.requestSequence() == null) {
            return;
        }
        List<byte[]> frames = new ArrayList<>();
        frames.add(
                statefulWire.encodeUserSpotCreateReply(
                        command.correlation(),
                        reply.terminalResult(),
                        reply.failureCode(),
                        reply.create()));
        byte[] applicationFrame = reply.applicationFrame();
        if (applicationFrame != null) {
            frames.add(applicationFrame);
        }
        port.reply(requireStarted(), inbound.source(), inbound.requestSequence(), frames);
    }

    private void sendUserSpotCloseTerminal(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotClose command,
            UserSpotTerminalReply reply) {
        if (reply == null || inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        statefulWire.encodeUserSpotCloseReply(
                                command.correlation(),
                                reply.terminalResult(),
                                reply.failureCode(),
                                reply.closed())));
    }

    private void replyUserSpotCloseFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotClose command,
            int terminalResult,
            int failureCode) {
        if (inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        statefulWire.encodeUserSpotCloseReply(
                                command.correlation(), terminalResult, failureCode, null)));
    }

    private static void closeUserSpotApplicationReply(
            ZLinkInternalMeshNode.UserSpotCreateResponse response) {
        if (response != null) {
            response.applicationReply().forEach(Message::close);
        }
    }

    private void replyInstanceFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            int terminalResult,
            int failureCode) {
        if (!header.request()) {
            recordOneWayFailure(
                    "instance_spot",
                    terminalResult,
                    failureCode,
                    OneWayFailureContext.WIRE_TERMINAL);
            return;
        }
        if (inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        wire.encodeReplyHeader(
                                header.replyRouteId(), terminalResult, failureCode)));
    }

    private void dispatchCanonicalActorJoin(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.ActorJoin record) {
        var actor = record.getActor();
        var spot = record.getTargetSpot();
        var payload = record.getPayloadDescriptor();
        var join = new ServiceWirePilotCodec.ActorJoin28(
                record.getCorrelation(),
                new ServiceWirePilotCodec.Fence(actor.getActorId(), actor.getActorObjectGeneration(),
                        actor.getTargetNodeRid().toByteArray(), actor.getTargetNodeGeneration(),
                        actor.getExpectedAuthorityOwnerGeneration(), actor.getExpectedOwnerLeaseGeneration()),
                record.getEntry(),
                new ServiceWirePilotCodec.Fence(spot.getSpotId(), spot.getSpotObjectGeneration(),
                        spot.getTargetNodeRid().toByteArray(), spot.getTargetNodeGeneration(),
                        spot.getExpectedAuthorityOwnerGeneration(), spot.getExpectedOwnerLeaseGeneration()),
                record.hasPayloadDescriptor()
                        ? new ServiceWirePilotCodec.ApplicationPayloadEnvelopeV1(
                                payload.getPacketName(), payload.getContentType(), inbound.frames().get(1))
                        : null);
        RoutingId targetNode = RoutingId.from(join.targetSpot().targetNodeRid());
        if (localDescriptor == null
                || !targetNode.equals(routingId)
                || join.targetSpot().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            replyCanonicalActorJoinFailure(inbound, join.correlation(), 102, 14);
            return;
        }
        ZLinkInternalMeshNode.CanonicalActorJoinHandler handler = canonicalActorJoinHandler;
        if (handler == null) {
            replyCanonicalActorJoinFailure(inbound, join.correlation(), 105, 17);
            return;
        }
        try {
            handler.admit(inbound.source(), join)
                    .whenComplete(
                            (response, failure) -> {
                                if (failure != null || response == null) {
                                    int[] terminal = relayedFailurePair(unwrap(failure));
                                    replyCanonicalActorJoinFailure(
                                            inbound, join.correlation(), terminal[0], terminal[1]);
                                    return;
                                }
                                List<Message> applicationReply = response.applicationReply();
                                try {
                                    ZLinkCanonicalActorJoinReplyCodec.Tail tail =
                                            response.accepted()
                                                    ? new ZLinkCanonicalActorJoinReplyCodec.Tail(
                                                            ZLinkCanonicalActorJoinReplyCodec
                                                                    .JOIN_RESULT_ACCEPTED,
                                                            new ZLinkCanonicalActorJoinReplyCodec
                                                                    .SpotRef(
                                                                    join.targetSpot().id(),
                                                                    join.targetSpot().generation()),
                                                            response.membershipEpoch(),
                                                            32_768L)
                                                    : new ZLinkCanonicalActorJoinReplyCodec.Tail(
                                                            ZLinkCanonicalActorJoinReplyCodec
                                                                    .JOIN_RESULT_REJECTED,
                                                            null,
                                                            null,
                                                            null);
                                    List<byte[]> reply = new ArrayList<>();
                                    reply.add(
                                            new ZLinkCanonicalActorJoinReplyCodec()
                                                    .encode(
                                                            new ZLinkCanonicalActorJoinReplyCodec
                                                                    .ActorJoinReply(
                                                                    join.correlation(),
                                                                    0,
                                                                    0,
                                                                    tail.joinResult(),
                                                                    tail.spot(),
                                                                    tail.membershipEpoch(),
                                                                    tail
                                                                            .receiveChunkLimitBytes())));
                                    if (!applicationReply.isEmpty()) {
                                        reply.add(
                                                wire.encodeFrameworkMultipartFrame(
                                                        applicationReply));
                                    }
                                    port.reply(
                                            requireStarted(),
                                            inbound.source(),
                                            inbound.requestSequence(),
                                            reply);
                                } catch (RuntimeException invalidReply) {
                                    replyCanonicalActorJoinFailure(
                                            inbound, join.correlation(), 105, 2);
                                } finally {
                                    applicationReply.forEach(Message::close);
                                }
                            });
        } catch (RuntimeException failure) {
            int[] terminal = relayedFailurePair(failure);
            replyCanonicalActorJoinFailure(inbound, join.correlation(), terminal[0], terminal[1]);
        }
    }

    private void replyCanonicalActorJoinFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            long correlation,
            int terminalResult,
            int failureCode) {
        if (inbound.requestSequence() == null
                || !ServiceWireConstants.validTerminalFailure(terminalResult, failureCode)) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(wire.encodeReplyHeader(correlation, terminalResult, failureCode)));
    }

    private boolean dispatchActor(
            ZLinkJavaRawServicePort.Inbound inbound,
            int flags,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            long sourceLifecycle) {
        List<byte[]> frames = inbound.frames();
        int payloadOffset = (flags & ServiceWireConstants.FLAG_METADATA) == 0 ? 1 : 2;
        if (frames.size() != payloadOffset + 1) {
            rejectProtocolRecord(inbound, "actor");
            return false;
        }
        ZLinkServiceM6AWireCodec.ApplicationPayload payload;
        try {
            payload = wire.decodeApplicationPayload(frames.get(payloadOffset));
        } catch (RuntimeException invalid) {
            replyActorFailure(inbound, header, 104, 12);
            return false;
        }
        if (header.request() != (inbound.requestSequence() != null)) {
            replyActorFailure(inbound, header, 102, 1);
            return false;
        }
        List<Message> messages = null;
        String contentType;
        ZLinkStreamCodec streamCodec;
        try {
            messages = decodeApplicationMessages(payload);
            contentType = applicationContentType(messages);
            streamCodec =
                    Objects.requireNonNull(
                                    applicationStreamCodecResolver.apply(contentType),
                                    "application stream codec resolver returned null")
                            .orElseThrow(
                                    () ->
                                            new IllegalArgumentException(
                                                    "no stream codec is registered for content"
                                                            + " type: "
                                                            + contentType));
        } catch (RuntimeException unknownContentType) {
            if (messages != null) {
                messages.forEach(Message::close);
            }
            replyActorFailure(inbound, header, 104, 12);
            return false;
        }
        final List<Message> receivedMessages = messages;
        ZLinkApplicationJobContext.QueuedOwnership applicationJob =
                ZLinkApplicationJobContext.transferToQueuedJob();
        var authority = new CompletableFuture<Optional<AcceptedAuthorities>>();
        String actorId = header.target().actor().actorId();
        OrderedActorRelay completion =
                header.boundSession() == null
                        ? null
                        : port.inStateLane(
                                () -> {
                                    var tail =
                                            new OrderedActorRelay(
                                                    orderedActorRelayTails.get(actorId), authority);
                                    orderedActorRelayTails.put(actorId, tail);
                                    return tail;
                                });
        CompletableFuture<Void> prior = completion == null ? null : completion.prior;
        if (completion != null && logicalClose.get() != null) {
            retireOrderedActorRelay(completion, new IllegalStateException("MeshNode is closed"));
        }
        try {
            try {
                resolveAcceptedAuthorities(inbound.source(), sourceLifecycle)
                        .whenComplete(
                                (resolved, failure) -> {
                                    if (failure == null) authority.complete(resolved);
                                    else authority.completeExceptionally(failure);
                                });
            } catch (RuntimeException failure) {
                authority.completeExceptionally(failure);
            }
            CompletionStage<Optional<AcceptedAuthorities>> acceptance =
                    prior == null
                            ? authority
                            : prior.thenCombine(authority, (ignored, value) -> value);
            acceptance
                    .whenCompleteAsync(
                            (authorities, failure) -> {
                                try (ZLinkApplicationJobContext.Scope ignored =
                                        ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                                    if (logicalClose.get() != null) {
                                        receivedMessages.forEach(Message::close);
                                        inbound.close();
                                        return;
                                    }
                                    if (failure != null || authorities.isEmpty()) {
                                        receivedMessages.forEach(Message::close);
                                        int[] pair =
                                                failure == null
                                                        ? SOURCE_OWNER_UNAVAILABLE
                                                        : ZLinkRequestFailureMapping.outgoing(
                                                                failure);
                                        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
                                        if (failure != null
                                                && reporter != null
                                                && reporter.errorsEnabled()) {
                                            Throwable cause = unwrap(failure);
                                            reporter.report(
                                                    ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                                    header.request()
                                                            ? ZLinkDispatchMessageKind.REQUEST
                                                            : ZLinkDispatchMessageKind.SEND,
                                                    ZLinkDispatchErrorReporter.reasonFrom(
                                                            cause, pair[1]),
                                                    header.request()
                                                            ? ZLinkDispatchErrorAction.REPLY_ERROR
                                                            : ZLinkDispatchErrorAction.DROP,
                                                    payload.packetName(),
                                                    null,
                                                    null,
                                                    null,
                                                    header.target().actor().actorId(),
                                                    inbound.source(),
                                                    header.correlation(),
                                                    cause);
                                        }
                                        replyActorFailure(inbound, header, pair[0], pair[1]);
                                        inbound.close();
                                        return;
                                    }
                                    AcceptedAuthorities acceptedAuthorities =
                                            authorities.orElseThrow();
                                    ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
                                    boolean accepted =
                                            ((ZLinkJavaRawSpotNode) spotNode())
                                                    .enqueueRemoteActor(
                                                            acceptedAuthorities.source(),
                                                            header,
                                                            () ->
                                                                    ZLinkServiceFrozenRecordCodec
                                                                            .encodeActor(
                                                                                    acceptedAuthorities
                                                                                            .source(),
                                                                                    acceptedAuthorities
                                                                                            .targetOwner(),
                                                                                    header,
                                                                                    Map.of(),
                                                                                    wire
                                                                                            .encodeApplicationPayload(
                                                                                                    payload)),
                                                            receivedMessages,
                                                            contentType,
                                                            payload.packetName(),
                                                            replyParts -> {
                                                                if (!terminal.tryWin(
                                                                        ZLinkTerminalWinner.Cause
                                                                                .RESPONSE)) {
                                                                    replyParts.forEach(
                                                                            Message::close);
                                                                    return;
                                                                }
                                                                try {
                                                                    port.replyMessages(
                                                                            requireStarted(),
                                                                            inbound.source(),
                                                                            inbound
                                                                                    .requestSequence(),
                                                                            encodeApplicationFrames(
                                                                                    wire
                                                                                            .encodeReplyMessage(
                                                                                                    header
                                                                                                            .correlation(),
                                                                                                    0,
                                                                                                    0),
                                                                                    null,
                                                                                    replyParts));
                                                                } finally {
                                                                    replyParts.forEach(
                                                                            Message::close);
                                                                }
                                                            },
                                                            relayFailure -> {
                                                                if (!terminal.tryWin(
                                                                        ZLinkTerminalWinner.Cause
                                                                                .FAILURE)) {
                                                                    return;
                                                                }
                                                                // Relay the received/classified
                                                                // pair
                                                                // instead of a fixed
                                                                // 102+1 (spec
                                                                // 32-framework-error-model:83-92).
                                                                int[] pair =
                                                                        relayedFailurePair(
                                                                                relayFailure);
                                                                replyActorFailure(
                                                                        inbound, header, pair[0],
                                                                        pair[1]);
                                                            },
                                                            inbound::close);
                                    if (!accepted) {
                                        receivedMessages.forEach(Message::close);
                                        replyActorFailure(inbound, header, 102, 1);
                                        inbound.close();
                                    }
                                }
                            },
                            applicationDispatch)
                    .whenComplete(
                            (ignored, failure) -> {
                                try {
                                    if (failure != null) {
                                        receivedMessages.forEach(Message::close);
                                        inbound.close();
                                    }
                                } finally {
                                    try {
                                        if (applicationJob != null) applicationJob.close();
                                    } finally {
                                        completeOrderedActorRelay(actorId, completion);
                                    }
                                }
                            });
        } catch (RuntimeException rejected) {
            completeOrderedActorRelay(actorId, completion);
            if (applicationJob != null) {
                applicationJob.close();
            }
            throw rejected;
        }
        return true;
    }

    private void completeOrderedActorRelay(String actorId, OrderedActorRelay completion) {
        if (completion == null) return;
        completion.prior = null;
        completion.complete(null);
        port.inStateLane(() -> orderedActorRelayTails.remove(actorId, completion));
    }

    void retireOrderedActorRelays(String actorId) {
        port.inStateLane(
                () -> {
                    var tail = orderedActorRelayTails.remove(actorId);
                    if (tail != null) {
                        retireOrderedActorRelay(
                                tail, new IllegalStateException("Actor binding is retired"));
                    }
                    return null;
                });
    }

    private static void retireOrderedActorRelay(OrderedActorRelay tail, Throwable failure) {
        // Save the predecessor before completion can release its references on the executor.
        while (tail != null) {
            var prior = tail.prior;
            tail.prior = null;
            tail.completeExceptionally(failure);
            tail.authority.completeExceptionally(failure);
            tail = prior;
        }
    }

    private static final class OrderedActorRelay extends CompletableFuture<Void> {
        private volatile OrderedActorRelay prior;
        private final CompletableFuture<Optional<AcceptedAuthorities>> authority;

        private OrderedActorRelay(
                OrderedActorRelay prior,
                CompletableFuture<Optional<AcceptedAuthorities>> authority) {
            this.prior = prior;
            this.authority = authority;
        }
    }

    CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> resolveSourceAuthority(
            RoutingId source, long sourceLifecycle) {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        if (resolver == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return resolver.resolve(meshName, source, sourceLifecycle);
    }

    private CompletionStage<Optional<AcceptedAuthorities>> resolveAcceptedAuthorities(
            RoutingId sourceRid, long sourceLifecycle) {
        CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> source =
                resolveSourceAuthority(sourceRid, sourceLifecycle);
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (resolver == null || descriptor == null || routingId == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return source.thenCombine(
                resolver.resolve(meshName, routingId, descriptor.lifecycleGeneration()),
                (resolvedSource, targetOwner) ->
                        resolvedSource.isPresent() && targetOwner.isPresent()
                                ? Optional.of(
                                        new AcceptedAuthorities(
                                                resolvedSource.orElseThrow(),
                                                targetOwner.orElseThrow()))
                                : Optional.empty());
    }

    private record AcceptedAuthorities(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner) {}

    private void dispatchBoundSessionBind(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() == null) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        ZLinkServiceM6BWireCodec.BoundSessionBind binding;
        try {
            binding = statefulWire.decodeBoundSessionBindHeader(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            rejectProtocolRecord(inbound, "actor");
            return;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        if (source.isEmpty()) {
            port.reply(
                    requireStarted(),
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(wire.encodeReplyHeader(binding.correlation(), 102, 1)));
            return;
        }
        long sourceGeneration = source.orElseThrow().descriptor().lifecycleGeneration();
        resolveSourceAuthority(inbound.source(), sourceGeneration)
                .handle(
                        (authority, failure) -> {
                            // Session-Actor binding §4: the identity comes from the admitted
                            // peer descriptor that passed the owner lease check, or the bind
                            // is rejected.
                            // Without that descriptor the bind is Unavailable.
                            if (failure != null || authority == null || authority.isEmpty()) {
                                replyBoundSessionBindFailure(
                                        inbound,
                                        binding,
                                        ZLinkRequestFailureMapping.outgoing(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE));
                                return null;
                            }
                            ZLinkInternalMeshNode.PeerAuthorityFence sessionOwner =
                                    authority.orElseThrow();
                            ((ZLinkJavaRawSpotNode) spotNode())
                                    .applyRemoteStreamBinding(
                                            inbound.source(),
                                            sourceGeneration,
                                            sessionOwner.ownerId(),
                                            sessionOwner.ownerLeaseGeneration(),
                                            binding,
                                            accepted ->
                                                    replyBoundSessionBind(
                                                            inbound, binding, accepted));
                            return null;
                        });
    }

    private void replyBoundSessionBind(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.BoundSessionBind binding,
            ZLinkServiceM6BWireCodec.BoundSessionBindReply reply) {
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(statefulWire.encodeBoundSessionBindReply(reply, binding.active())));
    }

    private void replyBoundSessionBindFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.BoundSessionBind binding,
            int[] terminalAndCode) {
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        wire.encodeReplyHeader(
                                binding.correlation(), terminalAndCode[0], terminalAndCode[1])));
    }

    private void dispatchBoundSessionReplaced(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.frames().size() != 1 || inbound.requestSequence() != null) {
            return;
        }
        ZLinkServiceM6BWireCodec.BoundSessionReplaced replacement;
        try {
            replacement = statefulWire.decodeBoundSessionReplaced(inbound.frames().getFirst());
        } catch (RuntimeException invalid) {
            return;
        }
        if (!replacement.actorAuthority().actor().nodeRid().equals(inbound.source())) {
            return;
        }
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        if (source.isEmpty()
                || replacement.actorAuthority().targetNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()) {
            return;
        }
        var handler = boundSessionReplacedHandler;
        if (handler == null) {
            return;
        }
        try {
            handler.handle(inbound.source(), replacement);
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "bound session replacement handler failed",
                    failure);
        }
    }

    private void dispatchBoundSessionSend(
            ZLinkJavaRawServicePort.Inbound inbound, long sourceLifecycle) {
        List<byte[]> frames = inbound.frames();
        if (frames.size() != 2 || inbound.requestSequence() != null) {
            return;
        }
        try {
            ZLinkServiceM6BWireCodec.BoundSessionSend send =
                    statefulWire.decodeBoundSessionSendHeader(frames.getFirst());
            ZLinkServiceM6AWireCodec.ApplicationPayload payload =
                    wire.decodeApplicationPayload(frames.get(1));
            var handler = boundSessionSendHandler;
            if (handler == null) {
                return;
            }
            Objects.requireNonNull(
                    handler.handle(inbound.source(), sourceLifecycle, send, payload),
                    "bound Session send handler result");
        } catch (RuntimeException invalid) {
            // A malformed or stale one-way record has no terminal route.
        }
    }

    private void replyActorFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            int terminalResult,
            int failureCode) {
        if (!header.request()) {
            recordOneWayFailure(
                    "actor", terminalResult, failureCode, OneWayFailureContext.WIRE_TERMINAL);
            return;
        }
        if (inbound.requestSequence() == null) {
            return;
        }
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(wire.encodeReplyHeader(header.correlation(), terminalResult, failureCode)));
    }

    private Runnable dispatchAdmission(
            ZLinkJavaRawServicePort.Inbound inbound, int command, ServiceWireV1.ServiceRecord wireRecord) {
        RoutingId sourceRid = inbound.source();
        List<RoutingId> routeChanges =
                command == ServiceWireConstants.COMMAND_HELLO
                                || command == ServiceWireConstants.COMMAND_ADMIT
                        ? observeSelectedRoutesOnLane()
                        : null;
        if (command == ServiceWireConstants.COMMAND_HELLO
                || command == ServiceWireConstants.COMMAND_ADMIT
                || command == ServiceWireConstants.COMMAND_REJECT) {
            // A selected route can deliver HELLO before the pump's previous snapshot includes it.
            // Core can also deliver buffered records from an ended pipe (ROUTER §10.1).
            if (!Objects.equals(selectedRoutes.get(sourceRid), inbound.routeGeneration())) {
                return () -> finishSelectedRouteObservation(routeChanges);
            }
        }
        if (command == ServiceWireConstants.COMMAND_REJECT) {
            rejectedPeers.remove(sourceRid);
            boolean disconnected =
                    disconnectAdmitted(sourceRid, routeConnectionId(inbound.routeGeneration()));
            refreshAdmissionPending(nanoTime.getAsLong());
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                if (disconnected) signalStateChanged(sourceRid);
            };
        }
        if (command == ServiceWireConstants.COMMAND_HELLO && peerAdmissionSealed.getAsBoolean()) {
            return () -> finishSelectedRouteObservation(routeChanges);
        }
        if (inbound.frames().size() != 1) {
            return () -> finishSelectedRouteObservation(routeChanges);
        }
        ZLinkServiceNodeDescriptor descriptor;
        try {
            descriptor = wire.projectAdmission(wireRecord, sourceRid);
        } catch (RuntimeException invalid) {
            byte[] reject =
                    wire.encodeReject(ZLinkServiceM6AWireCodec.IDENTITY_MISMATCH_REJECT_REASON);
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                trySendAdmissionControl(sourceRid, List.of(reject));
            };
        }
        var expectedConnection = findExpectedPeer(sourceRid, descriptor.advertisedEndpoint());
        PeerIntent expected = expectedConnection == null ? null : expectedConnection.getValue();
        rememberPeerIntentRoutingId(expected, sourceRid);
        PeerAdmissionExpectation observed = peerAdmissionExpectations.get(sourceRid);
        String expectedEndpoint =
                observed == null
                        ? expected == null ? null : expected.endpoint()
                        : observed.endpoint();
        // No configured PeerIntent means this is an unconfigured inbound
        // admission (a listen-only server accepting any client) -- fall
        // back to "no constraint" (null), symmetric with expectedEndpoint
        // and expectedLifecycleGeneration just above. The previous
        // fallback compared the raw ZMTP transport identity
        // (sourceRid) against the peer's advertised
        // securityIdentity, a field that is not the peer's routing id but
        // a plaintext-transport placeholder ("default" -- see the .NET
        // ZLinkServiceSecurityIdentity.Plaintext / ZLinkManagedMeshNode's
        // matching unconfigured-inbound fallback). Those two values only
        // ever coincided for Java-to-Java peers, where both ends happen
        // to set their ZMTP identity to their own routing id string; a
        // C++ (or any non-Java) peer connecting to an unconfigured Java
        // RouteMesh listener therefore always failed this check and was
        // immediately disconnected on every single admission attempt.
        String expectedSecurityIdentity =
                observed == null
                        ? expected == null ? null : expected.expectedSecurityIdentity()
                        : observed.securityIdentity();
        long expectedLifecycleGeneration =
                observed == null
                        ? expected == null ? 0 : expected.expectedLifecycleGeneration()
                        : observed.lifecycleGeneration();
        if (!ZLinkServiceAdmissionGuard.matchesExpectedRoute(
                expectedEndpoint,
                expectedSecurityIdentity,
                expectedLifecycleGeneration,
                descriptor)) {
            String warning =
                    "RouteMesh peer admission rejected: reason="
                            + "expected-route-mismatch mismatchFields="
                            + expectedRouteMismatchFields(
                                    expectedEndpoint,
                                    expectedSecurityIdentity,
                                    expectedLifecycleGeneration,
                                    descriptor)
                            + " intentEndpoint="
                            + expectedEndpoint
                            + " advertisedEndpoint="
                            + descriptor.advertisedEndpoint();
            boolean newlyRejected = rejectedPeers.add(sourceRid);
            byte[] reject =
                    wire.encodeReject(ZLinkServiceM6AWireCodec.IDENTITY_MISMATCH_REJECT_REASON);
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                ZLinkTelemetryOwner.log(telemetryHost, LOGGER, Level.WARNING, () -> warning, null);
                trySendAdmissionControl(sourceRid, List.of(reject));
                if (newlyRejected) signalStateChanged(sourceRid);
            };
        }
        if (routeMeshConnectionNotRequired(localDescriptor, descriptor)) {
            boolean disconnected = disconnectAdmitted(sourceRid, admittedConnectionId(sourceRid));
            boolean becameNotRequired = notRequiredPeers.add(sourceRid);
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                if (command == ServiceWireConstants.COMMAND_HELLO)
                    publishAdmissionResponse(sourceRid, command, null);
                else if (command == ServiceWireConstants.COMMAND_ADMIT)
                    disconnectNotRequiredTransport(sourceRid);
                if (disconnected || becameNotRequired) signalStateChanged(sourceRid);
            };
        }
        notRequiredPeers.remove(sourceRid);
        // The record passed the selected-route fence, so its route
        // generation is the route Core selected for this RID (Core
        // ROUTER §10.1). That route is the admission's connection.
        String connectionId = routeConnectionId(inbound.routeGeneration());
        var previousPeer = topology.peerFromOwner(sourceRid);
        boolean previouslyReady =
                previousPeer
                        .filter(peer -> peer.connectionId().equals(connectionId))
                        .filter(this::isReadyPeer)
                        .isPresent();
        ZLinkServiceTopologyRegistry.AdmissionResult admitted =
                topology.admit(descriptor, connectionId, command);
        if (admitted != ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED) {
            boolean newlyRejected =
                    topology.peerFromOwner(sourceRid).isEmpty() && rejectedPeers.add(sourceRid);
            byte[] reject =
                    wire.encodeReject(ZLinkServiceM6AWireCodec.IDENTITY_MISMATCH_REJECT_REASON);
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                if (newlyRejected) signalStateChanged(sourceRid);
                trySendAdmissionControl(sourceRid, List.of(reject));
            };
        }
        rejectedPeers.remove(sourceRid);
        knownPeerChannels.put(
                sourceRid,
                descriptor.channels().stream()
                        .collect(
                                Collectors.toUnmodifiableMap(
                                        ZLinkServiceNodeDescriptor.Channel::name,
                                        ZLinkServiceNodeDescriptor.Channel::weight)));
        var receipt = liveness.admit(sourceRid, connectionId, System.nanoTime());
        topology.bindLiveness(sourceRid, receipt);
        receipt.recordReceived(System.nanoTime());
        HelloExchange completedExchange =
                command == ServiceWireConstants.COMMAND_ADMIT
                        ? helloExchanges.get(sourceRid)
                        : null;
        if (command == ServiceWireConstants.COMMAND_ADMIT) {
            endedAdmissions.remove(sourceRid);
            refreshAdmissionPending(nanoTime.getAsLong());
        }
        boolean changed =
                previousPeer.isEmpty()
                        || !previousPeer.get().descriptor().equals(descriptor)
                        || !previousPeer.get().connectionId().equals(connectionId);
        return () -> {
            finishSelectedRouteObservation(routeChanges);
            if (command == ServiceWireConstants.COMMAND_ADMIT) {
                if (!previouslyReady) {
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.INFO,
                            () ->
                                    "ZLINK_FRAMEWORK_PEER_READY mesh="
                                            + meshName
                                            + " peer="
                                            + sourceRid,
                            null);
                    signalStateChanged(sourceRid);
                }
            }
            if (command == ServiceWireConstants.COMMAND_HELLO
                    || command == ServiceWireConstants.COMMAND_ADMIT)
                publishAdmissionResponse(sourceRid, command, completedExchange);
            if (changed) signalStateChanged(sourceRid);
        };
    }

    /**
     * Orders admission responses with descriptor publication. A crossing HELLO receives the
     * outstanding exchange's snapshot. A newer descriptor can follow only after the binding admits
     * the local handshake records (wire protocol §4).
     */
    private void publishAdmissionResponse(
            RoutingId target, int receivedCommand, HelloExchange completedExchange) {
        inDescriptorStateLane(
                () -> {
                    if (receivedCommand == ServiceWireConstants.COMMAND_HELLO) {
                        long generation = selectedRoutes.getOrDefault(target, 0L);
                        var descriptor = admissionSnapshot(target, generation);
                        var submitted =
                                trySendAdmissionControl(
                                                target,
                                                List.of(
                                                        wire.encodeAdmission(
                                                                ServiceWireConstants.COMMAND_ADMIT,
                                                                descriptor)))
                                        .toCompletableFuture();
                        if (!submitted.isDone()) {
                            helloExchanges.computeIfPresent(
                                    target,
                                    (ignored, exchange) -> {
                                        if (exchange.routeGeneration() == generation) {
                                            var pending = exchange.admitSubmission;
                                            exchange.admitSubmission =
                                                    pending == null || pending.isDone()
                                                            ? submitted
                                                            : CompletableFuture.allOf(
                                                                    pending, submitted);
                                        }
                                        return exchange;
                                    });
                        }
                    } else if (completedExchange != null) {
                        finishAdmissionExchange(target, completedExchange);
                    }
                    return null;
                });
    }

    private void finishAdmissionExchange(RoutingId target, HelloExchange exchange) {
        if (helloExchanges.get(target) != exchange || !isRouteReady(target)) return;
        var pending = exchange.submission;
        if (pending == null || pending.isDone()) pending = exchange.admitSubmission;
        if (pending != null && !pending.isDone()) {
            pending.whenComplete(
                    (ignored, failure) ->
                            descriptorStateLane.runAsync(
                                    () -> finishAdmissionExchange(target, exchange)));
            return;
        }
        if (!helloExchanges.remove(target, exchange) || exchange.snapshot == null) return;
        var descriptor = localDescriptor;
        if (exchange.snapshot.descriptorRevision() < descriptor.descriptorRevision()) {
            trySendAdmissionControl(
                    target,
                    List.of(wire.encodeAdmission(ServiceWireConstants.COMMAND_UPDATE, descriptor)));
        }
    }

    // The descriptor lane selects the snapshot once; the map commit also orders HELLO retries.
    private ZLinkServiceNodeDescriptor admissionSnapshot(RoutingId target, long generation) {
        if (!helloExchanges.containsKey(target) && isRouteReady(target))
            return localDescriptor;
        return helloExchanges.compute(
                        target,
                        (ignored, current) -> {
                            var exchange =
                                    current != null && current.routeGeneration() == generation
                                            ? current
                                            : new HelloExchange(target, generation, null, null);
                            if (exchange.snapshot == null) exchange.snapshot = localDescriptor;
                            return exchange;
                        })
                .snapshot;
    }

    private CompletionStage<Void> trySendAdmissionControl(RoutingId target, List<byte[]> frames) {
        try {
            var submitted = port.send(requireStarted(), target, frames);
            submitted.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) {
                            ZLinkTelemetryOwner.log(
                                    telemetryHost,
                                    LOGGER,
                                    Level.WARNING,
                                    () -> "peer admission control send failed",
                                    failure);
                        }
                    });
            return submitted;
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "peer admission control send failed",
                    failure);
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** The route the peer is currently admitted on, or an empty string. */
    private String admittedConnectionId(RoutingId peer) {
        ZLinkServiceTopologyRegistry current = topology;
        return current == null
                ? ""
                : current.peerFromOwner(peer)
                        .map(ZLinkServiceTopologyRegistry.Peer::connectionId)
                        .orElse("");
    }

    private void dispatchLiveness(ZLinkJavaRawServicePort.Inbound inbound, int command) {
        try {
            ZLinkServiceWireFrame record = new ZLinkServiceWireCodec().decode(inbound.frames());
            long probeId = ByteBuffer.wrap(record.frames().getFirst()).getLong();
            if (command == ServiceWireConstants.COMMAND_LIVENESS_PROBE) {
                if (liveness.acknowledgeProbe(
                                inbound.source(),
                                routeConnectionId(inbound.routeGeneration()),
                                probeId)
                        .isPresent()) {
                    List<byte[]> acknowledgement =
                            encodeLiveness(ServiceWireConstants.COMMAND_LIVENESS_ACK, probeId);
                    // Java RouterSocket.send is request-shaped. A .NET probe
                    // therefore must be completed on its original request
                    // route, rather than by a fresh routed send.
                    if (inbound.requestSequence() != null) {
                        port.reply(
                                requireStarted(),
                                inbound.source(),
                                inbound.requestSequence(),
                                acknowledgement);
                    } else {
                        sendLiveness(inbound.source(), acknowledgement);
                    }
                }
            } else {
                liveness.acknowledge(
                        inbound.source(),
                        routeConnectionId(inbound.routeGeneration()),
                        probeId,
                        System.nanoTime());
            }
        } catch (RuntimeException failure) {
        }
    }

    static List<RoutingId> readyAdmissionPeerIds(
            List<ZLinkServiceTopologyRegistry.Peer> peers,
            Predicate<ZLinkServiceTopologyRegistry.Peer> isReady) {
        return peers.stream()
                .filter(isReady)
                .map(peer -> peer.descriptor().nodeRoutingId())
                .toList();
    }

    /**
     * Reads Core's route and connection snapshots on their respective readiness events. The receive
     * pump is this socket's one observer, so only the pump thread calls this. A RID whose observed
     * route disappeared or changed generation ends its logical admission; a new RID or generation
     * starts the service handshake on that route (transport-liveness §5, §6).
     */
    void observeTransportState(int readiness) {
        boolean connectionsChanged =
                (readiness & ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED) != 0;
        var changes =
                port.inStateLane(
                        () -> {
                            if (connectionsChanged)
                                connectionAttempts =
                                        List.copyOf(requireStarted().connectionAttemptsSnapshot());
                            return (readiness & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED) != 0
                                    ? observeSelectedRoutesOnLane()
                                    : List.<RoutingId>of();
                        });
        if (connectionsChanged) publishStateChanged(observer -> true);
        finishSelectedRouteObservation(changes);
    }

    private List<RoutingId> observeSelectedRoutesOnLane() {
        RouterSocket current = router;
        if (current == null) return null;
        Map<RoutingId, Long> observed = new HashMap<>();
        for (RouterRoute route : port.routesSnapshot(current))
            observed.put(route.routingId(), route.routeGeneration());
        Map<RoutingId, Long> previous = selectedRoutes;
        if (previous.equals(observed)) return List.of();
        selectedRoutes = Map.copyOf(observed);
        List<RoutingId> changes = new ArrayList<>();
        previous.forEach(
                (peerRid, generation) -> {
                    if (!generation.equals(observed.get(peerRid))
                            && endRouteAdmission(peerRid, generation)) changes.add(peerRid);
                });
        observed.forEach(
                (peerRid, generation) -> {
                    if (!generation.equals(previous.get(peerRid))) changes.add(peerRid);
                });
        publishPeerObservation();
        return List.copyOf(changes);
    }

    private void finishSelectedRouteObservation(List<RoutingId> changes) {
        if (changes == null) return;
        changes.forEach(this::signalStateChanged);
        finishRequestedIntentCloses();
    }

    /** The admission identity of a selected route. Only equality is meaningful. */
    static String routeConnectionId(long routeGeneration) {
        return Long.toUnsignedString(routeGeneration, 16);
    }

    /**
     * The selected route that established admission has ended. Core owns endpoint reconnect while
     * the intent remains (transport-liveness §6). Clear the received ADMIT so the next selected
     * route receives HELLO until it is acknowledged. Only the ended route loses admission; a
     * replacing route may already have completed its handshake before this observation. Keep the
     * ended admission for application records still returned by Core (§5). An intent without an
     * expected RID resolves it through the new handshake.
     */
    private boolean endRouteAdmission(RoutingId peerRid, long generation) {
        helloExchanges.computeIfPresent(
                peerRid,
                (ignored, exchange) -> exchange.routeGeneration() == generation ? null : exchange);
        var peer = topology.peerOrNullFromOwner(peerRid);
        boolean ready = topology.isReady(peer);
        if (disconnectAdmitted(peerRid, routeConnectionId(generation))) {
            if (ready) {
                endedAdmissions.put(
                        peerRid,
                        new EndedAdmission(generation, peer.descriptor().lifecycleGeneration()));
                var expected = peerAdmissionExpectations.get(peerRid);
                if (expected != null)
                    discardEndedAdmissionFromPreviousLifecycle(
                            peerRid, expected.lifecycleGeneration());
            }
        } else if (peer != null) {
            return false;
        }
        peerIntents.forEach(
                (intentId, intent) -> {
                    if (intent.expectedRoutingId() == null) {
                        peerIntentRoutingIds.remove(intentId, peerRid);
                    }
                });
        return true;
    }

    /**
     * Completes every requested intent close whose peer has no selected route left. The close
     * request retired the intent's endpoint; Core reporting no route for its RID is the observed
     * end of that connection.
     */
    private void finishRequestedIntentCloses() {
        for (long intentId : closeRequestedPeerIntents) {
            PeerIntent intent = peerIntents.get(intentId);
            if (intent != null && !intentHasSelectedRoute(intentId, intent)) {
                finishPeerIntentClose(intentId, intent);
            }
        }
    }

    private boolean intentHasSelectedRoute(long intentId, PeerIntent intent) {
        RoutingId peerRid =
                intent.expectedRoutingId() != null
                        ? intent.expectedRoutingId()
                        : peerIntentRoutingIds.get(intentId);
        return peerRid != null && selectedRoutes.containsKey(peerRid);
    }

    private void finishPeerIntentClose(long intentId, PeerIntent intent) {
        cleanupClosedPeerEndpoint(intent.endpoint());
        // Publishing closed releases replacePeerConnection on the caller
        // thread. Finish endpoint retirement first, so this close cannot
        // disconnect the replacement intent that publication permits.
        closedPeerIntents.add(intentId);
        closeRequestedPeerIntents.remove(intentId);
        signalStateChanged(intent.expectedRoutingId());
    }

    private void cleanupClosedPeerEndpoint(String endpoint) {
        RouterSocket current = router;
        if (current == null) {
            return;
        }
        try {
            // A closed intent retires its Core connect intent for every
            // transport. Core otherwise keeps reconnecting the endpoint
            // (inproc included, spec 06-monitoring §3), and the replacement
            // connect would then become a second intent to the same listener.
            current.disconnect(endpoint);
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "peer endpoint cleanup failed",
                    failure);
        }
    }

    private void rememberPeerIntentRoutingId(PeerIntent expected, RoutingId peerRid) {
        if (expected == null) {
            return;
        }
        peerIntents.forEach(
                (intentId, intent) -> {
                    if (intent == expected && !closeRequestedPeerIntents.contains(intentId)) {
                        peerIntentRoutingIds.put(intentId, peerRid);
                    }
                });
    }

    /** MeshNode §7.1: every selected route retries HELLO until its ADMIT is received. */
    private List<HelloExchange> announceExpectedPeers(boolean admissionDue) {
        if (peerAdmissionSealed.getAsBoolean()) return List.of();
        List<HelloExchange> submissions = new ArrayList<>();
        for (var route : selectedRoutes.entrySet()) {
            RoutingId peerRid = route.getKey();
            long generation = route.getValue();
            if (notRequiredPeers.contains(peerRid)
                    || rejectedPeers.contains(peerRid)
                    || isRouteReady(peerRid)) continue;
            helloExchanges.compute(
                    peerRid,
                    (ignored, current) -> {
                        boolean sameRoute =
                                current != null && current.routeGeneration() == generation;
                        if (sameRoute
                                && current.submission() != null
                                && (!admissionDue || !current.submission().isDone()))
                            return current;
                        var exchange =
                                new HelloExchange(
                                        peerRid,
                                        generation,
                                        new CompletableFuture<>(),
                                        sameRoute ? current.snapshot : null);
                        if (sameRoute) exchange.admitSubmission = current.admitSubmission;
                        submissions.add(exchange);
                        return exchange;
                    });
        }
        return List.copyOf(submissions);
    }

    private void refreshAdmissionPending(long nowNanos) {
        boolean pending = false;
        if (!peerAdmissionSealed.getAsBoolean()) {
            for (var route : selectedRoutes.entrySet()) {
                if (notRequiredPeers.contains(route.getKey())
                        || rejectedPeers.contains(route.getKey())) continue;
                if (!isRouteReady(route.getKey())) {
                    pending = true;
                    break;
                }
            }
        }
        liveness.setAdmissionPending(pending, nowNanos);
    }

    ZLinkServiceLivenessRegistry livenessForTest() {
        return liveness;
    }

    long managementDeadlineNanos(long nowNanos) {
        return liveness.nextDeadlineNanos(nowNanos);
    }

    void tickLiveness(long nowNanos) {
        Runnable afterCommit = port.inStateLane(() -> tickLivenessOnLane(nowNanos));
        if (afterCommit != null) afterCommit.run();
    }

    private Runnable tickLivenessOnLane(long nowNanos) {
        refreshAdmissionPending(nowNanos);
        boolean admissionDue = liveness.tickAdmission(nowNanos);
        var submissions = announceExpectedPeers(admissionDue);
        var tick = liveness.tick(nowNanos);
        if (submissions.isEmpty() && tick.probes().isEmpty() && tick.timedOutNodes().isEmpty())
            return null;
        List<RoutingId> disconnected = null;
        for (RoutingId peer : tick.timedOutNodes()) {
            endedAdmissions.remove(peer);
            if (disconnectAdmitted(peer, admittedConnectionId(peer))) {
                if (disconnected == null) disconnected = new ArrayList<>();
                disconnected.add(peer);
            }
        }
        List<RoutingId> targets = disconnected == null ? List.of() : List.copyOf(disconnected);
        return () -> {
            for (var exchange : submissions) {
                descriptorStateLane
                        .runAsync(
                                () -> {
                                    if (peerAdmissionSealed.getAsBoolean()
                                            || helloExchanges.get(exchange.target) != exchange)
                                        return CompletableFuture.<Void>completedStage(null);
                                    return trySendAdmissionControl(
                                            exchange.target,
                                            List.of(
                                                    wire.encodeAdmission(
                                                            ServiceWireConstants.COMMAND_HELLO,
                                                            admissionSnapshot(exchange.target, exchange.routeGeneration()))));
                                })
                        .thenCompose(stage -> stage)
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure == null) exchange.submission.complete(null);
                                    else exchange.submission.completeExceptionally(failure);
                                });
            }
            for (var probe : tick.probes()) {
                try {
                    sendLiveness(
                            probe.nodeRoutingId(),
                            encodeLiveness(
                                    ServiceWireConstants.COMMAND_LIVENESS_PROBE, probe.probeId()));
                } catch (RuntimeException failure) {
                    // Existing timeout policy owns eviction after transient
                    // send failure.
                }
            }
            List<RuntimeException> failures = new ArrayList<>();
            for (RoutingId peer : targets) {
                try {
                    ZLinkJavaSocketSupport.disconnectRidIfPresent(requireStarted(), peer);
                } catch (RuntimeException failure) {
                    failures.add(failure);
                }
                signalStateChanged(peer);
            }
            if (!failures.isEmpty()) {
                RuntimeException primary = failures.getFirst();
                for (int index = 1; index < failures.size(); index++) {
                    if (failures.get(index) != primary) primary.addSuppressed(failures.get(index));
                }
                throw primary;
            }
        };
    }

    CompletionStage<Void> sendLiveness(RoutingId target, List<byte[]> frames) {
        return port.send(requireStarted(), target, frames);
    }

    static List<byte[]> encodeLiveness(int command, long probeId) {
        return new ZLinkServiceWireCodec()
                .encode(
                        new ZLinkServiceWireFrame(
                                command,
                                0,
                                List.of(ByteBuffer.allocate(Long.BYTES).putLong(probeId).array())));
    }

    private static ServiceWireV1.ServiceRecord parseCanonicalRelocationControl(List<byte[]> frames) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(frames.getFirst()));
        ZLinkServiceM6AWireCodec.validateRecord(
                record, frames.size(), frames.size() == 2 ? frames.get(1).length : -1);
        if (!isCanonicalRelocationControl(record.getCommandCase().getNumber())) {
            throw new IllegalArgumentException("record is not a canonical relocation control command");
        }
        return record;
    }

    private static byte[] canonicalPrepareReply(byte[] record) {
        byte[] reply = Objects.requireNonNull(record, "record").clone();
        int command = parseCanonicalRelocationControl(List.of(reply)).getCommandCase().getNumber();
        if (command != ServiceWireConstants.COMMAND_RELOCATION_READY
                && command != ServiceWireConstants.COMMAND_RELOCATION_FAILED) {
            throw new IllegalArgumentException(
                    "canonical relocation prepare reply must be READY or FAILED");
        }
        return reply;
    }

    private static boolean isCanonicalRelocationControl(int command) {
        return command == ServiceWireConstants.COMMAND_RELOCATION_READY
                || command == ServiceWireConstants.COMMAND_RELOCATION_FAILED
                || command == ServiceWireConstants.COMMAND_RELOCATION_DATA
                || command == ServiceWireConstants.COMMAND_RELOCATION_PREPARE
                || command == ServiceWireConstants.COMMAND_RELOCATION_CUTOVER
                || command == ServiceWireConstants.COMMAND_RELOCATION_STATE;
    }

    private void discardEndedAdmissionFromPreviousLifecycle(RoutingId peer, long lifecycle) {
        var ended = endedAdmissions.get(peer);
        if (ended != null && lifecycle != 0 && ended.lifecycleGeneration() != lifecycle)
            endedAdmissions.remove(peer);
    }

    /** Ends the peer's logical admission on the route it was admitted on. */
    private boolean disconnectAdmitted(RoutingId peer, String connectionId) {
        if (connectionId.isEmpty() || !topology.disconnect(peer, connectionId)) {
            return false;
        }
        liveness.disconnect(peer, connectionId);
        return true;
    }

    private boolean hasPeerExpectation(RoutingId peer) {
        return peerAdmissionExpectations.containsKey(peer)
                || peerIntents.entrySet().stream()
                        .anyMatch(
                                entry ->
                                        peer.equals(entry.getValue().expectedRoutingId())
                                                || peer.equals(
                                                        peerIntentRoutingIds.get(entry.getKey())));
    }

    @Override
    public PeerRouteObservation observePeerRoute(RoutingId peerRid) {
        return observePeerRoute(peerRid, 0);
    }

    private PeerRouteObservation observePeerRoute(
            RoutingId peerRid, long targetLifecycleGeneration) {
        PeerObservationRoot observation = peerObservation;
        return peerRouteObservation(
                peerRid,
                observation.selectedRoutes(),
                observation.peers().get(peerRid),
                observation.ready().contains(peerRid),
                observation.expectations().get(peerRid),
                targetLifecycleGeneration);
    }

    private static PeerRouteObservation peerRouteObservation(
            RoutingId peerRid,
            Map<RoutingId, Long> routes,
            ZLinkServiceTopologyRegistry.Peer peer,
            boolean admitted,
            PeerAdmissionExpectation expectation,
            long targetLifecycleGeneration) {
        if (peer != null
                && targetLifecycleGeneration != 0
                && peer.descriptor().lifecycleGeneration() != targetLifecycleGeneration)
            peer = null;
        if (expectation != null
                && targetLifecycleGeneration != 0
                && expectation.lifecycleGeneration() != targetLifecycleGeneration)
            expectation = null;
        long generation = routes.getOrDefault(peerRid, 0L);
        return new PeerRouteObservation(
                generation, peerRouteReady(generation, peer, admitted), expectation);
    }

    private static boolean peerRouteReady(
            long generation, ZLinkServiceTopologyRegistry.Peer peer, boolean admitted) {
        return generation != 0
                && peer != null
                && Long.parseUnsignedLong(peer.connectionId(), 16) == generation
                && admitted;
    }

    private Map.Entry<Long, PeerIntent> findExpectedPeer(
            RoutingId peer, String advertisedEndpoint) {
        return peerIntents.entrySet().stream()
                .filter(
                        entry -> {
                            PeerIntent intent = entry.getValue();
                            return peer.equals(intent.expectedRoutingId())
                                    || intent.expectedRoutingId() == null
                                            && intent.endpoint().equals(advertisedEndpoint);
                        })
                .min(
                        Comparator.comparing(
                                        (Map.Entry<Long, PeerIntent> entry) ->
                                                entry.getValue().endpoint())
                                .thenComparingLong(entry -> entry.getValue().createdAtMs()))
                .orElse(null);
    }

    static String expectedRouteMismatchFields(
            String expectedEndpoint,
            String expectedSecurityIdentity,
            long expectedLifecycleGeneration,
            ZLinkServiceNodeDescriptor incoming) {
        List<String> fields = new ArrayList<>(3);
        if (expectedEndpoint != null && !expectedEndpoint.equals(incoming.advertisedEndpoint())) {
            fields.add("endpoint");
        }
        if (expectedSecurityIdentity != null
                && !expectedSecurityIdentity.equals(incoming.securityIdentity())) {
            fields.add("security-identity");
        }
        if (expectedLifecycleGeneration != 0
                && expectedLifecycleGeneration != incoming.lifecycleGeneration()) {
            fields.add("lifecycle-generation");
        }
        return String.join(",", fields);
    }

    CompletionStage<Void> runDescriptorTurn(Supplier<? extends CompletionStage<Void>> command) {
        if (!descriptorStateLane.isOnLane())
            return descriptorStateLane.runNowOrQueue(command::get).thenCompose(stage -> stage);
        try {
            return command.get();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedStage(failure);
        }
    }

    private CompletionStage<Void> sendApplication(RoutingId target, List<byte[]> frames) {
        return port.send(requireStarted(), target, frames);
    }

    private <T> CompletionStage<T> requestDurable(
            RoutingId target,
            Supplier<List<byte[]>> prepare,
            Duration timeout,
            Function<List<Message>, T> decodeReply,
            CompletableFuture<Void> admission) {
        return requestDurable(target, prepare, timeout, decodeReply, admission, 0);
    }

    private <T> CompletionStage<T> requestDurable(
            RoutingId target,
            Supplier<List<byte[]>> prepare,
            Duration timeout,
            Function<List<Message>, T> decodeReply,
            CompletableFuture<Void> admission,
            long targetLifecycleGeneration) {
        return requestDurable(
                target,
                prepare,
                timeout,
                decodeReply,
                admission,
                targetLifecycleGeneration,
                ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next()));
    }

    private <T> CompletionStage<T> requestDurable(
            RoutingId target,
            Supplier<List<byte[]>> prepare,
            Duration timeout,
            Function<List<Message>, T> decodeReply,
            CompletableFuture<Void> admission,
            long targetLifecycleGeneration,
            ZLinkServiceOperationRegistry.Operation<T> caller) {
        return ZLinkJavaDurableRequest.request(
                () -> {
                    requireStarted();
                    var frames = prepare.get();
                    if (frames == null)
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "remote request target fence is no longer valid");
                    return frames;
                },
                (frames, remaining, bindingAdmission, terminal, progress) ->
                        port.requestTo(
                                requireStarted(),
                                target,
                                frames,
                                remaining,
                                decodeReply,
                                bindingAdmission,
                                terminal,
                                progress),
                () -> observePeerRoute(target, targetLifecycleGeneration),
                (changed, ended) -> onPeerStateChanged(target, changed, ended),
                this::runAdmissionTurn,
                timeout,
                operations,
                admission,
                () -> connectionAttemptsFor(target),
                caller,
                telemetryHost);
    }

    private CompletionStage<List<byte[]>> requestApplication(
            RoutingId target,
            List<byte[]> frames,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        return requestDurable(
                target,
                () -> frames,
                timeout,
                messages -> messages.stream().map(Message::toByteArray).toList(),
                requestAdmission);
    }

    // Written only by this socket's existing receive observer on the transport owner lane.
    private List<ConnectionAttempt> connectionAttempts = List.of();

    private List<ConnectionAttempt> connectionAttemptsFor(RoutingId target) {
        var expectation = peerAdmissionExpectations.get(target);
        return connectionAttempts.stream()
                .filter(
                        attempt ->
                                expectation != null
                                        ? expectation.endpoint().equals(attempt.endpoint())
                                        : matchesConnectionIntent(target, attempt.endpoint()))
                .toList();
    }

    private boolean matchesConnectionIntent(RoutingId target, String endpoint) {
        for (var entry : peerIntents.entrySet()) {
            if ((target.equals(entry.getValue().expectedRoutingId())
                            || target.equals(peerIntentRoutingIds.get(entry.getKey())))
                    && endpoint.equals(entry.getValue().endpoint())) return true;
        }
        return false;
    }

    private CompletionStage<Void> runAdmissionTurn(Runnable action) {
        if (transportStateLane.isOnLane()) {
            action.run();
            return CompletableFuture.completedStage(null);
        }
        return transportStateLane.runNowOrQueue(
                () -> {
                    action.run();
                    return null;
                });
    }

    private <T> CompletionStage<?> admitRequest(
            RoutingId target,
            ZLinkServiceOperationRegistry registry,
            ZLinkServiceOperationRegistry.Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            List<Message> frames,
            CompletableFuture<Void> requestAdmission,
            BiFunction<Duration, ZLinkServiceRequestProgress, CompletionStage<?>> submit) {
        return admitRequest(
                target, registry, caller, terminal, frames, requestAdmission, submit, 0);
    }

    private <T> CompletionStage<?> admitRequest(
            RoutingId target,
            ZLinkServiceOperationRegistry registry,
            ZLinkServiceOperationRegistry.Operation<?> caller,
            BiConsumer<T, Throwable> terminal,
            List<Message> frames,
            CompletableFuture<Void> requestAdmission,
            BiFunction<Duration, ZLinkServiceRequestProgress, CompletionStage<?>> submit,
            long targetLifecycleGeneration) {
        if (requestAdmission != null)
            caller.whenComplete(
                    (reply, failure) -> {
                        if (failure != null) requestAdmission.completeExceptionally(failure);
                    });
        return ZLinkJavaDurableRequest.attempt(
                List::of,
                (ignored, remaining, admission, completed, progress) ->
                        submit.apply(remaining, progress),
                () -> observePeerRoute(target, targetLifecycleGeneration),
                () -> connectionAttemptsFor(target),
                (changed, ended) -> onPeerStateChanged(target, changed, ended),
                this::runAdmissionTurn,
                registry,
                caller,
                terminal,
                requestAdmission,
                () -> Message.closeAll(frames),
                telemetryHost);
    }

    private record PeerCloseRequest(long connectionIntentId, String endpoint) {}

    private void disconnectNotRequiredTransport(RoutingId peer) {
        RouterSocket current = router;
        if (current == null) {
            return;
        }
        peerIntents.values().stream()
                .filter(intent -> peer.equals(intent.expectedRoutingId()))
                .map(PeerIntent::endpoint)
                .distinct()
                .forEach(
                        endpoint -> {
                            try {
                                current.disconnect(endpoint);
                            } catch (RuntimeException failure) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "not-required peer disconnect failed",
                                        failure);
                            }
                        });
    }

    private RouterSocket requireStarted() {
        RouterSocket current = router;
        if (current == null || logicalClose.get() != null) {
            throw new IllegalStateException("raw MeshNode is not started");
        }
        return current;
    }

    private void requireCreated() {
        if (state != MeshNodeState.CREATED) {
            throw new IllegalStateException("MeshNode configuration is closed");
        }
    }

    private String requireChannel(String value) {
        if (wire.hasPreparedChannelName(value)) return value;
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("channelName is required");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > 255 || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException("channelName exceeds text8");
        }
        return value;
    }

    private ZLinkServiceNodeDescriptor descriptor(
            long lifecycle,
            long revision,
            List<ZLinkServiceNodeDescriptor.Channel> channels,
            ZLinkServiceNodeDescriptor.State descriptorState) {
        return new ZLinkServiceNodeDescriptor(
                meshName,
                routingId,
                lifecycle,
                revision,
                advertisedEndpoint(bindEndpoint),
                channels,
                descriptorState,
                //  securityIdentity is the plaintext-transport placeholder every
                //  language encodes, not this node's routing id. Encoding the
                //  routing id here made every non-Java peer that fences an
                //  expected security identity ("default") reject this
                //  descriptor.
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                0,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                objectRole,
                placementWeight,
                10_000,
                128,
                0,
                0);
    }

    @Override
    public String advertisedEndpoint() {
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (descriptor == null) {
            throw new IllegalStateException("mesh node is not started");
        }
        return descriptor.advertisedEndpoint();
    }

    private String advertisedEndpoint(String actualEndpoint) {
        return ZLinkListenerIdentity.advertisedEndpoint(actualEndpoint, advertiseHost);
    }

    private static boolean routeMeshConnectionNotRequired(
            ZLinkServiceNodeDescriptor local, ZLinkServiceNodeDescriptor remote) {
        return local != null
                && local.objectRole() == ZLinkServiceNodeDescriptor.ObjectRole.CLIENT
                && local.channels().isEmpty()
                && remote.objectRole() == ZLinkServiceNodeDescriptor.ObjectRole.CLIENT
                && remote.channels().isEmpty();
    }

    boolean isObjectClientNodeDirectTarget(RoutingId target) {
        if (routingId.equals(target)) {
            return objectRole == ZLinkServiceNodeDescriptor.ObjectRole.CLIENT;
        }
        return (topology == null
                        ? Optional.<ZLinkServiceTopologyRegistry.Peer>empty()
                        : topology.peerFromOwner(target))
                .map(
                        peer ->
                                peer.descriptor().objectRole()
                                        == ZLinkServiceNodeDescriptor.ObjectRole.CLIENT)
                .orElseGet(
                        () -> {
                            PeerAdmissionExpectation observed =
                                    peerAdmissionExpectations.get(target);
                            return notRequiredPeers.contains(target)
                                    || automaticNotRequiredPeers.containsKey(target)
                                    || (observed != null
                                            && observed.objectRole()
                                                    == ZLinkMeshNodeObjectRole.CLIENT);
                        });
    }

    private static long positiveRandomLong() {
        return ThreadLocalRandom.current().nextLong(1, Long.MAX_VALUE);
    }

    private long allocateCorrelation() {
        long value = nextCorrelation.getAndIncrement();
        if (value <= 0) {
            throw new IllegalStateException("service correlation is exhausted");
        }
        return value;
    }

    static ZLinkServiceM6AWireCodec.ApplicationPayload applicationPayload(List<Message> parts) {
        return ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
    }

    static List<Message> applicationMessages(
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            boolean request,
            Long requestSequence) {
        if (request && requestSequence == null) {
            throw new IllegalArgumentException(
                    "request application payload requires a request sequence");
        }
        return ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(payload);
    }

    private List<Message> decodeApplicationMessages(
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        return ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(payload);
    }

    private List<Message> decodeApplicationMessages(byte[] frame) {
        return ZLinkServiceM6AWireCodec.decodeFrameworkMultipartFrame(
                java.nio.ByteBuffer.wrap(frame));
    }

    private static String applicationContentType(List<Message> parts) {
        String contentType = ZLinkChannelContentTypeFrame.decode(parts);
        return contentType == null
                ? ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE
                : contentType;
    }

    private static long applicationPayloadBytes(List<Message> parts) {
        return parts.size() > 1 ? parts.get(1).size() : parts.getFirst().size();
    }

    private static Optional<ZLinkStreamCodec> defaultApplicationStreamCodec(String contentType) {
        if (contentType == null) {
            return Optional.empty();
        }
        return "application/json".equals(contentType)
                        || LEGACY_JSON_CONTENT_TYPE.equals(contentType)
                ? Optional.of(ZLinkStreamCodec.JSON)
                : Optional.empty();
    }

    static ZLinkBackendRequestResult backendResult(RequestResult result) {
        return ZLinkBackendRequestResult.valueOf(result.name());
    }

    private static ZLinkBackendRequestResult backendResult(int wireValue) {
        return ZLinkBackendRequestResult.fromWireTerminal(wireValue);
    }

    UserSpotTerminalAdmission admitUserSpotOperation(
            UserSpotOperationKey key, byte[] fingerprint, long deadlineUnixMs) {
        return inUserSpotTerminalStateLane(
                () -> {
                    long now = currentTimeMillis.getAsLong();
                    long nowNanos = nanoTime.getAsLong();
                    userSpotTerminals
                            .entrySet()
                            .removeIf(
                                    entry ->
                                            entry.getValue().terminal.isDone()
                                                    && nowNanos
                                                                    - entry.getValue()
                                                                            .retentionDeadlineNanos
                                                            > 0);
                    UserSpotTerminalSlot existing = userSpotTerminals.get(key);
                    if (existing != null) {
                        return MessageDigest.isEqual(existing.fingerprint, fingerprint)
                                ? new UserSpotTerminalAdmission(existing, false, false, false)
                                : new UserSpotTerminalAdmission(null, false, true, false);
                    }
                    if (deadlineUnixMs < now) {
                        return new UserSpotTerminalAdmission(null, false, false, true);
                    }
                    UserSpotTerminalSlot created =
                            new UserSpotTerminalSlot(
                                    fingerprint.clone(),
                                    nowNanos,
                                    TimeUnit.MILLISECONDS.toNanos(deadlineUnixMs - now));
                    userSpotTerminals.put(key, created);
                    return new UserSpotTerminalAdmission(created, true, false, false);
                });
    }

    private <T> T inDescriptorStateLane(Supplier<T> work) {
        return descriptorStateLane.awaitResult(work);
    }

    private <T> T inUserSpotTerminalStateLane(Supplier<T> work) {
        return userSpotTerminalStateLane.awaitResult(work);
    }

    private static byte[] fingerprint(byte[] canonicalCommand) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(canonicalCommand);
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static List<byte[]> cloneFrames(List<byte[]> frames, int start) {
        ArrayList<byte[]> copies = new ArrayList<>(frames.size() - start);
        for (int index = start; index < frames.size(); index++) {
            copies.add(frames.get(index).clone());
        }
        return Collections.unmodifiableList(copies);
    }

    static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    record UserSpotOperationKey(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long operationHigh,
            long operationLow) {}

    private record ReplyRelayPendingKey(
            RoutingId sourceNodeRid,
            ZLinkServiceRelocationWireCodec.RelocationId relocation,
            ZLinkServiceRelocationWireCodec.CoordinatorFence coordinator,
            ZLinkServiceRelocationWireCodec.Operation operation,
            long replyRouteId) {
        private static ReplyRelayPendingKey from(
                RoutingId sourceNodeRid, ZLinkServiceRelocationWireCodec.ReplyRelay relay) {
            return new ReplyRelayPendingKey(
                    sourceNodeRid,
                    relay.relocation(),
                    relay.coordinator(),
                    relay.operation(),
                    relay.replyRouteId());
        }

        private static ReplyRelayPendingKey from(
                RoutingId sourceNodeRid, ZLinkServiceRelocationWireCodec.ReplyRelayAck ack) {
            return new ReplyRelayPendingKey(
                    sourceNodeRid,
                    ack.relocation(),
                    ack.coordinator(),
                    ack.operation(),
                    ack.replyRouteId());
        }
    }

    private static final class ReplyRelayPending {
        private final ZLinkServiceRelocationWireCodec.ReplyRelay relay;
        private final ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource;
        private final CompletableFuture<byte[]> completion = new CompletableFuture<>();
        private volatile ScheduledFuture<?> timeoutTask;

        private ReplyRelayPending(
                ZLinkServiceRelocationWireCodec.ReplyRelay relay,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource) {
            this.relay = relay;
            this.expectedSource = expectedSource;
        }

        private void armTimeout(ScheduledFuture<?> task) {
            timeoutTask = task;
        }

        private void cancelTimeout() {
            ScheduledFuture<?> current = timeoutTask;
            if (current != null) {
                current.cancel(false);
            }
        }
    }

    static final class UserSpotTerminalSlot {
        private final byte[] fingerprint;
        private final long retentionDeadlineNanos;
        final CompletableFuture<UserSpotTerminalReply> terminal = new CompletableFuture<>();

        private UserSpotTerminalSlot(byte[] fingerprint, long nowNanos, long remainingNanos) {
            this.fingerprint = fingerprint;
            // Convert the wire deadline once; local retention follows elapsed
            // time even when the wall clock changes after admission.
            this.retentionDeadlineNanos =
                    nowNanos
                            + Math.min(
                                    remainingNanos,
                                    Long.MAX_VALUE - USER_SPOT_TERMINAL_RETENTION_NANOS)
                            + USER_SPOT_TERMINAL_RETENTION_NANOS;
        }
    }

    record UserSpotTerminalAdmission(
            UserSpotTerminalSlot slot,
            boolean owner,
            boolean fingerprintMismatch,
            boolean expiredNew) {}

    record UserSpotTerminalReply(
            int terminalResult,
            int failureCode,
            ZLinkServiceM6BWireCodec.UserSpotCreateTerminal create,
            Boolean closed,
            byte[] applicationFrame) {
        UserSpotTerminalReply {
            applicationFrame = applicationFrame == null ? null : applicationFrame.clone();
        }

        @Override
        public byte[] applicationFrame() {
            return applicationFrame == null ? null : applicationFrame.clone();
        }
    }

    private record PeerIntent(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity,
            long createdAtMs) {}

    private record AutomaticNotRequiredPeer(
            String endpoint, long lifecycleGeneration, long observedAtMs) {}
}
