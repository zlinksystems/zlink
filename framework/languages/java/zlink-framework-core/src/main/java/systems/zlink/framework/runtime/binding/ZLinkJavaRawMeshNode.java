package systems.zlink.framework.runtime.binding;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;
import static systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.ACCEPTED_RECORD_OVERHEAD_BYTES;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConnectResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkConnectException;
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
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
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
import systems.zlink.framework.runtime.internal.execution.ZLinkShutdownDrainSignal;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkExecutionRight;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreNewsMesh;
import systems.zlink.framework.runtime.internal.metrics.ZLinkMeshMessageMetrics;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkTopologyRuntimeProjection;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator.CommandTransfer;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceAdmissionGuard;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.CanonicalRelocationPacket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRequestProgress.InstanceReply;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.internal.transport.ZLinkListenerIdentity;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration.RouterSocketConfig;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.spots.ZLinkActorJoinAdvertisedChunkLimit;
import systems.zlink.framework.runtime.spots.ZLinkSpotFlowFrame;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord.CommandCase;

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
final class ZLinkJavaRawMeshNode implements ZLinkInternalMeshNode, ZLinkStoreNewsMesh {
    private static final Logger LOGGER = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
    final List<StateObserver> stateListeners = new CopyOnWriteArrayList<>();
    private static final int MAX_INGRESS_BATCH = 64;
    private static final long MAX_INGRESS_BATCH_BYTES = 4L * 1024 * 1024;
    private static final long MAX_INGRESS_BATCH_NANOS = 2_000_000L;
    // Session·Actor binding §4: a request whose sender has no live descriptor ends Unavailable.
    private static final int[] SOURCE_OWNER_UNAVAILABLE =
            ZLinkRequestFailureMapping.outgoing(ZLinkFrameworkErrorKind.UNAVAILABLE);
    private static final long USER_SPOT_TERMINAL_RETENTION_NANOS =
            ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION.toNanos();

    final ZLinkTelemetryOwner.Host telemetryHost;
    private final String meshName;
    private final ZLinkMeshMessageMetrics messageMetrics;
    private volatile ZLinkDispatchErrorReporter dispatchErrorReporter;
    private volatile Duration defaultRequestTimeout = Duration.ofSeconds(30);
    private volatile Supplier<Duration> closeLingerSupplier;
    private final ZLinkShutdownDrainSignal drainWaiters = new ZLinkShutdownDrainSignal();
    private final java.util.function.BiConsumer<
                    String, ZLinkServiceTopologyRegistry.ChannelSelectionFailure>
            selectionFailureObserver = this::recordChannelSelectionFailure;
    final ZLinkJavaRawServicePort port;
    volatile Supplier<CompletionStage<Void>> localInstanceReplyDelayForTest;
    private final LongSupplier currentTimeMillis;
    final LongSupplier nanoTime;
    private final Supplier<Runnable> pumpManagement;
    private final Map<String, Integer> channelWeights = new ConcurrentHashMap<>();
    private final Map<Long, PeerIntent> peerIntents = new ConcurrentSkipListMap<>();
    private final Map<RoutingId, PeerAdmissionExpectation> peerAdmissionExpectations =
            new ConcurrentSkipListMap<>(
                    (left, right) -> Arrays.compareUnsigned(left.toBytes(), right.toBytes()));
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
    final ZLinkIngressOrder<Optional<AcceptedAuthorities>> actorIngressOrder =
            new ZLinkIngressOrder<>();
    final ZLinkIngressOrder<Optional<AcceptedAuthorities>> spotIngressOrder =
            new ZLinkIngressOrder<>();
    final ZLinkIngressOrder<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>
            instanceSpotIngressOrder = new ZLinkIngressOrder<>();
    // Descriptor mutation and deferred-ready state are one C2 group.
    final ZLinkStateLane descriptorStateLane = new ZLinkStateLane();
    // User operation slots and their retention sweep form one C2 group.
    private final ZLinkStateLane userSpotTerminalStateLane = new ZLinkStateLane();
    private final ZLinkServiceM6AWireCodec wire = new ZLinkServiceM6AWireCodec();
    private final ZLinkServiceM6BWireCodec statefulWire = new ZLinkServiceM6BWireCodec();
    final ZLinkServiceLivenessRegistry liveness;
    private final ZLinkMeshStoreContacts storeContacts;
    final Executor applicationDispatch;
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
    private final java.util.concurrent.atomic.AtomicInteger retiredEndedAdmissionCount =
            new java.util.concurrent.atomic.AtomicInteger();
    private final Map<RoutingId, Long> withdrawnAdmittedLifecycles = new HashMap<>();
    private long receiveStartSeq;

    private record EndedAdmission(
            long routeGeneration, long lifecycleGeneration, long retiredAfterReceiveSeq) {
        static final long NOT_RETIRED = -1L;

        EndedAdmission(long routeGeneration, long lifecycleGeneration) {
            this(routeGeneration, lifecycleGeneration, NOT_RETIRED);
        }

        boolean isRetired() {
            return retiredAfterReceiveSeq != NOT_RETIRED;
        }

        EndedAdmission markRetired(long receiveSeq) {
            if (isRetired() && retiredAfterReceiveSeq <= receiveSeq) return this;
            return new EndedAdmission(routeGeneration, lifecycleGeneration, receiveSeq);
        }
    }

    private record PeerObservationRoot(
            ZLinkServiceNodeDescriptor local,
            Map<RoutingId, ZLinkServiceTopologyRegistry.Peer> peers,
            Set<RoutingId> ready,
            Map<RoutingId, Long> selectedRoutes,
            Map<String, Long> readyChannelCounts,
            Map<RoutingId, PeerAdmissionExpectation> expectations,
            Map<RoutingId, Long> endedAdmissionLifecycles) {}

    private volatile PeerObservationRoot peerObservation =
            new PeerObservationRoot(null, Map.of(), Set.of(), Map.of(), null, Map.of(), Map.of());

    /** Publishes the single observation of committed topology and selected-route facts. */
    void publishPeerObservation() {
        Map<RoutingId, ZLinkServiceTopologyRegistry.Peer> peers = new java.util.LinkedHashMap<>();
        Map<RoutingId, String> readyConnections = new HashMap<>();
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
                if (current.isReady(peer)) {
                    ready.add(rid);
                    readyConnections.put(rid, peer.connectionId());
                }
                for (var channel : peer.descriptor().channels()) {
                    counts.computeIfAbsent(channel.name(), current::readyChannelMemberCount);
                }
            }
        }
        wire.prepareChannelNames(counts.keySet());
        Map<RoutingId, Long> endedLifecycles;
        if (endedAdmissions.isEmpty()) {
            endedLifecycles = Map.of();
        } else {
            Map<RoutingId, Long> copy = new HashMap<>(endedAdmissions.size());
            endedAdmissions.forEach((rid, ended) -> copy.put(rid, ended.lifecycleGeneration()));
            endedLifecycles = java.util.Collections.unmodifiableMap(copy);
        }
        peerObservation =
                new PeerObservationRoot(
                        current == null ? localDescriptor : current.localDescriptor(),
                        java.util.Collections.unmodifiableMap(peers),
                        Set.copyOf(ready),
                        selectedRoutes,
                        current == null ? null : Map.copyOf(counts),
                        java.util.Collections.unmodifiableMap(
                                new java.util.LinkedHashMap<>(peerAdmissionExpectations)),
                        endedLifecycles);
        storeContacts.readyPeers(readyConnections);
    }

    @Override
    public void exchangeStoreNews(ZLinkExecutionRight right) {
        storeContacts.join(right);
    }

    /** Only the caller's lane may call the execution right, so the sends leave its turn. */
    @Override
    public void probeUnansweredContacts() {
        ZLinkExecutionSubmission.infrastructureExecutor()
                .execute(
                        () ->
                                port.inStateLane(
                                                () ->
                                                        storeContacts.renewProbes(
                                                                liveness, nanoTime.getAsLong()))
                                        .forEach(this::sendProbe));
    }

    /** Owns the route's first outbound admission snapshot and HELLO submission until ADMIT. */
    static final class HelloExchange {
        // Carries the map key to the existing descriptor submission after the owner commit.
        private final RoutingId target;
        private final long routeGeneration;
        private final CompletableFuture<Void> submission;
        // Written once in the descriptor lane, retained until the exchange ends.
        private ZLinkServiceNodeDescriptor snapshot;
        CompletableFuture<Void> admitSubmission;
        // Owned by the transport lane: Core accepted this route's HELLO.
        private boolean helloSubmitted;
        // An ADMIT came before Core accepted the HELLO.
        private boolean admitIgnored;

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

        /** The same exchange with another HELLO; a null submission is announced next. */
        private HelloExchange next(CompletableFuture<Void> submission) {
            var next = new HelloExchange(target, routeGeneration, submission, snapshot);
            next.admitSubmission = admitSubmission;
            next.helloSubmitted = helloSubmitted;
            return next;
        }

        long routeGeneration() {
            return routeGeneration;
        }

        CompletableFuture<Void> submission() {
            return submission;
        }

        // Diagnostic reads (failure messages); outside the descriptor lane the value may be stale.
        ZLinkServiceNodeDescriptor snapshot() {
            return snapshot;
        }

        CompletableFuture<Void> admitSubmission() {
            return admitSubmission;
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

    // Pump-confined: mirrors the poller's POLLIN registration so unchanged turns skip state lane.
    private boolean receiveReadableEnabled = true;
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
    private volatile ZLinkInternalMeshNode.CanonicalActorJoinReceiver canonicalActorJoinReceiver;
    private volatile ZLinkInternalMeshNode.PeerAuthorityResolver peerAuthorityResolver;
    private volatile ZLinkInternalMeshNode.PeerAuthorityFence localAuthorityFence;
    private volatile Consumer<RoutingId> peerReconcileRequester = peer -> {};
    private volatile Set<RoutingId> liveDiscoveryPeers;
    private volatile ZLinkInternalMeshNode.CanonicalRelocationControlHandler
            canonicalRelocationControlHandler;
    private volatile ZLinkInternalMeshNode.ActorLeftHandler actorLeftHandler;
    volatile java.util.function.IntConsumer instanceSpotFollowHopObserver;
    private volatile ZLinkInternalMeshNode.MessageFollowHandler messageFollowHandler;
    private volatile Function<String, Optional<ZLinkStreamCodec>> applicationStreamCodecResolver =
            ZLinkJavaRawMeshNode::defaultApplicationStreamCodec;
    private final ZLinkBindingSubmissions sessionSubmissions = new ZLinkBindingSubmissions();
    private final Map<ReplyRelayPendingKey, ReplyRelayPending> pendingReplyRelays =
            new ConcurrentHashMap<>();
    private final Set<CompletableFuture<Void>> pendingCanonicalPrepareReplies =
            ConcurrentHashMap.newKeySet();
    private volatile ZLinkInternalMeshNode.SessionRelocationRouteHandler
            sessionRelocationRouteHandler;
    private volatile ZLinkInternalMeshNode.SessionActorFenceHandler sessionActorFenceHandler;
    private volatile ZLinkInternalMeshNode.SessionRelocationSealHandler
            sessionRelocationSealHandler;
    private volatile Function<Runnable, CompletionStage<Void>> boundSessionReplyHandler =
            reply -> {
                reply.run();
                return CompletableFuture.completedFuture(null);
            };

    private volatile ZLinkInternalMeshNode.BoundSessionSendHandler boundSessionSendHandler;
    private volatile ZLinkInternalMeshNode.BoundSessionReplacedHandler boundSessionReplacedHandler;
    private final Map<UserSpotOperationKey, UserSpotCreateSlot> userSpotCreates = new HashMap<>();
    private final Map<UserSpotOperationKey, UserSpotTerminalSlot> userSpotCloses = new HashMap<>();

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
                createPort(context, nanoTime, receivePollerFactory, telemetryHost),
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
            BiFunction<RouterSocket, Boolean, ZLinkJavaSocketReceivePoller> receivePollerFactory,
            ZLinkTelemetryOwner.Host telemetryHost) {
        var lane = new ZLinkStateLane();
        var operations =
                new ZLinkServiceOperationRegistry(
                        lane,
                        ZLinkOneWayCalls.failureForStatus(ZLinkOneWayCalls.SHUTDOWN),
                        () ->
                                requestFailure(
                                        new java.util.concurrent.TimeoutException(
                                                "service operation timed out")),
                        nanoTime,
                        telemetryHost);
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
        this.storeContacts = new ZLinkMeshStoreContacts(meshName);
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
        this.port.setBeforeClose(this::applyCloseLinger);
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
                            Map.of(),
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
    public boolean isServing() {
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        return descriptor != null && descriptor.state() == ZLinkServiceNodeDescriptor.State.SERVING;
    }

    @Override
    public Optional<String> localEntrySpotId() {
        var spots = spotNode();
        if (spots == null || spots.entrySpot() == null) {
            return Optional.empty();
        }
        String spotId = spots.entrySpot().spotId();
        return spotId == null || spotId.isBlank() ? Optional.empty() : Optional.of(spotId);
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
                        failure.kind() == ZLinkFrameworkErrorKind.UNAVAILABLE
                                ? ZLinkMessageFlowResult.FAILED
                                : ZLinkMessageFlowResult.DROPPED,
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
    public void setDefaultRequestTimeout(Duration timeout) {
        defaultRequestTimeout = Objects.requireNonNull(timeout, "timeout");
    }

    /**
     * Ends a message that still waits when its limit passes, and only that message. A request with
     * a deadline ends at its own deadline, also behind an earlier message. A message without one (a
     * one-way send, or an Actor message with a separate admission budget) gets the default request
     * timeout of this node for its Store read (06-spot-address-messaging §5). A read that ends
     * later finds the message ended.
     *
     * <p>Returns the {@link #nanoTime} deadline for a waiting request. Callers inspect it only when
     * {@code place != null && request}.
     */
    <T> long limitWait(
            ZLinkIngressOrder.Place<T> place,
            CompletableFuture<T> read,
            boolean request,
            List<Message> parts) {
        if (place == null) return 0L;
        var remaining =
                request
                        ? ZLinkChannelEnvelope.remainingTime(parts).orElse(defaultRequestTimeout)
                        : defaultRequestTimeout;
        long delayNanos = TimeUnit.NANOSECONDS.convert(remaining);
        long deadlineNanos = request ? nanoTime.getAsLong() + delayNanos : 0L;
        ZLinkExecutionSubmission.orTimeout(
                request ? place.accepted() : read,
                delayNanos,
                TimeUnit.NANOSECONDS,
                ZLinkJavaRawMeshNode::waitDeadlineExceeded);
        return deadlineNanos;
    }

    static ZLinkFrameworkException waitDeadlineExceeded() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                "the message could not enter the queue in time");
    }

    boolean waitExpired(long deadlineNanos) {
        return nanoTime.getAsLong() - deadlineNanos >= 0;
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
    public void clearLocalOwnerFence() {
        localAuthorityFence = null;
    }

    @Override
    public CompletionStage<Void> refreshLocalAuthorityFence() {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (resolver == null || descriptor == null || routingId == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("local MeshNode authority resolver is unavailable"));
        }
        if (resolver.managesLocalOwner()) {
            Optional<ZLinkInternalMeshNode.PeerAuthorityFence> self =
                    resolver.resolveSelf(routingId, descriptor.lifecycleGeneration());
            if (self.isEmpty()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local MeshNode authority descriptor is not live"));
            }
            confirmLocalOwnerFence(self.orElseThrow());
            return CompletableFuture.completedFuture(null);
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

    WireRecord encodeLocalSpotAccepted(
            ZLinkServiceM6BWireCodec.SpotMessage message,
            MetadataFrame metadata,
            List<Message> parts) {
        var local = localAuthorityFence;
        return ZLinkServiceFrozenRecordCodec.encodeSpot(
                local,
                local,
                message,
                metadata,
                ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts));
    }

    WireRecord encodeAcceptedInstanceSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            ZLinkServiceM6BWireCodec.InstanceRouteFence target,
            MetadataFrame metadata,
            List<Message> parts) {
        return ZLinkServiceFrozenRecordCodec.encodeInstanceSpot(
                source,
                header,
                target,
                metadata,
                ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts));
    }

    ZLinkServiceM6BWireCodec.SpotMessage localSpotMessage(
            String sourceSpotId,
            String targetSpotId,
            long targetSpotGeneration,
            Long replyRouteId) {
        return localSpotMessage(
                sourceSpotId, targetSpotId, targetSpotGeneration, replyRouteId, UUID.randomUUID());
    }

    ZLinkServiceM6BWireCodec.SpotMessage localSpotMessage(
            String sourceSpotId,
            String targetSpotId,
            long targetSpotGeneration,
            Long replyRouteId,
            UUID operation) {
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        var authority = spots.spotAuthority(routingId, targetSpotId, targetSpotGeneration);
        if (localAuthorityFence == null || descriptor == null || authority == null) {
            return null;
        }
        return new ZLinkServiceM6BWireCodec.SpotMessage(
                replyRouteId != null,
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
                        authority.authorityOwnerGeneration(),
                        authority.ownerLeaseGeneration()));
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
                requestId == 0 ? null : requestId,
                operation.getMostSignificantBits(),
                operation.getLeastSignificantBits(),
                0,
                null,
                target,
                boundSession);
    }

    WireRecord encodeLocalActorAccepted(
            ZLinkServiceM6BWireCodec.ActorMessage message, List<Message> parts) {
        if (message == null) return null;
        ZLinkInternalMeshNode.PeerAuthorityFence local = localAuthorityFence;
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                local,
                local,
                message,
                Map.of(),
                ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts));
    }

    WireRecord encodeLocalActorAccepted(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long requestId,
            String packetName,
            String contentType,
            Map<String, String> metadata,
            byte[] payload) {
        ZLinkInternalMeshNode.PeerAuthorityFence local = localAuthorityFence;
        if (local == null) {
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
        UUID operation = UUID.randomUUID();
        var message =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        requestId != 0,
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
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        packetName, Objects.requireNonNull(contentType, "contentType"), payload));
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
                        topology.channelEligibility(this::eligibleChannelTarget);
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
        boolean enteredDraining =
                inDescriptorStateLane(
                        () -> {
                            ZLinkServiceNodeDescriptor current = localDescriptor;
                            if (current != null
                                    && state != MeshNodeState.STOPPED
                                    && current.state()
                                            != ZLinkServiceNodeDescriptor.State.DRAINING) {
                                state = MeshNodeState.DRAINING;
                                publishLocalDescriptor(
                                        descriptor(
                                                current.lifecycleGeneration(),
                                                Math.addExact(current.descriptorRevision(), 1),
                                                current.channels(),
                                                ZLinkServiceNodeDescriptor.State.DRAINING));
                                return true;
                            }
                            return state == MeshNodeState.DRAINING;
                        });
        if (enteredDraining) {
            drainWaiters.beginDrain();
        }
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
        byte[] update = wire.encodeAdmission(CommandCase.UPDATE.getNumber(), updated);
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
    public void setCloseLingerSupplier(Supplier<Duration> linger) {
        closeLingerSupplier = Objects.requireNonNull(linger, "linger");
    }

    private void applyCloseLinger(RouterSocket target) {
        Supplier<Duration> supplier = closeLingerSupplier;
        if (target == null || supplier == null) {
            return;
        }
        Duration linger;
        try {
            linger = Objects.requireNonNullElse(supplier.get(), Duration.ZERO);
        } catch (RuntimeException failure) {
            linger = Duration.ZERO;
        }
        try {
            target.options().linger(linger);
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "RouteMesh ROUTER linger update failed for " + meshName,
                    failure);
        }
    }

    @Override
    public void removePeerConnection(long connectionIntentId) {
        removePeerConnection(connectionIntentId, true);
    }

    @Override
    public void removePeerConnectionWithoutDisconnect(long connectionIntentId) {
        removePeerConnection(connectionIntentId, false);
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
        PeerIntent removed = peerIntents.get(connectionIntentId);
        if (removed == null) return;
        // A receive turn may consume the only CONNECTION_CHANGED before disconnect returns.
        // Distinguish its snapshot from both the old one and a later reconnect to this endpoint.
        long started = ++connectionRemovalRevision;
        boolean disconnected = false;
        long removal;
        try {
            if (router != null && disconnectEndpoint) {
                router.disconnect(removed.endpoint());
                disconnected = true;
            }
        } catch (ZlinkConnectException failure) {
            if (failure.getResult() != ConnectResult.NOT_FOUND) throw failure;
        } finally {
            removal = ++connectionRemovalRevision;
        }
        peerIntents.remove(connectionIntentId);
        closedPeerIntents.remove(connectionIntentId);
        closeRequestedPeerIntents.remove(connectionIntentId);
        RoutingId learnedRoutingId = peerIntentRoutingIds.remove(connectionIntentId);
        RoutingId target =
                removed.expectedRoutingId() == null
                        ? learnedRoutingId
                        : removed.expectedRoutingId();
        // A request that starts now must not wait on this intent.
        // After removal the endpoint can already belong to a new intent. During disconnect
        // only a snapshot without the old row proves that Core applied the removal.
        boolean awaitObservation = disconnected;
        port.stateLane()
                .runNowOrQueue(
                        () -> {
                            if (connectionAttemptsReadAt >= removal) return null;
                            if (connectionAttemptsReadAt == started
                                    && connectionAttempts.stream()
                                            .noneMatch(
                                                    attempt ->
                                                            attempt.endpoint()
                                                                    .equals(removed.endpoint())))
                                return null;
                            if (target != null
                                    && awaitObservation
                                    && selectedRoutes.containsKey(target))
                                pendingRouteRemovals.add(target);
                            connectionAttempts =
                                    connectionAttempts.stream()
                                            .filter(
                                                    attempt ->
                                                            !attempt.endpoint()
                                                                    .equals(removed.endpoint()))
                                            .toList();
                            return null;
                        });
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
                                            peerAdmissionExpectations.compute(
                                                    Objects.requireNonNull(peerRid, "peerRid"),
                                                    (rid, old) ->
                                                            new PeerAdmissionExpectation(
                                                                    endpoint,
                                                                    lifecycleGeneration,
                                                                    securityIdentity,
                                                                    objectRole,
                                                                    null,
                                                                    0,
                                                                    old != null
                                                                                    && old
                                                                                                    .lifecycleGeneration()
                                                                                            == lifecycleGeneration
                                                                            ? old.hostState()
                                                                            : null));
                                            discardEndedAdmissionFromPreviousLifecycle(
                                                    peerRid, lifecycleGeneration);
                                            clearAdmittedWithdrawal(peerRid, lifecycleGeneration);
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
                                                                                    .ownerLeaseGeneration(),
                                                                            row.generation()
                                                                                            == old
                                                                                                    .lifecycleGeneration()
                                                                                    ? row
                                                                                            .hostState()
                                                                                    : null);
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
        if (target == null || state == MeshNodeState.STOPPED || hasPeerExpectation(target)) {
            signalStateChanged(target);
            return CompletableFuture.completedStage(null);
        }
        // Only requests already waiting at this removal end with it (submit-and-completion §5).
        // Retirement can finish after a later request has started to wait.
        var waiting = observersOf(target);
        return port.stateLane()
                .runNowOrQueue(
                        () -> {
                            // MeshNode §7.1 ties the exchange to Core's route, even while
                            // one side's ADMIT is still in flight.
                            notRequiredPeers.remove(target);
                            if (rejectedPeers.remove(target)
                                    || !selectedRoutes.containsKey(target)) {
                                knownPeerChannels.remove(target);
                                retireEndedAdmissionOnLane(target, receiveStartSeq);
                                if (disconnectAdmitted(target, admittedConnectionId(target)))
                                    restartAdmission(target);
                            } else {
                                markSelectedAdmittedWithdrawn(target);
                            }
                            return lifecycleRecipients(waiting);
                        })
                .thenCompose(this::signalLifecycleEnded);
    }

    /** A rejected peer can start again after its last admission constraint is removed. */
    private void restartAdmission(RoutingId target) {
        helloExchanges.computeIfPresent(target, (ignored, exchange) -> exchange.next(null));
        // Core reports no change for this route. Management sends the HELLO.
        port.signalReceiveOwner(router);
    }

    private record StateObserver(
            RoutingId target,
            Runnable routeChanged,
            Runnable lifecycleEnded,
            ZLinkServiceOperationRegistry.Operation<?> request) {}

    @Override
    public AutoCloseable onStateChanged(Runnable listener) {
        return observeState(null, listener, listener, null);
    }

    @Override
    public AutoCloseable onPeerStateChanged(
            RoutingId target, Runnable routeChanged, Runnable lifecycleEnded) {
        return observeState(
                Objects.requireNonNull(target, "target"), routeChanged, lifecycleEnded, null);
    }

    private AutoCloseable observeState(
            RoutingId target,
            Runnable routeChanged,
            Runnable lifecycleEnded,
            ZLinkServiceOperationRegistry.Operation<?> request) {
        var observer =
                new StateObserver(
                        target,
                        Objects.requireNonNull(routeChanged, "routeChanged"),
                        Objects.requireNonNull(lifecycleEnded, "lifecycleEnded"),
                        request);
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

    boolean observesPeerForTest(RoutingId target) {
        return stateListeners.stream().anyMatch(observer -> target.equals(observer.target()));
    }

    private void signalLifecycleEnded() {
        signalLifecycleEnded((RoutingId) null);
    }

    CompletionStage<Void> signalLifecycleEnded(RoutingId target) {
        return signalLifecycleEnded(lifecycleRecipients(observersOf(target)));
    }

    // Decide in the turn that confirms removal, before asynchronous delivery.
    // On local close the binding owns the terminal of each submitted request (§5).
    private List<StateObserver> lifecycleRecipients(List<StateObserver> observers) {
        if (observers.isEmpty() || logicalClose.get() == null) return observers;
        return observers.stream()
                .filter(
                        observer ->
                                observer.request() == null
                                        || observer.request().wasDefinitelyNotSubmitted())
                .toList();
    }

    private List<StateObserver> observersOf(RoutingId target) {
        return stateListeners.stream()
                .filter(
                        observer ->
                                target == null
                                        || observer.target() == null
                                        || observer.target().equals(target))
                .toList();
    }

    private CompletionStage<Void> signalLifecycleEnded(List<StateObserver> observers) {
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
        PeerObservationRoot observation = peerObservation;
        visitPeers(
                observation,
                (rid, peerState, descriptor, intentId, intent, automatic, expectation) -> {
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
                    } else if (automatic != null) {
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
                    } else if (peerState == MeshPeerState.DRAINING) {
                        // A peer known only from Location that is not connected has no row here:
                        // these rows describe connections. Monitoring lists it.
                        peers.add(
                                new MeshPeerEntry(
                                        rid,
                                        expectation.endpoint(),
                                        0,
                                        MeshPeerSource.DISCOVERY,
                                        peerState,
                                        expectation.lifecycleGeneration(),
                                        0,
                                        0,
                                        0,
                                        0));
                    }
                });
        return List.copyOf(peers);
    }

    @Override
    public void updateLiveDiscoveryPeers(Set<RoutingId> liveNodeRids) {
        Set<RoutingId> next = Set.copyOf(liveNodeRids);
        Set<RoutingId> previous = this.liveDiscoveryPeers;
        if (Objects.equals(previous, next)) return;
        this.liveDiscoveryPeers = next;
        signalStateChanged();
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
        Set<RoutingId> livePeers = this.liveDiscoveryPeers;
        visitPeers(
                peerObservation,
                (rid,
                        peerState,
                        descriptor,
                        ignoredId,
                        ignoredIntent,
                        ignoredAutomatic,
                        ignoredHostState) -> {
                    // Spec 01-runtime-monitoring §5·§11: an unadmitted peer whose live descriptor
                    // has expired leaves the monitoring list immediately, independent of §10
                    // connect-intent grace.
                    if (descriptor == null && livePeers != null && !livePeers.contains(rid)) {
                        return;
                    }
                    // Spec 01-runtime-monitoring §5: a peer that lost its connection is not
                    // connected, whichever side connects it.
                    boolean lost =
                            peerState == MeshPeerState.CONNECTING
                                    && descriptor == null
                                    && knownPeerChannels.containsKey(rid);
                    topology.addPeer(rid, lost ? MeshPeerState.CLOSED : peerState);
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
                AutomaticNotRequiredPeer automatic,
                PeerAdmissionExpectation expectation);
    }

    private void visitPeers(PeerObservationRoot observation, PeerVisitor visitor) {
        var expectations = observation.expectations();
        for (var peer : observation.peers().values()) {
            var descriptor = peer.descriptor();
            var rid = descriptor.nodeRoutingId();
            var expectation = expectations.get(rid);
            MeshPeerState peerState =
                    isDrainingHostState(expectation, descriptor.lifecycleGeneration())
                            ? MeshPeerState.DRAINING
                            : observation.ready().contains(rid)
                                    ? MeshPeerState.ADMITTED
                                    : MeshPeerState.CONNECTING;
            visitor.accept(rid, peerState, descriptor, 0, null, null, expectation);
        }
        // The intent, automatic and expectation maps retain deterministic sort orders.
        peerIntents.forEach(
                (id, intent) -> {
                    var rid = intent.expectedRoutingId();
                    if (rid != null && !observation.peers().containsKey(rid)) {
                        var expectation = expectations.get(rid);
                        // Spec 01-runtime-monitoring §5: peers that do not require a connection
                        // are always NOT_REQUIRED.
                        MeshPeerState peerState =
                                notRequiredPeers.contains(rid)
                                        ? MeshPeerState.NOT_REQUIRED
                                        : isDrainingHostState(
                                                        expectation,
                                                        intent.expectedLifecycleGeneration())
                                                ? MeshPeerState.DRAINING
                                                : unadmittedPeerState(rid, id);
                        visitor.accept(rid, peerState, null, id, intent, null, expectation);
                    }
                });
        automaticNotRequiredPeers.forEach(
                (rid, peer) -> {
                    if (!observation.peers().containsKey(rid) && !hasExpectedPeer(rid)) {
                        visitor.accept(rid, MeshPeerState.NOT_REQUIRED, null, 0, null, peer, null);
                    }
                });
        expectations.forEach(
                (rid, expectation) -> {
                    if (!rid.equals(routingId)
                            && !observation.peers().containsKey(rid)
                            && !hasExpectedPeer(rid)
                            && !automaticNotRequiredPeers.containsKey(rid)) {
                        visitor.accept(
                                rid,
                                ZLinkTopologyRuntimeProjection.isDraining(expectation.hostState())
                                        ? MeshPeerState.DRAINING
                                        : MeshPeerState.CLOSED,
                                null,
                                0,
                                null,
                                null,
                                expectation);
                    }
                });
    }

    private static boolean isDrainingHostState(
            PeerAdmissionExpectation expectation, long lifecycleGeneration) {
        return expectation != null
                && ZLinkTopologyRuntimeProjection.isDraining(expectation.hostState())
                && (lifecycleGeneration == 0
                        || expectation.lifecycleGeneration() == lifecycleGeneration);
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
    public boolean retainsPeerAdmission(RoutingId peerRid, long lifecycleGeneration) {
        if (peerRid == null) return false;
        PeerObservationRoot observation = peerObservation;
        var peer = observation.peers().get(peerRid);
        if (peer != null
                && (lifecycleGeneration == 0L
                        || peer.descriptor().lifecycleGeneration() == lifecycleGeneration)
                && observation.ready().contains(peerRid)) {
            return true;
        }
        Long endedLifecycle = observation.endedAdmissionLifecycles().get(peerRid);
        return endedLifecycle != null
                && (lifecycleGeneration == 0L || endedLifecycle == lifecycleGeneration);
    }

    @Override
    public void retireEndedAdmission(RoutingId peerRid, long lifecycleGeneration) {
        if (peerRid == null) return;
        boolean wake =
                port.inStateLane(
                        () -> {
                            var ended = endedAdmissions.get(peerRid);
                            if (ended == null
                                    || (lifecycleGeneration != 0L
                                            && ended.lifecycleGeneration()
                                                    != lifecycleGeneration)) {
                                return false;
                            }
                            boolean wasRetired = ended.isRetired();
                            endedAdmissions.put(peerRid, ended.markRetired(receiveStartSeq));
                            syncEndedAdmissionsOnLane();
                            return !wasRetired;
                        });
        if (wake && pendingReceiveAcquire.get() == null) port.signalReceiveOwner(router);
    }

    @Override
    public void retireMissingManualPeerAdmissions(
            java.util.function.BiPredicate<RoutingId, Long> isDescriptorMissingFromScan) {
        if (isDescriptorMissingFromScan == null) return;
        boolean wake =
                port.inStateLane(
                        () -> {
                            boolean markedEnded = false;
                            if (!endedAdmissions.isEmpty()) {
                                List<RoutingId> toRetire = null;
                                for (var entry : endedAdmissions.entrySet()) {
                                    RoutingId peerRid = entry.getKey();
                                    EndedAdmission ended = entry.getValue();
                                    if (!peerAdmissionExpectations.containsKey(peerRid)
                                            && !ended.isRetired()
                                            && isDescriptorMissingFromScan.test(
                                                    peerRid, ended.lifecycleGeneration())) {
                                        if (toRetire == null) toRetire = new ArrayList<>();
                                        toRetire.add(peerRid);
                                    }
                                }
                                if (toRetire != null) {
                                    for (RoutingId peerRid : toRetire) {
                                        var ended = endedAdmissions.get(peerRid);
                                        if (ended != null && !ended.isRetired()) {
                                            endedAdmissions.put(
                                                    peerRid, ended.markRetired(receiveStartSeq));
                                            markedEnded = true;
                                        }
                                    }
                                }
                            }
                            ZLinkServiceTopologyRegistry current = topology;
                            if (current != null) {
                                for (var peer : current.peers()) {
                                    RoutingId peerRid = peer.descriptor().nodeRoutingId();
                                    if (peerAdmissionExpectations.containsKey(peerRid)) continue;
                                    long lifecycle = peer.descriptor().lifecycleGeneration();
                                    if (isDescriptorMissingFromScan.test(peerRid, lifecycle)) {
                                        withdrawnAdmittedLifecycles.put(peerRid, lifecycle);
                                    } else {
                                        Long withdrawn = withdrawnAdmittedLifecycles.get(peerRid);
                                        if (withdrawn != null && withdrawn == lifecycle) {
                                            withdrawnAdmittedLifecycles.remove(peerRid);
                                        }
                                    }
                                }
                            }
                            if (markedEnded) syncEndedAdmissionsOnLane();
                            return markedEnded;
                        });
        if (wake && pendingReceiveAcquire.get() == null) port.signalReceiveOwner(router);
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
        int[] count = new int[1];
        visitPeers(
                peerObservation,
                (rid,
                        peerState,
                        descriptor,
                        ignoredId,
                        ignoredIntent,
                        ignoredAutomatic,
                        ignoredHostState) -> {
                    if (peerState == MeshPeerState.ADMITTED
                            && descriptor.state() == ZLinkServiceNodeDescriptor.State.SERVING) {
                        count[0]++;
                    }
                });
        return count[0];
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
        final ServiceWireV1.ServiceRecord record;
        byte[] payload = request.applicationPayload();
        try {
            var join =
                    ServiceWireV1.ActorJoin.newBuilder()
                            .setCorrelation(correlation)
                            .setActor(
                                    ServiceWireV1.ActorRouteFence.newBuilder()
                                            .setActorId(request.actor().actorId())
                                            .setActorObjectGeneration(request.actor().generation())
                                            .setTargetNodeRid(
                                                    ByteString.copyFrom(
                                                            request.actor().nodeRid().toBytes()))
                                            .setTargetNodeGeneration(request.actorNodeGeneration())
                                            .setExpectedAuthorityOwnerGeneration(
                                                    request.actorAuthorityOwnerGeneration())
                                            .setExpectedOwnerLeaseGeneration(
                                                    request.actorOwnerLeaseGeneration()))
                            .setEntry(request.entry())
                            .setTargetSpot(
                                    ServiceWireV1.SpotRouteFence.newBuilder()
                                            .setSpotId(request.targetSpotId())
                                            .setSpotObjectGeneration(request.targetSpotGeneration())
                                            .setTargetNodeRid(
                                                    ByteString.copyFrom(
                                                            request.targetNodeRid().toBytes()))
                                            .setTargetNodeGeneration(request.targetNodeGeneration())
                                            .setExpectedAuthorityOwnerGeneration(
                                                    request.targetAuthorityOwnerGeneration())
                                            .setExpectedOwnerLeaseGeneration(
                                                    request.targetOwnerLeaseGeneration()))
                            .setPayloadDescriptor(
                                    ServiceWireV1.PayloadDescriptor.newBuilder()
                                            .setPacketName(request.packetName())
                                            .setContentType(request.contentType()));
            record = ServiceWireV1.ServiceRecord.newBuilder().setActorJoin(join).build();
            ZLinkServiceM6AWireCodec.validatePayload(
                    record, payload.length, ServiceWireValidator.NO_CONTEXT);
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
                () -> canRequestCanonicalActorJoin(request) ? record : null,
                (prepared, remaining, admission, terminal) ->
                        port.requestMessagesTo(
                                requireStarted(),
                                request.targetNodeRid(),
                                List.of(
                                        ZLinkRecordCodec.serviceMessage(
                                                prepared,
                                                payload.length,
                                                body -> body.put(payload))),
                                remaining,
                                reply -> decodeCanonicalActorJoinReply(correlation, request, reply),
                                null,
                                terminal,
                                null,
                                admission,
                                caller),
                timeout,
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
            List<Message> messages) {
        ZLinkRecordCodec.Ranges ranges;
        ServiceWireV1.Reply reply;
        try {
            ranges = ZLinkServiceM6AWireCodec.serviceMessages(messages);
            reply =
                    ZLinkServiceM6AWireCodec.readReply(
                            ranges,
                            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN_VALUE,
                            correlation);
        } catch (IllegalArgumentException invalid) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "canonical actorJoin reply is invalid",
                    invalid);
        }
        var status = ZLinkServiceM6AWireCodec.replyStatus(reply);
        if (status.terminalResult() != RequestResult.OK.value()) {
            ZLinkBackendRequestResult result = backendResult(status.terminalResult());
            throw ZLinkRequestFailureMapping.receivedFailure(
                    result.toFrameworkErrorKind(status.failureCode()),
                    "canonical actorJoin rejected by target terminal="
                            + result
                            + " failureCode="
                            + ZLinkRequestFailureMapping.failureName(status.failureCode()),
                    status.failureCode(),
                    ZLinkFrameworkErrorOrigin.frameworkMetadata());
        }
        var join = reply.getTail().getCase2().getJoin();
        List<Message> applicationReply = List.of();
        if (reply.hasPayloadDescriptor()) {
            applicationReply = decodeReplyApplication(reply, ranges.payload());
        }
        return new ZLinkInternalMeshNode.CanonicalActorJoinReply(
                join.hasCase1(),
                join.getCase1().getReceiveChunkLimitBytes(),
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

    CompletionStage<Void> sendNode(RoutingId target, MetadataFrame metadata, List<Message> parts) {
        RouterSocket router = requireStarted();
        List<Message> frames =
                ZLinkRouteMeshApplicationWire.messages(
                        ZLinkRouteMeshApplicationWire.node(null, metadata), parts);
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

    CompletionStage<Void> sendChannel(
            String channelName, MetadataFrame metadata, List<Message> parts) {
        String selectedChannel = requireChannel(channelName);
        RouterSocket router = requireStarted();
        List<Message> frames =
                ZLinkRouteMeshApplicationWire.channelMessages(
                        ZLinkRouteMeshApplicationWire.channel(
                                wire.channelNameBytes(selectedChannel), null),
                        metadata,
                        parts);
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
            MetadataFrame metadata,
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
        List<byte[]> frames =
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.multicast(
                                selectedChannel,
                                topic,
                                source == null ? routingId.toString() : source.spotId(),
                                metadata),
                        parts);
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
        return peer.descriptor().serves(channelName)
                && isReadyPeer(peer)
                && eligibleChannelTarget(peer);
    }

    private boolean eligibleChannelTarget(ZLinkServiceTopologyRegistry.Peer peer) {
        var resolver = peerAuthorityResolver;
        var descriptor = peer.descriptor();
        return resolver == null
                || !peerAdmissionExpectations.containsKey(descriptor.nodeRoutingId())
                || !resolver.excludesChannelTarget(
                        meshName, descriptor.nodeRoutingId(), descriptor.lifecycleGeneration());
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
            MetadataFrame metadata,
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
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        RouterSocket router = requireStarted();
        long correlation = allocateCorrelation();
        List<Message> frames =
                ZLinkRouteMeshApplicationWire.messages(
                        ZLinkRouteMeshApplicationWire.node(correlation, metadata), parts);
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
            MetadataFrame metadata,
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
            MetadataFrame metadata,
            List<Message> parts,
            Duration timeout,
            ZLinkServiceOperationRegistry operationOwner,
            UUID operationId,
            CompletableFuture<Void> requestAdmission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        String selectedChannel = requireChannel(channelName);
        RouterSocket router = requireStarted();
        long correlation = allocateCorrelation();
        List<Message> frames =
                ZLinkRouteMeshApplicationWire.channelMessages(
                        ZLinkRouteMeshApplicationWire.channel(
                                wire.channelNameBytes(selectedChannel), correlation),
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
            MetadataFrame metadata,
            List<Message> parts) {
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        var authority = spots.spotAuthority(targetNodeRid, targetSpotId, targetSpotGeneration);
        if (targetSpotGeneration <= 0 || authority == null) {
            return CompletableFuture.failedFuture(new ZlinkSubmitException(SubmitResult.NOT_FOUND));
        }
        if (!readyTargetPeer(targetNodeRid, targetNodeGeneration)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        UUID operation = UUID.randomUUID();
        var header =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        false,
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
                                authority.authorityOwnerGeneration(),
                                authority.ownerLeaseGeneration()));
        return port.sendMessages(
                requireStarted(),
                targetNodeRid,
                ZLinkRouteMeshApplicationWire.channelMessages(
                        ZLinkRouteMeshApplicationWire.spot(header), metadata, parts));
    }

    CompletionStage<ZLinkBackendReceived> requestSpot(
            String sourceSpotId,
            RoutingId targetNodeRid,
            String targetSpotId,
            long targetSpotGeneration,
            long targetNodeGeneration,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<ZLinkBackendReceived, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        UUID operationId = operation.id();
        ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) spotNode();
        var authority = spots.spotAuthority(targetNodeRid, targetSpotId, targetSpotGeneration);
        if (targetNodeGeneration == 0 || targetSpotGeneration <= 0 || authority == null) {
            return CompletableFuture.failedFuture(
                    new ZlinkRequestException(RequestResult.NOT_CONNECTED));
        }
        long correlation = allocateCorrelation();
        var header =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        true,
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
                                authority.authorityOwnerGeneration(),
                                authority.ownerLeaseGeneration()));
        List<Message> frames =
                ZLinkRouteMeshApplicationWire.channelMessages(
                        ZLinkRouteMeshApplicationWire.spot(header), metadata, parts);
        try {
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
                                registerSpotRelocationReply(
                                        operationOwner,
                                        operation,
                                        correlation,
                                        targetNodeRid,
                                        targetSpotId,
                                        replyDecoder);
                                admitRequest(
                                        targetNodeRid,
                                        operationOwner,
                                        operation,
                                        terminal,
                                        frames,
                                        requestAdmission,
                                        admittedTimeout ->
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
                                                        requestAdmission,
                                                        operation),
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
            var reply =
                    readApplicationReply(
                            correlation,
                            frames,
                            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_SPOT_REQUEST_VALUE);
            var header = ZLinkServiceM6AWireCodec.replyStatus(reply);
            List<Message> replyParts =
                    reply.hasPayloadDescriptor()
                            ? ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(
                                    reply,
                                    ZLinkServiceM6AWireCodec.serviceMessages(frames).payload())
                            : List.of();
            return new ZLinkBackendReceived(
                    header.terminalResult() == RequestResult.OK.value()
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
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.actor(
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false,
                                        null,
                                        operation.getMostSignificantBits(),
                                        operation.getLeastSignificantBits(),
                                        0,
                                        null,
                                        target),
                                MetadataFrame.getDefaultInstance()),
                        parts);
        return port.send(requireStarted(), actor.nodeRid(), frames);
    }

    ZLinkFrameworkErrorKind forwardRelocationSpot(
            ZLinkServiceM6BWireCodec.SpotMessage stale,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            MetadataFrame metadata,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return forwardRelocationSpot(stale, target, metadata, parts, reply, failure, null, null);
    }

    ZLinkFrameworkErrorKind forwardRelocationSpot(
            ZLinkServiceM6BWireCodec.SpotMessage stale,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            MetadataFrame metadata,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable sent,
            CompletableFuture<Void> requestAdmission) {
        Objects.requireNonNull(stale, "stale");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(parts, "parts");
        Consumer<Throwable> onFailure = failure == null ? ignored -> {} : failure;
        try {
            ZLinkFrameworkErrorKind rejection =
                    spotForwardRejection(stale.messageFollowHopCount(), target);
            if (rejection != null) {
                return rejection;
            }
            var header =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            stale.request(),
                            stale.correlation(),
                            stale.operationHigh(),
                            stale.operationLow(),
                            stale.messageFollowHopCount() + 1,
                            stale.sourceSpotId(),
                            target);
            List<byte[]> frames =
                    ZLinkRouteMeshApplicationWire.channelBytes(
                            ZLinkRouteMeshApplicationWire.spot(header), metadata, parts);
            if (stale.request()) {
                port.request(
                                requireStarted(),
                                target.targetNodeRid(),
                                frames,
                                Duration.ofSeconds(30),
                                requestAdmission)
                        .whenComplete(
                                (replyFrames, requestFailure) ->
                                        forwardRelocationReply(
                                                stale.correlation(),
                                                requestFailure,
                                                replyFrames == null ? List.of() : replyFrames,
                                                reply,
                                                onFailure));
            } else {
                port.send(requireStarted(), target.targetNodeRid(), frames)
                        .whenComplete(
                                (ignored, sendFailure) -> {
                                    if (sendFailure != null) {
                                        onFailure.accept(unwrap(sendFailure));
                                    } else if (sent != null) {
                                        sent.run();
                                    }
                                });
            }
            return null;
        } finally {
            parts.forEach(Message::close);
        }
    }

    CompletionStage<List<Message>> forwardMessageFollowActor(
            ZLinkServiceM6BWireCodec.ActorMessage stale,
            ZLinkServiceM6BWireCodec.ActorRouteFence target,
            List<Message> parts) {
        Objects.requireNonNull(stale, "stale");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(parts, "parts");
        if (stale.messageFollowHopCount() >= ServiceWireValidator.BOUNDS.messageFollowHopCount) {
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
        List<byte[]> frames =
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.actor(
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        stale.request(),
                                        stale.correlation(),
                                        stale.operationHigh(),
                                        stale.operationLow(),
                                        stale.messageFollowHopCount() + 1,
                                        stale.sourceActor(),
                                        target,
                                        stale.boundSession(),
                                        stale.deadline()),
                                MetadataFrame.getDefaultInstance()),
                        parts);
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
        var reply =
                ZLinkServiceM6AWireCodec.readReply(
                        ZLinkServiceM6AWireCodec.serviceBytes(replyFrames),
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE,
                        correlation);
        if (ZLinkServiceM6AWireCodec.boundSessionReplied(reply)) return List.of();
        requireApplicationReplyPayload(reply);
        var replyHeader = ZLinkServiceM6AWireCodec.replyStatus(reply);
        if (replyHeader.terminalResult() != RequestResult.OK.value()) {
            throw relayedReplyFailure(replyHeader.terminalResult(), replyHeader.failureCode());
        }
        return decodeReplyApplication(
                reply, ZLinkServiceM6AWireCodec.serviceBytes(replyFrames).payload());
    }

    private ZLinkFrameworkErrorKind spotForwardRejection(
            int hop, ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        return hop >= ServiceWireValidator.BOUNDS.messageFollowHopCount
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

    /** Local callers receive the classified failure. Remote relays need the exact wire pair. */
    static ZLinkFrameworkException relayedReplyFailure(int terminalResult, int failureCode) {
        var result = backendResult(terminalResult);
        return ZLinkRequestFailureMapping.receivedFailure(
                result.toFrameworkErrorKind(failureCode),
                "Message Follow request failed: terminal="
                        + result
                        + " failureCode="
                        + ZLinkRequestFailureMapping.failureName(failureCode),
                failureCode,
                ZLinkFrameworkErrorOrigin.frameworkMetadata(),
                new ZLinkRelayedReplyTerminalException(terminalResult, failureCode));
    }

    private static final class ZLinkRelayedReplyTerminalException extends RuntimeException {
        final int terminalResult;
        final int failureCode;

        ZLinkRelayedReplyTerminalException(int terminalResult, int failureCode) {
            super(null, null, false, false);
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
        relayFailure = unwrap(relayFailure);
        if (relayFailure instanceof ZLinkFrameworkException framework
                && framework.getCause() instanceof ZLinkRelayedReplyTerminalException relayed) {
            return new int[] {relayed.terminalResult, relayed.failureCode};
        }
        if (relayFailure instanceof ZlinkRequestException transport
                && ZLinkServiceM6AWireCodec.allowsBareTerminal(transport.getResult())) {
            return new int[] {
                transport.getResult().value(), FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE
            };
        }
        if (relayFailure instanceof IllegalArgumentException) {
            return new int[] {
                RequestResult.PROTOCOL_ERROR.value(),
                FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE
            };
        }
        return ZLinkRequestFailureMapping.outgoing(relayFailure);
    }

    private void forwardRelocationReply(
            Long correlation,
            Throwable cause,
            List<byte[]> replyFrames,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        if (cause != null) {
            failure.accept(requestFailure(cause));
            return;
        }
        try {
            var wireReply =
                    readApplicationReplyBytes(
                            correlation,
                            replyFrames,
                            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_SPOT_REQUEST_VALUE);
            var response = ZLinkServiceM6AWireCodec.replyStatus(wireReply);
            if (response.terminalResult() != RequestResult.OK.value()) {
                //  Spec 32-framework-error-model:83-92 — preserve the received
                //  terminal AND fine failure code so the relay re-encodes the
                //  real pair instead of collapsing every forwarded failure
                //  (the old path discarded response.failureCode()).
                failure.accept(
                        relayedReplyFailure(response.terminalResult(), response.failureCode()));
                return;
            }
            List<Message> decoded =
                    decodeApplicationReplyBytes(
                            wireReply,
                            ZLinkServiceM6AWireCodec.serviceBytes(replyFrames).payload());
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
        UUID operation = UUID.randomUUID();
        List<byte[]> frames =
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.actor(
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false,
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
                                MetadataFrame.getDefaultInstance()),
                        parts);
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
        if (streamRequestSequence <= 0) {
            throw new IllegalArgumentException("STREAM request sequence must be positive");
        }
        long correlation = streamRequestSequence;
        UUID operation = UUID.randomUUID();
        List<byte[]> frames =
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.actor(
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        true,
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
                                                sourceSessionSequence),
                                        ZLinkServiceM6BWireCodec.ActorDeadline.after(timeout)),
                                MetadataFrame.getDefaultInstance()),
                        parts);
        var caller =
                new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(
                        operation, sourceBindingGeneration, sourceSessionSequence);
        return requestDurable(
                actor.nodeRid(),
                () -> frames,
                (prepared, remaining, admission, terminal) -> {
                    registerActorRelocationReply(
                            caller, correlation, Function.identity(), Function.identity());
                    return port.requestTo(
                            requireStarted(),
                            actor.nodeRid(),
                            prepared,
                            remaining,
                            (List<Message> messages) -> decodeBoundResult(correlation, messages),
                            admission,
                            (value, failure) -> caller.acceptCore(value, failure, terminal),
                            caller);
                },
                timeout,
                null,
                spots.actorAuthorityNodeGeneration(actor),
                caller);
    }

    private List<Message> decodeBoundResult(long correlation, List<Message> messages) {
        try {
            var ranges = ZLinkServiceM6AWireCodec.serviceMessages(messages);
            var reply =
                    ZLinkServiceM6AWireCodec.readReply(
                            ranges,
                            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE,
                            correlation);
            if (ZLinkServiceM6AWireCodec.boundSessionReplied(reply)) return null;
            requireApplicationReplyPayload(reply);
            var response = ZLinkServiceM6AWireCodec.replyStatus(reply);
            if (response.terminalResult() != RequestResult.OK.value()) {
                //  Classify the carried terminal + fine failure code
                //  via the authoritative ownership-aware translator
                //  instead of discarding the fine code
                //  (spec 32-framework-error-model:83-118). The raw
                //  request exception stays as the cause so upstream
                //  terminal-shape probes keep working.
                ZLinkBackendRequestResult result = backendResult(response.terminalResult());
                throw ZLinkRequestFailureMapping.receivedFailure(
                        result.toFrameworkErrorKind(response.failureCode()),
                        "bound Actor request failed: terminal="
                                + result
                                + " failureCode="
                                + ZLinkRequestFailureMapping.failureName(response.failureCode()),
                        response.failureCode(),
                        java.util.Map.of(),
                        new ZlinkRequestException(
                                RequestResult.fromValue(response.terminalResult())));
            }
            return decodeReplyApplication(reply, ranges.payload());
        } catch (ZLinkFrameworkException failure) {
            throw failure;
        } catch (IllegalArgumentException failure) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "bound Actor request reply could not be processed",
                    failure);
        }
    }

    private static ServiceWireV1.Reply readActorReply(long correlation, List<byte[]> frames) {
        var reply =
                ZLinkServiceM6AWireCodec.readReply(
                        ZLinkServiceM6AWireCodec.serviceBytes(frames),
                        ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE,
                        correlation);
        requireApplicationReplyPayload(reply);
        return reply;
    }

    private List<Message> decodeReplyApplication(ServiceWireV1.Reply reply, ByteBuffer payload) {
        return decodeApplicationMessages(
                ZLinkRouteMeshApplicationWire.application(reply.getPayloadDescriptor(), payload));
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
            MetadataFrame metadata,
            List<Message> parts) {
        if (!isReadyInstanceTarget(route)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        UUID identity =
                route instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation
                        ? UUID.randomUUID()
                        : null;
        var header =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        route,
                        true,
                        localDescriptor.lifecycleGeneration(),
                        routingId,
                        sourceSpotId,
                        false,
                        identity == null ? 0 : identity.getMostSignificantBits(),
                        identity == null ? 0 : identity.getLeastSignificantBits(),
                        null);
        List<byte[]> frames =
                ZLinkRouteMeshApplicationWire.bytes(
                        ZLinkRouteMeshApplicationWire.instance(header, metadata), parts);
        return sendApplication(route.targetNodeRid(), frames);
    }

    @Override
    public CompletionStage<Void> submitInstanceSpotSend(
            ZLinkServiceM6BWireCodec.InstanceRoute route,
            String stableType,
            String sourceSpotId,
            MetadataFrame metadata,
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
            MetadataFrame metadata,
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
        byte[] encodedPayload = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(parts);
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
                            admittedTimeout -> {
                                BiConsumer<List<byte[]>, Throwable> finished =
                                        (replyFrames, failure) ->
                                                finishInstanceSpotRequest(
                                                        completion,
                                                        correlation,
                                                        replyFrames,
                                                        failure);
                                CompletionStage<?> submitted;
                                try {
                                    var header =
                                            new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                                    route,
                                                    true,
                                                    localDescriptor.lifecycleGeneration(),
                                                    routingId,
                                                    sourceSpotId,
                                                    true,
                                                    operationId.getMostSignificantBits(),
                                                    operationId.getLeastSignificantBits(),
                                                    correlation);
                                    List<byte[]> frames =
                                            ZLinkRouteMeshApplicationWire.bytes(
                                                    ZLinkRouteMeshApplicationWire.instance(
                                                            header, metadata),
                                                    encodedPayload);
                                    submitted =
                                            port.requestTo(
                                                    requireStarted(),
                                                    route.targetNodeRid(),
                                                    frames,
                                                    admittedTimeout,
                                                    requestAdmission,
                                                    finished,
                                                    operation);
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
                    if (reply.relay().terminalResult() != RequestResult.OK.value()) {
                        throw instanceReplyFailure(
                                reply.relay().terminalResult(), reply.relay().failureCode());
                    }
                    return replyDecoder.apply(reply.parts());
                });
    }

    private static RuntimeException instanceReplyFailure(int terminalResult, int failureCode) {
        ZLinkBackendRequestResult result = backendResult(terminalResult);
        return ZLinkRequestFailureMapping.receivedFailure(
                result.toFrameworkErrorKind(failureCode),
                "remote Instance Spot request failed: terminal="
                        + result
                        + " failureCode="
                        + ZLinkRequestFailureMapping.failureName(failureCode),
                failureCode,
                failureCode == FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE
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
            var wireReply =
                    readApplicationReplyBytes(
                            correlation,
                            replyFrames,
                            ServiceWireV1.MeshOperationKind
                                    .MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST_VALUE);
            var header = ZLinkServiceM6AWireCodec.replyStatus(wireReply);
            if (header.terminalResult() != RequestResult.OK.value()
                    || header.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
                //  Spec 51-internal-service-wire-protocol:97 — a
                //  failed reply carries exactly the header frame; an
                //  attached tail is rejected as a protocol error
                //  before the carried terminal is honored.
                //  Classify the carried terminal + fine failure code
                //  via the authoritative ownership-aware translator
                //  instead of collapsing to a generic rejection
                //  (spec 32-framework-error-model:81-118, 99-108).
                // spotMoving is a Framework admission control result. Its
                // failed reply has no metadata frame, so preserve that
                // origin locally.
                throw instanceReplyFailure(header.terminalResult(), header.failureCode());
            }
            List<Message> replyParts =
                    decodeApplicationReplyBytes(
                            wireReply,
                            ZLinkServiceM6AWireCodec.serviceBytes(replyFrames).payload());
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
            MetadataFrame metadata,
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
        private final long correlation;
        private final List<Message> messages;
        private final String contentType;
        private final ZLinkFlowContext.State activationFlow;
        private final MetadataFrame ownedMetadata;

        LocalInstanceSubmission(
                ZLinkServiceM6BWireCodec.InstanceRoute route,
                String sourceSpotId,
                MetadataFrame metadata,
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
            this.correlation = allocateCorrelation();
            this.messages = new ArrayList<>(parts.size());
            try {
                for (Message part : parts) messages.add(Message.from(part.toByteArray()));
                this.contentType = applicationContentType(messages);
                this.activationFlow = request ? null : captureInstanceActivationFlow(messages);
                this.ownedMetadata = metadata;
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
                                parts -> {
                                    var delay = localInstanceReplyDelayForTest;
                                    if (delay != null) {
                                        delay.get()
                                                .whenComplete(
                                                        (ignored, failure) ->
                                                                ZLinkCompletionBridge
                                                                        .completeOrDiscard(
                                                                                completion,
                                                                                parts,
                                                                                Message::closeAll));
                                        return;
                                    }
                                    ZLinkCompletionBridge.completeOrDiscard(
                                            completion, parts, Message::closeAll);
                                });
            } else {
                identity =
                        route instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation
                                ? UUID.randomUUID()
                                : null;
                reply = InstanceReply.DISCARD;
            }
            var header =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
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
            Runnable onAdmitted =
                    operation == null ? null : () -> operation.beginSent(port.sentRequests);
            if (forwardCommittedInstanceFollow(header, ownedMetadata, messages, activationFlow)) {
                if (onAdmitted != null) onAdmitted.run();
                return acceptedSubmission;
            }
            boolean accepted;
            try {
                accepted =
                        ((ZLinkJavaRawSpotNode) spotNode())
                                .enqueueRemoteInstanceSpot(
                                        routingId,
                                        header,
                                        ownedMetadata,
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
                                        },
                                        onAdmitted);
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
        long targetNodeGeneration = spots.actorAuthorityNodeGeneration(actor);
        long authorityOwnerGeneration = spots.actorAuthorityOwnerGeneration(actor);
        long ownerLeaseGeneration = spots.actorAuthorityOwnerLeaseGeneration(actor);
        if (targetNodeGeneration == 0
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
                        targetNodeGeneration,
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
        var operationOwner = completion.registeredOwner();
        if (operationOwner == null) return;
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
                ZLinkRouteMeshApplicationWire.messages(
                        ZLinkRouteMeshApplicationWire.actor(
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        true,
                                        correlation,
                                        operationId.getMostSignificantBits(),
                                        operationId.getLeastSignificantBits(),
                                        0,
                                        null,
                                        target,
                                        null,
                                        ZLinkServiceM6BWireCodec.ActorDeadline.after(
                                                operationOwner.remainingTimeout(operationId))),
                                MetadataFrame.getDefaultInstance()),
                        parts);
        try {
            inSourceTurn(
                            () -> {
                                operationOwner
                                        .submitRegistered(
                                                operationId,
                                                terminal -> {
                                                    registerActorRelocationReply(
                                                            operationOwner,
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
                                                            operationOwner,
                                                            completion,
                                                            receiver,
                                                            frames,
                                                            requestAdmission,
                                                            admittedTimeout ->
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
                                                                            completion),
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
                                    operationOwner.completeExceptionally(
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
        return bindRemoteStreamSession(
                sessionRid,
                actor,
                targetNodeGeneration,
                authorityOwnerGeneration,
                bindingGeneration,
                active,
                timeout,
                null);
    }

    CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bindRemoteStreamSession(
            RoutingId sessionRid,
            ZLinkBackendActorRef actor,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long bindingGeneration,
            boolean active,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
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
                    var reply = statefulWire.decodeBoundSessionBindReply(replies, active);
                    if (reply.correlation() != correlation) {
                        throw new IllegalArgumentException(
                                "bound session binding reply correlation");
                    }
                    if (reply.terminalResult() != RequestResult.OK.value()
                            || reply.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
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
                requestAdmission,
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
    public void setCanonicalActorJoinReceiver(
            ZLinkInternalMeshNode.CanonicalActorJoinReceiver receiver) {
        canonicalActorJoinReceiver = Objects.requireNonNull(receiver, "receiver");
    }

    @Override
    public void setApplicationStreamCodecResolver(
            Function<String, Optional<ZLinkStreamCodec>> resolver) {
        applicationStreamCodecResolver = Objects.requireNonNull(resolver, "resolver");
    }

    @Override
    public void setCanonicalRelocationControlHandler(
            ZLinkInternalMeshNode.CanonicalRelocationControlHandler handler) {
        canonicalRelocationControlHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Void> sendCanonicalRelocationControl(
            RoutingId targetNodeRid, CanonicalRelocationPacket packet) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        var record = packet.record();
        if (!isOneWayCanonicalRelocationControl(record.getCommandCase())) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "expected a one-way canonical relocation control"));
        }
        if (targetNodeRid.equals(routingId)) {
            var handler = canonicalRelocationControlHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local canonical relocation handler is unavailable"));
            }
            try {
                return handler.handleRecord(
                        routingId, record, packet.payload(), packet.frozenField());
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        return port.sendMessages(requireStarted(), targetNodeRid, List.of(packet.message()));
    }

    @Override
    public CompletionStage<ServiceWireV1.ServiceRecord> requestCanonicalRelocationPrepare(
            RoutingId targetNodeRid,
            ServiceWireV1.RelocationPrepare prepare,
            Duration timeout,
            CompletableFuture<Void> admission,
            long targetNodeGeneration) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(prepare, "prepare");
        Objects.requireNonNull(timeout, "timeout");
        if (targetNodeRid.equals(routingId)) {
            var completion =
                    ZLinkServiceOperationRegistry.<ServiceWireV1.ServiceRecord>prepareOperation(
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
                                        handler.claimPrepare(routingId, 1L, prepare, null),
                                        "canonical relocation handler returned null");
                        if (admission != null) admission.complete(null);
                        physical.whenComplete(
                                (reply, failure) -> {
                                    if (failure != null) {
                                        terminal.accept(null, requestFailure(failure));
                                        return;
                                    }
                                    ServiceWireV1.ServiceRecord decoded;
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
        byte[] head =
                ZLinkServiceM6AWireCodec.encodeRecord(
                        ServiceWireV1.ServiceRecord.newBuilder()
                                .setRelocationPrepare(prepare)
                                .build());
        return requestDurable(
                targetNodeRid,
                () -> List.of(head),
                timeout,
                parts -> {
                    var ranges = ZLinkServiceM6AWireCodec.serviceMessages(parts);
                    var reply = ZLinkServiceM6AWireCodec.parseHead(ranges.head());
                    ZLinkServiceM6AWireCodec.validatePayload(
                            reply, ranges.payload().remaining(), ServiceWireValidator.NO_CONTEXT);
                    return canonicalPrepareReply(reply);
                },
                admission,
                targetNodeGeneration);
    }

    @Override
    public CompletionStage<Void> awaitPendingCanonicalPrepareReplies() {
        var snapshot = List.copyOf(pendingCanonicalPrepareReplies);
        if (snapshot.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        return CompletableFuture.allOf(snapshot.toArray(CompletableFuture[]::new));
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

    private volatile Function<ZLinkServiceM6BWireCodec.BoundSessionUnbound, CompletionStage<Void>>
            boundSessionUnboundHandler;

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
    public void setBoundSessionUnboundHandler(
            Function<ZLinkServiceM6BWireCodec.BoundSessionUnbound, CompletionStage<Void>> handler) {
        boundSessionUnboundHandler = Objects.requireNonNull(handler);
    }

    @Override
    public CompletionStage<Void> sendBoundSessionUnbound(
            ZLinkServiceM6BWireCodec.BoundSessionUnbound request) {
        var session = request.session();
        var key =
                new ZLinkBindingSubmissions.Binding(
                        session.sessionOwnerNodeRid(),
                        session.sessionRid(),
                        session.retiredBindingGeneration());
        if (session.sessionOwnerNodeRid().equals(routingId)) {
            return sessionSubmissions.submit(key, () -> acceptBoundSessionUnbound(request));
        }
        return sessionSubmissions.submit(
                key,
                current ->
                        sendApplication(
                                session.sessionOwnerNodeRid(),
                                List.of(statefulWire.encodeBoundSessionUnbound(request)),
                                current));
    }

    private CompletionStage<Void> acceptBoundSessionUnbound(
            ZLinkServiceM6BWireCodec.BoundSessionUnbound request) {
        var handler = boundSessionUnboundHandler;
        if (handler == null) return CompletableFuture.completedFuture(null);
        return handler.apply(request);
    }

    private void dispatchBoundSessionUnbound(ServiceWireV1.BoundSessionUnbound body) {
        var request = statefulWire.projectBoundSessionUnbound(body);
        acceptBoundSessionUnbound(request)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.FINE,
                                        () -> "Bound Session unbound handling failed",
                                        failure);
                            }
                        });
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
        if (session.sessionOwnerNodeRid().equals(routingId)) {
            var requestTerminal = new CompletableFuture<Void>();
            var key =
                    new ZLinkBindingSubmissions.Binding(
                            session.sessionOwnerNodeRid(),
                            session.sessionRid(),
                            session.retiredBindingGeneration());
            sessionSubmissions
                    .submit(
                            key,
                            () -> {
                                if (requestTerminal.isDone())
                                    return CompletableFuture.completedFuture(null);
                                if (!sessionFenceCurrent(
                                        session.sessionOwnerNodeRid(),
                                        session.sessionOwnerNodeGeneration(),
                                        session.sessionOwnerId(),
                                        session.sessionOwnerLeaseGeneration())) {
                                    unconfirmedSessionFence()
                                            .whenComplete(
                                                    (ignored, failure) ->
                                                            requestTerminal.completeExceptionally(
                                                                    failure));
                                    return CompletableFuture.completedFuture(null);
                                }
                                acceptBoundSessionClose(request, () -> !requestTerminal.isDone())
                                        .whenComplete(
                                                (ignored, failure) -> {
                                                    if (failure == null)
                                                        requestTerminal.complete(null);
                                                    else
                                                        requestTerminal.completeExceptionally(
                                                                failure);
                                                });
                                return CompletableFuture.completedFuture(null);
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) requestTerminal.completeExceptionally(failure);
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
        long started = System.nanoTime();
        var submitted = new CompletableFuture<List<byte[]>>();
        var key =
                new ZLinkBindingSubmissions.Binding(
                        session.sessionOwnerNodeRid(),
                        session.sessionRid(),
                        session.retiredBindingGeneration());
        sessionSubmissions
                .submit(
                        key,
                        current -> {
                            if (submitted.isDone()) return CompletableFuture.completedFuture(null);
                            var remaining = timeout.minusNanos(System.nanoTime() - started);
                            if (remaining.isNegative() || remaining.isZero()) {
                                return CompletableFuture.failedFuture(
                                        new TimeoutException("Session close deadline expired"));
                            }
                            var admitted = new CompletableFuture<Void>();
                            var closing =
                                    requestApplication(
                                            session.sessionOwnerNodeRid(),
                                            List.of(statefulWire.encodeBoundSessionClose(request)),
                                            remaining,
                                            admitted,
                                            current);
                            submitted.whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null)
                                            closing.toCompletableFuture().cancel(false);
                                    });
                            ZLinkCompletionBridge.forwardCancellation(
                                    submitted, closing.toCompletableFuture());
                            closing.whenComplete(
                                    (result, failure) -> {
                                        if (failure == null) {
                                            admitted.complete(null);
                                            submitted.complete(result);
                                        } else {
                                            admitted.completeExceptionally(failure);
                                            submitted.completeExceptionally(failure);
                                        }
                                    });
                            return admitted;
                        })
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) submitted.completeExceptionally(failure);
                        });
        var deadlineBoundSubmitted =
                ZLinkExecutionSubmission.orTimeout(
                        submitted, timeout.toNanos(), TimeUnit.NANOSECONDS);
        var terminal =
                deadlineBoundSubmitted.thenApply(
                        frames -> {
                            final ZLinkServiceM6AWireCodec.Reply reply;
                            try {
                                reply = statefulWire.decodeBoundSessionCloseReply(frames);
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
                                            != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE)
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

    private void dispatchBoundSessionClose(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.BoundSessionClose body) {
        var request = statefulWire.projectBoundSessionClose(body);
        acceptBoundSessionClose(request, () -> true)
                .whenComplete(
                        (ignored, failure) -> {
                            int[] result =
                                    failure == null
                                            ? new int[] {
                                                RequestResult.OK.value(),
                                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE
                                            }
                                            : relayedFailurePair(unwrapCompletionFailure(failure));
                            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                            port.reply(
                                    requireStarted(),
                                    inbound.source(),
                                    inbound.requestSequence(),
                                    List.of(
                                            ZLinkServiceM6AWireCodec.encodeGenericReply(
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
        if (sessionOwnerNodeRid.equals(routingId)) {
            var handler = boundSessionReplacedHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local bound Session replacement handler is unavailable"));
            }
            try {
                handler.handle(routingId, replacement);
                return CompletableFuture.completedFuture(null);
            } catch (RuntimeException failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        return port.send(
                requireStarted(),
                sessionOwnerNodeRid,
                List.of(statefulWire.encodeBoundSessionReplaced(replacement)));
    }

    @Override
    public ZLinkBindingSubmissions.Relay reserveSessionReply(
            RoutingId owner, RoutingId session, long generation) {
        return sessionSubmissions.reserveRelay(
                new ZLinkBindingSubmissions.Binding(owner, session, generation));
    }

    @Override
    public CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>
            requestRelocationReplyRelay(
                    RoutingId requesterNodeRid,
                    ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                    ZLinkServiceRelocationWireCodec.StoredReply reply,
                    Duration timeout,
                    CompletableFuture<Void> submitted) {
        return requestRelocationReplyRelay(
                requesterNodeRid, expectedSource, reply, timeout, submitted, () -> true);
    }

    @Override
    public CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>
            requestRelocationReplyRelay(
                    RoutingId requesterNodeRid,
                    ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                    ZLinkServiceRelocationWireCodec.StoredReply reply,
                    Duration timeout,
                    CompletableFuture<Void> submitted,
                    BooleanSupplier currentAttempt) {
        Objects.requireNonNull(expectedSource, "expectedSource");
        Objects.requireNonNull(currentAttempt, "currentAttempt");
        if (!expectedSource.nodeRid().equals(requesterNodeRid)) {
            var failure =
                    new IllegalArgumentException(
                            "command 33 destination differs from request source");
            if (submitted != null) submitted.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }
        var relay = reply.relay();
        if (requesterNodeRid.equals(routingId)) {
            if (!currentAttempt.getAsBoolean()) {
                var failure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                if (submitted != null) submitted.completeExceptionally(failure);
                return CompletableFuture.failedFuture(failure);
            }
            var stateLane = ((ZLinkJavaRawSpotNode) spotNode()).stateLane;
            CompletionStage<CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>>
                    accepted;
            if (stateLane.isOnLane()) {
                var inline =
                        new CompletableFuture<
                                CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck>>();
                if (submitted != null) {
                    ZLinkStateLane.publishOutsideLane(
                            inline,
                            (ignored, failure) -> {
                                if (failure == null) submitted.complete(null);
                                else submitted.completeExceptionally(unwrap(failure));
                            });
                }
                try {
                    inline.complete(acceptRelocationReply(routingId, null, reply));
                } catch (RuntimeException | Error failure) {
                    inline.completeExceptionally(failure);
                }
                accepted = inline;
            } else {
                accepted = stateLane.runAsync(() -> acceptRelocationReply(routingId, null, reply));
                if (submitted != null) {
                    accepted.whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) submitted.complete(null);
                                else submitted.completeExceptionally(unwrap(failure));
                            });
                }
            }
            var local = accepted.thenCompose(Function.identity());
            return local.thenApply(
                            ack -> {
                                if (ack == null) {
                                    throw new CompletionException(
                                            new TimeoutException(
                                                    "command 46 ACK was not received"));
                                }
                                validateReplyRelayAck(relay, expectedSource, ack);
                                return ack;
                            })
                    .exceptionallyCompose(
                            failure -> CompletableFuture.failedFuture(requestFailure(failure)));
        }
        ReplyRelayPendingKey key = ReplyRelayPendingKey.from(requesterNodeRid, relay);
        var pending = new ReplyRelayPending(relay, expectedSource);
        return port.inStateLane(
                () -> {
                    if (!currentAttempt.getAsBoolean()) {
                        var failure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                        if (submitted != null) submitted.completeExceptionally(failure);
                        return CompletableFuture
                                .<ZLinkServiceRelocationWireCodec.ReplyRelayAck>failedFuture(
                                        failure);
                    }
                    if (pendingReplyRelays.putIfAbsent(key, pending) != null) {
                        var failure =
                                new IllegalStateException(
                                        "command 33 pending fence already exists");
                        if (submitted != null) submitted.completeExceptionally(failure);
                        return CompletableFuture
                                .<ZLinkServiceRelocationWireCodec.ReplyRelayAck>failedFuture(
                                        failure);
                    }
                    try {
                        port.sendMessages(
                                        requireStarted(),
                                        requesterNodeRid,
                                        List.of(
                                                new ZLinkServiceRelocationWireCodec()
                                                        .encodeReplyRelayMessage(reply)))
                                .whenComplete(
                                        (ignored, failure) -> {
                                            if (failure == null) {
                                                if (submitted != null) submitted.complete(null);
                                                if (pendingReplyRelays.get(key) == pending) {
                                                    armReplyRelayTimeout(key, pending, timeout);
                                                }
                                                return;
                                            }
                                            if (submitted != null) {
                                                submitted.completeExceptionally(unwrap(failure));
                                            }
                                            if (pendingReplyRelays.remove(key, pending)) {
                                                pending.cancelTimeout();
                                                pending.completion.completeExceptionally(
                                                        unwrap(failure));
                                            }
                                        });
                    } catch (RuntimeException failure) {
                        if (submitted != null) submitted.completeExceptionally(failure);
                        if (pendingReplyRelays.remove(key, pending)) {
                            pending.cancelTimeout();
                            pending.completion.completeExceptionally(failure);
                        }
                    }
                    return pending.completion.exceptionallyCompose(
                            failure -> CompletableFuture.failedFuture(requestFailure(failure)));
                });
    }

    private void armReplyRelayTimeout(
            ReplyRelayPendingKey key, ReplyRelayPending pending, Duration timeout) {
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
        }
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
    public void setBoundSessionReplyHandler(Function<Runnable, CompletionStage<Void>> handler) {
        boundSessionReplyHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public void setBoundSessionSendHandler(ZLinkInternalMeshNode.BoundSessionSendHandler handler) {
        boundSessionSendHandler = Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> sealSessionRelocation(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command,
            Duration timeout) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        Objects.requireNonNull(command, "command");
        Objects.requireNonNull(timeout, "timeout");
        var session = command.session();
        if (!sessionOwnerNodeRid.equals(session.nodeRid())
                || !sessionFenceCurrent(
                        session.nodeRid(),
                        session.nodeGeneration(),
                        session.ownerId(),
                        session.ownerLeaseGeneration())) {
            return unconfirmedSessionFence();
        }
        var operation = new SessionSealOperation(command);
        operations.submitTerminal(
                operation.id(),
                timeout,
                terminal -> {
                    var submission = submitSessionSeal(command, operation);
                    submission.whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) terminal.accept(null, requestFailure(failure));
                            });
                    return submission;
                },
                ignored -> {},
                operation);
        return operation;
    }

    private CompletionStage<Void> submitSessionSeal(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command,
            SessionSealOperation operation) {
        var session = command.session();
        if (session.nodeRid().equals(routingId)) {
            operation.submitted = true;
            var result = new CompletableFuture<Void>();
            var key =
                    new ZLinkBindingSubmissions.Binding(
                            session.nodeRid(), session.sessionRid(), session.bindingGeneration());
            sessionSubmissions
                    .submit(
                            key,
                            () -> {
                                if (operation.isDone())
                                    return CompletableFuture.completedFuture(null);
                                if (!sessionFenceCurrent(
                                        session.nodeRid(),
                                        session.nodeGeneration(),
                                        session.ownerId(),
                                        session.ownerLeaseGeneration())) {
                                    unconfirmedSessionFence()
                                            .whenComplete(
                                                    (ignored, failure) ->
                                                            result.completeExceptionally(
                                                                    requestFailure(failure)));
                                    return CompletableFuture.completedFuture(null);
                                }
                                answerSessionRelocationSeal(routingId, command)
                                        .whenComplete(
                                                (ignored, failure) -> {
                                                    if (failure == null) result.complete(null);
                                                    else
                                                        result.completeExceptionally(
                                                                requestFailure(failure));
                                                });
                                return CompletableFuture.completedFuture(null);
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null)
                                    result.completeExceptionally(requestFailure(failure));
                            });
            return result;
        }
        var key =
                new ZLinkBindingSubmissions.Binding(
                        session.nodeRid(), session.sessionRid(), session.bindingGeneration());
        return sessionSubmissions.submit(
                key,
                current -> {
                    if (operation.isDone()) return CompletableFuture.completedFuture(null);
                    var frame = statefulWire.encodeSessionRelocationSeal(command);
                    operation.submitted = true;
                    return sendApplication(session.nodeRid(), List.of(frame), current);
                });
    }

    private static final class SessionSealOperation
            extends ZLinkServiceOperationRegistry.Operation<
                    ZLinkServiceM6BWireCodec.SessionRelocationSealed> {
        private static final byte[] DOMAIN =
                "session-relocation-seal".getBytes(StandardCharsets.UTF_8);
        private final ZLinkServiceM6BWireCodec.SessionRelocationSeal command;
        private volatile boolean submitted;

        SessionSealOperation(ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
            super(true, key(command.relocation(), command.actor().actor().actorId()));
            this.command = command;
        }

        static UUID key(ZLinkServiceM6BWireCodec.RelocationIdentity relocation, String actorId) {
            byte[] actor = actorId.getBytes(StandardCharsets.UTF_8);
            return UUID.nameUUIDFromBytes(
                    ByteBuffer.allocate(DOMAIN.length + 2 * Long.BYTES + actor.length)
                            .put(DOMAIN)
                            .putLong(relocation.high())
                            .putLong(relocation.low())
                            .put(actor)
                            .array());
        }
    }

    @Override
    public CompletionStage<Void> sendSessionRelocationRoute(
            RoutingId sessionOwnerNodeRid,
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
        Objects.requireNonNull(command, "command");
        if (sessionOwnerNodeRid.equals(routingId)) {
            var handler = sessionRelocationRouteHandler;
            if (handler == null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException(
                                "local Session relocation route handler is unavailable"));
            }
            return handler.handle(routingId, command);
        }
        return port.send(
                requireStarted(),
                sessionOwnerNodeRid,
                List.of(statefulWire.encodeSessionRelocationRoute(command)));
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> requestActorCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.ActorCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(intent, "intent");
        long operationHigh = intent.operationHigh();
        long operationLow = intent.operationLow();
        if (targetNodeRid.equals(routingId)) {
            long localGeneration = lifecycleGeneration();
            if (intent.targetNodeGeneration() != localGeneration
                    || actorCreateOperationHandler == null) {
                return CompletableFuture.failedFuture(
                        ZLinkRequestFailureMapping.receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "local Actor create handler or lifecycle is unavailable",
                                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                                Map.of()));
            }
            return actorCreateOperationHandler.create(
                    new ZLinkInternalMeshNode.ActorCreateRequest(
                            routingId, localGeneration, operationHigh, operationLow, intent));
        }
        long correlation = allocateCorrelation();
        var request =
                ZLinkServiceOperationRegistry
                        .<ZLinkInternalMeshNode.ActorCreateResponse>prepareOperation(
                                ZLinkServiceOperationIds.next());
        request.sentFor(application);
        return requestDurable(
                targetNodeRid,
                () -> {
                    if (localDescriptor == null || !intent.targetNodeRid().equals(targetNodeRid)) {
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
                                    intent.targetNodeRid(),
                                    intent.targetNodeGeneration(),
                                    intent.payload(),
                                    intent.deadlineUnixMs());
                    return List.of(statefulWire.encodeActorCreateHeader(command));
                },
                timeout,
                frames ->
                        decodeActorCreate(
                                correlation,
                                targetNodeRid,
                                frames.stream().map(Message::toByteArray).toList()),
                null,
                intent.targetNodeGeneration(),
                request);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> requestAcceptedActorCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.ActorCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application,
            ZLinkLocationRuntime.Creation creation) {
        if (creation == null || !targetNodeRid.equals(routingId))
            return requestActorCreate(targetNodeRid, intent, timeout, application);
        long localGeneration = lifecycleGeneration();
        if (intent.targetNodeGeneration() != localGeneration
                || actorCreateOperationHandler == null) {
            return CompletableFuture.failedFuture(
                    ZLinkRequestFailureMapping.receivedFailure(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "local Actor create handler or lifecycle is unavailable",
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                            Map.of()));
        }
        return actorCreateOperationHandler.create(
                new ZLinkInternalMeshNode.ActorCreateRequest(
                        routingId,
                        localGeneration,
                        intent.operationHigh(),
                        intent.operationLow(),
                        intent),
                creation,
                () -> (application != null && application.isEnded()) || creation.isEnded());
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.UserSpotCreateIntent intent,
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        return requestUserSpotCreate(
                targetNodeRid, intent, timeout, 0, allocateCorrelation(), application);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>
            requestAcceptedUserSpotCreate(
                    RoutingId targetNodeRid,
                    ZLinkInternalMeshNode.UserSpotCreateIntent intent,
                    Duration timeout,
                    ZLinkServiceOperationRegistry.Operation<?> application,
                    ZLinkLocationRuntime.Creation creation) {
        return requestAcceptedUserSpotCreate(
                targetNodeRid, intent, timeout, 0, allocateCorrelation(), application, creation);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>
            requestAcceptedUserSpotCreate(
                    RoutingId targetNodeRid,
                    ZLinkInternalMeshNode.UserSpotCreateIntent intent,
                    Duration timeout,
                    long operationHigh,
                    long operationLow,
                    ZLinkServiceOperationRegistry.Operation<?> application,
                    ZLinkLocationRuntime.Creation creation) {
        if (creation == null || !targetNodeRid.equals(routingId))
            return requestUserSpotCreate(
                    targetNodeRid, intent, timeout, operationHigh, operationLow, application);
        long localGeneration = lifecycleGeneration();
        if (intent.targetNodeGeneration() != localGeneration || userSpotOperationHandler == null) {
            return CompletableFuture.failedFuture(
                    ZLinkRequestFailureMapping.receivedFailure(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "local User Spot create handler or lifecycle is unavailable",
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                            Map.of()));
        }
        return userSpotOperationHandler.create(
                new ZLinkInternalMeshNode.UserSpotCreateRequest(
                        routingId, localGeneration, operationHigh, operationLow, intent),
                creation,
                () -> (application != null && application.isEnded()) || creation.isEnded());
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> requestUserSpotCreate(
            RoutingId targetNodeRid,
            ZLinkInternalMeshNode.UserSpotCreateIntent intent,
            Duration timeout,
            long operationHigh,
            long operationLow,
            ZLinkServiceOperationRegistry.Operation<?> application) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(intent, "intent");
        if (targetNodeRid.equals(routingId)) {
            long localGeneration = lifecycleGeneration();
            if (intent.targetNodeGeneration() != localGeneration
                    || userSpotOperationHandler == null) {
                return CompletableFuture.failedFuture(
                        ZLinkRequestFailureMapping.receivedFailure(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "local User Spot create handler or lifecycle is unavailable",
                                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                                Map.of()));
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
                    if (!intent.targetNodeRid().equals(targetNodeRid)) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException(
                                        "remote User Spot create target is not connected"));
                    }
                    ZLinkServiceOperationRegistry.Operation<
                                    ZLinkInternalMeshNode.UserSpotCreateResponse>
                            operation = operations.registerOnOwner(remainingTimeout);
                    operation.sentFor(application);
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
                                    intent.targetNodeRid(),
                                    intent.targetNodeGeneration(),
                                    intent.payload(),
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
                            admittedTimeout ->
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
                                            },
                                            operation),
                            intent.targetNodeGeneration());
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
            return ZLinkOneWayCalls.toRequestResult(submit);
        }
        if (current instanceof ZlinkRequestException requestFailure) {
            return requestFailure.getResult();
        }
        if (current instanceof ZlinkSubmitException submitFailure) {
            return ZLinkOneWayCalls.toRequestResult(submitFailure);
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
            Duration timeout,
            ZLinkServiceOperationRegistry.Operation<?> application) {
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
                    operation.sentFor(application);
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
                            admittedTimeout ->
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
                                            },
                                            operation),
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
                                    .ZLinkInstanceActivationRequest,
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
            ZLinkServiceM6BWireCodec.UserSpotCreateReply reply =
                    statefulWire.decodeUserSpotCreateReply(frames);
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot create correlation mismatch");
            }
            if (reply.terminalResult() != RequestResult.OK.value()
                    || reply.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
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
                            && reply.application() != null)) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot create reply was malformed");
            }
            List<Message> applicationReply;
            String applicationReplyContentType = null;
            var application = reply.application();
            if (application != null) {
                var multipart = ZLinkServiceM6AWireCodec.multipartDescriptor();
                if (multipart.getPacketName().equals(application.packetName())
                        && multipart.getContentType().equals(application.contentType())) {
                    applicationReply = decodeApplicationMessages(application);
                } else {
                    applicationReply = List.of(Message.from(application.payload()));
                    applicationReplyContentType = application.contentType();
                }
            } else {
                applicationReply = List.of();
            }
            ZLinkInternalMeshNode.UserSpotCreateResponse response =
                    new ZLinkInternalMeshNode.UserSpotCreateResponse(
                            reply.success().result(),
                            reply.success().spotId(),
                            reply.success().objectGeneration(),
                            applicationReply,
                            applicationReplyContentType);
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
            long correlation, RoutingId targetNodeRid, List<byte[]> frames) {
        try {
            var reply = statefulWire.decodeActorCreateReply(frames, meshName, targetNodeRid);
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "Actor create correlation mismatch");
            }
            return new ZLinkInternalMeshNode.ActorCreateResponse(
                    statefulWire.encodeCreationOperationTerminal(reply.terminal()));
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
            ZLinkServiceM6BWireCodec.UserSpotCloseReply reply =
                    statefulWire.decodeUserSpotCloseReply(frames);
            if (reply.correlation() != correlation) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                        "remote User Spot close correlation mismatch");
            }
            if (reply.terminalResult() != RequestResult.OK.value()
                    || reply.failureCode() != FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE) {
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
     * A target lifecycle that differs from the Close fence yields SpotMoving with a Conflict
     * terminal.
     */
    private static ZLinkFrameworkException userSpotCloseTargetMoved(
            long expectedGeneration, long currentGeneration) {
        return ZLinkRequestFailureMapping.userSpotFailure(
                RequestResult.CONFLICT.value(),
                FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                new IllegalStateException(
                        "User Spot close target lifecycle changed [expectedGeneration="
                                + expectedGeneration
                                + ", currentGeneration="
                                + currentGeneration
                                + "]"));
    }

    void submitBoundTerminal(
            ZLinkJavaRawSpotNode.ActorSessionBinding binding,
            ZLinkServiceM6BWireCodec.ActorMessage request,
            List<Message> parts,
            Throwable dispatchFailure,
            Runnable receipt,
            Consumer<Throwable> failure) {
        try {
            int[] pair = dispatchFailure == null ? null : relayedFailurePair(dispatchFailure);
            var frame =
                    ZLinkServiceM6AWireCodec.encodeBoundSessionReply(
                            request,
                            parts,
                            pair == null ? RequestResult.OK.value() : pair[0],
                            pair == null ? FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE : pair[1]);
            sessionSubmissions
                    .submit(
                            bindingKey(binding),
                            current -> {
                                var destination = binding.sessionOwnerNodeRid();
                                if (routingId.equals(destination)) {
                                    var encoded = ByteBuffer.wrap(frame);
                                    var payload = ZLinkRecordCodec.decode(encoded).payload();
                                    var record = ZLinkServiceM6AWireCodec.decodeRecord(encoded);
                                    if (!record.hasBoundSessionReply()) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException(
                                                        "encoded bound reply record is missing"));
                                    }
                                    // A local push releases its binding turn after enqueue.
                                    // Submit its reply to the same STREAM lane.
                                    return boundSessionReplyHandler.apply(
                                            () ->
                                                    acceptBoundSessionReply(
                                                            operations,
                                                            record.getBoundSessionReply(),
                                                            payload));
                                }
                                if (!sessionOwnerRouteReady(
                                        destination, binding.sessionOwnerNodeGeneration())) {
                                    return CompletableFuture.failedFuture(
                                            new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
                                }
                                return sendApplication(destination, List.of(frame), current);
                            })
                    .whenComplete(
                            (ignored, rejected) -> {
                                if (rejected == null) receipt.run();
                                else failure.accept(unwrap(rejected));
                            });
        } catch (RuntimeException rejected) {
            failure.accept(rejected);
        }
    }

    private static ZLinkBindingSubmissions.Binding bindingKey(
            ZLinkJavaRawSpotNode.ActorSessionBinding binding) {
        return new ZLinkBindingSubmissions.Binding(
                binding.sessionOwnerNodeRid(), binding.sessionRid(), binding.bindingGeneration());
    }

    CompletionStage<Void> sendBoundSession(
            ZLinkJavaRawSpotNode.ActorSessionBinding binding, List<Message> parts, int channel) {
        RoutingId sessionOwner = binding.sessionOwnerNodeRid();
        long sessionOwnerGeneration = binding.sessionOwnerNodeGeneration();
        boolean localSessionOwner = routingId.equals(sessionOwner);
        if (!localSessionOwner && !sessionOwnerRouteReady(sessionOwner, sessionOwnerGeneration)) {
            return CompletableFuture.failedFuture(
                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        }
        var command =
                ZLinkRouteMeshApplicationWire.boundSession(
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                binding.actor(), binding.targetNodeGeneration(),
                                binding.authorityOwnerGeneration(),
                                        binding.actorOwnerLeaseGeneration()),
                        binding.bindingGeneration(),
                        channel);
        if (localSessionOwner) {
            var local = localDescriptor;
            var handler = boundSessionSendHandler;
            if (local == null
                    || local.lifecycleGeneration() != sessionOwnerGeneration
                    || handler == null) {
                return CompletableFuture.failedFuture(
                        new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
            }
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
            var boundCommand =
                    ZLinkRouteMeshApplicationWire.boundSession(command.getBoundSessionSend());
            var sent = new CompletableFuture<Void>();
            Runnable dispatch =
                    () -> {
                        var current = localDescriptor;
                        var currentHandler = boundSessionSendHandler;
                        if (current == null
                                || current.lifecycleGeneration() != sessionOwnerGeneration
                                || currentHandler == null) {
                            sent.completeExceptionally(
                                    new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
                            return;
                        }
                        CompletionStage<Boolean> receiving;
                        try {
                            receiving =
                                    currentHandler.handle(
                                            sessionOwner,
                                            sessionOwnerGeneration,
                                            boundCommand,
                                            payload,
                                            false);
                        } catch (RuntimeException failure) {
                            sent.completeExceptionally(failure);
                            return;
                        }
                        receiving.whenComplete(
                                (accepted, failure) -> {
                                    if (failure != null)
                                        sent.completeExceptionally(unwrap(failure));
                                    else if (!accepted)
                                        sent.completeExceptionally(
                                                new ZlinkSubmitException(
                                                        SubmitResult.NOT_CONNECTED));
                                    else sent.complete(null);
                                });
                    };
            // 04-session/02-session-actor-binding §5: unreliable pushes do not wait in the
            // reliable bound-session submission queue; local channel order is preserved by
            // direct handoff to the session owner handler.
            if (channel >= 0) {
                dispatch.run();
                return sent;
            }
            sessionSubmissions
                    .submit(
                            bindingKey(binding),
                            () -> {
                                dispatch.run();
                                return CompletableFuture.completedFuture(null);
                            })
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) sent.completeExceptionally(unwrap(failure));
                            });
            return sent;
        }
        if (channel >= 0) {
            return sendApplication(
                    sessionOwner, ZLinkRouteMeshApplicationWire.bytes(command, parts));
        }
        var frames = ZLinkRouteMeshApplicationWire.bytes(command, parts);
        return sessionSubmissions.submit(
                bindingKey(binding), current -> sendApplication(sessionOwner, frames, current));
    }

    /**
     * A push to a remote Session owner and the relocation target's relay-ready check share this
     * route admission condition (relocation §4.3).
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
            var reply =
                    readApplicationReply(
                            correlation,
                            frames,
                            ServiceWireV1.MeshOperationKind
                                    .MESH_OPERATION_KIND_ACTOR_REQUEST_VALUE);
            header = ZLinkServiceM6AWireCodec.replyStatus(reply);
            if (header.terminalResult() == RequestResult.OK.value()) {
                return ZLinkServiceM6AWireCodec.decodeBorrowedReplyPayload(
                        reply, ZLinkServiceM6AWireCodec.serviceMessages(frames).payload());
            }
        } catch (RuntimeException failure) {
            throw ZLinkRequestFailureMapping.receivedFailure(
                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                    "Invalid Actor reply.",
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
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
                                        admittedTimeout ->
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
                                                        requestAdmission,
                                                        completion),
                                        0),
                        ZLinkBackendReceived::close,
                        completion)
                .whenComplete(
                        (accepted, failure) -> {
                            if (failure != null || !accepted) Message.closeAll(frames);
                        });
        return completion;
    }

    private static ServiceWireV1.Reply readApplicationReplyBytes(
            long correlation, List<byte[]> frames, int operationKind) {
        var reply =
                ZLinkServiceM6AWireCodec.readReply(
                        ZLinkServiceM6AWireCodec.serviceBytes(frames), operationKind, correlation);
        requireApplicationReplyPayload(reply);
        return reply;
    }

    private static List<Message> decodeApplicationReplyBytes(
            ServiceWireV1.Reply reply, ByteBuffer payload) {
        return ZLinkRouteMeshApplicationWire.parts(reply.getPayloadDescriptor(), payload);
    }

    private static ServiceWireV1.Reply readApplicationReply(
            long correlation, List<Message> frames, int operationKind) {
        var reply =
                ZLinkServiceM6AWireCodec.readReply(
                        ZLinkServiceM6AWireCodec.serviceMessages(frames),
                        operationKind,
                        correlation);
        requireApplicationReplyPayload(reply);
        return reply;
    }

    private static void requireApplicationReplyPayload(ServiceWireV1.Reply reply) {
        if ((reply.getTerminalResult()
                        == ServiceWireV1.RequestTerminalResult.REQUEST_TERMINAL_RESULT_OK)
                != reply.hasPayloadDescriptor()) {
            throw new IllegalArgumentException(
                    "application reply terminal and payload do not match");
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
            var reply =
                    readApplicationReply(
                            correlation,
                            frames,
                            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_NODE_REQUEST_VALUE);
            var header = ZLinkServiceM6AWireCodec.replyStatus(reply);
            List<Message> parts = List.of();
            if (header.terminalResult() == RequestResult.OK.value()) {
                var ranges = ZLinkServiceM6AWireCodec.serviceMessages(frames);
                Message owner = new Message();
                frames.getFirst().move(owner);
                try {
                    ByteBuffer payload =
                            owner.dataBuffer()
                                    .slice(
                                            ZLinkRecordCodec.PREFIX_BYTES
                                                    + ranges.head().remaining(),
                                            ranges.payload().remaining());
                    parts = ZLinkServiceM6AWireCodec.decodeReplyPayload(reply, payload, owner);
                } catch (RuntimeException | Error failure) {
                    owner.close();
                    throw failure;
                }
            }
            ZLinkBackendRequestResult terminal =
                    header.terminalResult() == RequestResult.OK.value()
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
    public CompletionStage<Void> awaitSentRequests() {
        return port.sentRequests.awaitAnswered();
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
                pendingReplyRelays
                        .values()
                        .forEach(
                                pending -> {
                                    pending.cancelTimeout();
                                    pending.completion.completeExceptionally(
                                            new IllegalStateException("MeshNode is closed"));
                                });
                pendingReplyRelays.clear();
                pendingCanonicalPrepareReplies.forEach(pending -> pending.complete(null));
                pendingCanonicalPrepareReplies.clear();
                sessionSubmissions.disconnect(
                        null, new IllegalStateException("MeshNode is closed"));
                knownPeerChannels.clear();
                port.inStateLane(
                        () -> {
                            if (topology != null) {
                                for (var peer : topology.disconnectAll()) {
                                    liveness.disconnect(
                                            peer.descriptor().nodeRoutingId(), peer.connectionId());
                                }
                            }
                            helloExchanges.clear();
                            List<Map.Entry<RoutingId, EndedAdmission>> clearedEnded =
                                    endedAdmissions.isEmpty()
                                            ? List.of()
                                            : List.copyOf(endedAdmissions.entrySet());
                            endedAdmissions.clear();
                            syncEndedAdmissionsOnLane();
                            var resolver = peerAuthorityResolver;
                            if (resolver != null) {
                                for (var entry : clearedEnded) {
                                    resolver.onEndedAdmissionRemoved(
                                            meshName,
                                            entry.getKey(),
                                            entry.getValue().lifecycleGeneration());
                                }
                            }
                            withdrawnAdmittedLifecycles.clear();
                            selectedRoutes = Map.of();
                            publishPeerObservation();
                            pendingRouteRemovals.clear();
                            return null;
                        });
                actorIngressOrder.close(new IllegalStateException("MeshNode is closed"));
                spotIngressOrder.close(new IllegalStateException("MeshNode is closed"));
                instanceSpotIngressOrder.close(
                        ZLinkFrameworkErrorOrigin.framework(
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "MeshNode is closed"));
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

    static final class LogicalCloseOperation {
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

    void markLogicalCloseForTest() {
        logicalClose.set(new LogicalCloseOperation());
    }

    void pumpTurnForTest(RouterSocket pumpSocket) {
        pumpTurn(pumpSocket);
    }

    void signalReceiveOwnerForTest() {
        port.signalReceiveOwner(router);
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
        receiveReadableEnabled = true;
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
            boolean waitingForPermit = pendingReceiveAcquire.get() != null;
            boolean desiredReadable = !waitingForPermit;
            if (receiveReadableEnabled != desiredReadable) {
                // Suppress POLLIN while waiting for a host permit so queued readable frames do not
                // spin the pump thread. Completions, outbound retries, route/connection events, and
                // management wake timers remain active.
                port.setReceiveReadableEnabled(pumpSocket, desiredReadable);
                receiveReadableEnabled = desiredReadable;
            }
            // Spec 05 §3: a receive pause ends only by reading, so the ROUTER is read until empty
            // even when nothing signals that it is readable.
            boolean endingPause = !waitingForPermit && liveness.isReceivePaused();
            boolean drainRetiredEnded = !waitingForPermit && retiredEndedAdmissionCount.get() != 0;
            boolean immediateRead = endingPause || drainRetiredEnded;
            long waitStartedAt = nanoTime.getAsLong();
            int ready =
                    port.waitForManagementReady(
                            pumpSocket,
                            immediateRead ? waitStartedAt : managementDeadlineNanos(waitStartedAt),
                            waitStartedAt);
            // The existing pump observes both snapshots before waking logical admission.
            if ((ready
                            & (ZLinkJavaSocketReceivePoller.ROUTE_CHANGED
                                    | ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED))
                    != 0) {
                observeTransportState(ready);
            }
            drainPeerCloseRequests();
            boolean readNow =
                    immediateRead || (!waitingForPermit && retiredEndedAdmissionCount.get() != 0);
            if (readNow
                    || (!waitingForPermit
                            && (ready & ZLinkJavaSocketReceivePoller.READABLE) != 0)) {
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

    boolean hasWithdrawnAdmittedLifecycleForTest(RoutingId peerRid) {
        return port.inStateLane(() -> withdrawnAdmittedLifecycles.containsKey(peerRid));
    }

    void drainIngressBatchForTest(RouterSocket pumpSocket) {
        if (pumpClaim == null) pumpClaim = () -> claimRecord(pumpSocket);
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
            boolean drained;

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

            @Override
            public Runnable get() {
                boolean waitingForPermit = pendingReceiveAcquire.get() != null;
                if (waitingForPermit) liveness.pauseAll(nanoTime.getAsLong());
                Runnable afterManagement = grant == null ? managePump(pumpManagement) : null;
                if (waitingForPermit) return afterManagement;
                try {
                    while (!exhausted()) {
                        if (budgetQueue != null && nextPermit == null) {
                            nextPermit =
                                    budgetQueue.reserveAvailable(
                                            ZLinkApplicationJobQueue.Origin.REMOTE);
                            if (nextPermit == null) {
                                break;
                            }
                        }
                        long receiveSeq = ++receiveStartSeq;
                        var record = pumpClaim.get();
                        if (record == null) {
                            clearRetiredEndedAdmissionsOnEmptyReceive(receiveSeq);
                            drained = true;
                            break;
                        }
                        long recordBytes = retainedBytes(record.inbound.received().parts());
                        if (nextPermit != null) {
                            nextPermit.setPayloadBytes(recordBytes);
                        }
                        records.add(record);
                        record.permit = nextPermit;
                        nextPermit = null;
                        receivedBytes = Math.addExact(receivedBytes, recordBytes);
                        count++;
                        // Dispatch creates fanout outside the lane, before the next native record.
                        if (record.command != CommandCase.COMMAND_NOT_SET
                                && record.command == CommandCase.LOGICAL_MULTICAST) break;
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
                records.clear();
            }
        }
        rotationReceivePeer = null;
        try (var rotation = new Rotation()) {
            rotation.nextPermit = grant;
            if (pendingReceiveAcquire.get() == null && logicalClose.get() == null)
                rotation.acquirePermit();
            Runnable afterManagement = port.inStateLane(rotation);
            runPumpManagement(afterManagement);
            rotation.dispatchClaimed();
            if (rotation.drained) liveness.resumeAllEmpty(nanoTime.getAsLong());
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

    /** A claimed inbound and its application reservation belong to the same rotation slot. */
    static final class ClaimedRecord {
        final ZLinkJavaRawServicePort.Inbound inbound;
        final ZLinkServiceTopologyRegistry.Peer currentSource;
        final long applicationSourceLifecycle;
        final CommandCase command;
        final ServiceWireV1.ServiceRecord wireRecord;
        final Runnable afterCommit;
        final RuntimeException claimFailure;
        ZLinkApplicationJobQueue.Permit permit;

        ClaimedRecord(
                ZLinkJavaRawServicePort.Inbound inbound,
                ZLinkServiceTopologyRegistry.Peer currentSource,
                long applicationSourceLifecycle,
                CommandCase command,
                ServiceWireV1.ServiceRecord wireRecord,
                Runnable afterCommit,
                RuntimeException claimFailure) {
            this.inbound = inbound;
            this.currentSource = currentSource;
            this.applicationSourceLifecycle = applicationSourceLifecycle;
            this.command = command;
            this.wireRecord = wireRecord;
            this.afterCommit = afterCommit;
            this.claimFailure = claimFailure;
        }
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

    ClaimedRecord claimRecord(ZLinkJavaRawServicePort.Inbound inbound) {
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
        CommandCase acceptedCommand = CommandCase.COMMAND_NOT_SET;
        ServiceWireV1.ServiceRecord wireRecord = null;
        ServiceWireValidator.ValidationError violation = null;
        try {
            var arrivedAt =
                    handler != null && inbound.requestSequence() != null
                            ? handler.prepareArrivalTime()
                            : null;
            RoutingId sourceRid = inbound.source();
            long generation = inbound.routeGeneration();
            try {
                var ranges = inbound.ranges();
                wireRecord = ZLinkServiceM6AWireCodec.parseHead(ranges.head());
                violation =
                        ZLinkServiceM6AWireCodec.recordViolation(
                                wireRecord,
                                ranges.payload().remaining(),
                                ServiceWireValidator.NO_CONTEXT);
                var receivedTransfer =
                        inbound.requestSequence() == null
                                ? CommandTransfer.SEND
                                : CommandTransfer.REQUEST;
                if (receivedTransfer == ingressTransfer(wireRecord)
                        && (violation == null
                                || wireRecord.hasHello()
                                || wireRecord.hasAdmit()
                                || wireRecord.hasUpdate())) {
                    acceptedCommand = wireRecord.getCommandCase();
                }
            } catch (IllegalArgumentException invalid) {
                // Only a parsed record can supply correlation for a protocol error reply.
            }
            if (topology != null) {
                var peer = topology.peerOrNullFromOwner(sourceRid);
                if (peer != null && Long.parseUnsignedLong(peer.connectionId(), 16) == generation)
                    currentSource = peer;
            }
            if (acceptedCommand == CommandCase.COMMAND_NOT_SET) {
                if (currentSource != null) {
                    rejectProtocolRecord(inbound, protocolSurface(wireRecord), wireRecord);
                } else if (wireRecord == null && !isRouterProbe(inbound)) {
                    observeProtocolError(inbound);
                }
            }
            Runnable afterCommit = null;
            if (acceptedCommand != CommandCase.COMMAND_NOT_SET) {
                CommandCase command = acceptedCommand;
                if (isApplicationWireCommand(command)) {
                    if (currentSource != null) {
                        applicationSourceLifecycle =
                                currentSource.descriptor().lifecycleGeneration();
                    } else {
                        var ended = endedAdmissions.get(sourceRid);
                        if (ended != null && ended.routeGeneration() == generation)
                            applicationSourceLifecycle = ended.lifecycleGeneration();
                    }
                    if (applicationSourceLifecycle == 0)
                        acceptedCommand = CommandCase.COMMAND_NOT_SET;
                } else if (currentSource == null
                        && command != CommandCase.HELLO
                        && command != CommandCase.ADMIT
                        && command != CommandCase.REJECT) {
                    acceptedCommand = CommandCase.COMMAND_NOT_SET;
                }
                if (acceptedCommand != CommandCase.COMMAND_NOT_SET) {
                    if (violation == null
                            && currentSource != null
                            && currentSource.liveness() != null)
                        recordRotationReceive(currentSource, generation);
                    if (command == CommandCase.HELLO
                            || command == CommandCase.ADMIT
                            || command == CommandCase.UPDATE
                            || command == CommandCase.REJECT) {
                        afterCommit = dispatchAdmission(inbound, command, wireRecord, violation);
                    } else if (command == CommandCase.RELOCATION_PREPARE && handler != null) {
                        CompletableFuture<Void> replySubmitted =
                                inbound.requestSequence() == null
                                        ? null
                                        : new CompletableFuture<>();
                        if (replySubmitted != null) {
                            pendingCanonicalPrepareReplies.add(replySubmitted);
                        }
                        CompletionStage<ServiceWireV1.ServiceRecord> claimed;
                        try {
                            claimed =
                                    handler.claimPrepare(
                                            sourceRid,
                                            1L,
                                            wireRecord.getRelocationPrepare(),
                                            arrivedAt);
                        } catch (RuntimeException failure) {
                            if (replySubmitted != null) {
                                pendingCanonicalPrepareReplies.remove(replySubmitted);
                                replySubmitted.complete(null);
                            }
                            throw failure;
                        }
                        afterCommit =
                                () -> replyToCanonicalPrepare(inbound, claimed, replySubmitted);
                    }
                }
            }
            return new ClaimedRecord(
                    inbound,
                    currentSource,
                    applicationSourceLifecycle,
                    acceptedCommand,
                    wireRecord,
                    afterCommit,
                    null);
        } catch (RuntimeException failure) {
            return new ClaimedRecord(
                    inbound,
                    currentSource,
                    applicationSourceLifecycle,
                    acceptedCommand,
                    wireRecord,
                    null,
                    failure);
        } catch (Error failure) {
            inbound.close();
            throw failure;
        }
    }

    /**
     * A ROUTER with {@code probe(true)} sends one empty part first on each new connection, so that
     * the peer learns the route before {@code HELLO} arrives. It carries no service record.
     */
    private static boolean isRouterProbe(ZLinkJavaRawServicePort.Inbound inbound) {
        if (inbound.requestSequence() != null) return false;
        var parts = inbound.received().parts();
        return parts.size() == 1 && parts.getFirst().size() == 0;
    }

    static CommandTransfer ingressTransfer(ServiceWireV1.ServiceRecord record) {
        var transfer = ZLinkServiceM6AWireCodec.commandTransfer(record.getCommandCase());
        if (transfer != CommandTransfer.OPERATION_KIND) {
            return transfer;
        }
        return record.getInstanceSpot().getOperationKind()
                        == ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
                ? CommandTransfer.REQUEST
                : CommandTransfer.SEND;
    }

    private static final Set<CommandCase> APPLICATION_WIRE_COMMANDS =
            ServiceWireValidator.COMMANDS.stream()
                    .filter(command -> "application".equals(command.layer()))
                    .map(command -> CommandCase.forNumber(command.id()))
                    .collect(Collectors.toUnmodifiableSet());

    private static boolean isApplicationWireCommand(CommandCase command) {
        return APPLICATION_WIRE_COMMANDS.contains(command);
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
            CommandCase command = record.command;
            if (command == CommandCase.COMMAND_NOT_SET) {
                if (record.claimFailure != null) throw record.claimFailure;
                return;
            }
            var wireRecord = record.wireRecord;
            String channelName = null;
            ServiceWireV1.MetadataFrame metadataFrame =
                    ServiceWireV1.MetadataFrame.getDefaultInstance();
            ServiceWireV1.PayloadDescriptor payloadDescriptor = null;
            switch (wireRecord.getCommandCase()) {
                case NODE_SEND -> {
                    kind = RecordKind.NODE_SEND;
                    metadataFrame = wireRecord.getNodeSend().getMetadata();
                    payloadDescriptor = wireRecord.getNodeSend().getPayloadDescriptor();
                }
                case NODE_REQUEST -> {
                    kind = RecordKind.NODE_REQUEST;
                    correlation = wireRecord.getNodeRequest().getCorrelation();
                    metadataFrame = wireRecord.getNodeRequest().getMetadata();
                    payloadDescriptor = wireRecord.getNodeRequest().getPayloadDescriptor();
                }
                case CHANNEL_SEND -> {
                    kind = RecordKind.CHANNEL_SEND;
                    channelName = wireRecord.getChannelSend().getChannelName();
                    payloadDescriptor = wireRecord.getChannelSend().getPayloadDescriptor();
                }
                case CHANNEL_REQUEST -> {
                    kind = RecordKind.CHANNEL_REQUEST;
                    channelName = wireRecord.getChannelRequest().getChannelName();
                    correlation = wireRecord.getChannelRequest().getCorrelation();
                    payloadDescriptor = wireRecord.getChannelRequest().getPayloadDescriptor();
                }
                default -> {}
            }
            if (record.claimFailure != null) {
                if (wireRecord.hasSpotRequest())
                    correlation = wireRecord.getSpotRequest().getCorrelation();
                if (wireRecord.hasActorRequest())
                    correlation = wireRecord.getActorRequest().getCorrelation();
                throw record.claimFailure;
            }
            if (command == CommandCase.HELLO
                    || command == CommandCase.ADMIT
                    || command == CommandCase.UPDATE
                    || command == CommandCase.REJECT) {
                record.afterCommit.run();
                return;
            }
            if (command == CommandCase.LIVENESS_PROBE || command == CommandCase.LIVENESS_ACK) {
                dispatchLiveness(inbound, record.wireRecord);
                return;
            }
            if (command == CommandCase.MESSAGE_FOLLOW) {
                dispatchMessageFollow(inbound, record.wireRecord.getMessageFollow());
                return;
            }
            if (command == CommandCase.ACTOR_LEFT) {
                dispatchActorLeft(
                        inbound,
                        record.currentSource.descriptor().lifecycleGeneration(),
                        record.wireRecord.getActorLeft());
                return;
            }
            if (command == CommandCase.RELOCATION_PREPARE
                    || isOneWayCanonicalRelocationControl(command)) {
                if (record.afterCommit != null) {
                    record.afterCommit.run();
                } else if (canonicalRelocationControlHandler != null
                        && command != CommandCase.RELOCATION_PREPARE) {
                    canonicalRelocationControlHandler.handleRecord(
                            inbound.source(),
                            wireRecord,
                            ZLinkServiceM6AWireCodec.hasPayloadDescriptor(wireRecord)
                                    ? inbound.payloadBytes()
                                    : null,
                            wireRecord.hasRelocationData()
                                    ? ZLinkServiceM6AWireCodec.relocationFrozenField(
                                            inbound.ranges().head())
                                    : ByteString.EMPTY);
                }
                return;
            }
            if (command == CommandCase.REPLY_RELAY) {
                dispatchRelocationReplyRelay(record);
                return;
            }
            if (command == CommandCase.REPLY_RELAY_ACK) {
                dispatchRelocationReplyRelayAck(record);
                return;
            }
            if (command == CommandCase.SESSION_RELOCATION_ROUTE) {
                dispatchSessionRelocationRoute(
                        inbound, record.wireRecord.getSessionRelocationRoute());
                return;
            }
            if (command == CommandCase.SESSION_RELOCATION_SEAL) {
                dispatchSessionRelocationSeal(
                        inbound.source(), wireRecord.getSessionRelocationSeal());
                return;
            }
            if (command == CommandCase.SESSION_RELOCATION_SEALED) {
                acceptSessionRelocationSealed(
                        inbound.source(),
                        statefulWire.projectSessionRelocationSealed(
                                wireRecord.getSessionRelocationSealed()));
                return;
            }
            if (command == CommandCase.BOUND_SESSION_CLOSE) {
                dispatchBoundSessionClose(inbound, record.wireRecord.getBoundSessionClose());
                return;
            }
            if (command == CommandCase.BOUND_SESSION_UNBOUND) {
                dispatchBoundSessionUnbound(record.wireRecord.getBoundSessionUnbound());
                return;
            }
            if (command == CommandCase.BOUND_SESSION_REPLACED) {
                dispatchBoundSessionReplaced(inbound, record.wireRecord.getBoundSessionReplaced());
                return;
            }
            if (command == CommandCase.SPOT_SEND || command == CommandCase.SPOT_REQUEST) {
                handedOff = dispatchSpot(inbound, wireRecord, sourceLifecycle);
                return;
            }
            if (command == CommandCase.LOGICAL_MULTICAST) {
                dispatchLogicalMulticast(inbound, wireRecord.getLogicalMulticast());
                return;
            }
            if (command == CommandCase.ACTOR_SEND || command == CommandCase.ACTOR_REQUEST) {
                handedOff = dispatchActor(inbound, wireRecord, sourceLifecycle);
                return;
            }
            if (command == CommandCase.ACTOR_DESTROY) {
                dispatchActorDestroy(inbound, record.wireRecord.getActorDestroy());
                return;
            }
            if (command == CommandCase.ACTOR_JOIN) {
                dispatchCanonicalActorJoin(inbound, record.wireRecord.getActorJoin());
                return;
            }
            if (command == CommandCase.INSTANCE_SPOT
                    || command == CommandCase.INSTANCE_SPOT_FOLLOW) {
                dispatchInstanceSpot(inbound, wireRecord, sourceLifecycle);
                return;
            }
            if (command == CommandCase.USER_SPOT_CREATE) {
                dispatchUserSpotCreate(inbound, record.wireRecord.getUserSpotCreate());
                return;
            }
            if (command == CommandCase.USER_SPOT_CLOSE) {
                dispatchUserSpotClose(inbound, record.wireRecord.getUserSpotClose());
                return;
            }
            if (command == CommandCase.ACTOR_CREATE) {
                dispatchActorCreate(inbound, record.wireRecord.getActorCreate());
                return;
            }
            if (command == CommandCase.BOUND_SESSION_BIND) {
                dispatchBoundSessionBind(inbound, record.wireRecord.getBoundSessionBind());
                return;
            }
            if (command == CommandCase.BOUND_SESSION_REPLY) {
                dispatchBoundSessionReply(inbound, wireRecord.getBoundSessionReply());
                handedOff = true;
                return;
            }
            if (command == CommandCase.BOUND_SESSION_SEND) {
                handedOff =
                        dispatchBoundSessionSend(
                                inbound, wireRecord.getBoundSessionSend(), sourceLifecycle);
                return;
            }
            if (kind == null) return;
            ZLinkFrameworkMultipartView messages;
            try {
                messages =
                        ZLinkRouteMeshApplicationWire.parts(
                                payloadDescriptor, inbound.payloadBuffer());
            } catch (RuntimeException invalid) {
                rejectProtocolRecord(inbound, channelName == null ? "node" : "channel", wireRecord);
                return;
            }
            MetadataFrame metadata =
                    channelName == null
                            ? metadataFrame
                            : ZLinkRouteMeshApplicationWire.channelMetadata(messages);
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
                                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                                    requestCorrelation, replyParts));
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
                            inbound::close,
                            metadata);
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
                    record.wireRecord,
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
            ServiceWireV1.ServiceRecord record,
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
                            : "node",
                    record);
        } else if (correlation != null
                && inbound.requestSequence() != null
                && (replied == null || replied.compareAndSet(false, true))) {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            int[] terminal = ZLinkRequestFailureMapping.outgoing(failure);
            byte[] head =
                    ZLinkServiceM6AWireCodec.encodeGenericReply(
                            correlation, terminal[0], terminal[1]);
            port.reply(
                    requireStarted(), inbound.source(), inbound.requestSequence(), List.of(head));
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
                    case FRAMEWORK_ERROR_CODE_HANDLER_NOT_FOUND_VALUE,
                            FRAMEWORK_ERROR_CODE_ROUTE_HANDLER_NOT_FOUND_VALUE,
                            FRAMEWORK_ERROR_CODE_ACTOR_DISPATCH_HANDLER_NOT_FOUND_VALUE ->
                            "no_handler";
                    case FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE,
                            FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE ->
                            "decode_error";
                    case FRAMEWORK_ERROR_CODE_ACTOR_TYPE_MISMATCH_VALUE,
                            FRAMEWORK_ERROR_CODE_SPOT_TYPE_MISMATCH_VALUE ->
                            context == OneWayFailureContext.INSTANCE_ACTIVATION
                                    ? "stale_target"
                                    : null;
                    case FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE,
                            FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND_VALUE,
                            FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE,
                            FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                            FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                            FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE ->
                            "stale_target";
                    case FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE ->
                            context == OneWayFailureContext.INSTANCE_ACTIVATION
                                    ? "no_handler"
                                    : "stale_target";
                    case FRAMEWORK_ERROR_CODE_WORKER_QUEUE_FULL_VALUE -> "backpressure";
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
            ZLinkJavaRawServicePort.Inbound inbound,
            String surface,
            ServiceWireV1.ServiceRecord record) {
        if (record == null) {
            observeProtocolError(inbound);
            messageMetrics.dropped(
                    surface, ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED.traceName());
            return;
        }
        long correlation =
                switch (record.getCommandCase()) {
                    case NODE_REQUEST -> record.getNodeRequest().getCorrelation();
                    case CHANNEL_REQUEST -> record.getChannelRequest().getCorrelation();
                    case SPOT_REQUEST -> record.getSpotRequest().getCorrelation();
                    case ACTOR_REQUEST -> record.getActorRequest().getCorrelation();
                    case ACTOR_JOIN -> record.getActorJoin().getCorrelation();
                    case BOUND_SESSION_BIND -> record.getBoundSessionBind().getCorrelation();
                    case BOUND_SESSION_CLOSE -> record.getBoundSessionClose().getCorrelation();
                    case USER_SPOT_CREATE -> record.getUserSpotCreate().getCorrelation();
                    case USER_SPOT_CLOSE -> record.getUserSpotClose().getCorrelation();
                    case ACTOR_CREATE -> record.getActorCreate().getCorrelation();
                    case INSTANCE_SPOT ->
                            record.getInstanceSpot().getReplyRoute().getReplyRouteId();
                    default -> 0;
                };
        if (record.hasSessionRelocationSeal()) {
            var reporter = dispatchErrorReporter;
            if (reporter != null) {
                reporter.report(
                        ZLinkDispatchErrorSurface.STREAM_SESSION,
                        ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReason.INVALID_FRAME,
                        ZLinkDispatchErrorAction.DROP,
                        null,
                        null,
                        null,
                        null,
                        null,
                        inbound.source(),
                        null,
                        null);
            }
        }
        observeProtocolError(inbound);
        if (inbound.requestSequence() != null && correlation > 0) {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            port.reply(
                    requireStarted(),
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(
                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                    correlation,
                                    RequestResult.PROTOCOL_ERROR.value(),
                                    FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE)));
        } else if (inbound.requestSequence() != null
                || correlation != 0
                || ingressTransfer(record) != CommandTransfer.REQUEST) {
            messageMetrics.dropped(
                    surface, ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED.traceName());
        }
    }

    private static String protocolSurface(ServiceWireV1.ServiceRecord record) {
        if (record == null) return "node";
        return switch (record.getCommandCase()) {
            case CHANNEL_SEND, CHANNEL_REQUEST -> "channel";
            case SPOT_SEND, SPOT_REQUEST, USER_SPOT_CREATE, USER_SPOT_CLOSE -> "spot";
            case ACTOR_SEND,
                    ACTOR_REQUEST,
                    ACTOR_CREATE,
                    ACTOR_JOIN,
                    ACTOR_DESTROY,
                    BOUND_SESSION_BIND,
                    BOUND_SESSION_CLOSE ->
                    "actor";
            case INSTANCE_SPOT, INSTANCE_SPOT_FOLLOW -> "instance_spot";
            case BOUND_SESSION_SEND -> ZLinkDispatchErrorSurface.STREAM_SESSION.traceName();
            default -> "node";
        };
    }

    private void observeProtocolError(ZLinkJavaRawServicePort.Inbound inbound) {
        ZLinkTelemetryOwner.logParameters(
                telemetryHost,
                LOGGER,
                Level.WARNING,
                "ProtocolError: rejected service record from {0}",
                inbound.source());
    }

    private void replyToCanonicalPrepare(
            ZLinkJavaRawServicePort.Inbound inbound,
            CompletionStage<ServiceWireV1.ServiceRecord> completion,
            CompletableFuture<Void> replySubmitted) {
        var sequence = inbound.requestSequence();
        if (sequence == null) return;
        var source = inbound.source();
        completion.whenComplete(
                (reply, failure) -> {
                    try {
                        if (failure != null) return;
                        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                        port.reply(
                                requireStarted(),
                                source,
                                sequence,
                                List.of(
                                        ZLinkServiceM6AWireCodec.encodeRecord(
                                                canonicalPrepareReply(reply))));
                    } catch (RuntimeException rejected) {
                    } finally {
                        if (replySubmitted != null) {
                            pendingCanonicalPrepareReplies.remove(replySubmitted);
                            replySubmitted.complete(null);
                        }
                    }
                });
    }

    private void dispatchActorDestroy(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.ActorDestroy body) {
        var handler = actorDestroyHandler;
        if (handler == null) {
            return;
        }
        var actor = ZLinkServiceM6BWireCodec.projectActorRoute(body.getActor());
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

    private void dispatchActorLeft(
            ZLinkJavaRawServicePort.Inbound inbound,
            long senderGeneration,
            ServiceWireV1.ActorLeft body) {
        var left = statefulWire.projectActorLeft(body);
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

    private void dispatchMessageFollow(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.MessageFollow body) {
        var notice = new ZLinkServiceMessageFollowWireCodec().project(body);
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
        var relocationWire = new ZLinkServiceRelocationWireCodec();
        var reply =
                relocationWire.projectReplyRelay(
                        record.wireRecord.getReplyRelay(),
                        record.wireRecord.getReplyRelay().hasPayloadDescriptor()
                                ? inbound.payloadBytes()
                                : null);
        acceptRelocationReply(inbound.source(), record.currentSource, reply)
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
            ZLinkServiceRelocationWireCodec.StoredReply reply) {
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
    void registerSpotRelocationReply(
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<?> sourceOperation,
            long correlation,
            RoutingId targetNodeRid,
            String targetSpotId,
            Function<ZLinkBackendReceived, ?> replyDecoder) {
        var operation = (ZLinkServiceOperationRegistry.Operation<Object>) sourceOperation;
        registerRelocationReply(
                operationOwner,
                operation,
                correlation,
                reply -> {
                    var received =
                            new ZLinkBackendReceived(
                                    backendResult(reply.relay().terminalResult()),
                                    reply.relay().failureCode(),
                                    Optional.of(targetNodeRid),
                                    Optional.of(targetSpotId),
                                    Optional.of(correlation),
                                    reply.parts());
                    return replyDecoder.apply(received);
                });
    }

    <T> void registerActorRelocationReply(
            ZLinkServiceOperationRegistry.Operation<T> operation,
            long replyRoute,
            Function<List<Message>, T> decode,
            Function<Throwable, Throwable> mapFailure) {
        registerActorRelocationReply(operations, operation, replyRoute, decode, mapFailure);
    }

    <T> void registerActorRelocationReply(
            ZLinkServiceOperationRegistry operationOwner,
            ZLinkServiceOperationRegistry.Operation<T> operation,
            long replyRoute,
            Function<List<Message>, T> decode,
            Function<Throwable, Throwable> mapFailure) {
        registerRelocationReply(
                operationOwner,
                operation,
                replyRoute,
                reply -> {
                    try {
                        if (reply.relay().terminalResult() != RequestResult.OK.value()) {
                            throw actorReplyFailure(
                                    reply.relay().terminalResult(), reply.relay().failureCode());
                        }
                        return decode.apply(reply.parts());
                    } catch (RuntimeException failure) {
                        var mapped = mapFailure.apply(failure);
                        if (mapped instanceof RuntimeException runtime) throw runtime;
                        throw new CompletionException(mapped);
                    }
                });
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
        var ack =
                new ZLinkServiceRelocationWireCodec()
                        .projectReplyRelayAck(record.wireRecord.getReplyRelayAck());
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
            pending.completion.complete(ack);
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

    private void dispatchSessionRelocationRoute(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.SessionRelocationRoute body) {
        var handler = sessionRelocationRouteHandler;
        if (handler == null) return;
        var command = statefulWire.projectSessionRelocationRoute(body);
        CompletionStage<Void> completion;
        try {
            completion =
                    Objects.requireNonNull(
                            handler.handle(inbound.source(), command),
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

    private void dispatchSessionRelocationSeal(
            RoutingId source, ServiceWireV1.SessionRelocationSeal body) {
        answerSessionRelocationSeal(source, statefulWire.projectSessionRelocationSeal(body))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () -> "session-seal-handler-failed source=" + source,
                                        unwrap(failure));
                            }
                        });
    }

    private CompletionStage<Void> answerSessionRelocationSeal(
            RoutingId source, ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        var handler = sessionRelocationSealHandler;
        if (handler == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Session relocation seal handler is unavailable"));
        }
        CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> result;
        try {
            result =
                    Objects.requireNonNull(
                            handler.handle(routingId, source, command), "Session seal result");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return result.thenCompose(
                ack -> {
                    if (ack == null) {
                        return CompletableFuture.completedFuture(null);
                    }
                    if (source.equals(routingId)) {
                        acceptSessionRelocationSealed(routingId, ack);
                        return CompletableFuture.completedFuture(null);
                    }
                    return sendApplication(
                            source, List.of(statefulWire.encodeSessionRelocationSealed(ack)));
                });
    }

    private void acceptSessionRelocationSealed(
            RoutingId source, ZLinkServiceM6BWireCodec.SessionRelocationSealed sealed) {
        var key = SessionSealOperation.key(sealed.relocation(), sealed.actor().actor().actorId());
        operations.completeMatching(
                key,
                sealed,
                pending ->
                        pending instanceof SessionSealOperation operation
                                && operation.submitted
                                && source.equals(operation.command.session().nodeRid())
                                && sealed.echoes(operation.command));
    }

    private boolean dispatchSpot(
            ZLinkJavaRawServicePort.Inbound inbound,
            ServiceWireV1.ServiceRecord record,
            long sourceLifecycle) {
        var header = ZLinkRouteMeshApplicationWire.spot(record);
        var descriptor =
                record.hasSpotRequest()
                        ? record.getSpotRequest().getPayloadDescriptor()
                        : record.getSpotSend().getPayloadDescriptor();
        var payload =
                ZLinkRouteMeshApplicationWire.application(descriptor, inbound.payloadBuffer());
        ZLinkFrameworkMultipartView messages;
        try {
            messages = ZLinkRouteMeshApplicationWire.parts(descriptor, inbound.payloadBuffer());
        } catch (IllegalArgumentException invalidPayload) {
            replySpotFailure(
                    inbound,
                    header,
                    RequestResult.PROTOCOL_ERROR.value(),
                    FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE);
            return false;
        }
        if (!header.target().targetNodeRid().equals(routingId)
                || localDescriptor == null
                || header.target().targetNodeGeneration()
                        != localDescriptor.lifecycleGeneration()) {
            messages.close();
            replySpotFailure(
                    inbound,
                    header,
                    RequestResult.NOT_FOUND.value(),
                    FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE);
            return false;
        }
        ZLinkApplicationJobContext.QueuedOwnership applicationJob =
                ZLinkApplicationJobContext.transferToQueuedJob();
        var authority = readAcceptedAuthorities(inbound.source(), sourceLifecycle);
        var place = spotIngressOrder.arrive(header.target().spotId(), false, authority);
        long waitDeadline = limitWait(place, authority, header.request(), messages);
        boolean checkDeadline = place != null && header.request();
        try {
            var acceptance = place == null ? authority : place.accepted();
            var dispatched =
                    acceptance.whenCompleteAsync(
                            (authorities, failure) -> {
                                try (ZLinkApplicationJobContext.Scope ignored =
                                        ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                                    Throwable refusal =
                                            failure == null
                                                            && checkDeadline
                                                            && waitExpired(waitDeadline)
                                                    ? waitDeadlineExceeded()
                                                    : failure;
                                    if (refusal != null || authorities.isEmpty()) {
                                        int[] pair =
                                                refusal == null
                                                        ? SOURCE_OWNER_UNAVAILABLE
                                                        : ZLinkRequestFailureMapping.outgoing(
                                                                refusal);
                                        messages.close();
                                        if (refusal != null)
                                            reportReadFailure(
                                                    ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                                    header.request(),
                                                    payload.packetName(),
                                                    header.target().spotId(),
                                                    null,
                                                    inbound.source(),
                                                    header.correlation(),
                                                    pair[1],
                                                    unwrap(refusal));
                                        replySpotFailure(inbound, header, pair[0], pair[1]);
                                        inbound.close();
                                        return;
                                    }
                                    AcceptedAuthorities acceptedAuthorities =
                                            authorities.orElseThrow();
                                    String contentType;
                                    MetadataFrame metadata;
                                    try {
                                        contentType = applicationContentType(messages);
                                        metadata =
                                                ZLinkRouteMeshApplicationWire.channelMetadata(
                                                        messages);
                                    } catch (RuntimeException invalidPayload) {
                                        messages.close();
                                        replySpotFailure(
                                                inbound,
                                                header,
                                                RequestResult.PROTOCOL_ERROR.value(),
                                                FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE);
                                        inbound.close();
                                        return;
                                    }
                                    ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
                                    int acceptedRecordSizeHint =
                                            (int)
                                                    Math.min(
                                                            Integer.MAX_VALUE,
                                                            applicationPayloadBytes(messages)
                                                                    + metadata.getSerializedSize()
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
                                                                                    payload),
                                                            acceptedRecordSizeHint,
                                                            messages,
                                                            contentType,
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
                                                                            ZLinkServiceM6AWireCodec
                                                                                    .encodeGenericReply(
                                                                                            header
                                                                                                    .correlation(),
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
                                                                // pair instead of a fixed
                                                                // 102+1 (spec
                                                                // 32-framework-error-model:83-92).
                                                                int[] pair =
                                                                        relayedFailurePair(
                                                                                relayFailure);
                                                                replySpotFailure(
                                                                        inbound, header, pair[0],
                                                                        pair[1]);
                                                            },
                                                            inbound::close);
                                    if (!accepted) {
                                        messages.close();
                                        replySpotFailure(
                                                inbound,
                                                header,
                                                RequestResult.NOT_FOUND.value(),
                                                FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE);
                                        inbound.close();
                                    }
                                }
                            },
                            spotIngressOrder.leaving(place, applicationDispatch));
            dispatched.whenComplete(
                    (ignored, failure) -> {
                        try {
                            if (failure != null) {
                                messages.close();
                                inbound.close();
                            }
                        } finally {
                            if (applicationJob != null) applicationJob.close();
                        }
                    });
        } catch (RuntimeException rejected) {
            messages.close();
            if (applicationJob != null) {
                applicationJob.close();
            }
            throw rejected;
        }
        return true;
    }

    /** Records a message that ended because the Store read before its queue failed. */
    private void reportReadFailure(
            ZLinkDispatchErrorSurface surface,
            boolean request,
            String packetName,
            String spotId,
            String actorId,
            RoutingId source,
            Object correlation,
            int failureCode,
            Throwable cause) {
        ZLinkDispatchErrorReporter reporter = dispatchErrorReporter;
        if (reporter == null || !reporter.errorsEnabled()) return;
        reporter.report(
                surface,
                request ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND,
                ZLinkDispatchErrorReporter.reasonFrom(cause, failureCode),
                request ? ZLinkDispatchErrorAction.REPLY_ERROR : ZLinkDispatchErrorAction.DROP,
                packetName,
                null,
                null,
                spotId,
                actorId,
                source,
                correlation,
                cause);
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                header.correlation(), terminalResult, failureCode)));
    }

    private void dispatchLogicalMulticast(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.LogicalMulticast header) {
        RawMulticastFanout fanout = null;
        try {
            MetadataFrame metadata = header.getMetadata();
            List<Message> messages = inbound.retainParts(header.getPayloadDescriptor());
            try {
                fanout =
                        new RawMulticastFanout(
                                ((ZLinkJavaRawSpotNode) spotNode())
                                        .logicalMulticastTargets(
                                                header.getChannelName(), header.getTopic()),
                                header.getChannelName(),
                                header.getTopic(),
                                inbound.source(),
                                metadata,
                                applicationContentType(messages),
                                messages);
            } finally {
                if (fanout == null) {
                    ZLinkFrameworkMultipartView.closeAll(messages);
                }
            }
        } catch (RuntimeException invalid) {
            return;
        }
        // The first child takes this record's receive permit.
        continueRawMulticast(fanout);
    }

    // Spec 04 §3: the first child of a 1:N Logical Multicast reuses the record's receive permit;
    // the 2nd..Nth children are already in memory, so they acquire immediately without waiting
    // while still accounting in queued jobs and job memory.
    private void continueRawMulticast(RawMulticastFanout fanout) {
        try {
            if (fanout.hasNext()) {
                fanout.postNext();
            }
            var queue = applicationJobQueue;
            while (fanout.hasNext()) {
                if (queue == null) {
                    fanout.postNext();
                    continue;
                }
                ZLinkApplicationJobQueue.Permit childPermit;
                try {
                    childPermit = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.REMOTE);
                } catch (java.util.concurrent.CancellationException closed) {
                    // Normal shutdown: close remaining children quietly instead of logging error.
                    break;
                }
                childPermit.setPayloadBytes(retainedBytes(fanout.parts));
                try (var ignored = ZLinkApplicationJobContext.enter(childPermit)) {
                    fanout.postNext();
                } finally {
                    childPermit.abandonReservation();
                }
            }
        } catch (RuntimeException | Error failed) {
            fanout.close();
            throw failed;
        }
        fanout.close();
    }

    // A received Logical Multicast whose children are not all posted yet. It owns the decoded
    // payload until the last child is posted or the node closes.
    private static final class RawMulticastFanout implements AutoCloseable {
        private final List<ZLinkJavaRawSpot> targets;
        private final String channelName;
        private final String topic;
        private final RoutingId source;
        private final MetadataFrame metadata;
        private final String contentType;
        private final List<Message> parts;
        private int next;

        private RawMulticastFanout(
                List<ZLinkJavaRawSpot> targets,
                String channelName,
                String topic,
                RoutingId source,
                MetadataFrame metadata,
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
            ZLinkFrameworkMultipartView.closeAll(parts);
        }
    }

    private void dispatchInstanceSpot(
            ZLinkJavaRawServicePort.Inbound inbound,
            ServiceWireV1.ServiceRecord record,
            long sourceLifecycle) {
        boolean followed = record.hasInstanceSpotFollow();
        var followBody = record.getInstanceSpotFollow();
        if (followed) {
            var hopObserver = instanceSpotFollowHopObserver;
            if (hopObserver != null) {
                hopObserver.accept(followBody.getMessageFollowHopCount());
            }
        }
        var instanceBody = record.getInstanceSpot();
        var descriptor =
                followed ? followBody.getPayloadDescriptor() : instanceBody.getPayloadDescriptor();
        ZLinkServiceM6BWireCodec.InstanceSpotFollow follow =
                followed ? ZLinkRouteMeshApplicationWire.follow(followBody) : null;
        ZLinkServiceM6BWireCodec.InstanceSpotMessage header =
                followed ? null : ZLinkRouteMeshApplicationWire.instance(instanceBody);
        ZLinkServiceM6BWireCodec.SpotRouteFence forwardTarget = null;
        if (header != null) {
            boolean validFence =
                    header.sourceNodeRid().equals(inbound.source())
                            && sourceLifecycle == header.sourceNodeGeneration()
                            && matchesLocalInstanceSpotTarget(
                                    header.route().targetNodeRid(),
                                    header.route().targetNodeGeneration());
            if (!validFence) {
                replyInstanceFailure(
                        inbound,
                        header,
                        RequestResult.NOT_FOUND.value(),
                        FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE);
                return;
            }
            var followPlan = committedInstanceFollow(header);
            if (followPlan != null) {
                follow = followPlan.follow();
                forwardTarget = followPlan.target();
            }
        }
        var metadata = followed ? followBody.getMetadata() : instanceBody.getMetadata();
        List<Message> messages;
        try {
            messages = inbound.retainParts(descriptor);
        } catch (RuntimeException invalidPayload) {
            if (header != null)
                replyInstanceFailure(
                        inbound,
                        header,
                        RequestResult.PROTOCOL_ERROR.value(),
                        FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE);
            else rejectProtocolRecord(inbound, "instance_spot", record);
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
            ZLinkFrameworkMultipartView.closeAll(messages);
            if (header != null)
                replyInstanceFailure(
                        inbound,
                        header,
                        RequestResult.PROTOCOL_ERROR.value(),
                        FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE);
            else rejectProtocolRecord(inbound, "instance_spot", record);
            return;
        }
        if (follow != null) {
            if (followed
                    && !matchesLocalInstanceSpotTarget(
                            follow.target().targetNodeRid(),
                            follow.target().targetNodeGeneration())) {
                ZLinkFrameworkMultipartView.closeAll(messages);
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
                ZLinkFrameworkMultipartView.closeAll(messages);
                forwardInstanceSpot(
                        follow,
                        forwardTarget,
                        metadata,
                        descriptor,
                        inbound.payloadBuffer(),
                        activationFlow);
                return;
            }
            if (followed) {
                header = spotNode.readyInstanceFollow(follow);
                if (header == null) {
                    admitStagedInstanceFollow(
                            inbound,
                            follow,
                            metadata,
                            ZLinkRouteMeshApplicationWire.application(
                                    descriptor, inbound.payloadBuffer()),
                            messages,
                            contentType,
                            activationFlow);
                    return;
                }
            }
        }
        var recovery =
                header.route() instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation cold
                        ? ZLinkJavaRawSpotNode.activationRequest(header, cold)
                        : null;
        admitInstanceSpot(
                inbound, header, metadata, messages, contentType, recovery, activationFlow);
    }

    private void admitStagedInstanceFollow(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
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
            ZLinkFrameworkMultipartView.closeAll(messages);
            dropInstanceFollow(follow, failure, activationFlow);
            return;
        }
        if (staged) {
            ZLinkFrameworkMultipartView.closeAll(messages);
            return;
        }
        // Publication can finish after the initial Ready lookup.
        var published = spotNode.readyInstanceFollow(follow);
        if (published != null) {
            admitInstanceSpot(
                    inbound, published, metadata, messages, contentType, null, activationFlow);
            return;
        }
        ZLinkFrameworkMultipartView.closeAll(messages);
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

    private record InstanceFollowPlan(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            ZLinkServiceM6BWireCodec.SpotRouteFence target) {}

    boolean forwardCommittedInstanceFollow(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header,
            MetadataFrame metadata,
            List<Message> parts,
            ZLinkFlowContext.State activationFlow) {
        InstanceFollowPlan followPlan;
        try {
            followPlan = committedInstanceFollow(header);
        } catch (RuntimeException | Error failure) {
            Message.closeAll(parts);
            throw failure;
        }
        if (followPlan == null) {
            return false;
        }
        byte[] encodedPayload;
        try {
            encodedPayload = ZLinkServiceM6AWireCodec.encodeMultipartPayloadBytes(parts);
        } finally {
            Message.closeAll(parts);
        }
        forwardInstanceSpot(
                followPlan.follow(),
                followPlan.target(),
                metadata == null ? MetadataFrame.getDefaultInstance() : metadata,
                ZLinkServiceM6AWireCodec.multipartDescriptor(),
                ByteBuffer.wrap(encodedPayload),
                activationFlow);
        return true;
    }

    private InstanceFollowPlan committedInstanceFollow(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage header) {
        if (header.request()
                || !(header.route() instanceof ZLinkServiceM6BWireCodec.InstanceRouteFence ready)) {
            return null;
        }
        var target = spotNode.committedSpotForward(ready);
        if (target == null) {
            return null;
        }
        return new InstanceFollowPlan(
                new ZLinkServiceM6BWireCodec.InstanceSpotFollow(
                        header.sourceNodeGeneration(),
                        header.sourceNodeRid(),
                        header.sourceSpotId(),
                        header.followHop(),
                        ready.spotFence()),
                target);
    }

    private void forwardInstanceSpot(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            MetadataFrame metadata,
            ServiceWireV1.PayloadDescriptor descriptor,
            ByteBuffer payload,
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
            port.sendMessages(
                            requireStarted(),
                            target.targetNodeRid(),
                            List.of(
                                    ZLinkServiceM6AWireCodec.encodeRecordMessage(
                                            ZLinkRouteMeshApplicationWire.follow(
                                                    follow, target, metadata, descriptor),
                                            payload)))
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
            MetadataFrame metadata,
            List<Message> messages,
            String contentType,
            systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest
                    recovery,
            ZLinkFlowContext.State activationFlow) {
        ZLinkTerminalWinner terminal = new ZLinkTerminalWinner();
        boolean accepted;
        try {
            accepted =
                    spotNode.enqueueRemoteInstanceSpot(
                            header.sourceNodeRid(),
                            header,
                            metadata,
                            messages,
                            contentType,
                            recovery,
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
                                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                                    header.replyRouteId(), replyParts));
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
        } catch (RuntimeException | Error failure) {
            ZLinkFrameworkMultipartView.closeAll(messages);
            throw failure;
        }
        if (!accepted) {
            ZLinkFrameworkMultipartView.closeAll(messages);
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

    private void dispatchUserSpotCreate(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.UserSpotCreate body) {
        var command = statefulWire.projectUserSpotCreate(body, inbound.payloadBuffer());
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        ZLinkInternalMeshNode.UserSpotOperationHandler handler = userSpotOperationHandler;
        if (source.isEmpty()
                || handler == null
                || !command.sourceNodeRid().equals(inbound.source())
                || command.sourceNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()
                || localDescriptor == null
                || !command.targetNodeRid().equals(routingId)
                || command.targetNodeGeneration() != localDescriptor.lifecycleGeneration()) {
            var pair =
                    ZLinkRequestFailureMapping.outgoing(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
            replyUserSpotCreateFailure(inbound, command, pair[0], pair[1]);
            return;
        }
        UserSpotOperationKey operationKey =
                new UserSpotOperationKey(
                        command.sourceNodeRid(),
                        command.sourceNodeGeneration(),
                        command.operationHigh(),
                        command.operationLow());
        UserSpotCreateAdmission admission =
                admitUserSpotCreate(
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
                                                command.targetNodeRid(),
                                                command.targetNodeGeneration(),
                                                command.payload(),
                                                command.deadlineUnixMs()))));
        if (admission.fingerprintMismatch()) {
            replyUserSpotCreateFailure(
                    inbound,
                    command,
                    RequestResult.INVALID_ARGUMENT.value(),
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
            return;
        }
        if (admission.slot() == null) {
            replyUserSpotCreateFailure(
                    inbound,
                    command,
                    RequestResult.BUSY.value(),
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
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
                                            command.targetNodeRid(),
                                            command.targetNodeGeneration(),
                                            command.payload(),
                                            command.deadlineUnixMs())));
        } catch (RuntimeException failure) {
            completeUserSpotCreateTerminal(
                    operationKey, admission.slot(), inbound, command, null, failure);
            return;
        }
        completion.whenComplete(
                (result, failure) -> {
                    if (!terminal.tryWin(completionTerminalCause(failure))) {
                        closeUserSpotApplicationReply(result);
                        return;
                    }
                    if (failure != null
                            && unwrap(failure)
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkTargetReservation.OutcomeUnconfirmedException) {
                        // §7: target sends no reply and removes the in-flight entry when its lease
                        // ends after submitting an unconfirmed final-result write.
                        closeUserSpotApplicationReply(result);
                        finishUserSpotCreate(
                                operationKey, admission.slot(), null, inbound, command);
                        return;
                    }
                    if (failure != null
                            || result == null
                            || !result.spotId().equals(command.spotId())
                            || (result.result()
                                            == ZLinkServiceM6BWireCodec.UserSpotCreateResult
                                                    .EXISTING
                                    && !result.applicationReply().isEmpty())) {
                        completeUserSpotCreateTerminal(
                                operationKey, admission.slot(), inbound, command, result, failure);
                        return;
                    }
                    try {
                        var application =
                                result.applicationReply().isEmpty()
                                        ? null
                                        : result.applicationReply().size() == 1
                                                        && result.applicationReplyContentType()
                                                                != null
                                                ? new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                                        "zlink.spot-create-reply",
                                                        result.applicationReplyContentType(),
                                                        result.applicationReply()
                                                                .getFirst()
                                                                .toByteArray())
                                                : applicationPayload(result.applicationReply());
                        UserSpotTerminalReply reply =
                                new UserSpotTerminalReply(
                                        RequestResult.OK.value(),
                                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                        new ZLinkServiceM6BWireCodec.UserSpotCreateTerminal(
                                                result.result(),
                                                result.spotId(),
                                                result.objectGeneration()),
                                        null,
                                        application);
                        finishUserSpotCreate(
                                operationKey, admission.slot(), reply, inbound, command);
                    } finally {
                        closeUserSpotApplicationReply(result);
                    }
                });
    }

    private void dispatchActorCreate(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.ActorCreate body) {
        var command = statefulWire.projectActorCreate(body, inbound.payloadBuffer());
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        var handler = actorCreateOperationHandler;
        if (source.isEmpty()
                || handler == null
                || !command.sourceNodeRid().equals(inbound.source())
                || command.sourceNodeGeneration()
                        != source.orElseThrow().descriptor().lifecycleGeneration()
                || localDescriptor == null
                || !command.targetNodeRid().equals(routingId)
                || command.targetNodeGeneration() != localDescriptor.lifecycleGeneration()) {
            replyActorCreateFailure(
                    inbound,
                    command,
                    ZLinkRequestFailureMapping.receivedFailure(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Actor create target or source lifecycle is unavailable",
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                            Map.of()));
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
                                                    command.targetNodeRid(),
                                                    command.targetNodeGeneration(),
                                                    command.payload(),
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
                    if (failure != null
                            && unwrap(failure)
                                    instanceof
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkTargetReservation.OutcomeUnconfirmedException) {
                        // §7: target sends no reply when its lease ends after submitting an
                        // unconfirmed final-result write.
                        return;
                    }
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

    private void dispatchUserSpotClose(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.UserSpotClose body) {
        var command = statefulWire.projectUserSpotClose(body);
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
            replyUserSpotCloseFailure(
                    inbound,
                    command,
                    RequestResult.CONFLICT.value(),
                    FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE);
            return;
        }
        UserSpotOperationKey operationKey =
                new UserSpotOperationKey(
                        command.sourceNodeRid(),
                        command.sourceNodeGeneration(),
                        command.operationHigh(),
                        command.operationLow());
        UserSpotTerminalAdmission admission =
                admitUserSpotClose(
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
            replyUserSpotCloseFailure(
                    inbound,
                    command,
                    RequestResult.INVALID_ARGUMENT.value(),
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
            return;
        }
        if (admission.expiredNew()) {
            replyUserSpotCloseFailure(
                    inbound,
                    command,
                    RequestResult.TIMED_OUT.value(),
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
            return;
        }
        if (admission.slot() == null) {
            replyUserSpotCloseFailure(
                    inbound,
                    command,
                    RequestResult.BUSY.value(),
                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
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
                            new UserSpotTerminalReply(
                                    RequestResult.OK.value(),
                                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                    null,
                                    result.closed(),
                                    null);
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                statefulWire.encodeActorCreateReply(command.correlation(), terminal));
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                statefulWire.encodeActorCreateReply(command.correlation(), terminal));
    }

    private void completeUserSpotCreateTerminal(
            UserSpotOperationKey operationKey,
            UserSpotCreateSlot slot,
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command,
            ZLinkInternalMeshNode.UserSpotCreateResponse result,
            Throwable failure) {
        closeUserSpotApplicationReply(result);
        finishUserSpotCreate(operationKey, slot, terminalFailure(failure), inbound, command);
    }

    /**
     * Removes the in-flight creation entry before waking duplicate callers or replying so a retry
     * carrying the same operation ID is processed again against the stored outcome (§7, §7.1).
     */
    private void finishUserSpotCreate(
            UserSpotOperationKey operationKey,
            UserSpotCreateSlot slot,
            UserSpotTerminalReply reply,
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command) {
        inUserSpotTerminalStateLane(
                () -> {
                    userSpotCreates.remove(operationKey, slot);
                    return null;
                });
        slot.terminal.complete(reply);
        sendUserSpotCreateTerminal(inbound, command, reply);
    }

    private static UserSpotTerminalReply terminalFailure(Throwable failure) {
        Throwable current = failure == null ? null : unwrap(failure);
        if (current instanceof ZLinkUserSpotOperationException typed) {
            return new UserSpotTerminalReply(
                    typed.terminalResult(), typed.failureCode(), null, null, null);
        }
        int[] terminal = ZLinkRequestFailureMapping.outgoing(current);
        return new UserSpotTerminalReply(terminal[0], terminal[1], null, null, null);
    }

    private void sendUserSpotCreateTerminal(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotCreate command,
            UserSpotTerminalReply reply) {
        if (reply == null || inbound.requestSequence() == null) {
            return;
        }
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                statefulWire.encodeUserSpotCreateReply(
                        command.correlation(),
                        reply.terminalResult(),
                        reply.failureCode(),
                        reply.create(),
                        reply.application()));
    }

    private void sendUserSpotCloseTerminal(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.UserSpotClose command,
            UserSpotTerminalReply reply) {
        if (reply == null || inbound.requestSequence() == null) {
            return;
        }
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                header.replyRouteId(), terminalResult, failureCode)));
    }

    private void dispatchCanonicalActorJoin(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.ActorJoin record) {
        var spot = record.getTargetSpot();
        RoutingId targetNode = RoutingId.from(spot.getTargetNodeRid().toByteArray());
        if (localDescriptor == null
                || !targetNode.equals(routingId)
                || spot.getTargetNodeGeneration() != localDescriptor.lifecycleGeneration()) {
            replyCanonicalActorJoinFailure(
                    inbound,
                    record.getCorrelation(),
                    RequestResult.NOT_FOUND.value(),
                    FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE);
            return;
        }
        var receiver = canonicalActorJoinReceiver;
        if (receiver == null) {
            replyCanonicalActorJoinFailure(
                    inbound,
                    record.getCorrelation(),
                    RequestResult.INTERNAL_ERROR.value(),
                    FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE);
            return;
        }
        try {
            byte[] payload = record.hasPayloadDescriptor() ? inbound.payloadBytes() : null;
            receiver.receive(
                    inbound.source(),
                    record,
                    payload,
                    (response, failure) -> {
                        if (failure != null || response == null) {
                            int[] terminal = relayedFailurePair(unwrap(failure));
                            replyCanonicalActorJoinFailure(
                                    inbound, record.getCorrelation(), terminal[0], terminal[1]);
                            return;
                        }
                        List<Message> applicationReply = response.applicationReply();
                        try {
                            var tail = ServiceWireV1.ActorJoinReplyTail.newBuilder();
                            if (response.accepted()) {
                                tail.setCase1(
                                        ServiceWireV1.ActorJoinReplyTail.Case1.newBuilder()
                                                .setSpotId(spot.getSpotId())
                                                .setSpotObjectGeneration(
                                                        spot.getSpotObjectGeneration())
                                                .setMembershipEpoch(response.membershipEpoch())
                                                .setReceiveChunkLimitBytes(
                                                        ZLinkActorJoinAdvertisedChunkLimit
                                                                .conservativeReceiveChunkLimitBytes()));
                            } else {
                                tail.setCase2(
                                        ServiceWireV1.ActorJoinReplyTail.Case2
                                                .getDefaultInstance());
                            }
                            var requestTail =
                                    ServiceWireV1.RequestSpecificTail.newBuilder()
                                            .setCase2(
                                                    ServiceWireV1.RequestSpecificTail.Case2
                                                            .newBuilder()
                                                            .setJoin(tail))
                                            .build();
                            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                            port.replyMessages(
                                    requireStarted(),
                                    inbound.source(),
                                    inbound.requestSequence(),
                                    ZLinkServiceM6AWireCodec.encodeReplyParts(
                                            record.getCorrelation(),
                                            requestTail,
                                            ServiceWireV1.MeshOperationKind
                                                    .MESH_OPERATION_KIND_ACTOR_JOIN_VALUE,
                                            applicationReply.isEmpty() ? null : applicationReply));
                        } catch (RuntimeException invalidReply) {
                            replyCanonicalActorJoinFailure(
                                    inbound,
                                    record.getCorrelation(),
                                    RequestResult.INTERNAL_ERROR.value(),
                                    FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE);
                        } finally {
                            applicationReply.forEach(Message::close);
                        }
                    });
        } catch (RuntimeException failure) {
            int[] terminal = relayedFailurePair(failure);
            replyCanonicalActorJoinFailure(
                    inbound, record.getCorrelation(), terminal[0], terminal[1]);
        }
    }

    private void replyCanonicalActorJoinFailure(
            ZLinkJavaRawServicePort.Inbound inbound,
            long correlation,
            int terminalResult,
            int failureCode) {
        if (inbound.requestSequence() == null) {
            return;
        }
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                correlation, terminalResult, failureCode)));
    }

    private boolean dispatchActor(
            ZLinkJavaRawServicePort.Inbound inbound,
            ServiceWireV1.ServiceRecord record,
            long sourceLifecycle) {
        var header = ZLinkRouteMeshApplicationWire.actor(record);
        var descriptor =
                record.hasActorRequest()
                        ? record.getActorRequest().getPayloadDescriptor()
                        : record.getActorSend().getPayloadDescriptor();
        var payload =
                ZLinkRouteMeshApplicationWire.application(descriptor, inbound.payloadBuffer());
        List<Message> messages = null;
        String contentType;
        ZLinkStreamCodec streamCodec;
        try {
            messages = ZLinkRouteMeshApplicationWire.parts(descriptor, inbound.payloadBuffer());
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
            replyActorFailure(
                    inbound,
                    header,
                    RequestResult.PROTOCOL_ERROR.value(),
                    FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE);
            return false;
        }
        final List<Message> receivedMessages = messages;
        ZLinkApplicationJobContext.QueuedOwnership applicationJob =
                ZLinkApplicationJobContext.transferToQueuedJob();
        var authority =
                readAcceptedActorAuthorities(
                        inbound.source(), sourceLifecycle, header, receivedMessages);
        // Only a relay belongs to a Session binding and ends with it.
        var place =
                actorIngressOrder.arrive(
                        header.target().actor().actorId(),
                        header.boundSession() != null,
                        authority);
        // The Actor deadline governs held requests. The Store read uses its own timeout.
        limitWait(place, authority, false, receivedMessages);
        try {
            var acceptance = place == null ? authority : place.accepted();
            acceptance
                    .whenCompleteAsync(
                            (authorities, failure) -> {
                                try (ZLinkApplicationJobContext.Scope ignored =
                                        ZLinkApplicationJobContext.enterQueued(applicationJob)) {
                                    if (logicalClose.get() != null) {
                                        receivedMessages.forEach(Message::close);
                                        try {
                                            replyActorFailure(
                                                    inbound,
                                                    header,
                                                    RequestResult.TERMINATED.value(),
                                                    FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
                                        } finally {
                                            inbound.close();
                                        }
                                        return;
                                    }
                                    if (failure != null || authorities.isEmpty()) {
                                        receivedMessages.forEach(Message::close);
                                        int[] pair =
                                                failure == null
                                                        ? SOURCE_OWNER_UNAVAILABLE
                                                        : ZLinkRequestFailureMapping.outgoing(
                                                                failure);
                                        if (failure != null)
                                            reportReadFailure(
                                                    ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                                    header.request(),
                                                    payload.packetName(),
                                                    null,
                                                    header.target().actor().actorId(),
                                                    inbound.source(),
                                                    header.correlation(),
                                                    pair[1],
                                                    unwrap(failure));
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
                                                                                    payload),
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
                                                                    answerActor(
                                                                            inbound,
                                                                            header,
                                                                            replyParts);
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
                                        replyActorFailure(
                                                inbound,
                                                header,
                                                RequestResult.NOT_FOUND.value(),
                                                FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE);
                                        inbound.close();
                                    }
                                }
                            },
                            actorIngressOrder.leaving(place, applicationDispatch))
                    .whenComplete(
                            (ignored, failure) -> {
                                try {
                                    if (failure != null) {
                                        receivedMessages.forEach(Message::close);
                                        inbound.close();
                                    }
                                } finally {
                                    if (applicationJob != null) applicationJob.close();
                                }
                            });
        } catch (RuntimeException rejected) {
            if (applicationJob != null) {
                applicationJob.close();
            }
            throw rejected;
        }
        return true;
    }

    void retireOrderedActorRelays(String actorId) {
        actorIngressOrder.retire(actorId, new IllegalStateException("Actor binding is retired"));
    }

    CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> resolveSourceAuthority(
            RoutingId source, long sourceLifecycle) {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        if (resolver == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>> resolved;
        if (descriptor != null
                && routingId != null
                && routingId.equals(source)
                && descriptor.lifecycleGeneration() == sourceLifecycle) {
            resolved = CompletableFuture.completedFuture(resolveSelfOwner(resolver, descriptor));
        } else {
            resolved = resolver.resolve(meshName, source, sourceLifecycle);
        }
        return resolved;
    }

    private Optional<ZLinkInternalMeshNode.PeerAuthorityFence> resolveSelfOwner(
            ZLinkInternalMeshNode.PeerAuthorityResolver resolver,
            ZLinkServiceNodeDescriptor descriptor) {
        if (resolver.managesLocalOwner()) {
            return resolver.resolveSelf(routingId, descriptor.lifecycleGeneration());
        }
        ZLinkInternalMeshNode.PeerAuthorityFence fence = localAuthorityFence;
        if (fence != null
                && fence.sourceNodeRid().equals(routingId)
                && fence.sourceNodeGeneration() == descriptor.lifecycleGeneration()) {
            return Optional.of(fence);
        }
        return Optional.empty();
    }

    private CompletableFuture<Optional<AcceptedAuthorities>> readAcceptedActorAuthorities(
            RoutingId sourceRid,
            long sourceLifecycle,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            List<Message> receivedMessages) {
        try {
            Optional<ZLinkInternalMeshNode.PeerAuthorityFence> boundSource =
                    ((ZLinkJavaRawSpotNode) spotNode())
                            .boundSessionSendBinding(header, sourceRid, sourceLifecycle);
            if (boundSource.isPresent()) {
                return resolveTargetOnlyAuthorities(boundSource.orElseThrow())
                        .toCompletableFuture();
            }
            if (isDisconnectNotification(header, receivedMessages)) {
                return resolveSelfAcceptedAuthorities().toCompletableFuture();
            }
            return resolveAcceptedAuthorities(sourceRid, sourceLifecycle).toCompletableFuture();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private static boolean isDisconnectNotification(
            ZLinkServiceM6BWireCodec.ActorMessage header, List<Message> receivedMessages) {
        if (!header.request()
                || header.boundSession() != null
                || header.sourceActor() != null
                || receivedMessages == null
                || receivedMessages.size() != 2) {
            return false;
        }
        try {
            ZLinkStreamHeader streamHeader =
                    ZLinkStreamHeaderCodec.decodeOrPlain(receivedMessages.get(0).toByteArray());
            return (streamHeader.kind() == ZLinkStreamMessageKind.SEND
                            || streamHeader.kind() == ZLinkStreamMessageKind.REQUEST)
                    && ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME.equals(
                            streamHeader.name());
        } catch (RuntimeException malformed) {
            return false;
        }
    }

    private CompletionStage<Optional<AcceptedAuthorities>> resolveTargetOnlyAuthorities(
            ZLinkInternalMeshNode.PeerAuthorityFence sourceFence) {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (resolver == null || descriptor == null || routingId == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        if (resolver.managesLocalOwner() || resolveSelfOwner(resolver, descriptor).isPresent()) {
            return CompletableFuture.completedFuture(
                    resolveSelfOwner(resolver, descriptor)
                            .map(target -> new AcceptedAuthorities(sourceFence, target)));
        }
        return resolver.resolve(meshName, routingId, descriptor.lifecycleGeneration())
                .thenApply(
                        targetOwner ->
                                targetOwner.map(
                                        target -> new AcceptedAuthorities(sourceFence, target)));
    }

    private CompletionStage<Optional<AcceptedAuthorities>> resolveSelfAcceptedAuthorities() {
        ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
        ZLinkServiceNodeDescriptor descriptor = localDescriptor;
        if (resolver == null || descriptor == null || routingId == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        if (resolver.managesLocalOwner() || resolveSelfOwner(resolver, descriptor).isPresent()) {
            return CompletableFuture.completedFuture(
                    resolveSelfOwner(resolver, descriptor)
                            .map(self -> new AcceptedAuthorities(self, self)));
        }
        return resolver.resolve(meshName, routingId, descriptor.lifecycleGeneration())
                .thenApply(
                        targetOwner ->
                                targetOwner.map(self -> new AcceptedAuthorities(self, self)));
    }

    private CompletableFuture<Optional<AcceptedAuthorities>> readAcceptedAuthorities(
            RoutingId sourceRid, long sourceLifecycle) {
        try {
            return resolveAcceptedAuthorities(sourceRid, sourceLifecycle).toCompletableFuture();
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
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
        if (resolver.managesLocalOwner() || resolveSelfOwner(resolver, descriptor).isPresent()) {
            return source.thenApply(
                    resolvedSource ->
                            resolvedSource.flatMap(
                                    value ->
                                            resolveSelfOwner(resolver, descriptor)
                                                    .map(
                                                            target ->
                                                                    new AcceptedAuthorities(
                                                                            value, target))));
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

    record AcceptedAuthorities(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner) {}

    private void dispatchBoundSessionBind(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.BoundSessionBind body) {
        var binding = statefulWire.projectBoundSessionBind(body);
        Optional<ZLinkServiceTopologyRegistry.Peer> source =
                topology == null ? Optional.empty() : topology.peerFromOwner(inbound.source());
        if (source.isEmpty()) {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            port.reply(
                    requireStarted(),
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(
                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                    binding.correlation(),
                                    RequestResult.NOT_FOUND.value(),
                                    FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE)));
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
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
        ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
        port.reply(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                List.of(
                        ZLinkServiceM6AWireCodec.encodeGenericReply(
                                binding.correlation(), terminalAndCode[0], terminalAndCode[1])));
    }

    private void dispatchBoundSessionReplaced(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.BoundSessionReplaced body) {
        var replacement = statefulWire.projectBoundSessionReplaced(body);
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

    private void dispatchBoundSessionReply(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.BoundSessionReply body) {
        // Keep the borrowed record alive through admission, including rejection at shutdown.
        boundSessionReplyHandler
                .apply(() -> acceptBoundSessionReply(operations, body, inbound.payloadBuffer()))
                .whenComplete(
                        (ignored, failure) -> {
                            inbound.close();
                            if (failure != null) {
                                ZLinkTelemetryOwner.logParameters(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        "Bound Session reply submission failed: {0}",
                                        failure);
                            }
                        });
    }

    static void acceptBoundSessionReply(
            ZLinkServiceOperationRegistry operations,
            ServiceWireV1.BoundSessionReply body,
            ByteBuffer payload) {
        var id = new UUID(body.getOperation().getHigh(), body.getOperation().getLow());
        Predicate<CompletableFuture<?>> current =
                pending ->
                        pending
                                        instanceof
                                        ZLinkServiceOperationRegistry.OrderedSessionRequest<?>
                                                request
                                && request.matches(body);
        int status = ZLinkServiceM6AWireCodec.terminalResult(body.getTerminalResult());
        if (status != RequestResult.OK.value()) {
            operations.failMatching(
                    id, actorReplyFailure(status, body.getFailureCodeValue()), current);
            return;
        }
        var parts =
                ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(
                        ZLinkRouteMeshApplicationWire.application(
                                body.getPayloadDescriptor(), payload));
        if (parts.size() != 1) {
            parts.forEach(Message::close);
            throw new IllegalArgumentException("bound reply requires one STREAM frame");
        }
        if (!operations.completeMatching(id, parts, current)) {
            parts.forEach(Message::close);
        }
    }

    private boolean dispatchBoundSessionSend(
            ZLinkJavaRawServicePort.Inbound inbound,
            ServiceWireV1.BoundSessionSend body,
            long sourceLifecycle) {
        var send = ZLinkRouteMeshApplicationWire.boundSession(body);
        var payload =
                ZLinkRouteMeshApplicationWire.application(
                        body.getPayloadDescriptor(), inbound.payloadBuffer());
        try (var parts = ZLinkServiceM6AWireCodec.viewFrameworkMultipart(payload)) {
            if (parts.size() != 1) {
                throw new IllegalArgumentException("bound Session push requires one STREAM frame");
            }
            var frame = ZLinkFrameworkMultipartView.buffer(parts, 0);
            if (send.channel() < 0) {
                ZLinkStreamFrameCodec.requireHeaderLength(frame);
            } else if (ZLinkStreamFrameCodec.payloadCompressed(frame)) {
                throw new IllegalArgumentException(
                        "unreliable bound Session push requires an uncompressed STREAM frame");
            }
        } catch (IllegalArgumentException invalid) {
            observeProtocolError(inbound);
            messageMetrics.dropped(
                    ZLinkDispatchErrorSurface.STREAM_SESSION.traceName(),
                    ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED.traceName());
            return false;
        }
        var handler = boundSessionSendHandler;
        if (handler == null) return false;
        var settled = handler.handle(inbound.source(), sourceLifecycle, send, payload, true);
        // The STREAM lane may read the borrowed view after this callback returns, so the frame
        // is closed when the handler stage settles instead of when the receive turn ends
        // (Payload ownership §4); this avoids copying every push.
        settled.whenComplete(
                (ignored, failure) -> {
                    inbound.close();
                    if (failure != null) {
                        ZLinkTelemetryOwner.logParameters(
                                telemetryHost,
                                LOGGER,
                                Level.WARNING,
                                "Bound Session push submission failed: {0}",
                                failure);
                    }
                });
        return true;
    }

    private void answerActor(
            ZLinkJavaRawServicePort.Inbound inbound,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            List<Message> parts) {
        if (header.boundSession() != null && parts.isEmpty()) {
            try {
                port.reply(
                        requireStarted(),
                        inbound.source(),
                        inbound.requestSequence(),
                        List.of(
                                ZLinkServiceM6AWireCodec.encodeBoundSessionReplied(
                                        header.correlation())));
            } catch (RuntimeException failure) {
                throw failure;
            }
            return;
        }
        port.replyMessages(
                requireStarted(),
                inbound.source(),
                inbound.requestSequence(),
                ZLinkServiceM6AWireCodec.encodeGenericReply(header.correlation(), parts));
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
        RouterSocket current = logicalClose.get() != null ? router : requireStarted();
        if (current == null) {
            return;
        }
        try {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            port.reply(
                    current,
                    inbound.source(),
                    inbound.requestSequence(),
                    List.of(
                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                    header.correlation(), terminalResult, failureCode)));
        } catch (IllegalStateException socketClosed) {
            if (logicalClose.get() == null) {
                throw socketClosed;
            }
        }
    }

    private Runnable dispatchAdmission(
            ZLinkJavaRawServicePort.Inbound inbound,
            CommandCase command,
            ServiceWireV1.ServiceRecord wireRecord,
            ServiceWireValidator.ValidationError violation) {
        RoutingId sourceRid = inbound.source();
        List<RoutingId> routeChanges =
                command == CommandCase.HELLO || command == CommandCase.ADMIT
                        ? observeSelectedRoutesOnLane()
                        : null;
        if (command == CommandCase.HELLO
                || command == CommandCase.ADMIT
                || command == CommandCase.REJECT) {
            // A selected route can deliver HELLO before the pump's previous snapshot includes it.
            // Core can also deliver buffered records from an ended pipe (ROUTER §10.1).
            if (!Objects.equals(selectedRoutes.get(sourceRid), inbound.routeGeneration())) {
                return () -> finishSelectedRouteObservation(routeChanges);
            }
        }
        if (command == CommandCase.REJECT) {
            rejectedPeers.remove(sourceRid);
            boolean disconnected =
                    disconnectAdmitted(sourceRid, routeConnectionId(inbound.routeGeneration()));
            refreshAdmissionPending(nanoTime.getAsLong());
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                if (disconnected) signalStateChanged(sourceRid);
            };
        }
        if (command == CommandCase.HELLO && peerAdmissionSealed.getAsBoolean()) {
            return () -> finishSelectedRouteObservation(routeChanges);
        }
        if (violation != null) {
            observeProtocolError(inbound);
            messageMetrics.dropped("node", "decode_error");
            var reason =
                    wireRecord.hasHello()
                                    && wireRecord.getHello().getWireMajor()
                                            != ServiceWireValidator.CONSTANTS.wireMajor
                            ? ServiceWireV1.RejectReason.REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED
                            : ServiceWireV1.RejectReason.REJECT_REASON_IDENTITY_MISMATCH;
            return () -> {
                finishSelectedRouteObservation(routeChanges);
                trySendAdmissionControl(sourceRid, List.of(wire.encodeReject(reason)));
            };
        }
        ZLinkServiceNodeDescriptor descriptor;
        try {
            descriptor = wire.projectAdmission(wireRecord, sourceRid);
        } catch (RuntimeException invalid) {
            byte[] reject =
                    wire.encodeReject(ServiceWireV1.RejectReason.REJECT_REASON_IDENTITY_MISMATCH);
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
                    wire.encodeReject(ServiceWireV1.RejectReason.REJECT_REASON_IDENTITY_MISMATCH);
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
                if (command == CommandCase.HELLO)
                    publishAdmissionResponse(sourceRid, command, null);
                else if (command == CommandCase.ADMIT) disconnectNotRequiredTransport(sourceRid);
                if (disconnected || becameNotRequired) signalStateChanged(sourceRid);
            };
        }
        notRequiredPeers.remove(sourceRid);
        if (command == CommandCase.ADMIT
                && admitsWithoutHello(sourceRid, inbound.routeGeneration())) {
            return () -> finishSelectedRouteObservation(routeChanges);
        }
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
                topology.admit(descriptor, connectionId, command.getNumber());
        if (admitted != ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED) {
            boolean newlyRejected =
                    topology.peerFromOwner(sourceRid).isEmpty() && rejectedPeers.add(sourceRid);
            byte[] reject =
                    wire.encodeReject(ServiceWireV1.RejectReason.REJECT_REASON_IDENTITY_MISMATCH);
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
                command == CommandCase.ADMIT ? helloExchanges.get(sourceRid) : null;
        if (command == CommandCase.ADMIT) {
            removeEndedAdmissionOnLane(sourceRid);
            withdrawnAdmittedLifecycles.remove(sourceRid);
            refreshAdmissionPending(nanoTime.getAsLong());
        }
        boolean changed =
                previousPeer.isEmpty()
                        || !previousPeer.get().descriptor().equals(descriptor)
                        || !previousPeer.get().connectionId().equals(connectionId);
        return () -> {
            finishSelectedRouteObservation(routeChanges);
            if (command == CommandCase.ADMIT) {
                ZLinkInternalMeshNode.PeerAuthorityResolver resolver = peerAuthorityResolver;
                if (resolver != null) {
                    resolver.prefetch(meshName, sourceRid, descriptor.lifecycleGeneration());
                }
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
            if (command == CommandCase.HELLO || command == CommandCase.ADMIT)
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
            RoutingId target, CommandCase receivedCommand, HelloExchange completedExchange) {
        inDescriptorStateLane(
                () -> {
                    if (receivedCommand == CommandCase.HELLO) {
                        long generation = selectedRoutes.getOrDefault(target, 0L);
                        var descriptor = admissionSnapshot(target, generation);
                        var submitted =
                                trySendAdmissionControl(
                                                target,
                                                List.of(
                                                        wire.encodeAdmission(
                                                                CommandCase.ADMIT.getNumber(),
                                                                descriptor)))
                                        .toCompletableFuture();
                        if (!submitted.isDone() || submitted.isCompletedExceptionally()) {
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
        // Each submission is read once: one that ends meanwhile must not hide the other.
        for (var pending : Arrays.asList(exchange.submission, exchange.admitSubmission)) {
            if (pending == null || pending.isDone()) continue;
            ZLinkStateLane.publishOutsideLane(
                    pending,
                    (ignored, failure) ->
                            descriptorStateLane.runAsync(
                                    () -> finishAdmissionExchange(target, exchange)));
            return;
        }
        if (!helloExchanges.remove(target, exchange) || exchange.snapshot == null) return;
        // A crossing HELLO must reach Core as ADMIT before the peer can accept replayed 33.
        var admission = exchange.admitSubmission;
        if (admission == null || !admission.isCompletedExceptionally()) {
            sessionSubmissions.reconnect(target);
        }
        var descriptor = localDescriptor;
        if (exchange.snapshot.descriptorRevision() < descriptor.descriptorRevision()) {
            trySendAdmissionControl(
                    target,
                    List.of(wire.encodeAdmission(CommandCase.UPDATE.getNumber(), descriptor)));
        }
    }

    // The descriptor lane selects the snapshot once; the map commit also orders HELLO retries.
    private ZLinkServiceNodeDescriptor admissionSnapshot(RoutingId target, long generation) {
        if (!helloExchanges.containsKey(target) && isRouteReady(target)) return localDescriptor;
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

    private CompletionStage<Void> sendHello(HelloExchange exchange) {
        var hello =
                wire.encodeAdmission(
                        CommandCase.HELLO.getNumber(),
                        admissionSnapshot(exchange.target, exchange.routeGeneration()));
        return port.inStateLane(
                () -> {
                    exchange.admitIgnored = false;
                    return trySendAdmissionControl(exchange.target, List.of(hello))
                            .thenCompose(ignored -> helloAccepted(exchange, hello));
                });
    }

    CompletionStage<Void> helloAccepted(HelloExchange exchange, byte[] hello) {
        // Core usually accepts inside the turn that submits, so no ADMIT comes before this mark.
        if (!port.stateLane().isOnLane()) {
            return port.stateLane()
                    .runNowOrQueue(() -> helloAccepted(exchange, hello))
                    .thenCompose(repeated -> repeated);
        }
        exchange.helloSubmitted = true;
        // Core sends to the route selected now, so an ended exchange has nothing left to ask.
        if (!exchange.admitIgnored || helloExchanges.get(exchange.target) != exchange)
            return CompletableFuture.completedStage(null);
        // The ADMIT ignored meanwhile may have answered this HELLO. The peer answers another one.
        exchange.admitIgnored = false;
        return trySendAdmissionControl(exchange.target, List.of(hello));
    }

    /**
     * An ADMIT for a HELLO of an ended route can arrive on the route that replaced it. The peer has
     * not admitted that route yet and would refuse a request sent on it (MeshNode §7.1). Requests
     * follow this route's own HELLO on the same connection.
     */
    private boolean admitsWithoutHello(RoutingId peerRid, long generation) {
        if (topology.isRouteReady(peerRid, routeConnectionId(generation))) return false;
        var exchange = helloExchanges.get(peerRid);
        if (exchange == null || exchange.routeGeneration() != generation) return true;
        if (exchange.helloSubmitted) return false;
        exchange.admitIgnored = true;
        return true;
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

    private void dispatchLiveness(
            ZLinkJavaRawServicePort.Inbound inbound, ServiceWireV1.ServiceRecord record) {
        var connection = routeConnectionId(inbound.routeGeneration());
        if (record.hasLivenessProbe()) {
            long probeId = record.getLivenessProbe().getProbeId();
            if (liveness.acknowledgeProbe(inbound.source(), connection, probeId).isPresent()) {
                sendLiveness(inbound.source(), encodeAck(probeId, storeContacts.directNews()));
            }
        } else {
            var ack = record.getLivenessAck();
            long confirmation =
                    liveness.confirmationOf(inbound.source(), connection, ack.getProbeId());
            liveness.acknowledge(inbound.source(), connection, ack.getProbeId(), System.nanoTime());
            storeContacts.acknowledged(inbound.source(), connection, confirmation, ack);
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
                            boolean refreshRemoved =
                                    connectionsChanged && readConnectionAttemptsOnLane();
                            boolean routesChanged =
                                    (readiness & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED) != 0;
                            if (!refreshRemoved && !routesChanged) return List.<RoutingId>of();
                            var observed = observeSelectedRoutesOnLane();
                            if (refreshRemoved) pendingRouteRemovals.clear();
                            return observed;
                        });
        if (connectionsChanged) publishStateChanged(observer -> true);
        finishSelectedRouteObservation(changes);
    }

    private boolean readConnectionAttemptsOnLane() {
        long removals;
        // A removal during the read leaves it unknown whether its row is in the snapshot.
        do {
            removals = connectionRemovalRevision;
            connectionAttempts = List.copyOf(requireStarted().connectionAttemptsSnapshot());
        } while (removals != connectionRemovalRevision);
        // An odd revision spans the native call. More than one readiness notification
        // can arrive in that interval, including one before Core applies the removal.
        boolean removed = connectionAttemptsReadAt != removals || (removals & 1L) != 0;
        connectionAttemptsReadAt = removals;
        return removed;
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
        // A record claim can observe the route after its turn's management already ran.
        liveness.routesChanged();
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
        if (!pendingRouteRemovals.isEmpty())
            pendingRouteRemovals.removeIf(
                    rid -> !Objects.equals(previous.get(rid), observed.get(rid)));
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
        Long withdrawnLifecycle = withdrawnAdmittedLifecycles.get(peerRid);
        if (disconnectAdmitted(peerRid, routeConnectionId(generation))) {
            if (ready) {
                long lifecycle = peer.descriptor().lifecycleGeneration();
                long retiredAt =
                        withdrawnLifecycle != null && withdrawnLifecycle == lifecycle
                                ? receiveStartSeq
                                : EndedAdmission.NOT_RETIRED;
                endedAdmissions.put(peerRid, new EndedAdmission(generation, lifecycle, retiredAt));
                syncEndedAdmissionsOnLane();
                var expected = peerAdmissionExpectations.get(peerRid);
                if (expected != null)
                    discardEndedAdmissionFromPreviousLifecycle(
                            peerRid, expected.lifecycleGeneration());
            }
        } else if (peer != null) {
            return false;
        }
        if (!hasPeerExpectation(peerRid)) knownPeerChannels.remove(peerRid);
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
                        var submission = new CompletableFuture<Void>();
                        var exchange =
                                sameRoute
                                        ? current.next(submission)
                                        : new HelloExchange(peerRid, generation, submission, null);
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
            removeEndedAdmissionOnLane(peer);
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
                                    return sendHello(exchange);
                                })
                        .thenCompose(stage -> stage)
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure == null) exchange.submission.complete(null);
                                    else exchange.submission.completeExceptionally(failure);
                                });
            }
            tick.probes().forEach(this::sendProbe);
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

    private void sendProbe(ZLinkServiceLivenessRegistry.Probe probe) {
        try {
            sendLiveness(probe.nodeRoutingId(), encodeProbe(probe.probeId()));
        } catch (RuntimeException failure) {
            // Existing timeout policy owns eviction after transient send failure.
        }
    }

    CompletionStage<Void> sendLiveness(RoutingId target, List<byte[]> frames) {
        return port.send(requireStarted(), target, frames);
    }

    static List<byte[]> encodeProbe(long probeId) {
        return encodeLiveness(
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(
                                ServiceWireV1.LivenessProbe.newBuilder().setProbeId(probeId)));
    }

    static List<byte[]> encodeAck(long probeId, Optional<ServiceWireV1.StoreTime> storeTime) {
        var ack = ServiceWireV1.LivenessAck.newBuilder().setProbeId(probeId);
        storeTime.ifPresent(ack::setStoreTime);
        return encodeLiveness(ServiceWireV1.ServiceRecord.newBuilder().setLivenessAck(ack));
    }

    private static List<byte[]> encodeLiveness(ServiceWireV1.ServiceRecord.Builder record) {
        return List.of(ZLinkServiceM6AWireCodec.encodeRecord(record.build()));
    }

    private static ServiceWireV1.ServiceRecord canonicalPrepareReply(
            ServiceWireV1.ServiceRecord reply) {
        Objects.requireNonNull(reply, "reply");
        if (!reply.hasRelocationReady() && !reply.hasRelocationFailed()) {
            throw new IllegalArgumentException(
                    "canonical relocation prepare reply must be READY or FAILED");
        }
        return reply;
    }

    private static boolean isOneWayCanonicalRelocationControl(CommandCase command) {
        return switch (command) {
            case RELOCATION_DATA, RELOCATION_CUTOVER, RELOCATION_STATE -> true;
            default -> false;
        };
    }

    private void discardEndedAdmissionFromPreviousLifecycle(RoutingId peer, long lifecycle) {
        if (lifecycle != 0) {
            Long withdrawn = withdrawnAdmittedLifecycles.get(peer);
            if (withdrawn != null && withdrawn != lifecycle)
                withdrawnAdmittedLifecycles.remove(peer);
        }
        var ended = endedAdmissions.get(peer);
        if (ended != null && lifecycle != 0 && ended.lifecycleGeneration() != lifecycle)
            removeEndedAdmissionOnLane(peer);
    }

    private void clearAdmittedWithdrawal(RoutingId peer, long lifecycle) {
        Long withdrawn = withdrawnAdmittedLifecycles.get(peer);
        if (withdrawn != null && (lifecycle == 0 || withdrawn == lifecycle))
            withdrawnAdmittedLifecycles.remove(peer);
    }

    private void markSelectedAdmittedWithdrawn(RoutingId peer) {
        var current = topology == null ? null : topology.peerOrNullFromOwner(peer);
        if (current != null)
            withdrawnAdmittedLifecycles.put(peer, current.descriptor().lifecycleGeneration());
    }

    private void syncEndedAdmissionsOnLane() {
        int retired = 0;
        for (var ended : endedAdmissions.values()) {
            if (ended.isRetired()) retired++;
        }
        retiredEndedAdmissionCount.set(retired);
        publishPeerObservation();
    }

    private void retireEndedAdmissionOnLane(RoutingId peer, long receiveSeq) {
        var ended = endedAdmissions.get(peer);
        if (ended != null) {
            endedAdmissions.put(peer, ended.markRetired(receiveSeq));
            syncEndedAdmissionsOnLane();
        }
        markSelectedAdmittedWithdrawn(peer);
    }

    private boolean removeEndedAdmissionOnLane(RoutingId peer) {
        var removed = endedAdmissions.remove(peer);
        if (removed == null) return false;
        syncEndedAdmissionsOnLane();
        var resolver = peerAuthorityResolver;
        if (resolver != null) {
            resolver.onEndedAdmissionRemoved(meshName, peer, removed.lifecycleGeneration());
        }
        return true;
    }

    private void clearRetiredEndedAdmissionsOnEmptyReceive(long startedReceiveSeq) {
        if (endedAdmissions.isEmpty()) return;
        List<Map.Entry<RoutingId, EndedAdmission>> removed = null;
        for (var it = endedAdmissions.entrySet().iterator(); it.hasNext(); ) {
            var entry = it.next();
            var ended = entry.getValue();
            if (ended.isRetired() && ended.retiredAfterReceiveSeq() < startedReceiveSeq) {
                if (removed == null) removed = new ArrayList<>();
                removed.add(entry);
                it.remove();
            }
        }
        if (removed != null) {
            syncEndedAdmissionsOnLane();
            var resolver = peerAuthorityResolver;
            if (resolver != null) {
                for (var entry : removed) {
                    resolver.onEndedAdmissionRemoved(
                            meshName, entry.getKey(), entry.getValue().lifecycleGeneration());
                }
            }
        }
    }

    /** Ends the peer's logical admission on the route it was admitted on. */
    boolean disconnectAdmitted(RoutingId peer, String connectionId) {
        ZLinkServiceTopologyRegistry current = topology;
        if (connectionId.isEmpty() || current == null || !current.disconnect(peer, connectionId)) {
            return false;
        }
        withdrawnAdmittedLifecycles.remove(peer);
        sessionSubmissions.disconnect(peer, new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
        var failure = new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
        operations.failMatching(
                failure,
                pending ->
                        pending instanceof SessionSealOperation operation
                                && peer.equals(operation.command.session().nodeRid()));
        pendingReplyRelays.forEach(
                (key, pending) -> {
                    if (peer.equals(key.sourceNodeRid())
                            && pendingReplyRelays.remove(key, pending)) {
                        pending.cancelTimeout();
                        pending.completion.completeExceptionally(
                                new ZlinkSubmitException(SubmitResult.NOT_CONNECTED));
                    }
                });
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

    private CompletionStage<Void> sendApplication(
            RoutingId target, List<byte[]> frames, BooleanSupplier current) {
        return port.send(requireStarted(), target, frames, current);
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
        return requestDurable(
                target,
                prepare,
                (frames, remaining, bindingAdmission, terminal) ->
                        port.requestTo(
                                requireStarted(),
                                target,
                                frames,
                                remaining,
                                decodeReply,
                                bindingAdmission,
                                terminal,
                                caller),
                timeout,
                admission,
                targetLifecycleGeneration,
                caller);
    }

    private <P, T> CompletionStage<T> requestDurable(
            RoutingId target,
            Supplier<P> prepare,
            ZLinkJavaDurableRequest.PreparedSubmit<P, T> submit,
            Duration timeout,
            CompletableFuture<Void> admission,
            long targetLifecycleGeneration,
            ZLinkServiceOperationRegistry.Operation<T> caller) {
        return ZLinkJavaDurableRequest.request(
                () -> {
                    requireStarted();
                    P prepared = prepare.get();
                    if (prepared == null)
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "remote request target fence is no longer valid");
                    return prepared;
                },
                submit,
                () -> requestRoute(target, targetLifecycleGeneration),
                (changed, ended) -> waitForPeer(target, caller, changed, ended),
                this::runAdmissionTurn,
                timeout,
                operations,
                admission,
                () -> connectionAttemptsFor(target),
                caller,
                telemetryHost,
                this::isDraining);
    }

    private boolean isDraining() {
        return state == MeshNodeState.DRAINING;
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

    private CompletionStage<List<byte[]>> requestApplication(
            RoutingId target,
            List<byte[]> frames,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            BooleanSupplier current) {
        ZLinkServiceOperationRegistry.Operation<List<byte[]>> caller =
                ZLinkServiceOperationRegistry.prepareOperation(ZLinkServiceOperationIds.next());
        return this.<List<byte[]>, List<byte[]>>requestDurable(
                target,
                () -> frames,
                (prepared, remaining, admission, terminal) -> {
                    if (!current.getAsBoolean())
                        throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                    return port.requestTo(
                            requireStarted(),
                            target,
                            prepared,
                            remaining,
                            messages -> messages.stream().map(Message::toByteArray).toList(),
                            admission,
                            terminal,
                            caller);
                },
                timeout,
                requestAdmission,
                0,
                caller);
    }

    // Read from Core only by this socket's receive observer. Owned by the transport lane.
    private List<ConnectionAttempt> connectionAttempts = List.of();
    // The removal revision at that read. Owned by the transport lane.
    private long connectionAttemptsReadAt;
    // A reconnect may already have replaced the generation the receive pump last observed.
    private final Set<RoutingId> pendingRouteRemovals = ConcurrentHashMap.newKeySet();

    private PeerRouteObservation requestRoute(RoutingId target, long generation) {
        // The first request attempt can run outside the transport lane. The owner
        // publishes the new route before clearing the pending observation.
        boolean pending = pendingRouteRemovals.contains(target);
        var route = observePeerRoute(target, generation);
        if (route.ready() && pending)
            return new PeerRouteObservation(route.selectedGeneration(), false, route.expectation());
        return route;
    }

    // Advanced by the descriptor lane before and after each disconnect attempt.
    private volatile long connectionRemovalRevision;

    List<ConnectionAttempt> connectionAttemptsForTest() {
        return connectionAttempts;
    }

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

    CompletionStage<Void> runAdmissionTurn(Runnable action) {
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
            Function<Duration, CompletionStage<?>> submit) {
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
            Function<Duration, CompletionStage<?>> submit,
            long targetLifecycleGeneration) {
        if (requestAdmission != null)
            caller.whenComplete(
                    (reply, failure) -> {
                        if (failure != null) requestAdmission.completeExceptionally(failure);
                    });
        return ZLinkJavaDurableRequest.attempt(
                List::of,
                (ignored, remaining, admission, completed) -> {
                    // A later placement can reject its own attempt only (§5).
                    caller.tryMarkSubmissionStarted();
                    var submitted = submit.apply(remaining);
                    caller.markSubmissionAccepted();
                    return submitted;
                },
                () -> requestRoute(target, targetLifecycleGeneration),
                () -> connectionAttemptsFor(target),
                (changed, ended) -> waitForPeer(target, caller, changed, ended),
                this::runAdmissionTurn,
                registry,
                caller,
                terminal,
                requestAdmission,
                () -> Message.closeAll(frames),
                telemetryHost,
                this::isDraining);
    }

    /** A request that waits for its connection is not out, even when an earlier attempt was. */
    AutoCloseable waitForPeer(
            RoutingId target,
            ZLinkServiceOperationRegistry.Operation<?> caller,
            Runnable changed,
            Runnable ended) {
        caller.retractSent(port.sentRequests);
        AutoCloseable peerObserver =
                observeState(Objects.requireNonNull(target, "target"), changed, ended, caller);
        if (logicalClose.get() != null && caller.wasDefinitelyNotSubmitted()) ended.run();
        Runnable unregisterDrain = drainWaiters.register(changed);
        return () -> {
            unregisterDrain.run();
            peerObserver.close();
        };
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
        return ZLinkFrameworkJsonProfile.CONTENT_TYPE.equals(contentType)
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

    private UserSpotCreateAdmission admitUserSpotCreate(
            UserSpotOperationKey key, byte[] fingerprint) {
        return inUserSpotTerminalStateLane(
                () -> {
                    UserSpotCreateSlot existing = userSpotCreates.get(key);
                    if (existing != null) {
                        return MessageDigest.isEqual(existing.fingerprint, fingerprint)
                                ? new UserSpotCreateAdmission(existing, false, false)
                                : new UserSpotCreateAdmission(null, false, true);
                    }
                    UserSpotCreateSlot created = new UserSpotCreateSlot(fingerprint.clone());
                    userSpotCreates.put(key, created);
                    return new UserSpotCreateAdmission(created, true, false);
                });
    }

    UserSpotTerminalAdmission admitUserSpotClose(
            UserSpotOperationKey key, byte[] fingerprint, long deadlineUnixMs) {
        return inUserSpotTerminalStateLane(
                () -> {
                    long now = currentTimeMillis.getAsLong();
                    long nowNanos = nanoTime.getAsLong();
                    userSpotCloses
                            .entrySet()
                            .removeIf(
                                    entry ->
                                            entry.getValue().terminal.isDone()
                                                    && nowNanos
                                                                    - entry.getValue()
                                                                            .retentionDeadlineNanos
                                                            > 0);
                    UserSpotTerminalSlot existing = userSpotCloses.get(key);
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
                    userSpotCloses.put(key, created);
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
        private final CompletableFuture<ZLinkServiceRelocationWireCodec.ReplyRelayAck> completion =
                new CompletableFuture<>();
        private volatile ScheduledFuture<?> timeoutTask;

        private ReplyRelayPending(
                ZLinkServiceRelocationWireCodec.ReplyRelay relay,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource) {
            this.relay = relay;
            this.expectedSource = expectedSource;
        }

        private void armTimeout(ScheduledFuture<?> task) {
            timeoutTask = task;
            if (completion.isDone()) task.cancel(false);
        }

        private void cancelTimeout() {
            ScheduledFuture<?> current = timeoutTask;
            if (current != null) {
                current.cancel(false);
            }
        }
    }

    private static final class UserSpotCreateSlot {
        private final byte[] fingerprint;
        final CompletableFuture<UserSpotTerminalReply> terminal = new CompletableFuture<>();

        private UserSpotCreateSlot(byte[] fingerprint) {
            this.fingerprint = fingerprint;
        }
    }

    private record UserSpotCreateAdmission(
            UserSpotCreateSlot slot, boolean owner, boolean fingerprintMismatch) {}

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
            ZLinkServiceM6AWireCodec.ApplicationPayload application) {}

    private record PeerIntent(
            String endpoint,
            RoutingId expectedRoutingId,
            long expectedLifecycleGeneration,
            String expectedSecurityIdentity,
            long createdAtMs) {}

    private record AutomaticNotRequiredPeer(
            String endpoint, long lifecycleGeneration, long observedAtMs) {}
}
