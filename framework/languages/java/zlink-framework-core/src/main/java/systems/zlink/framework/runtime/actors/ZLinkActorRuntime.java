package systems.zlink.framework.runtime.actors;

import static systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.BINARY_CONTENT_TYPE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorCallbackCancellation;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorCreateCall;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.actors.ZLinkActorDirectory;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.actors.ZLinkActorGetOrCreateCall;
import systems.zlink.framework.actors.ZLinkActorJoinCall;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.actors.ZLinkActorManager;
import systems.zlink.framework.actors.ZLinkActorRelocationAdapter;
import systems.zlink.framework.actors.ZLinkBoundSession;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.actors.ZLinkSessionBindingIdentity;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.actors.ZLinkActorContextState.AuthorityEnd;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdmissionKey;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendObject;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkDiscardedExecutionException;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementAllocationState;
import systems.zlink.framework.runtime.internal.messaging.ZLinkLocalActorJoiner;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.runtime.messaging.ZLinkRequestDeadline;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.spots.SpotHandle;
import systems.zlink.framework.spots.SpotHandleResolver;
import systems.zlink.framework.spots.SpotRef;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public final class ZLinkActorRuntime implements ZLinkActorManager, ZLinkActorDirectory {
    private final ZLinkActorManagerCalls callFactories;

    private static final Logger LOGGER = Logger.getLogger(ZLinkActorRuntime.class.getName());

    @FunctionalInterface
    public interface CreatedNotifier {
        CompletionStage<ZLinkActorCreateResponse> notify(
                RoutingId nodeRid,
                ZLinkActor actor,
                ZLinkMessage createRequest,
                Object createContext,
                long deadlineUnixMs);
    }

    /**
     * Framework-internal view of one captured Actor packet during a failed remote move. The host
     * uses it to put the packet back through the normal local serial dispatch path.
     */
    public static final class TransferBacklogPacket implements AutoCloseable {
        private final ZLinkStreamHeader header;
        private final Message payload;
        private final WireRecord acceptedJournalRecord;

        private TransferBacklogPacket(ZLinkActorHandoffPacket packet) {
            this.header = packet.header();
            this.payload = Message.from(packet.payload());
            this.acceptedJournalRecord = packet.acceptedJournalRecord();
        }

        public ZLinkStreamHeader header() {
            return header;
        }

        public Message payload() {
            return payload;
        }

        public WireRecord acceptedJournalRecord() {
            return acceptedJournalRecord;
        }

        @Override
        public void close() {
            payload.close();
        }
    }

    @FunctionalInterface
    public interface LocalActorJoiner {
        CompletionStage<systems.zlink.framework.spots.ZLinkSpotActorJoinResult> join(
                ZLinkActor actor, String spotId, Message request, long deadlineNanos);
    }

    @FunctionalInterface
    public interface CreationSubmitter {
        CompletionStage<ZLinkActorCreateResult> submit(
                String actorId,
                String actorType,
                ZLinkMessage createRequest,
                boolean getOrCreate,
                Duration timeout,
                Creation acceptedCreation);
    }

    @FunctionalInterface
    public interface EntrySpotTargetSelector {
        CompletionStage<EntrySpotTarget> select(String actorType, Duration timeout);
    }

    @FunctionalInterface
    public interface MessageFollowNoticeSender {
        CompletionStage<Void> send(
                RoutingId sourceNodeRid, ZLinkServiceMessageFollowWireCodec.Notice notice);
    }

    private record CreationMesh(
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            ZLinkActorTransferRegistry transfers,
            ZLinkInternalMeshNode node,
            ZLinkActorCreationCoordinator coordinator) {}

    public record EntrySpotTarget(SpotTransportAddress address) {
        public EntrySpotTarget {
            Objects.requireNonNull(address, "address");
            Objects.requireNonNull(address.targetNodeRid(), "nodeRid");
            systems.zlink.framework.runtime.internal.spots.ZLinkSpotIdValidator.requireValid(
                    address.spotId());
        }

        public EntrySpotTarget(RoutingId nodeRid, String spotId) {
            this(
                    new SpotTransportAddress(
                            null,
                            nodeRid,
                            spotId,
                            0L,
                            systems.zlink.framework.spots.ZLinkSpotKind.ENTRY));
        }

        public RoutingId nodeRid() {
            return address.targetNodeRid();
        }

        public String spotId() {
            return address.spotId();
        }
    }

    private final ZLinkInternalSpotNode primarySpotNode;
    private volatile java.util.function.Function<String, ZLinkInternalSpotNode>
            actorSpotNodeResolver;
    private final java.util.function.LongSupplier joinNanoTime;
    volatile String meshName;
    private final ConcurrentHashMap<
                    String, systems.zlink.framework.runtime.internal.metrics.ZLinkPopulationMetrics>
            populationMetrics = new ConcurrentHashMap<>();

    private void recordActorCount(String actorMesh, long delta) {
        populationMetrics
                .computeIfAbsent(
                        actorMesh,
                        name ->
                                new systems.zlink.framework.runtime.internal.metrics
                                        .ZLinkPopulationMetrics(
                                        ZLinkRuntimeMetrics.Metric.ACTOR_COUNT,
                                        Map.of(ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(), name)))
                .add(delta);
    }

    private final Map<String, Class<? extends ZLinkActorFactory>> factories;
    private BiPredicate<String, String> actorRelocationDisabled =
            (ignoredMesh, ignoredType) -> false;
    private final ZLinkActorTransferRegistry actorTransfers;
    // This runtime is the owner of the registry, dispatch admission and actor
    // creation state.  Public synchronous queries retain their timing by
    // joining a short lane turn before returning.
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private final Duration defaultRequestTimeout;
    private final Duration messageFollowDuration;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkHandlerActivator handlerFactory;
    private final ZLinkStreamCodec defaultStreamCodec;
    final ActorRegistry actorRegistry = new ActorRegistry();
    private volatile Runnable countChanged = () -> {};
    private static final java.util.logging.Logger COUNT_LOGGER =
            java.util.logging.Logger.getLogger(ZLinkActorRuntime.class.getName());
    final ZLinkActorDispatchSerials dispatches;
    volatile Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>
            actorDispatchTargetResolver = actorRegistry::standaloneDispatchTarget;
    private volatile Function<ZLinkActor, ZLinkActorDispatchTarget> currentDispatchTarget =
            ignored -> null;
    final ZLinkActorTransferHandoff handoff = new ZLinkActorTransferHandoff();
    private final Map<String, CompletableFuture<Void>> actorCreationTails = new HashMap<>();
    private Consumer<String> actorTimerDisposer = ignored -> {};

    public void setActorTimerDisposer(Consumer<String> disposer) {
        actorTimerDisposer = Objects.requireNonNull(disposer);
    }

    private CreatedNotifier createdNotifier =
            (ignoredNode, ignoredActor, ignoredRequest, ignoredContext, ignoredDeadline) ->
                    CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
    private Supplier<Object> actorCreateContextSupplier = () -> null;
    private Function<ZLinkActor, CompletionStage<Void>> disconnectedNotifier =
            ignored -> CompletableFuture.completedFuture(null);
    private ZLinkLocalActorJoiner localActorJoiner =
            (actor, spotId, request, contentType, deadlineNanos) ->
                    CompletableFuture.failedFuture(
                            new ZLinkConfigurationException("local Actor Join is unavailable"));
    private Function<String, ZLinkSpot<?>> spotResolver = ignored -> null;
    private SpotTransportAddressResolver remoteAddressResolver;
    private final Object relocationDiscardLock = new Object();
    private int relocationDiscardTrackingDepth;
    private final Map<String, Long> executionDiscardedGenerations = new HashMap<>();
    private final Set<String> relocationDiscardedActorIds = new java.util.LinkedHashSet<>();
    final ZLinkActorLocationCoordinator locations =
            new ZLinkActorLocationCoordinator(actorRegistry::actorType);
    private ZLinkChannelRuntime routedTransport;
    private ZLinkActorSpotJoinCall.TransferTransport actorJoinTransferTransport;
    private ZLinkInternalMeshNode primaryMeshNode;
    private Supplier<String> sourceEntrySpotId = () -> "";
    // Shared flow tracer (installed by the host); null = no tracing wired.
    private ZLinkMessageFlowTracer flow;
    private volatile boolean draining;
    private final AtomicReference<CompletableFuture<Void>> closeStage = new AtomicReference<>();
    private volatile boolean relocating;
    // Creations of this host without a target command. They take no MeshNode activation admission.
    private final ZLinkActivationAdmission localCreations =
            new ZLinkActivationAdmission(Integer.MAX_VALUE);

    private final Map<String, CreationMesh> creationMeshes = new HashMap<>();
    private volatile CreationSubmitter creationSubmitter;
    private final ConcurrentMap<String, Set<AcceptedHandoffOperation>> acceptedHandoffOperations =
            new ConcurrentHashMap<>();
    private volatile EntrySpotTargetSelector entrySpotTargetSelector;
    private ZLinkRelayMetadataPolicy metadataPolicy = ZLinkRelayMetadataPolicy.EMPTY;
    private volatile ZLinkLocationRepository actorJoinAuthorityStore;
    volatile ZLinkActorJoinRelocationPort actorJoinRelocationPort;
    private volatile MessageFollowNoticeSender messageFollowNoticeSender;

    /**
     * Submits a binding transition to this runtime's owner lane. Work that already runs in that
     * turn, such as a completion continuation inside it, runs inline.
     */
    private <T> CompletionStage<T> inOwnerTurn(Supplier<T> work) {
        if (!stateLane.isOnLane()) {
            return stateLane.runAsync(work);
        }
        try {
            return CompletableFuture.completedFuture(work.get());
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    public void beginDrain() {
        draining = true;
        localCreations.beginShutdown();
    }

    public void sealAdmissionsForShutdown() {
        localCreations.beginShutdown();
    }

    boolean relocationRecoveryStopped() {
        return draining;
    }

    /** Refuses new Actors and Joins. The stage ends with the local creations admitted before. */
    public CompletionStage<Void> beginRelocation() {
        relocating = true;
        return localCreations.beginRelocation();
    }

    public void cancelRelocation() {
        localCreations.cancelRelocation();
        if (!localCreations.isShuttingDown()) {
            relocating = false;
        }
    }

    /** What the relocation check of one local Actor depends on. */
    public record RelocationActor(
            String actorId,
            long objectGeneration,
            String actorType,
            String meshName,
            String spotId) {}

    /**
     * @param settled the Actor is not being created, moved, joined or destroyed
     */
    public record RelocationActorState(RelocationActor actor, boolean settled) {}

    /** Reads every local Actor with its membership in one lane turn. */
    public List<RelocationActorState> relocationActors() {
        var closing = dispatches.destroyClosingState();
        var pending = new HashSet<String>();
        var teardowns = dispatches.runningTeardowns();
        teardowns.forEach(
                (actorId, future) -> {
                    if (!closing.accepted().contains(actorId)) pending.add(actorId);
                });
        return inStateLane(
                () ->
                        actorRegistry.entries().stream()
                                .filter(
                                        entry ->
                                                !closing.accepted()
                                                        .contains(entry.context().actorId()))
                                .map(
                                        entry -> {
                                            var context = entry.context();
                                            return new RelocationActorState(
                                                    new RelocationActor(
                                                            context.actorId(),
                                                            context.objectGeneration(),
                                                            entry.actorType(),
                                                            context.meshName(),
                                                            context.joinedSpotId()),
                                                    entry.settled()
                                                            && !pending.contains(
                                                                    context.actorId()));
                                        })
                                .sorted(Comparator.comparing(state -> state.actor().actorId()))
                                .toList());
    }

    /**
     * True while a local creation, Join, move or unconfirmed Actor activation runs. Destroy
     * teardown and {@code Closing} CAS are excluded so closing the last object does not wait for a
     * relocation target (Host relocation §5.1, §7).
     */
    public boolean hasInFlightPlacement() {
        if (localCreations.snapshot().active() > 0) {
            return true;
        }
        var closing = dispatches.destroyClosingState();
        return inStateLane(
                () ->
                        actorRegistry.entries().stream()
                                .filter(
                                        entry ->
                                                !closing.accepted()
                                                        .contains(entry.context().actorId()))
                                .anyMatch(entry -> !entry.settled()));
    }

    public boolean wasDiscardedByExecutionRightLoss(String actorId, long expectedGeneration) {
        // The execution fence closes before its cleanup callback records the generation.
        var context = actorRegistry.currentContext(actorId);
        if (context != null
                && context.execution != null
                && context.execution.discarded()
                && (expectedGeneration == 0L || context.objectGeneration() == expectedGeneration)) {
            return true;
        }
        Long discardedGeneration;
        synchronized (relocationDiscardLock) {
            discardedGeneration = executionDiscardedGenerations.get(actorId);
        }
        if (discardedGeneration == null) {
            return false;
        }
        return expectedGeneration == 0L
                || discardedGeneration == 0L
                || discardedGeneration == expectedGeneration;
    }

    public int executionDiscardedRecordCount() {
        synchronized (relocationDiscardLock) {
            return executionDiscardedGenerations.size() + relocationDiscardedActorIds.size();
        }
    }

    public systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
            currentOwnerToken() {
        return locations.currentOwnerToken();
    }

    public boolean isSourceOwnerLeaseLost(
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
                    sourceOwner) {
        if (sourceOwner != null) {
            return !locations.holdsOwnerLease(sourceOwner);
        }
        var current = locations.currentOwnerToken();
        return current == null || !locations.holdsOwnerLease(current);
    }

    public AutoCloseable beginRelocationDiscardTracking() {
        synchronized (relocationDiscardLock) {
            if (++relocationDiscardTrackingDepth == 1) {
                executionDiscardedGenerations.clear();
                relocationDiscardedActorIds.clear();
            }
        }
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        return () -> {
            if (closed.compareAndSet(false, true)) {
                synchronized (relocationDiscardLock) {
                    if (relocationDiscardTrackingDepth > 0
                            && --relocationDiscardTrackingDepth == 0) {
                        executionDiscardedGenerations.clear();
                        relocationDiscardedActorIds.clear();
                    }
                }
            }
        };
    }

    public List<String> snapshotDiscardedDuringRelocation() {
        synchronized (relocationDiscardLock) {
            return List.copyOf(relocationDiscardedActorIds);
        }
    }

    public record RelocationActorSnapshot(
            ZLinkActor actor, long generation, java.util.function.BooleanSupplier destroyed) {}

    public RelocationActorSnapshot relocationActorSnapshot(String actorId) {
        return actorRegistry.relocationSnapshot(actorId);
    }

    /**
     * Returns the {@code Closing} CAS decision stage for {@code actorId}, or {@code null} when no
     * destroy is registered.
     */
    public CompletionStage<Boolean> destroyClosingDecision(String actorId) {
        return dispatches.closingDecision(actorId);
    }

    /**
     * Re-reads Store authority for Actor destroys whose {@code Closing} CAS was uncertain, using
     * the owner-lease heartbeat hook instead of a separate timer.
     */
    public CompletionStage<Void> reconcileUncertainDestroys() {
        return dispatches.reconcileUncertainDestroys();
    }

    /**
     * Ends when every Join, move, and in-flight {@code Closing} CAS has settled, without waiting
     * for post-CAS teardown cleanup (Host relocation §12). Uncertain {@code Closing} destroys start
     * or join their authority re-read.
     */
    public CompletionStage<Void> awaitMembershipSettled() {
        var running = new ArrayList<CompletableFuture<Void>>();
        running.add(dispatches.awaitPendingDestroyDecisions().toCompletableFuture());
        actorRegistry.contexts().forEach(context -> running.add(context.membershipSettled()));
        return CompletableFuture.allOf(
                running.stream()
                        .map(stage -> stage.handle((ignored, failure) -> null))
                        .toArray(CompletableFuture[]::new));
    }

    public void setActorJoinAuthorityStore(ZLinkLocationRepository authority) {
        actorJoinAuthorityStore = authority;
    }

    /**
     * Reads the canonical Actor Authority row used to fence remote Join admission. Spec 51 §9 makes
     * this row, rather than the legacy private packet's actorType, the receiver's stable-type
     * source.
     */
    public CompletionStage<ActorJoinAuthority> readActorJoinAuthority(String actorId) {
        ZLinkLocationRepository store = actorJoinAuthorityStore;
        if (store == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Actor Join Location Store is unavailable"));
        }
        final String key;
        try {
            key = ZLinkAuthorityKeyCodec.actor(actorId);
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor Join Authority key is invalid: " + actorId,
                            error));
        }
        try {
            return store.read(key, () -> false)
                    .handle(
                            (read, error) -> {
                                if (error != null) {
                                    throw new CompletionException(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "Actor Join could not read its Authority row",
                                                    error));
                                }
                                if (read instanceof ZLinkAuthorityMissing) {
                                    throw new CompletionException(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                                    "Actor Join Authority row is missing: "
                                                            + actorId));
                                }
                                if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                    throw new CompletionException(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "Actor Join Authority row could not be read: "
                                                            + actorId));
                                }
                                if (snapshot.allocation().state()
                                                != ZLinkPlacementAllocationState.ACTIVE
                                        || snapshot.allocation().objectKind()
                                                != ZLinkPlacementObjectKind.ACTOR
                                        || snapshot.objectGeneration() <= 0
                                        || snapshot.authorityOwnerGeneration() <= 0
                                        || snapshot.ownerLeaseGeneration() <= 0
                                        // lifecycle generation is a full-range opaque token:
                                        // only zero represents absence.
                                        || snapshot.allocation().descriptorLifecycleGeneration()
                                                == 0) {
                                    throw new CompletionException(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                                    "Actor Join Authority row has an incomplete"
                                                            + " route fence: "
                                                            + actorId));
                                }
                                return new ActorJoinAuthority(
                                        snapshot.allocation().stableType(),
                                        snapshot.objectGeneration(),
                                        snapshot.allocation().descriptor().rid(),
                                        snapshot.allocation().descriptorLifecycleGeneration(),
                                        snapshot.authorityOwnerGeneration(),
                                        snapshot.ownerLeaseGeneration());
                            });
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Actor Join could not start its Authority read",
                            error));
        }
    }

    public record ActorJoinAuthority(
            String stableType,
            long objectGeneration,
            RoutingId ownerNodeRid,
            long ownerNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration) {}

    public void setActorJoinRelocationPort(ZLinkActorJoinRelocationPort port) {
        actorJoinRelocationPort = Objects.requireNonNull(port, "port");
    }

    CompletionStage<Void> awaitActorTargetPublication(
            String meshName, ZLinkBackendActorRef actor, long deadlineNanos) {
        var port = actorJoinRelocationPort;
        return port == null
                ? CompletableFuture.completedFuture(null)
                : port.awaitTargetPublication(meshName, actor, deadlineNanos);
    }

    CompletionStage<ZLinkActorJoinRelocationPort.Submission> relocateActorJoin(
            ZLinkActorJoinRelocationPort.Goal goal, Duration timeout) {
        locations.ensureOwnerAdmissionOpen();
        ZLinkActorJoinRelocationPort port = actorJoinRelocationPort;
        if (port == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "canonical Actor Join relocation is not installed"));
        }
        return port.relocate(goal, timeout);
    }

    public void admitActorJoin(ZLinkActorJoinRelocationPort.Admission admission) {
        ZLinkActorJoinRelocationPort port = actorJoinRelocationPort;
        if (port == null) {
            throw new ZLinkConfigurationException(
                    "canonical Actor Join relocation is not installed");
        }
        port.admit(admission);
    }

    public void admitCanonicalActorJoin(
            ZLinkActorJoinRelocationPort.CanonicalAdmission admission,
            systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission.Permit admissionPermit) {
        ZLinkActorJoinRelocationPort port = actorJoinRelocationPort;
        if (port == null) {
            throw new ZLinkConfigurationException(
                    "canonical Actor Join relocation is not installed");
        }
        port.admitCanonical(admission, admissionPermit);
    }

    CompletionStage<Boolean> isActorRelocationDisabled(String actorId, String actorMeshName) {
        return actorRegistry
                .actorTypeAsync(actorId)
                .thenApply(type -> actorRelocationDisabled.test(actorMeshName, type));
    }

    /**
     * Completes after every admitted Actor turn, including a yielded terminal continuation, has
     * reached its terminal boundary.
     */
    public CompletionStage<Void> awaitDrainBarrier() {
        return dispatches.awaitQuiescence();
    }

    public boolean drainComplete() {
        for (ActorEntry entry : actorRegistry.entries()) {
            if (entry.context().moving()) {
                return false;
            }
        }
        return true;
    }

    public Set<String> activeActorTypes() {
        return actorRegistry.entries().stream()
                .map(ActorEntry::actorType)
                .collect(Collectors.toUnmodifiableSet());
    }

    public List<String> activeActorIds() {
        return inStateLane(
                () ->
                        actorRegistry.entries().stream()
                                .map(entry -> entry.actor().context().actorId())
                                .sorted()
                                .toList());
    }

    /** Actors activated on the named MeshNode in this process. */
    public int activeActorCount(String meshName) {
        return (int)
                actorRegistry.entries().stream()
                        .filter(entry -> meshName.equals(entry.context().meshName()))
                        .count();
    }

    public CompletionStage<Integer> handoffActorsToEntrySpot(
            String actorType, String routeChannelName, RoutingId targetNodeRid) {
        if (actorType == null
                || actorType.isBlank()
                || routeChannelName == null
                || routeChannelName.isBlank()
                || targetNodeRid == null) {
            return CompletableFuture.completedFuture(0);
        }
        CompletionStage<Integer> transferred = CompletableFuture.completedFuture(0);
        for (ActorEntry entry : actorRegistry.entries()) {
            if (!actorType.equals(entry.actorType())) {
                continue;
            }
            transferred =
                    transferred.thenCompose(
                            count ->
                                    handoffActorToEntrySpot(entry, routeChannelName, targetNodeRid)
                                            .thenApply(moved -> moved ? count + 1 : count));
        }
        return transferred;
    }

    private CompletionStage<Boolean> handoffActorToEntrySpot(
            ActorEntry entry, String routeChannelName, RoutingId targetNodeRid) {
        DefaultActorContext context = entry.context();
        CompletionStage<Void> readyToMove =
                context.moving()
                        ? context.moveCompletion()
                        : CompletableFuture.completedFuture(null);
        return readyToMove
                .thenCompose(ignored -> awaitActorDispatch(entry.actor()))
                .thenCompose(
                        ignored -> {
                            ActorEntry current =
                                    actorRegistry.entry(entry.actor().context().actorId());
                            if (current != entry
                                    || context.actorRef() == null
                                    || !context.actorRef()
                                            .nodeRid()
                                            .equals(ownerNode(context.meshName()).routingId())) {
                                return CompletableFuture.completedFuture(false);
                            }
                            return submitDrainHandoff(
                                    context,
                                    routeChannelName,
                                    targetNodeRid,
                                    ZLinkActorSpotJoinCall.newOperationId(),
                                    System.nanoTime() + defaultRequestTimeout.toNanos());
                        });
    }

    private CompletionStage<Void> awaitActorDispatch(ZLinkActor actor) {
        return submitActorDispatch(
                actor.context().actorId(), () -> CompletableFuture.completedFuture(null));
    }

    private CompletionStage<Boolean> submitDrainHandoff(
            DefaultActorContext context,
            String routeChannelName,
            RoutingId targetNodeRid,
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos) {
        ZLinkActorSpotJoinCall.Request request = ZLinkActorSpotJoinCall.Request.empty();
        CompletionStage<Boolean> attempt =
                new ZLinkActorSpotJoinCall(
                                context,
                                routeChannelName,
                                targetNodeRid,
                                request,
                                defaultRequestTimeout,
                                context.spotJoinServices())
                        .execute(operationId, deadlineNanos)
                        .thenApply(result -> result instanceof ZLinkActorJoinOutcome.Accepted);
        return attempt.whenComplete((moved, failure) -> request.body().close());
    }

    public void setMessageFlowTracer(ZLinkMessageFlowTracer flow) {
        this.flow = flow;
    }

    void reportSessionPushEncodeFailure(ZLinkActor actor, Object message, Throwable failure) {
        if (flow != null) {
            flow.reportEncodeFailure(
                    ZLinkDispatchErrorSurface.STREAM_SESSION,
                    ZLinkDispatchMessageKind.SEND,
                    ZLinkPayloadEncoding.resolvePacketName(message),
                    null,
                    null,
                    actor.context().actorId(),
                    failure);
        }
    }

    ZLinkFlowContext.Scope enterApplicationFlow() {
        return ZLinkFlowContext.enterCurrentOrCreate(
                ZLinkFlowOrigin.APPLICATION, flow != null && flow.captureEnabled());
    }

    public void setMetadataPolicy(Set<String> sessionToActorKeys, Set<String> actorToSessionKeys) {
        metadataPolicy = new ZLinkRelayMetadataPolicy(sessionToActorKeys, actorToSessionKeys);
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Duration defaultRequestTimeout,
            ZLinkMessageSerializer serializer) {
        this(
                spotNode,
                factories,
                Map.of(),
                defaultRequestTimeout,
                Duration.ofSeconds(5),
                serializer,
                ZLinkHandlerActivator.reflection(),
                ZLinkStreamCodec.JSON);
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Duration defaultRequestTimeout,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory) {
        this(
                spotNode,
                factories,
                Map.of(),
                defaultRequestTimeout,
                Duration.ofSeconds(5),
                serializer,
                handlerFactory,
                ZLinkStreamCodec.JSON);
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters,
            Duration defaultRequestTimeout,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkStreamCodec defaultStreamCodec) {
        this(
                spotNode,
                factories,
                transferAdapters,
                defaultRequestTimeout,
                Duration.ofSeconds(5),
                serializer,
                handlerFactory,
                defaultStreamCodec);
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters,
            Duration defaultRequestTimeout,
            Duration messageFollowDuration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkStreamCodec defaultStreamCodec,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission) {
        this(
                spotNode,
                factories,
                transferAdapters,
                defaultRequestTimeout,
                messageFollowDuration,
                new ZLinkLocationOptions(),
                serializer,
                handlerFactory,
                defaultStreamCodec,
                admission,
                null);
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters,
            Duration defaultRequestTimeout,
            Duration messageFollowDuration,
            ZLinkLocationOptions locationOptions,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkStreamCodec defaultStreamCodec,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            Executor serialExecutor) {
        this(
                spotNode,
                factories,
                transferAdapters,
                defaultRequestTimeout,
                messageFollowDuration,
                locationOptions,
                serializer,
                handlerFactory,
                defaultStreamCodec,
                admission,
                serialExecutor,
                System::nanoTime);
    }

    // The sibling host package uses this constructor to pass its internal test clock. The
    // runtime package is not exported by this module, so this does not expand the public contract.
    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters,
            Duration defaultRequestTimeout,
            Duration messageFollowDuration,
            ZLinkLocationOptions locationOptions,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkStreamCodec defaultStreamCodec,
            BiFunction<
                            ZLinkBackendObject,
                            ZLinkBackendAdmissionKey,
                            BiFunction<Supplier<Boolean>, Runnable, CompletionStage<Void>>>
                    admission,
            Executor serialExecutor,
            java.util.function.LongSupplier joinNanoTime) {
        if (serializer == null) {
            throw new ZLinkConfigurationException("serializer is required");
        }
        if (handlerFactory == null) {
            throw new ZLinkConfigurationException("handlerFactory is required");
        }
        this.primarySpotNode = spotNode;
        this.actorSpotNodeResolver =
                name -> name != null && name.equals(meshName) ? this.primarySpotNode : null;
        this.joinNanoTime = Objects.requireNonNull(joinNanoTime, "joinNanoTime");
        this.dispatches =
                new ZLinkActorDispatchSerials(
                        this,
                        serialExecutor,
                        actorId -> actorDispatchTargetResolver.apply(actorId));
        this.meshName = spotNode.routingId().toString();
        this.factories = Map.copyOf(factories);
        this.defaultRequestTimeout = defaultRequestTimeout;
        this.callFactories =
                new ZLinkActorManagerCalls(
                        ignored -> this,
                        defaultRequestTimeout,
                        java.util.function.UnaryOperator.identity());
        this.messageFollowDuration =
                messageFollowDuration == null ? Duration.ofSeconds(5) : messageFollowDuration;
        Objects.requireNonNull(locationOptions, "locationOptions");
        this.serializer = serializer;
        this.handlerFactory = handlerFactory;
        this.actorTransfers = new ZLinkActorTransferRegistry(transferAdapters, handlerFactory);
        this.defaultStreamCodec =
                defaultStreamCodec == null ? ZLinkStreamCodec.JSON : defaultStreamCodec;
    }

    public ZLinkActorRuntime(
            ZLinkInternalSpotNode spotNode,
            Map<String, Class<? extends ZLinkActorFactory>> factories,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters,
            Duration defaultRequestTimeout,
            Duration messageFollowDuration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkStreamCodec defaultStreamCodec) {
        this(
                spotNode,
                factories,
                transferAdapters,
                defaultRequestTimeout,
                messageFollowDuration,
                serializer,
                handlerFactory,
                defaultStreamCodec,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")));
    }

    public void setMeshName(String meshName) {
        if (meshName == null || meshName.isBlank()) {
            throw new ZLinkConfigurationException("meshName is required");
        }
        this.meshName = meshName;
    }

    public void setActorDispatchTargetResolver(
            Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>
                    resolver) {
        actorDispatchTargetResolver =
                resolver == null ? actorRegistry::standaloneDispatchTarget : resolver;
    }

    /** Names the target of an Actor without waiting; null leaves it to the resolver. */
    public void setCurrentDispatchTarget(Function<ZLinkActor, ZLinkActorDispatchTarget> current) {
        currentDispatchTarget = Objects.requireNonNull(current, "current");
    }

    public void setCountChanged(Runnable callback) {
        countChanged = callback == null ? () -> {} : callback;
    }

    private void signalCountChanged() {
        try {
            countChanged.run();
        } catch (RuntimeException failure) {
            COUNT_LOGGER.log(
                    java.util.logging.Level.WARNING, "Actor count observer failed", failure);
        }
    }

    public String meshName() {
        return meshName;
    }

    @Override
    public ZLinkActorCreateCall create(String actorId, String actorType) {
        rejectAfterRelocationReady("Actor create");
        return callFactories.create(actorId, actorType);
    }

    CompletionStage<ZLinkActorCreateResult> rejectionIfNotAcceptingCreation(String actorId) {
        ZLinkFrameworkException closed = closedForCreation(actorId);
        return closed != null ? CompletableFuture.failedFuture(closed) : null;
    }

    void requireCreationAdmissionOpen(String actorId) {
        ZLinkFrameworkException closed = closedForCreation(actorId);
        if (closed != null) {
            throw closed;
        }
    }

    private ZLinkFrameworkException closedForCreation(String actorId) {
        return ZLinkActivationAdmission.closedException(
                draining || localCreations.isShuttingDown(), relocating, "Actor '" + actorId + "'");
    }

    CompletionStage<ZLinkActorCreateResult> submitCreate(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean getOrCreate,
            String selectedMesh,
            Duration timeout) {
        requireActorId(actorId);
        ZLinkFrameworkException closed = closedForCreation(actorId);
        if (closed != null) {
            return CompletableFuture.failedFuture(closed);
        }
        if (selectedMesh == null && creationMeshes.size() > 1) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            "Multiple object Meshes are configured. Specify inMesh()."));
        }
        String name = selectedMesh;
        if (name == null) {
            name = creationMeshes.isEmpty() ? meshName : creationMeshes.keySet().iterator().next();
        }
        var mesh = creationMeshes.get(name);
        if (mesh == null && (!creationMeshes.isEmpty() || !name.equals(meshName))) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            "Actor Mesh was not found: " + name));
        }
        CreationSubmitter submitter = mesh == null ? creationSubmitter : mesh.coordinator();
        ZLinkHandlerTurn turn = ZLinkSpotCloseCallAccess.currentHandlerTurn();
        CompletionStage<Void> destroying =
                turn == null ? null : dispatches.acceptanceAskedBy(actorId, turn);
        if (destroying == null) {
            return submitAdmittedCreate(
                    submitter, actorId, actorType, createRequest, getOrCreate, timeout);
        }
        // Spec 03-spot-actor/04-actor-model §6.5: that destroy can need the end of this turn, so
        // the call does not wait for it. A refused destroy leaves the Actor as it was.
        return destroying
                .handle((accepted, refused) -> refused == null)
                .thenCompose(
                        accepted ->
                                accepted
                                        ? CompletableFuture.failedFuture(
                                                ZLinkFrameworkErrorOrigin.framework(
                                                        getOrCreate
                                                                ? ZLinkFrameworkErrorKind
                                                                        .INVALID_OPERATION
                                                                : ZLinkFrameworkErrorKind
                                                                        .ALREADY_EXISTS,
                                                        "Actor was destroyed in this turn and can"
                                                                + " be created after the turn ends: "
                                                                + actorId))
                                        : submitAdmittedCreate(
                                                submitter,
                                                actorId,
                                                actorType,
                                                createRequest,
                                                getOrCreate,
                                                timeout));
    }

    private CompletionStage<ZLinkActorCreateResult> submitAdmittedCreate(
            CreationSubmitter submitter,
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean getOrCreate,
            Duration timeout) {
        final Creation acceptedCreation;
        try {
            acceptedCreation = locations.startCreation();
        } catch (ZLinkFrameworkException closed) {
            return CompletableFuture.failedFuture(closed);
        }
        if (submitter != null) {
            var submission =
                    ZLinkHandlerStages.fromStageSupplier(
                            () ->
                                    submitter.submit(
                                            actorId,
                                            actorType,
                                            createRequest,
                                            getOrCreate,
                                            timeout,
                                            acceptedCreation));
            return acceptedCreation == null
                    ? submission
                    : acceptedCreation.untilDispatch(submission);
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        CompletionStage<ZLinkActorCreateResult> operation =
                serializeActorCreation(
                        actorId,
                        () ->
                                getOrCreate
                                        ? getOrCreateActorOperation(
                                                actorId, actorType, createRequest, deadline)
                                        : createActorOperation(actorId, actorType, createRequest));
        if (acceptedCreation != null) operation = acceptedCreation.untilLost(operation);
        return ZLinkExecutionSubmission.orTimeout(
                operation.toCompletableFuture(), timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    private CompletionStage<ZLinkActorCreateResult> createActorOperation(
            String actorId, String actorType, ZLinkMessage createRequest) {
        AtomicReference<ZLinkActorCreateResponse> response = new AtomicReference<>();
        return createLocalActor(actorId, actorType, createRequest, true, response::set)
                .thenApply(
                        actor -> {
                            ZLinkActorCreateResponse admission = response.get();
                            return (ZLinkActorCreateResult)
                                    new ZLinkActorCreateResult.Created(
                                            publicRefFor(actor),
                                            admission == null ? null : admission.reply());
                        })
                .exceptionally(
                        error -> {
                            Throwable cause = unwrap(error);
                            if (cause instanceof ActorCreateRejected rejected) {
                                return new ZLinkActorCreateResult.Rejected(rejected.reply());
                            }
                            throw new CompletionException(cause);
                        });
    }

    private CompletionStage<ZLinkActor> createLocalActor(
            String actorId, String actorType, ZLinkMessage createRequest, boolean failIfExists) {
        return createLocalActor(actorId, actorType, createRequest, failIfExists, true);
    }

    private CompletionStage<ZLinkActor> createLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean failIfExists,
            Consumer<ZLinkActorCreateResponse> responseSink) {
        return createLocalActor(
                actorId,
                actorType,
                createRequest,
                failIfExists,
                true,
                ZLinkLocationWriteIntent.NEW_CLAIM,
                responseSink);
    }

    private CompletionStage<ZLinkActor> createLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean failIfExists,
            boolean notifyCreated) {
        return createLocalActor(
                actorId,
                actorType,
                createRequest,
                failIfExists,
                notifyCreated,
                ZLinkLocationWriteIntent.NEW_CLAIM,
                ignored -> {});
    }

    private CompletionStage<ZLinkActor> createLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean failIfExists,
            boolean notifyCreated,
            ZLinkLocationWriteIntent intent) {
        return createLocalActor(
                actorId,
                actorType,
                createRequest,
                failIfExists,
                notifyCreated,
                intent,
                ignored -> {});
    }

    private CompletionStage<ZLinkActor> createLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean failIfExists,
            boolean notifyCreated,
            ZLinkLocationWriteIntent intent,
            Consumer<ZLinkActorCreateResponse> responseSink) {
        requireActorId(actorId);
        if (intent != ZLinkLocationWriteIntent.TAKEOVER) {
            ZLinkFrameworkException closed = closedForCreation(actorId);
            if (closed != null) {
                return CompletableFuture.failedFuture(closed);
            }
        }
        locations.ensureOwnerAdmissionOpen();
        if (createRequest == null) {
            throw new ZLinkConfigurationException("createRequest is required");
        }
        Class<? extends ZLinkActorFactory> factoryType = requireFactory(actorType);
        ZLinkActor existing = actorRegistry.actor(actorId);
        if (existing != null) {
            if (failIfExists) {
                throw new ZLinkConfigurationException("duplicate actor id: " + actorId);
            }
            return CompletableFuture.completedFuture(existing);
        }
        ZLinkActivationAdmission.Permit creation;
        try {
            creation = localCreations.acquire("Actor '" + actorId + "'");
        } catch (ZLinkFrameworkException refused) {
            return CompletableFuture.failedFuture(refused);
        }
        CompletionStage<ZLinkActor> stage;
        try {
            stage =
                    claimAndActivateLocalActor(
                            actorId,
                            actorType,
                            createRequest,
                            factoryType,
                            notifyCreated,
                            intent,
                            responseSink,
                            Long.MAX_VALUE,
                            null);
        } catch (RuntimeException | Error failure) {
            creation.close();
            throw failure;
        }
        return ZLinkActivationAdmission.releaseWhenDone(creation, stage);
    }

    private static CompletionStage<Void> awaitCreationOpen(Creation creation, long deadlineUnixMs) {
        return creation == null
                ? CompletableFuture.completedFuture(null)
                : creation.awaitOpen(deadlineUnixMs);
    }

    private CompletionStage<ZLinkActor> claimAndActivateLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            Class<? extends ZLinkActorFactory> factoryType,
            boolean notifyCreated,
            ZLinkLocationWriteIntent intent,
            Consumer<ZLinkActorCreateResponse> responseSink,
            long deadlineUnixMs,
            Creation acceptedCreation) {
        Object createContext = actorCreateContextSupplier.get();
        if (locations.claimsActors(intent)) {
            return awaitCreationOpen(acceptedCreation, deadlineUnixMs)
                    .thenCompose(
                            ignored ->
                                    locations.claimActor(
                                            actorType,
                                            actorId,
                                            ownerNode(meshName).routingId(),
                                            intent,
                                            () -> deactivateActorOnOwnershipLoss(actorId)))
                    .thenCompose(
                            ignored -> {
                                return activateLocalActor(
                                                actorId,
                                                actorType,
                                                createRequest,
                                                factoryType,
                                                notifyCreated,
                                                createContext,
                                                responseSink,
                                                true,
                                                0,
                                                deadlineUnixMs,
                                                acceptedCreation,
                                                meshName)
                                        .thenCompose(
                                                actor ->
                                                        locations
                                                                .setActorRef(
                                                                        actorType,
                                                                        actorId,
                                                                        new ActorRef(
                                                                                refFor(actor)
                                                                                        .actorId(),
                                                                                refFor(actor)
                                                                                        .generation(),
                                                                                meshName,
                                                                                refFor(actor)
                                                                                        .nodeRid()))
                                                                .thenApply(ignoredSet -> actor));
                            })
                    .whenComplete(
                            (actor, error) -> {
                                if (error != null) {
                                    locations.releaseActor(actorType, actorId);
                                }
                            });
        }
        return activateLocalActor(
                actorId,
                actorType,
                createRequest,
                factoryType,
                notifyCreated,
                createContext,
                responseSink,
                true,
                0,
                deadlineUnixMs,
                acceptedCreation,
                meshName);
    }

    private CompletionStage<ZLinkActor> activateLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            Class<? extends ZLinkActorFactory> factoryType,
            boolean notifyCreated,
            Object createContext,
            Consumer<ZLinkActorCreateResponse> responseSink) {
        return activateLocalActor(
                actorId,
                actorType,
                createRequest,
                factoryType,
                notifyCreated,
                createContext,
                responseSink,
                true,
                0,
                Long.MAX_VALUE,
                null,
                meshName);
    }

    private CompletionStage<ZLinkActor> activateLocalActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            Class<? extends ZLinkActorFactory> factoryType,
            boolean notifyCreated,
            Object createContext,
            Consumer<ZLinkActorCreateResponse> responseSink,
            boolean releaseLocationOnReject,
            long reservedObjectGeneration,
            long deadlineUnixMs,
            Creation creation,
            String meshName) {
        var spotNode = ownerNode(meshName);
        Message nativeCreateRequest = messageFromRequest(createRequest);
        ZLinkBackendActorRef actorRef;
        try {
            actorRef =
                    reservedObjectGeneration > 0
                            ? spotNode.createActor(
                                    actorId, reservedObjectGeneration, nativeCreateRequest)
                            : spotNode.createActor(actorId, nativeCreateRequest);
        } catch (RuntimeException ex) {
            nativeCreateRequest.close();
            throw ex;
        }
        if (actorRegistry.contains(actorId)) {
            throw new ZLinkConfigurationException("duplicate actor id: " + actorId);
        }
        DefaultActorContext context = new DefaultActorContext(actorRef, meshName);
        CompletionStage<ZLinkActor> made =
                ZLinkObjectCreationDeadline.invokeApplication(
                        deadlineUnixMs, () -> createFactory(factoryType).create(context));
        // §5.1: once the right ends, the next creation of the ID does not wait for this factory.
        return (creation == null ? made : creation.stepUntilLost(made))
                .thenCompose(
                        actor -> {
                            try {
                                locations.ensureOwnerAdmissionOpen();
                            } catch (ZLinkFrameworkException admissionClosed) {
                                return spotNode.destroyActor(actorRef, defaultRequestTimeout)
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.failedFuture(
                                                                admissionClosed));
                            }
                            context.setActor(actor);
                            actorRegistry.register(actorId, actorType, actor, context);
                            return CompletableFuture.completedFuture(actor);
                        })
                .thenCompose(
                        actor -> {
                            if (!notifyCreated) {
                                return CompletableFuture.completedFuture(actor);
                            }
                            CompletableFuture<ZLinkActorCreateResponse> responseStage =
                                    new CompletableFuture<>();
                            CompletionStage<ZLinkActorCreateResponse> notified =
                                    submitActorDispatch(
                                                    actor.context().actorId(),
                                                    () ->
                                                            createdNotifier
                                                                    .notify(
                                                                            actorRef.nodeRid(),
                                                                            actor,
                                                                            createRequest,
                                                                            createContext,
                                                                            deadlineUnixMs)
                                                                    .thenAccept(
                                                                            responseStage
                                                                                    ::complete))
                                            .thenCompose(ignored -> responseStage);
                            // §5.1: once the right ends, the next creation of the ID does not
                            // wait for this callback.
                            return (creation == null ? notified : creation.stepUntilLost(notified))
                                    .thenApply(
                                            response -> {
                                                ZLinkActorCreateResponse effective =
                                                        response == null
                                                                ? ZLinkActorCreateResponse.reject()
                                                                : response;
                                                responseSink.accept(effective);
                                                if (!effective.accepted()) {
                                                    discardLocalActor(
                                                            actor.context().actorId(),
                                                            releaseLocationOnReject,
                                                            reservedObjectGeneration,
                                                            AuthorityEnd.ABSENT);
                                                    throw new ActorCreateRejected(
                                                            effective.reply());
                                                }
                                                return actor;
                                            })
                                    .exceptionallyCompose(
                                            error -> {
                                                Throwable cause = unwrap(error);
                                                if (cause instanceof ActorCreateRejected) {
                                                    return CompletableFuture.failedFuture(cause);
                                                }
                                                return retireFailedActivation(
                                                                actorId, actorRef, actor, context)
                                                        .handle(
                                                                (ignored, cleanupFailure) -> {
                                                                    if (cleanupFailure != null) {
                                                                        Throwable cleanupCause =
                                                                                unwrap(
                                                                                        cleanupFailure);
                                                                        if (cleanupCause != cause) {
                                                                            cause.addSuppressed(
                                                                                    cleanupCause);
                                                                        }
                                                                    }
                                                                    return cause;
                                                                })
                                                        .thenCompose(
                                                                CompletableFuture::failedFuture);
                                            });
                        })
                .whenComplete(
                        (actor, error) -> {
                            if (error != null) {
                                context.closeHandlerInstances();
                            }
                        });
    }

    /**
     * Retires only this activation without waiting for an in-flight creation callback to settle.
     */
    private CompletionStage<Void> retireFailedActivation(
            String actorId,
            ZLinkBackendActorRef actorRef,
            ZLinkActor actor,
            DefaultActorContext context) {
        var spotNode = ownerNode(context.meshName());
        context.state.endAuthority(AuthorityEnd.ABSENT);
        return ZLinkHandlerStages.completeAll(
                        List.of(
                                context::disconnectBoundSessionForDestroy,
                                () -> removeActorSessionRouteForContext(context),
                                () -> actorRegistry.removeAsync(actorId, actor),
                                () -> dispatches.removeAsync(actorId, context),
                                () -> spotNode.destroyActor(actorRef, defaultRequestTimeout)))
                .handle((ignored, cleanupFailure) -> cleanupFailure)
                .thenCompose(
                        cleanupFailure ->
                                context.clearRetiredState()
                                        .handle(
                                                (ignored, clearFailure) -> {
                                                    if (cleanupFailure != null) {
                                                        if (clearFailure != null
                                                                && clearFailure != cleanupFailure) {
                                                            cleanupFailure.addSuppressed(
                                                                    clearFailure);
                                                        }
                                                        throw new CompletionException(
                                                                unwrap(cleanupFailure));
                                                    }
                                                    if (clearFailure != null) {
                                                        throw new CompletionException(
                                                                unwrap(clearFailure));
                                                    }
                                                    return null;
                                                }));
    }

    CompletionStage<ZLinkActorCreateResult> createReservedActor(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            long objectGeneration,
            long authorityOwnerGeneration,
            long deadlineUnixMs,
            Creation creation) {
        return createReservedActor(
                meshName,
                actorId,
                actorType,
                createRequest,
                objectGeneration,
                authorityOwnerGeneration,
                deadlineUnixMs,
                creation);
    }

    CompletionStage<ZLinkActorCreateResult> createReservedActor(
            String meshName,
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            long objectGeneration,
            long authorityOwnerGeneration,
            long deadlineUnixMs,
            Creation creation) {
        var mesh = creationMeshes.get(meshName);
        var spotNode = ownerNode(meshName);
        var actorFactories = mesh == null ? factories : mesh.factories();
        requireActorId(actorId);
        if (objectGeneration <= 0 || authorityOwnerGeneration <= 0) {
            throw new IllegalArgumentException("reserved Actor generations must be positive");
        }
        return serializeActorCreation(
                actorId,
                () -> {
                    CompletionStage<Void> ownerOpen;
                    if (creation == null) {
                        locations.ensureOwnerAdmissionOpen();
                        ownerOpen = CompletableFuture.completedFuture(null);
                    } else {
                        ownerOpen = creation.awaitOpen(deadlineUnixMs);
                    }
                    return ownerOpen.thenCompose(
                            ignored -> {
                                ZLinkActor existing = actorRegistry.actor(actorId);
                                if (existing != null) {
                                    ActorRef ref = publicRefFor(existing);
                                    if (ref.objectGeneration() != objectGeneration) {
                                        throw new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "reserved Actor generation differs from local Actor: "
                                                        + actorId);
                                    }
                                    return CompletableFuture.completedFuture(
                                            new ZLinkActorCreateResult.Existing(ref));
                                }
                                Class<? extends ZLinkActorFactory> factoryType =
                                        requireFactory(actorType, actorFactories);
                                Object createContext = actorCreateContextSupplier.get();
                                AtomicReference<ZLinkActorCreateResponse> response =
                                        new AtomicReference<>();
                                return activateLocalActor(
                                                actorId,
                                                actorType,
                                                createRequest,
                                                factoryType,
                                                true,
                                                createContext,
                                                response::set,
                                                false,
                                                objectGeneration,
                                                deadlineUnixMs,
                                                creation,
                                                meshName)
                                        .thenApply(
                                                actor -> {
                                                    spotNode.rememberActorAuthority(
                                                            refFor(actor),
                                                            authorityOwnerGeneration,
                                                            spotNode
                                                                    .localAuthorityLeaseGeneration(),
                                                            spotNode.localNodeGeneration());
                                                    ZLinkActorCreateResponse admission =
                                                            response.get();
                                                    return (ZLinkActorCreateResult)
                                                            new ZLinkActorCreateResult.Created(
                                                                    publicRefFor(actor),
                                                                    admission == null
                                                                            ? null
                                                                            : admission.reply());
                                                })
                                        .exceptionally(
                                                error -> {
                                                    Throwable cause = unwrap(error);
                                                    if (cause
                                                            instanceof
                                                            ActorCreateRejected rejected) {
                                                        return new ZLinkActorCreateResult.Rejected(
                                                                rejected.reply());
                                                    }
                                                    throw new CompletionException(cause);
                                                });
                            });
                });
    }

    CompletionStage<Void> awaitReservedActorRetirement(String actorId, long objectGeneration) {
        return awaitReservedActorRetirement(meshName, actorId, objectGeneration);
    }

    CompletionStage<Void> awaitReservedActorRetirement(
            String meshName, String actorId, long objectGeneration) {
        var spotNode = ownerNode(meshName);
        ZLinkBackendActorRef previous = spotNode.actorLookup(actorId);
        return awaitActorRetirement(
                actorId,
                previous != null && previous.generation() < objectGeneration ? previous : null);
    }

    CompletionStage<Void> discardReservedActor(
            String meshName, String actorId, long objectGeneration) {
        var spotNode = ownerNode(meshName);
        if (actorRegistry.actor(actorId) == null) {
            var staged = spotNode.actorLookup(actorId);
            if (staged != null && staged.generation() == objectGeneration) {
                return spotNode.destroyActor(staged, defaultRequestTimeout);
            }
        }
        return discardLocalActor(actorId, false, objectGeneration, AuthorityEnd.ABSENT);
    }

    public CompletionStage<ZLinkActor> materializeTransferredActor(
            String actorId, String actorType, String adapterKey, ZLinkMessage transferState) {
        return materializeTransferredActor(actorId, actorType, adapterKey, transferState, null);
    }

    public CompletionStage<ZLinkActor> materializeTransferredActor(
            String actorId,
            String actorType,
            String adapterKey,
            ZLinkMessage transferState,
            ZLinkBackendActorRef preparedActorRef) {
        requireActorId(actorId);
        Class<? extends ZLinkActorFactory> factoryType = requireFactory(actorType);
        CompletionStage<ZLinkBackendActorRef> reentry =
                preparedActorRef == null
                        ? detachMessageFollowProxyForReentry(actorId)
                        : CompletableFuture.completedFuture(preparedActorRef);
        return reentry.thenCompose(
                reentryActorRef -> {
                    if (actorRegistry.contains(actorId)) {
                        return CompletableFuture.failedFuture(
                                new ZLinkConfigurationException(
                                        "target runtime already owns actor: " + actorId));
                    }
                    if (adapterKey != null && !adapterKey.equals(actorType)) {
                        return CompletableFuture.failedFuture(
                                new ZLinkConfigurationException(
                                        "actor transfer adapter key does not match actor type: "
                                                + adapterKey));
                    }
                    return prepareTransferredActor(
                                    actorId,
                                    actorType,
                                    adapterKey,
                                    transferState,
                                    factoryType,
                                    reentryActorRef,
                                    meshName)
                            .thenCompose(prepared -> publishPreparedTransferredActor(prepared));
                });
    }

    /**
     * Runs the target factory and byte[] Restore without making the Actor discoverable through the
     * local registry.
     */
    public CompletionStage<PreparedTransferredActor> prepareRelocatedActor(
            String targetMeshName,
            String actorId,
            String actorType,
            byte[] applicationState,
            boolean restoreSnapshot,
            systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry
                    adapters,
            ZLinkRelocationCancellation cancellation,
            ZLinkBackendActorRef preparedActorRef) {
        requireActorId(actorId);
        Objects.requireNonNull(applicationState, "applicationState");
        if (restoreSnapshot) {
            Objects.requireNonNull(adapters, "adapters");
        }
        Objects.requireNonNull(cancellation, "cancellation");
        String resolvedTargetMeshName = targetMeshName;
        Class<? extends ZLinkActorFactory> factoryType =
                requireFactory(actorType, factoriesFor(resolvedTargetMeshName));
        return awaitActorRetirement(actorId, preparedActorRef)
                .thenCompose(
                        ignored -> {
                            locations.ensureOwnerAdmissionOpen();
                            if (actorRegistry.contains(actorId)) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkConfigurationException(
                                                "target runtime already owns actor: " + actorId));
                            }
                            ZLinkBackendActorRef actorRef =
                                    prepareTransferredActorRef(
                                            actorId, preparedActorRef, resolvedTargetMeshName);
                            return attemptPrepareRelocatedActor(
                                    actorId,
                                    actorType,
                                    factoryType,
                                    applicationState,
                                    restoreSnapshot,
                                    adapters,
                                    cancellation,
                                    actorRef,
                                    resolvedTargetMeshName);
                        });
    }

    private CompletionStage<Void> awaitActorRetirement(
            String actorId, ZLinkBackendActorRef sourceActor) {
        ZLinkActorJoinRelocationPort sourceOwner = actorJoinRelocationPort;
        CompletionStage<Void> sourceCleanup =
                sourceOwner == null || sourceActor == null
                        ? CompletableFuture.completedFuture(null)
                        : sourceOwner.awaitSourceCleanup(actorId, sourceActor.generation());
        return sourceCleanup.thenCompose(
                ignored -> dispatches.awaitTeardown(actorId).handle((done, failure) -> null));
    }

    private ZLinkBackendActorRef prepareTransferredActorRef(
            String actorId, ZLinkBackendActorRef expected, String targetMeshName) {
        ZLinkInternalSpotNode targetNode = ownerNode(targetMeshName);
        ZLinkBackendActorRef existing = targetNode.actorLookup(actorId);
        if (existing != null) {
            if (!existing.equals(expected)) {
                throw new ZLinkConfigurationException(
                        "target raw Actor identity differs: " + actorId);
            }
            return existing;
        }
        Message createRequest = Message.from(new byte[0]);
        try {
            // Relocation §4.5: prepare raw identity before the Ready CAS. A returning Actor
            // keeps its exact raw identity while the existing move gate holds execution.
            return expected == null
                    ? targetNode.createActor(actorId, createRequest)
                    : targetNode.createActor(actorId, expected.generation(), createRequest);
        } catch (RuntimeException failure) {
            createRequest.close();
            throw failure;
        }
    }

    private CompletionStage<PreparedTransferredActor> attemptPrepareRelocatedActor(
            String actorId,
            String actorType,
            Class<? extends ZLinkActorFactory> factoryType,
            byte[] applicationState,
            boolean restoreSnapshot,
            systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry
                    adapters,
            ZLinkRelocationCancellation cancellation,
            ZLinkBackendActorRef actorRef,
            String targetMeshName) {
        DefaultActorContext context = new DefaultActorContext(actorRef, targetMeshName);
        context.beginMove();
        CompletionStage<PreparedTransferredActor> activation =
                ZLinkHandlerStages.fromSupplier(() -> createFactory(factoryType).create(context))
                        .thenCompose(stage -> stage)
                        .thenCompose(
                                actor -> {
                                    if (actor == null) {
                                        return CompletableFuture.failedFuture(
                                                new ZLinkConfigurationException(
                                                        "actor factory returned null: " + actorId));
                                    }
                                    context.setActor(actor);
                                    CompletionStage<Void> restore =
                                            restoreSnapshot
                                                    ? adapters.restoreActor(
                                                            actorType,
                                                            actor,
                                                            applicationState.clone(),
                                                            cancellation)
                                                    : CompletableFuture.completedFuture(null);
                                    return restore.thenApply(
                                            ignored -> {
                                                locations.ensureOwnerAdmissionOpen();
                                                return new PreparedTransferredActor(
                                                        actorId, actorType, actor, context,
                                                        actorRef);
                                            });
                                });
        return activation.exceptionallyCompose(
                failure -> {
                    Throwable cause = unwrap(failure);
                    return ZLinkHandlerStages.completeAll(
                                    List.of(
                                            () ->
                                                    CompletableFuture.failedFuture(
                                                            relocationInternalFailure(cause)),
                                            () -> discardPreparedBackend(actorRef, context)))
                            .thenApply(ignored -> null);
                });
    }

    /**
     * Spec 15's failure table: Capture/factory/restore/staging errors map to {@link
     * ZLinkFrameworkErrorKind#INTERNAL_FAILURE}; {@code DataLost} stays reserved for
     * chunk-assembly/checksum verification failures and is only preserved when the underlying cause
     * already carries that classification (spec 07e0234db5).
     */
    private static ZLinkFrameworkException relocationInternalFailure(Throwable cause) {
        if (cause instanceof ZLinkFrameworkException framework) {
            //  The deeper layer already classified this failure (e.g. a
            //  genuine chunk-assembly/checksum DataLost) — preserve it
            //  rather than relabeling it as a generic internal failure.
            return framework;
        }
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                "Actor relocation restore failed; the target instance is "
                        + "discarded, not partially reused",
                cause);
    }

    public CompletionStage<ZLinkActor> publishPreparedTransferredActor(
            PreparedTransferredActor prepared) {
        return publishPreparedTransferredActor(prepared, null, 0, null);
    }

    public CompletionStage<ZLinkActor> publishPreparedTransferredActor(
            PreparedTransferredActor prepared,
            String targetSpotId,
            long authorityOwnerGeneration,
            ZLinkSpot<?> membershipSpot) {
        Objects.requireNonNull(prepared, "prepared");
        prepared.requireOwner(this);
        // Register the ActorRef in LocationLifecycle before ready() so execution tracking resolves
        // its authority key, while keeping the Actor out of actorRegistry and routing until ready()
        // confirms (Location runtime §3.5, §5.1, §7).
        boolean setActorRef = targetSpotId != null;
        var existingOwner = new java.util.concurrent.atomic.AtomicBoolean();
        return inOwnerTurn(
                        () -> {
                            requirePublishableTransferredActor(prepared, existingOwner);
                            return null;
                        })
                .thenCompose(
                        ignored -> {
                            if (setActorRef) {
                                locations.setActorRef(
                                        prepared.actorType,
                                        prepared.actorId,
                                        new ActorRef(
                                                prepared.actorId,
                                                prepared.actorRef.generation(),
                                                meshName,
                                                prepared.actorRef.nodeRid()));
                            }
                            CompletionStage<Void> ready =
                                    prepared.context.execution == null
                                            ? CompletableFuture.completedFuture(null)
                                            : prepared.context.execution.ready(prepared.committed);
                            return ready.thenCompose(
                                            readyIgnored ->
                                                    inOwnerTurn(
                                                            () ->
                                                                    publishConfirmedTransferredActor(
                                                                            prepared,
                                                                            targetSpotId,
                                                                            authorityOwnerGeneration,
                                                                            membershipSpot,
                                                                            existingOwner)))
                                    .whenComplete(
                                            (published, failure) -> {
                                                if (failure != null) {
                                                    cleanupFailedTransferredPublication(
                                                            prepared,
                                                            setActorRef && !existingOwner.get());
                                                }
                                            });
                        });
    }

    private void requirePublishableTransferredActor(
            PreparedTransferredActor prepared,
            java.util.concurrent.atomic.AtomicBoolean existingOwner) {
        if (prepared.terminal) {
            throw new IllegalStateException("prepared Actor activation is already terminal");
        }
        if (actorRegistry.contains(prepared.actorId)) {
            existingOwner.set(true);
            throw new ZLinkConfigurationException(
                    "target runtime already owns actor: " + prepared.actorId);
        }
    }

    private ZLinkActor publishConfirmedTransferredActor(
            PreparedTransferredActor prepared,
            String targetSpotId,
            long authorityOwnerGeneration,
            ZLinkSpot<?> membershipSpot,
            java.util.concurrent.atomic.AtomicBoolean existingOwner) {
        PublishPreparedTransfer publish =
                publishPreparedTransferredActorInStateLane(
                        prepared, targetSpotId, authorityOwnerGeneration, existingOwner);
        try {
            if (membershipSpot != null) {
                markJoinedState(prepared.actor, prepared.actorRef, targetSpotId, membershipSpot);
            }
            if (publish.targetSpotId() != null) {
                var spotNode = ownerNode(prepared.context.meshName());
                spotNode.registerTransferredActor(
                        publish.actorRef(),
                        publish.targetSpotId(),
                        1L,
                        publish.authorityOwnerGeneration(),
                        spotNode.localAuthorityLeaseGeneration());
            }
            return publish.actor();
        } catch (RuntimeException failure) {
            actorRegistry.remove(prepared.actorId, prepared.actor);
            prepared.published = false;
            throw failure;
        }
    }

    private void cleanupFailedTransferredPublication(
            PreparedTransferredActor prepared, boolean releaseActorRef) {
        if (releaseActorRef) {
            locations.abandonActor(prepared.actorId);
        }
        if (prepared.context.execution != null) {
            prepared.context.execution.close();
        }
    }

    private PublishPreparedTransfer publishPreparedTransferredActorInStateLane(
            PreparedTransferredActor prepared,
            String targetSpotId,
            long authorityOwnerGeneration,
            java.util.concurrent.atomic.AtomicBoolean existingOwner) {
        Objects.requireNonNull(prepared, "prepared");
        prepared.requireOwner(this);
        requirePublishableTransferredActor(prepared, existingOwner);
        actorRegistry.register(
                prepared.actorId, prepared.actorType, prepared.actor, prepared.context);
        actorRegistry.markTransferred(prepared.actorId);
        prepared.published = true;
        return new PublishPreparedTransfer(
                prepared.actor, prepared.actorRef, targetSpotId, authorityOwnerGeneration);
    }

    public void completePreparedTransferredActor(PreparedTransferredActor prepared) {
        inStateLane(
                () -> {
                    completePreparedTransferredActorInStateLane(prepared);
                    return null;
                });
    }

    private void completePreparedTransferredActorInStateLane(PreparedTransferredActor prepared) {
        Objects.requireNonNull(prepared, "prepared");
        prepared.requireOwner(this);
        if (!prepared.published || prepared.terminal) {
            throw new IllegalStateException(
                    "prepared Actor must be published exactly once before completion");
        }
        prepared.context.endMove();
        actorRegistry.clearPendingTransfer(prepared.actorId);
        prepared.terminal = true;
    }

    public CompletionStage<Void> discardPreparedTransferredActor(
            PreparedTransferredActor prepared) {
        Objects.requireNonNull(prepared, "prepared");
        prepared.requireOwner(this);
        return stateLane
                .runNowOrQueue(
                        () -> {
                            if (prepared.terminal) {
                                return null;
                            }
                            if (prepared.published) {
                                actorRegistry.remove(prepared.actorId, prepared.actor);
                                locations.abandonActor(prepared.actorId);
                            }
                            prepared.terminal = true;
                            return prepared.published;
                        })
                .thenCompose(
                        published -> {
                            if (published == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            CompletionStage<Void> removed =
                                    published
                                            ? dispatches.removeAsync(prepared.actorId)
                                            : CompletableFuture.completedFuture(null);
                            return ZLinkHandlerStages.completeAll(
                                    List.of(
                                            () -> removed,
                                            () ->
                                                    discardPreparedBackend(
                                                            prepared.actorRef, prepared.context)));
                        });
    }

    private CompletionStage<ZLinkBackendActorRef> detachMessageFollowProxyForReentry(
            String actorId) {
        return stateLane
                .runNowOrQueue(() -> detachMessageFollowProxyForReentryInStateLane(actorId))
                .thenCompose(
                        detached -> {
                            if (detached == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            return dispatches
                                    .removeAsync(actorId)
                                    .thenApply(
                                            ignored -> {
                                                ownerNode(detached.context().meshName())
                                                        .closeActorBoundSession(
                                                                detached.source().sourceActorRef(),
                                                                detached.context()
                                                                        .boundSessionSourceSessionRid(),
                                                                detached.source()
                                                                        .sourceRoute()
                                                                        .authorityOwnerGeneration(),
                                                                defaultRequestTimeout);
                                                detached.context().closeHandlerInstances();
                                                return detached.source().sourceActorRef();
                                            });
                        });
    }

    private DetachedMessageFollow detachMessageFollowProxyForReentryInStateLane(String actorId) {
        ZLinkActorTransferHandoff.MessageFollowSource followSource =
                handoff.messageFollowSource(actorId).orElse(null);
        ZLinkActor oldActor = actorRegistry.actor(actorId);
        if (followSource == null || oldActor == null) {
            return null;
        }
        DefaultActorContext oldContext = actorRegistry.context(oldActor);
        if (oldContext == null || !followSource.targetActorRef().equals(oldContext.actorRef())) {
            return null;
        }
        actorRegistry.remove(actorId, oldActor);
        ZLinkActorTransferHandoff.MessageFollowSource source =
                handoff.takeMessageFollowSource(actorId).orElse(null);
        return source == null ? null : new DetachedMessageFollow(source, oldContext);
    }

    public CompletionStage<Void> rollbackTransferredActor(ZLinkActor actor) {
        DefaultActorContext context = requireContext(actor);
        ZLinkBackendActorRef actorRef = context.actorRef();
        String actorType = actorRegistry.actorTypeOrDefault(actor.context().actorId(), "");
        ZLinkInternalSpotNode actorSpotNode = ownerNode(context.meshName());
        context.state.endAuthority(AuthorityEnd.ABSENT);
        context.markLeft();
        return ZLinkHandlerStages.completeAll(
                List.of(
                        () -> actorSpotNode.destroyActor(actorRef, defaultRequestTimeout),
                        () -> locations.releaseActor(actorType, actor.context().actorId()),
                        () -> removeActorSessionRouteForContext(context),
                        context::clearRetiredState,
                        () -> actorRegistry.removeAsync(actor.context().actorId(), actor),
                        () -> dispatches.removeAsync(actor.context().actorId())));
    }

    private CompletionStage<PreparedTransferredActor> prepareTransferredActor(
            String actorId,
            String actorType,
            String adapterKey,
            ZLinkMessage transferState,
            Class<? extends ZLinkActorFactory> factoryType,
            ZLinkBackendActorRef reentryActorRef,
            String targetMeshName) {
        ZLinkBackendActorRef actorRef =
                prepareTransferredActorRef(actorId, reentryActorRef, targetMeshName);
        DefaultActorContext context = new DefaultActorContext(actorRef, targetMeshName);
        ZLinkBackendActorRef finalActorRef = actorRef;
        context.beginMove();
        CompletionStage<PreparedTransferredActor> activation =
                ZLinkHandlerStages.fromStageSupplier(
                                () ->
                                        adapterKey == null
                                                ? createFactory(factoryType).create(context)
                                                : actorTransfers(targetMeshName)
                                                        .transferIn(
                                                                actorType,
                                                                actorId,
                                                                context,
                                                                transferState,
                                                                factoryType))
                        .thenApply(
                                actor -> {
                                    if (actor == null) {
                                        throw new ZLinkConfigurationException(
                                                "actor transfer did not materialize an actor: "
                                                        + actorId);
                                    }
                                    locations.ensureOwnerAdmissionOpen();
                                    context.setActor(actor);
                                    return new PreparedTransferredActor(
                                            actorId, actorType, actor, context, finalActorRef);
                                });
        return activation.exceptionallyCompose(
                failure ->
                        ZLinkHandlerStages.completeAll(
                                        List.of(
                                                () ->
                                                        CompletableFuture.failedFuture(
                                                                unwrap(failure)),
                                                () ->
                                                        discardPreparedBackend(
                                                                finalActorRef, context)))
                                .thenApply(ignored -> null));
    }

    private CompletionStage<Void> discardPreparedBackend(
            ZLinkBackendActorRef actorRef, DefaultActorContext context) {
        var spotNode = ownerNode(context.meshName());
        context.state.endAuthority(AuthorityEnd.ABSENT);
        return ZLinkHandlerStages.completeAll(
                List.of(
                        context::clearRetiredState,
                        () -> spotNode.destroyActor(actorRef, defaultRequestTimeout)));
    }

    public final class PreparedTransferredActor {
        private final String actorId;
        private final String actorType;
        private final ZLinkActor actor;
        private final DefaultActorContext context;
        private final ZLinkBackendActorRef actorRef;
        private ZLinkAuthoritySnapshot committed;
        private boolean published;
        private boolean terminal;

        private PreparedTransferredActor(
                String actorId,
                String actorType,
                ZLinkActor actor,
                DefaultActorContext context,
                ZLinkBackendActorRef actorRef) {
            this.actorId = actorId;
            this.actorType = actorType;
            this.actor = actor;
            this.context = context;
            this.actorRef = actorRef;
        }

        public ZLinkActor actor() {
            return actor;
        }

        public ZLinkBackendActorRef actorRef() {
            return actorRef;
        }

        public void requireExecution() {
            if (context.execution != null) context.execution.check(true);
        }

        /** The authority that the relocation committed for this host; publication tracks it. */
        public void setCommittedAuthority(ZLinkAuthoritySnapshot snapshot) {
            committed = snapshot;
        }

        public String actorId() {
            return actorId;
        }

        private void requireOwner(ZLinkActorRuntime owner) {
            if (ZLinkActorRuntime.this != owner) {
                throw new IllegalArgumentException("prepared Actor belongs to another runtime");
            }
        }
    }

    CompletionStage<ZLinkActorTransferRegistry.TransferState> transferOut(ZLinkActor actor) {
        String actorType = actorRegistry.actorType(actor.context().actorId());
        if (actorType == null) {
            throw new ZLinkConfigurationException(
                    "actor type is not registered for transfer: " + actor.context().actorId());
        }
        return actorTransfers(actor.context().meshName()).transferOut(actorType, actor);
    }

    public CompletionStage<Optional<Message>> captureMovingPacket(
            ZLinkActor actor, ZLinkStreamHeader header, Message payload) {
        return captureMovingPacket(actor, header, payload, null);
    }

    public CompletionStage<Optional<Message>> captureMovingPacket(
            ZLinkActor actor,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute) {
        return captureMovingPacket(actor, header, payload, replyRoute, null);
    }

    public CompletionStage<Optional<Message>> captureMovingPacket(
            ZLinkActor actor,
            ZLinkStreamHeader header,
            Message payload,
            ZLinkActorReplyRoute replyRoute,
            WireRecord acceptedJournalRecord) {
        if (header.requestSequence().isPresent()) {
            return null;
        }
        if (acceptedJournalRecord == null) {
            // Pre-Captured boundary: the frame was never accepted, so the
            // session owner keeps redelivery ownership. Surface the retryable
            // moving/unavailable terminal instead of a configuration failure.
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor '"
                            + actor.context().actorId()
                            + "' is moving:"
                            + " bound-session Actor send cannot cross relocation without"
                            + " an exact accepted journal fence");
        }
        ZLinkActorHandoffPacket packet =
                handoff.capture(
                        actor.context().actorId(),
                        header,
                        payload,
                        replyRoute,
                        acceptedJournalRecord);
        if (packet == null) {
            return null;
        }
        traceActorTransferMarker(
                "handoff_backlog", actor.context().actorId(), Long.toString(packet.arrivalIndex()));
        if (replyRoute != null) {
            traceActorTransferMarker(
                    "handoff_request_frame",
                    actor.context().actorId(),
                    Long.toUnsignedString(replyRoute.requestId())
                            + ":"
                            + Integer.toUnsignedString(replyRoute.flags()));
        }
        return packet.reply();
    }

    public boolean claimAcceptedHandoffOperation(
            ZLinkActor actor, long operationHigh, long operationLow) {
        DefaultActorContext context = requireContext(actor);
        if (operationHigh == 0 && operationLow == 0) {
            throw new ZLinkConfigurationException(
                    "accepted Actor handoff operation id must not be zero");
        }
        AcceptedHandoffOperation operation =
                new AcceptedHandoffOperation(
                        context.objectGeneration(), operationHigh, operationLow);
        Set<AcceptedHandoffOperation> operations =
                acceptedHandoffOperations.computeIfAbsent(
                        actor.context().actorId(), ignored -> ConcurrentHashMap.newKeySet());
        if (operations.size() >= 4096 && !operations.contains(operation)) {
            throw new ZLinkConfigurationException(
                    "accepted Actor handoff operation retention is full");
        }
        return operations.add(operation);
    }

    private record AcceptedHandoffOperation(
            long objectGeneration, long operationHigh, long operationLow) {}

    public void retainJoinedLeave(ZLinkActor actor, CompletionStage<?> move) {
        requireContext(actor).state.retainJoinedLeave(move);
    }

    public void beginLocalMove(ZLinkActor actor) {
        requireContext(actor).beginMove();
    }

    void cancelRemoteMove(ZLinkActor actor) {
        failTransferBacklog(actor, new ZLinkConfigurationException("actor transfer was cancelled"));
        requireContext(actor).endMove();
    }

    public void completeRemoteMove(ZLinkActor actor) {
        // An Actor destroyed by the target OnJoinedActor has no move to end: destroy ended it.
        DefaultActorContext context = actorRegistry.context(actor);
        if (context != null) {
            context.endMove();
        }
    }

    void abandonSourceLocationOwnership(ZLinkActor actor) {
        locations.abandonActor(actor.context().actorId());
    }

    void retainMessageFollowSource(
            ZLinkActor actor,
            ZLinkBackendActorRef sourceActorRef,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress,
            String targetMeshName,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute) {
        Objects.requireNonNull(targetAddress, "targetAddress");
        Objects.requireNonNull(targetRoute, "targetRoute");
        if (messageFollowDuration.isZero()) {
            return;
        }
        ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute =
                localMessageFollowSourceRoute(sourceActorRef, actor.context().meshName());
        handoff.retain(
                actor.context().actorId(),
                actor.context().meshName(),
                sourceActorRef,
                targetActorRef,
                targetAddress,
                targetMeshName,
                sourceRoute,
                targetRoute,
                messageFollowDuration,
                this::removeMessageFollowSource);
        traceRetainedMessageFollowSource(actor, sourceActorRef);
    }

    public void stageRelocationMessageFollow(
            String sourceMeshName,
            ZLinkServiceM6BWireCodec.ActorRouteFence source,
            ZLinkServiceM6BWireCodec.ActorRouteFence target) {
        handoff.stageRelocationRoute(
                sourceMeshName, messageFollowRoute(source), messageFollowRoute(target), target);
    }

    public CompletionStage<Void> stageRelocationMessageFollowAsync(
            String sourceMeshName,
            ZLinkServiceM6BWireCodec.ActorRouteFence source,
            ZLinkBackendActorRef targetActor,
            CompletionStage<ZLinkServiceM6BWireCodec.ActorRouteFence> targetFence) {
        return handoff.stageRelocationRouteAsync(
                sourceMeshName, messageFollowRoute(source), targetActor, targetFence);
    }

    public void commitRelocationMessageFollow(ZLinkServiceM6BWireCodec.ActorRouteFence source) {
        handoff.commitRelocationRoute(messageFollowRoute(source), messageFollowDuration);
    }

    public CompletionStage<Void> commitRelocationMessageFollowAsync(
            ZLinkServiceM6BWireCodec.ActorRouteFence source) {
        return handoff.commitRelocationRouteAsync(
                messageFollowRoute(source), messageFollowDuration);
    }

    public void refreshRelocationMessageFollow(
            ZLinkServiceM6BWireCodec.ActorRouteFence source,
            ZLinkServiceM6BWireCodec.ActorRouteFence target) {
        handoff.refreshRelocationRoute(
                messageFollowRoute(source), messageFollowRoute(target), target);
    }

    public CompletionStage<Void> confirmRelocationMessageFollow(
            ZLinkServiceM6BWireCodec.ActorRouteFence source) {
        var staged =
                handoff.messageFollowSource(messageFollowRoute(source))
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "staged Message Follow source is unavailable"));
        var stagedTarget = staged.rawTargetRoute();
        return resolveCommittedTargetActorRoute(source.actor().actorId())
                .thenAccept(
                        route -> {
                            if (route == null
                                    || route.actorRef() == null
                                    || !route.actorRef()
                                            .nodeRid()
                                            .equals(stagedTarget.actor().nodeRid())
                                    || route.actorRef().objectGeneration()
                                            != source.actor().generation()
                                    || route.targetNodeGeneration()
                                            != stagedTarget.targetNodeGeneration()
                                    || route.ownerLeaseGeneration()
                                            != stagedTarget.ownerLeaseGeneration()
                                    || route.authorityOwnerGeneration()
                                            <= source.authorityOwnerGeneration()) {
                                throw new IllegalStateException(
                                        "committed Message Follow target differs from its staging");
                            }
                            var target =
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            stagedTarget.actor(),
                                            route.targetNodeGeneration(),
                                            route.authorityOwnerGeneration(),
                                            route.ownerLeaseGeneration());
                            refreshRelocationMessageFollow(source, target);
                            commitRelocationMessageFollow(source);
                        });
    }

    public void abortRelocationMessageFollow(ZLinkServiceM6BWireCodec.ActorRouteFence source) {
        handoff.abortRelocationRoute(messageFollowRoute(source));
    }

    public void abortRelocationMessageFollow(
            ZLinkServiceM6BWireCodec.ActorRouteFence source,
            ZLinkServiceM6BWireCodec.ActorRouteFence target) {
        handoff.abortRelocationRoute(
                messageFollowRoute(source), target == null ? null : messageFollowRoute(target));
    }

    public CompletionStage<Void> abortRelocationMessageFollowAsync(
            ZLinkServiceM6BWireCodec.ActorRouteFence source) {
        return handoff.abortRelocationRouteAsync(messageFollowRoute(source));
    }

    CompletionStage<Optional<ZLinkStoreLocationResolvers.ActorRoute>>
            resolveMessageFollowTargetRoute(
                    ZLinkBackendActorRef targetActorRef, SpotTransportAddress targetAddress) {
        try {
            return locations
                    .resolveStoredActorRoute(targetActorRef.actorId())
                    .thenApply(
                            route -> {
                                if (!messageFollowTargetRouteMatches(
                                        route, targetActorRef, targetAddress)) {
                                    return Optional.<ZLinkStoreLocationResolvers.ActorRoute>empty();
                                }
                                return Optional.of(route);
                            })
                    .exceptionally(
                            failure -> {
                                LOGGER.warning(
                                        "Message Follow target route was not retained for actor "
                                                + targetActorRef.actorId()
                                                + ": "
                                                + unwrapCompletionFailure(failure));
                                return Optional.<ZLinkStoreLocationResolvers.ActorRoute>empty();
                            });
        } catch (RuntimeException failure) {
            LOGGER.warning(
                    "Message Follow target route lookup failed for actor "
                            + targetActorRef.actorId()
                            + ": "
                            + failure);
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }

    CompletionStage<ZLinkStoreLocationResolvers.ActorRoute> resolveCommittedTargetActorRoute(
            String actorId) {
        return locations.resolveStoredActorRoute(actorId);
    }

    static boolean messageFollowTargetRouteMatches(
            ZLinkStoreLocationResolvers.ActorRoute route,
            ZLinkBackendActorRef targetActorRef,
            SpotTransportAddress targetAddress) {
        return route != null
                && targetActorRef != null
                && targetAddress != null
                && route.actorRef() != null
                && route.actorRef().actorId().equals(targetActorRef.actorId())
                && route.actorRef().objectGeneration() == targetActorRef.generation()
                && route.actorRef().nodeRid().equals(targetActorRef.nodeRid())
                && route.nodeRid().equals(targetActorRef.nodeRid())
                && route.targetNodeGeneration() == targetAddress.targetNodeGeneration();
    }

    private void traceRetainedMessageFollowSource(
            ZLinkActor actor, ZLinkBackendActorRef sourceActorRef) {
        // Keep the actor context as a Message Follow proxy while the old native
        // actor reference can still receive packets. EntrySpot dispatch uses its
        // rebound target reference to relay those packets to the new owner.
        traceActorTransferMarker(
                "message_follow_registered",
                actor.context().actorId(),
                Long.toUnsignedString(sourceActorRef.generation()));
    }

    int messageFollowSourceCount() {
        return handoff.messageFollowSourceCount();
    }

    public Optional<ZLinkBackendActorRef> messageFollowTargetActorRef(ZLinkActor actor) {
        Objects.requireNonNull(actor, "actor");
        return handoff.messageFollowSource(actor.context().actorId())
                .map(ZLinkActorTransferHandoff.MessageFollowSource::targetActorRef);
    }

    void removeMessageFollowSource(ZLinkActorTransferHandoff.MessageFollowSource source) {
        cleanupMessageFollowNativeSource(source);
    }

    private void cleanupMessageFollowNativeSource(
            ZLinkActorTransferHandoff.MessageFollowSource source) {
        ZLinkBackendActorRef sourceActorRef = source.sourceActorRef();
        ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                ownerNode(source.sourceMeshName())
                                        .destroyActor(
                                                sourceActorRef,
                                                source.sourceRoute().authorityOwnerGeneration(),
                                                defaultRequestTimeout))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null
                                    && !ZLinkActorSubmitFaults.requestNotFound(failure)) {
                                reportLifecycleFailure(
                                        sourceActorRef.actorId(),
                                        failure,
                                        systems.zlink.framework.runtime.internal.diagnostics
                                                .ZLinkDispatchErrorReason.TARGET_CLOSED);
                            }
                        });
    }

    private void reportLifecycleFailure(
            String actorId,
            Throwable failure,
            systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason reason) {
        if (flow != null)
            flow.reportFailure(
                    ZLinkDispatchErrorSurface.SPOT_ACTOR,
                    ZLinkDispatchMessageKind.ACTOR_SEND,
                    reason,
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction
                            .DROP,
                    actorId,
                    failure);
    }

    public void traceActorTransferMarker(String marker, String actorId, String correlationId) {
        ZLinkMessageFlowTracer.TracePoint tracePoint =
                flow == null ? null : flow.begin(ZLinkMessageFlowOutcome.DISPATCHED);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.DISPATCHED,
                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                        ZLinkDispatchMessageKind.ACTOR_SEND,
                        marker,
                        null,
                        null,
                        correlationId,
                        null,
                        null,
                        actorId,
                        null));
    }

    public void failRemoteMove(ZLinkActor actor, Throwable error) {
        failTransferBacklog(actor, error);
        requireContext(actor).failMove(error);
    }

    private void failTransferBacklog(ZLinkActor actor, Throwable error) {
        handoff.fail(actor.context().actorId(), error);
    }

    public boolean isMoving(ZLinkActor actor) {
        return requireContext(actor).moving();
    }

    public CompletionStage<Void> awaitMoveCompletion(ZLinkActor actor) {
        return requireContext(actor).moveCompletion();
    }

    public CompletionStage<Void> commitJoinedLocation(ZLinkActor actor, String spotId) {
        return commitJoinedLocation(actor, requireContext(actor).actorRef(), spotId);
    }

    public CompletionStage<Void> commitJoinedLocation(
            ZLinkActor actor, ZLinkBackendActorRef targetActorRef, String spotId) {
        return commitJoinedLocation(
                actor, targetActorRef, spotId, System.nanoTime() + defaultRequestTimeout.toNanos());
    }

    public CompletionStage<Void> commitJoinedLocation(
            ZLinkActor actor,
            ZLinkBackendActorRef targetActorRef,
            String spotId,
            long deadlineNanos) {
        Objects.requireNonNull(targetActorRef, "targetActorRef");
        if (!actorRegistry.clearPendingTransfer(actor.context().actorId())) {
            return locations
                    .setActorRef(
                            actorRegistry.actorType(actor.context().actorId()),
                            actor.context().actorId(),
                            toPublicActorRef(targetActorRef, actor.context().meshName()))
                    .thenCompose(ignored -> renewActorJoinedLocation(actor, spotId, deadlineNanos));
        }
        String actorType = actorRegistry.actorType(actor.context().actorId());
        return locations
                .claimActor(
                        actorType,
                        actor.context().actorId(),
                        ownerNode(actor.context().meshName()).routingId(),
                        ZLinkLocationWriteIntent.TAKEOVER,
                        () -> deactivateActorOnOwnershipLoss(actor.context().actorId()))
                .thenCompose(
                        ignored ->
                                locations.setActorRef(
                                        actorType,
                                        actor.context().actorId(),
                                        toPublicActorRef(
                                                targetActorRef, actor.context().meshName())))
                .thenCompose(ignored -> renewActorJoinedLocation(actor, spotId, deadlineNanos));
    }

    public CompletionStage<Void> commitEntryLocation(
            ZLinkActor actor,
            RoutingId entryNodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            long deadlineNanos,
            java.util.function.Supplier<java.util.UUID> exemptRelocationId) {
        DefaultActorContext context = requireContext(actor);
        String actorType = actorRegistry.actorType(actor.context().actorId());
        CompletionStage<Void> ownership =
                actorRegistry.clearPendingTransfer(actor.context().actorId())
                        ? locations.claimActor(
                                actorType,
                                actor.context().actorId(),
                                ownerNode(context.meshName()).routingId(),
                                ZLinkLocationWriteIntent.TAKEOVER,
                                () -> deactivateActorOnOwnershipLoss(actor.context().actorId()))
                        : CompletableFuture.completedFuture(null);
        return ownership
                .thenCompose(
                        ignored ->
                                locations.setActorRef(
                                        actorType, actor.context().actorId(), publicRefFor(actor)))
                .thenCompose(
                        ignored ->
                                locations.actorMovedToEntrySpot(
                                        actor,
                                        entryNodeRid,
                                        entrySpotId,
                                        entrySpotGeneration,
                                        () -> System.nanoTime() - deadlineNanos >= 0,
                                        exemptRelocationId))
                .thenRun(() -> markJoinedEntrySpot(actor, context.actorRef(), entryNodeRid));
    }

    public void markJoinedEntrySpot(
            ZLinkActor actor, ZLinkBackendActorRef actorRef, RoutingId entryNodeRid) {
        DefaultActorContext context = requireContext(actor);
        context.setEntrySpotNodeRid(entryNodeRid);
        context.markMovedToEntrySpot(
                actorRef, new EntrySpotTarget(entryNodeRid, context.entrySpotId()));
    }

    private DefaultActorContext requireContext(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return context;
    }

    static ActorRef toPublicActorRef(ZLinkBackendActorRef actorRef, String meshName) {
        return new ActorRef(
                actorRef.actorId(), actorRef.generation(), meshName, actorRef.nodeRid());
    }

    private CompletionStage<Void> renewActorJoinedLocation(
            ZLinkActor actor, String spotId, long deadlineNanos) {
        return locations.actorJoinedSpot(
                actor, spotId, () -> System.nanoTime() - deadlineNanos >= 0);
    }

    private CompletionStage<Void> renewActorMovedToEntrySpotLocation(
            ZLinkActor actor, RoutingId nodeRid) {
        return locations.actorMovedToEntrySpot(actor, nodeRid);
    }

    private CompletionStage<Void> removeActorSessionRouteForContext(DefaultActorContext context) {
        return locations.removeSessionRoute(context.boundSessionSourceSessionRid());
    }

    CompletionStage<Void> confirmReady(String actorId, ZLinkAuthoritySnapshot committed) {
        ZLinkActor actor = actorRegistry.actor(actorId);
        DefaultActorContext context = actor == null ? null : actorRegistry.context(actor);
        if (context == null) {
            return CompletableFuture.completedFuture(null);
        }
        CompletionStage<Void> ready =
                context.execution == null
                        ? CompletableFuture.completedFuture(null)
                        : context.execution.ready(committed);
        if (committed == null) {
            return ready;
        }
        // §7: publish the Actor authority route only after execution tracking confirms Ready.
        return ready.thenRun(
                () ->
                        ownerNode(context.meshName())
                                .rememberActorAuthority(
                                        refFor(actor),
                                        committed.authorityOwnerGeneration(),
                                        committed.ownerLeaseGeneration(),
                                        committed.allocation().descriptorLifecycleGeneration()));
    }

    private CompletionStage<Void> discardExecution(
            DefaultActorContext context, java.util.function.Consumer<Throwable> markDetached) {
        ZLinkBackendActorRef discardedRef = context.actorRef();
        synchronized (relocationDiscardLock) {
            if (relocationDiscardTrackingDepth > 0) {
                executionDiscardedGenerations.put(
                        context.actorId(), discardedRef == null ? 0L : discardedRef.generation());
                relocationDiscardedActorIds.add(context.actorId());
            }
        }
        context.state.endAuthority(AuthorityEnd.MOVED);
        String actorId = context.actorId();
        ZLinkBackendActorRef actorRef = context.actorRef();
        var spotNode = ownerNode(context.meshName());
        ZLinkActor actor = context.actor();
        var lane = dispatches.relocationLaneAsync(actorId);
        var discarded = lane.thenCompose(ZLinkSerialExecutionQueue::discardApplications);
        var retired = lane.thenCompose(ignored -> dispatches.removeAsync(actorId, context));
        // The Actor has ended only when the handler that already runs has ended as well.
        var ended =
                discarded.thenCompose(
                        ignored ->
                                lane.thenCompose(
                                        queue ->
                                                queue.awaitQuiescence(
                                                        ZLinkSerialExecutionQueue.Quiescence
                                                                .APPLICATION)));
        CompletionStage<Void> disconnected =
                ZLinkHandlerStages.fromStageSupplier(context::disconnectBoundSessionForDestroy);
        // Detach local state before waiting for transport or Session completion.
        var detached =
                ZLinkHandlerStages.completeAll(
                                List.of(
                                        () -> retired,
                                        () ->
                                                ZLinkHandlerStages.fromRunnable(
                                                        () -> actorTimerDisposer.accept(actorId)),
                                        () -> actorRegistry.removeAsync(actorId, actor),
                                        () -> removeActorSessionRouteForContext(context),
                                        context::clearRetiredState,
                                        () ->
                                                actorRef == null
                                                        ? CompletableFuture.completedFuture(null)
                                                        : spotNode.destroyActor(
                                                                actorRef, defaultRequestTimeout),
                                        () -> disconnected))
                        .whenComplete((ignored, failure) -> markDetached.accept(failure));
        return CompletableFuture.allOf(ended.toCompletableFuture(), detached.toCompletableFuture());
    }

    public CompletionStage<Void> discardLocalMembers(ZLinkSpot<?> spot) {
        return actorRegistry
                .entriesAsync()
                .thenCompose(
                        entries -> {
                            var pending = new java.util.ArrayList<CompletableFuture<Void>>();
                            for (ActorEntry entry : entries) {
                                DefaultActorContext context = entry.context();
                                if (context.currentSpot() == spot && context.execution != null) {
                                    // Both Join outcomes must settle before deciding which local
                                    // incarnation remains a member. Disposal failures still
                                    // propagate.
                                    pending.add(
                                            context.moveCompletion()
                                                    .handle((ignored, failure) -> null)
                                                    .thenCompose(
                                                            ignored -> {
                                                                if (context.currentSpot() == spot
                                                                        && context.execution
                                                                                != null)
                                                                    return context.execution
                                                                            .discardAsync();
                                                                return CompletableFuture
                                                                        .completedFuture(null);
                                                            })
                                                    .toCompletableFuture());
                                }
                            }
                            return CompletableFuture.allOf(
                                    pending.toArray(CompletableFuture[]::new));
                        });
    }

    public CompletionStage<Void> discardTargetJoins(ZLinkSpot<?> spot) {
        ZLinkActorJoinRelocationPort port = actorJoinRelocationPort;
        return port == null
                ? CompletableFuture.completedFuture(null)
                : port.discardTargetJoins(spot);
    }

    CompletionStage<Void> deactivateActorOnOwnershipLoss(String actorId) {
        ZLinkActor actor = actorRegistry.actor(actorId);
        DefaultActorContext context = actor == null ? null : actorRegistry.context(actor);
        if (context != null && context.execution != null) {
            context.execution.discard();
            return CompletableFuture.completedFuture(null);
        }
        return discardLocalActor(actorId, true, 0L, AuthorityEnd.MOVED);
    }

    private CompletionStage<Void> discardLocalActor(
            String actorId,
            boolean releaseLocation,
            long objectGeneration,
            AuthorityEnd authorityEnd) {
        ActorStateSnapshot state =
                inStateLane(
                        () -> {
                            ZLinkActor actor = actorRegistry.actor(actorId);
                            return new ActorStateSnapshot(
                                    actor,
                                    actor == null ? null : actorRegistry.context(actor),
                                    actorRegistry.actorType(actorId));
                        });
        ZLinkActor actor = state.actor();
        DefaultActorContext context = state.context();
        String actorType = state.actorType();
        ZLinkBackendActorRef actorRef = context == null ? null : context.actorRef();
        if (actor == null
                || actorRef == null
                || (objectGeneration != 0 && actorRef.generation() != objectGeneration)) {
            return CompletableFuture.completedFuture(null);
        }
        var spotNode = ownerNode(context.meshName());
        return dispatches.beginTeardown(
                actorId,
                context,
                () -> {
                    context.state.endAuthority(authorityEnd);
                    return ZLinkHandlerStages.completeAll(
                            List.of(
                                    context::disconnectBoundSessionForDestroy,
                                    () -> spotNode.destroyActor(actorRef, defaultRequestTimeout),
                                    () ->
                                            releaseLocation
                                                    ? locations.releaseActor(actorType, actorId)
                                                    : CompletableFuture.completedFuture(null),
                                    () -> actorRegistry.removeAsync(actorId, actor),
                                    () -> removeActorSessionRouteForContext(context),
                                    context::clearRetiredState));
                });
    }

    @Override
    public CompletionStage<Optional<ActorRef>> find(String actorId) {
        rejectAfterRelocationReady("Actor find");
        requireActorId(actorId);
        if (locations.hasStoreResolver()) {
            return locations.findStoredActorRefExact(actorId);
        }
        var local = actorRegistry.entry(actorId);
        if (local != null) {
            var context = local.context();
            var ref = context.actorRef();
            return CompletableFuture.completedFuture(
                    ref != null
                                    && !actorRegistry.isPendingTransfer(actorId)
                                    && context.state.steady()
                            ? Optional.of(toPublicActorRef(ref, context.meshName()))
                            : Optional.empty());
        }
        if (creationMeshes.isEmpty()) {
            ZLinkBackendActorRef nativeActor = findNativeActor(primarySpotNode, actorId);
            return CompletableFuture.completedFuture(
                    Optional.ofNullable(nativeActor).map(ref -> toPublicActorRef(ref, meshName)));
        }
        for (Map.Entry<String, CreationMesh> entry : creationMeshes.entrySet()) {
            ZLinkBackendActorRef nativeActor =
                    findNativeActor(entry.getValue().node().spotNode(), actorId);
            if (nativeActor != null) {
                return CompletableFuture.completedFuture(
                        Optional.of(toPublicActorRef(nativeActor, entry.getKey())));
            }
        }
        return CompletableFuture.completedFuture(Optional.empty());
    }

    private static ZLinkBackendActorRef findNativeActor(
            ZLinkInternalSpotNode node, String actorId) {
        try {
            return node.actorLookup(actorId);
        } catch (ZlinkConfigException ex) {
            if (ex.getResult() == ConfigResult.NOT_FOUND) return null;
            throw ex;
        }
    }

    @Override
    public CompletionStage<Optional<SpotRef>> findSpot(String actorId) {
        rejectAfterRelocationReady("Actor findSpot");
        requireActorId(actorId);
        return locations.findStoredSpotRef(actorId);
    }

    @Override
    public CompletionStage<Boolean> destroy(ActorRef actor) {
        rejectAfterRelocationReady("Actor destroy");
        if (actor == null) {
            throw new ZLinkConfigurationException("actor is required");
        }

        var caller = ZLinkActorDispatchSerials.Caller.current();
        return locations.destroy(
                actor,
                canonicalNode(actor.meshName()),
                defaultRequestTimeout,
                ref -> destroyLocal(ref, null, caller));
    }

    private CompletionStage<Boolean> destroyLocal(
            ActorRef actor, ZLinkActor expected, ZLinkActorDispatchSerials.Caller caller) {
        return ZLinkHandlerStages.fromStageSupplier(
                () -> {
                    var entry = actorRegistry.entry(actor.actorId());
                    if (entry == null || expected != null && entry.actor() != expected) {
                        return CompletableFuture.completedFuture(false);
                    }
                    var context = entry.context();
                    var ref = context.actorRef();
                    if (ref == null) {
                        return CompletableFuture.completedFuture(false);
                    }
                    if (ref.generation() != actor.objectGeneration()) {
                        throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                "Actor destroy generation is stale: " + actor.actorId());
                    }
                    String actorId = actor.actorId();
                    var spotNode = ownerNode(context.meshName());
                    ActorRef currentRef = toPublicActorRef(ref, context.meshName());
                    return dispatches
                            .destroy(
                                    actorId,
                                    context,
                                    currentDispatchTarget.apply(entry.actor()),
                                    caller,
                                    () ->
                                            locations.publishActorClosing(
                                                    entry.actorType(),
                                                    currentRef,
                                                    spotNode.localNodeGeneration()),
                                    () ->
                                            locations.resolveActorClosing(
                                                    currentRef, spotNode.localNodeGeneration()),
                                    seal ->
                                            inStateLane(
                                                    () -> {
                                                        if (actorRegistry.isPendingTransfer(
                                                                actorId)) {
                                                            throw new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .UNAVAILABLE,
                                                                    "Actor is sealed for"
                                                                            + " relocation: "
                                                                            + actorId);
                                                        }
                                                        context.state.closeDestroyAdmission(
                                                                ref.nodeRid(), actorId, seal);
                                                        return null;
                                                    }),
                                    () ->
                                            inOwnerTurn(
                                                    () -> {
                                                        context.state.reopenDestroyAdmission();
                                                        return null;
                                                    }),
                                    () -> {
                                        context.state.endAuthority(AuthorityEnd.ABSENT);
                                        return context.disconnectBoundSessionForDestroy()
                                                .thenCompose(
                                                        ignored ->
                                                                spotNode.destroyActor(
                                                                        ref, defaultRequestTimeout))
                                                .thenCompose(
                                                        ignored ->
                                                                removeActorSessionRouteForContext(
                                                                        context))
                                                .thenCompose(
                                                        ignored ->
                                                                ZLinkHandlerStages.fromRunnable(
                                                                        context
                                                                                ::closeHandlerInstances))
                                                .thenCompose(
                                                        ignored ->
                                                                locations.releaseActorExact(
                                                                        entry.actorType(),
                                                                        currentRef))
                                                .thenCompose(
                                                        ignored ->
                                                                actorRegistry.removeAsync(
                                                                        actorId, entry.actor()))
                                                .thenRun(context.state::clearRetiredState)
                                                .whenComplete(
                                                        (ignored, failure) -> {
                                                            if (context.execution != null) {
                                                                context.execution.close(failure);
                                                            }
                                                        });
                                    },
                                    failure ->
                                            reportLifecycleFailure(
                                                    actorId,
                                                    failure,
                                                    systems.zlink.framework.runtime.internal
                                                            .diagnostics.ZLinkDispatchErrorReason
                                                            .TARGET_CLOSED))
                            .thenApply(ignored -> true);
                });
    }

    CompletionStage<Optional<ActorRef>> findCommittedRemoteActor(
            String actorId, RoutingId targetNodeRid, long objectGeneration) {
        return locations
                .findStoredActorRefExact(actorId)
                .thenApply(
                        found ->
                                found.filter(
                                        actor ->
                                                actor.nodeRid().equals(targetNodeRid)
                                                        && actor.objectGeneration()
                                                                == objectGeneration));
    }

    CompletionStage<Void> prepareRemoteSessionBinding(
            String actorMeshName, ZLinkBackendActorRef actor) {
        return locations
                .resolveSessionBindingRoute(actor)
                .thenAccept(
                        route ->
                                ownerNode(actorMeshName)
                                        .observeActorAuthority(
                                                actor,
                                                route.authorityOwnerGeneration(),
                                                route.ownerLeaseGeneration(),
                                                route.targetNodeGeneration()));
    }

    void prepareRelocatedSessionBinding(
            String targetMeshName,
            ZLinkBackendActorRef actor,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            long targetNodeGeneration) {
        ownerNode(targetMeshName)
                .observeActorAuthority(
                        actor,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        targetNodeGeneration);
    }

    @Override
    public CompletionStage<ActorRef> ensure(String actorId, ZLinkMessage createRequest) {
        requireActorId(actorId);
        if (createRequest == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("createRequest is required"));
        }
        CompletionStage<Optional<ActorRef>> existing = find(actorId);
        return existing.thenCompose(
                found -> {
                    if (found.isPresent()) {
                        return CompletableFuture.completedFuture(found.get());
                    }
                    return createLocalActor(actorId, resolveSingleActorType(), createRequest, false)
                            .thenApply(this::publicRefFor)
                            .exceptionallyCompose(
                                    error -> {
                                        Throwable cause = unwrap(error);
                                        if (cause instanceof ZLinkFrameworkException frameworkError
                                                && frameworkError.kind()
                                                        == ZLinkFrameworkErrorKind
                                                                .INTERNAL_FAILURE) {
                                            return find(actorId)
                                                    .thenCompose(
                                                            raced ->
                                                                    raced.<CompletionStage<
                                                                                            ActorRef>>
                                                                                    map(
                                                                                            CompletableFuture
                                                                                                    ::completedFuture)
                                                                            .orElseGet(
                                                                                    () ->
                                                                                            CompletableFuture
                                                                                                    .failedFuture(
                                                                                                            new ZLinkFrameworkException(
                                                                                                                    ZLinkFrameworkErrorKind
                                                                                                                            .REJECTED,
                                                                                                                    frameworkError
                                                                                                                            .getMessage(),
                                                                                                                    frameworkError))));
                                        }
                                        return CompletableFuture.failedFuture(cause);
                                    });
                });
    }

    private static Throwable unwrap(Throwable error) {
        if (error instanceof CompletionException && error.getCause() != null) {
            return error.getCause();
        }
        return error;
    }

    private String resolveSingleActorType() {
        if (factories.size() == 1) {
            return factories.keySet().iterator().next();
        }
        String message =
                factories.isEmpty()
                        ? "actor directory requires one registered actor factory"
                        : "actor directory cannot choose an actor type when multiple actor"
                                + " factories are registered";
        throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, message);
    }

    @Override
    public ZLinkActorGetOrCreateCall getOrCreate(String actorId, String actorType) {
        rejectAfterRelocationReady("Actor getOrCreate");
        return callFactories.getOrCreate(actorId, actorType);
    }

    static void rejectAfterRelocationReady(String operation) {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectAfterRelocationReady(operation);
    }

    private CompletionStage<ZLinkActorCreateResult> getOrCreateActorOperation(
            String actorId, String actorType, ZLinkMessage createRequest, long deadline) {
        if (System.nanoTime() - deadline >= 0) {
            return CompletableFuture.failedFuture(
                    systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline
                            .exceeded(null));
        }
        var entry = actorRegistry.entry(actorId);
        if (entry != null) {
            if (!actorType.equals(entry.actorType())) {
                return CompletableFuture.failedFuture(
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                                "Actor type does not match"));
            }
            var ref = entry.context().actorRef();
            if (ref == null || !entry.context().state.active()) {
                return ZLinkActorCreationCoordinator.awaitConflict()
                        .thenCompose(
                                ignored ->
                                        getOrCreateActorOperation(
                                                actorId, actorType, createRequest, deadline));
            }
            return CompletableFuture.completedFuture(
                    new ZLinkActorCreateResult.Existing(publicRefFor(entry.actor())));
        }
        AtomicReference<ZLinkActorCreateResponse> response = new AtomicReference<>();
        return createLocalActor(actorId, actorType, createRequest, false, response::set)
                .thenApply(
                        created -> {
                            ZLinkActorCreateResponse admission = response.get();
                            return (ZLinkActorCreateResult)
                                    new ZLinkActorCreateResult.Created(
                                            publicRefFor(created),
                                            admission == null ? null : admission.reply());
                        })
                .exceptionally(
                        error -> {
                            Throwable cause = unwrap(error);
                            if (cause instanceof ActorCreateRejected rejected) {
                                return new ZLinkActorCreateResult.Rejected(rejected.reply());
                            }
                            throw new CompletionException(cause);
                        });
    }

    private <T> CompletionStage<T> serializeActorCreation(
            String actorId, Supplier<CompletionStage<T>> operation) {
        CompletableFuture<Void> previous;
        CompletableFuture<Void> reservation = new CompletableFuture<>();
        previous = inStateLane(() -> actorCreationTails.put(actorId, reservation));

        CompletionStage<T> result =
                (previous == null
                                ? CompletableFuture.completedFuture(null)
                                : previous.handle((ignored, error) -> null))
                        .thenCompose(
                                ignored -> {
                                    try {
                                        return operation.get();
                                    } catch (RuntimeException error) {
                                        return CompletableFuture.failedFuture(error);
                                    }
                                });
        result.whenComplete(
                (ignored, error) -> {
                    // CompletableFuture's inline dependents must not inherit a state
                    // lane turn through this creation-tail completion.
                    reservation.completeAsync(
                            () -> null, ZLinkExecutionSubmission.infrastructureExecutor());
                    inStateLane(
                            () -> {
                                if (actorCreationTails.get(actorId) == reservation) {
                                    actorCreationTails.remove(actorId);
                                }
                                return null;
                            });
                });
        return result;
    }

    /**
     * Resolves the registered factory type for {@code actorType} without reserving the Actor's
     * registry slot. Used to validate a cross-node Actor Join target admission up front (spec 15
     * §4.2 "factory 실행 준비") before the payload and application state exist to actually instantiate
     * the Actor.
     */
    public Class<? extends ZLinkActorFactory> resolveActorFactoryType(String actorType) {
        return requireFactory(actorType);
    }

    private Class<? extends ZLinkActorFactory> requireFactory(String actorType) {
        return requireFactory(actorType, factories);
    }

    private static Class<? extends ZLinkActorFactory> requireFactory(
            String actorType, Map<String, Class<? extends ZLinkActorFactory>> factories) {
        requireActorType(actorType);
        Class<? extends ZLinkActorFactory> factory = factories.get(actorType);
        if (factory == null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    "actor type is not registered: " + actorType);
        }
        return factory;
    }

    static void requireActorId(String actorId) {
        if (actorId == null || actorId.isBlank()) {
            throw new ZLinkConfigurationException("actorId is required");
        }
    }

    static void requireActorType(String actorType) {
        if (actorType == null || actorType.isBlank()) {
            throw new ZLinkConfigurationException("actorType is required");
        }
    }

    private ZLinkActorFactory createFactory(Class<? extends ZLinkActorFactory> factoryType) {
        try {
            return (ZLinkActorFactory) handlerFactory.create(factoryType);
        } catch (RuntimeException ex) {
            throw new ZLinkConfigurationException(
                    "failed to create actor factory: " + factoryType.getName(), ex);
        }
    }

    private Message messageFromRequest(ZLinkMessage request) {
        if (request == null) {
            throw new ZLinkConfigurationException("request is required");
        }
        return ZLinkMessagePayloads.message(request, serializer);
    }

    ZLinkBackendActorRef refFor(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return context.actorRef();
    }

    public ZLinkBackendActorRef currentRef(ZLinkActor actor) {
        return refFor(actor);
    }

    public ZLinkSpot<?> currentSpot(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null || context.joinedSpotId() == null) {
            return null;
        }
        return context.currentSpot();
    }

    private ActorRef publicRefFor(ZLinkActor actor) {
        ZLinkBackendActorRef actorRef = refFor(actor);
        return new ActorRef(
                actorRef.actorId(),
                actorRef.generation(),
                actor.context().meshName(),
                actorRef.nodeRid());
    }

    private DefaultActorContext contextFor(ActorRef actor) {
        if (actor == null) {
            throw new ZLinkConfigurationException("actor is required");
        }
        ZLinkActor current = actorRegistry.actor(actor.actorId());
        if (current == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.actorId());
        }
        DefaultActorContext context = actorRegistry.context(current);
        if (context == null || context.actorRef() == null) {
            throw new ZLinkConfigurationException(
                    "actor does not have a native Actor ref: " + actor.actorId());
        }
        ZLinkBackendActorRef currentRef = context.actorRef();
        if (!currentRef.actorId().equals(actor.actorId())
                || !currentRef.nodeRid().equals(actor.nodeRid())
                || currentRef.generation() != actor.objectGeneration()
                || !context.meshName().equals(actor.meshName())) {
            throw new ZLinkConfigurationException(
                    "actor ref is not current for this runtime: " + actor.actorId());
        }
        return context;
    }

    public String actorTypeFor(ZLinkActor actor) {
        String actorType = actorRegistry.actorType(actor.context().actorId());
        if (actorType == null || actorType.isBlank()) {
            throw new ZLinkConfigurationException(
                    "actor type is not available: " + actor.context().actorId());
        }
        return actorType;
    }

    CompletionStage<Long> bindSession(
            ZLinkActor actor,
            ZLinkBoundSession boundSession,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            Runnable validate) {
        return inOwnerTurn(
                () -> {
                    validate.run();
                    return bindSessionOnLane(actor, boundSession, sourceNodeRid, sourceSessionRid);
                });
    }

    private long bindSessionOnLane(
            ZLinkActor actor,
            ZLinkBoundSession boundSession,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        long bindingToken = context.bindSession(boundSession);
        ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                locations.bindSessionRoute(
                                        sourceSessionRid, actor.context().actorId(), sourceNodeRid))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null)
                                reportLifecycleFailure(
                                        actor.context().actorId(),
                                        failure,
                                        systems.zlink.framework.runtime.internal.diagnostics
                                                .ZLinkDispatchErrorReason.LOCATION_UNAVAILABLE);
                        });
        return bindingToken;
    }

    public WireRecord encodeLocalSessionActorAccepted(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long bindingGeneration,
            long acceptedSessionSequence,
            ZLinkStreamHeader header,
            Message payload) {
        ZLinkPayloadEncoding.requireOpenMessage(payload);
        String contentType =
                header.codec() == ZLinkStreamCodec.RAW
                        ? BINARY_CONTENT_TYPE
                        : ZLinkCodecRegistration.contentTypeForReceivedStreamCodec(
                                serializer, header.codec());
        // This method runs at STREAM admission while the referenced Actor is registered.
        // Capture its owner once here; the accepted record is consumed after dispatch and may
        // outlive the registry entry when the handler destroys its Actor.
        DefaultActorContext context = actorRegistry.currentContext(actor.actorId());
        ZLinkInternalSpotNode owner = ownerNode(context != null ? context.meshName() : null);
        return owner.encodeLocalSessionActorAccepted(
                actor,
                sourceNodeRid,
                sourceSessionRid,
                bindingGeneration,
                acceptedSessionSequence,
                header.requestSequence().orElse(0L),
                header.packetName(),
                contentType,
                header.metadata(),
                payload.toByteArray());
    }

    public WireRecord encodeLocalActorAccepted(
            ZLinkActor actor, ZLinkStreamHeader header, Message payload) {
        ZLinkPayloadEncoding.requireOpenMessage(payload);
        String contentType =
                header.codec() == ZLinkStreamCodec.RAW
                        ? BINARY_CONTENT_TYPE
                        : ZLinkCodecRegistration.contentTypeForReceivedStreamCodec(
                                serializer, header.codec());
        ZLinkBackendActorRef ref = requireContext(actor).actorRef();
        ZLinkInternalSpotNode actorSpotNode =
                actorSpotNodeResolver.apply(actor.context().meshName());
        if (actorSpotNode == null) return null;
        return actorSpotNode.encodeLocalSessionActorAccepted(
                ref,
                ref.nodeRid(),
                null,
                0,
                0,
                header.requestSequence().orElse(0L),
                header.packetName(),
                contentType,
                header.metadata(),
                payload.toByteArray());
    }

    public void setActorSpotNodeResolver(
            java.util.function.Function<String, ZLinkInternalSpotNode> resolver) {
        actorSpotNodeResolver = Objects.requireNonNull(resolver, "resolver");
    }

    public CompletionStage<Boolean> clearSessionBinding(ZLinkActor actor, long bindingToken) {
        return inOwnerTurn(
                () -> {
                    var context = requireContext(actor);
                    return clearSessionBindingOnLane(
                            context, bindingToken, context.boundSessionSourceSessionRid());
                });
    }

    CompletionStage<Void> closeNativeSessionBinding(
            ZLinkActor actor, ZLinkInternalSpotNode node, Duration timeout) {
        return closeNativeSessionBinding(
                timeout,
                remaining ->
                        node.closeActorBoundSessionAsync(
                                actorRefForBoundSession(actor), remaining));
    }

    CompletionStage<Void> closeNativeSessionBindingForDestroy(
            ZLinkActor actor, ZLinkInternalSpotNode node) {
        var actorRef = requireContext(actor).actorRef();
        node.sendActorBoundSessionUnboundAsync(actorRef)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                LOGGER.log(
                                        Level.WARNING,
                                        "Actor bound session unbound notification failed for "
                                                + actorRef.actorId(),
                                        failure);
                            }
                        });
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> closeNativeSessionBinding(
            Duration timeout, Function<Duration, CompletionStage<Void>> close) {
        long startedAt = System.nanoTime();
        CompletionStage<CompletionStage<Void>> started =
                this.<CompletionStage<Void>>inOwnerTurn(
                        () -> {
                            var remaining = timeout.minusNanos(System.nanoTime() - startedAt);
                            if (remaining.isNegative() || remaining.isZero())
                                return CompletableFuture.<Void>failedFuture(
                                        new TimeoutException("Session close deadline expired"));
                            return close.apply(remaining);
                        });
        var terminal = started.thenCompose(request -> request).toCompletableFuture();
        ZLinkExecutionSubmission.orTimeout(terminal, timeout.toNanos(), TimeUnit.NANOSECONDS);
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                terminal, started);
        started.thenAccept(
                request ->
                        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                                .forwardCancellation(terminal, request));
        return terminal;
    }

    private boolean clearSessionBindingOnLane(
            DefaultActorContext context, long bindingToken, RoutingId routeSessionRid) {
        boolean cleared = context.clearBoundSession(bindingToken, routeSessionRid);
        if (cleared) {
            ZLinkHandlerStages.fromStageSupplier(
                            () -> locations.removeSessionRoute(routeSessionRid))
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null)
                                    reportLifecycleFailure(
                                            context.actorId(),
                                            failure,
                                            systems.zlink.framework.runtime.internal.diagnostics
                                                    .ZLinkDispatchErrorReason.LOCATION_UNAVAILABLE);
                            });
        }
        return cleared;
    }

    /** The {@link ZLinkInternalSpotNode.RemoteSessionBindingOwner} of this runtime's nodes. */
    public CompletionStage<Boolean> applyRemoteSessionBinding(
            ZLinkInternalSpotNode node,
            ZLinkBackendActorRef actorRef,
            Function<ZLinkInternalSpotNode.RemoteSessionBindingTransition, Boolean> transition) {
        Objects.requireNonNull(transition, "transition");
        return inOwnerTurn(() -> transition.apply(remoteSessionBindingTransition(node, actorRef)));
    }

    public CompletionStage<Boolean> applyRemoteSessionBindingAsync(
            ZLinkInternalSpotNode node,
            ZLinkBackendActorRef actorRef,
            Function<ZLinkInternalSpotNode.RemoteSessionBindingTransition, CompletionStage<Boolean>>
                    transition) {
        Objects.requireNonNull(transition, "transition");
        return inOwnerTurn(() -> transition.apply(remoteSessionBindingTransition(node, actorRef)))
                .thenCompose(stage -> Objects.requireNonNull(stage, "binding transition stage"));
    }

    public CompletionStage<Boolean> restoreRelocatedRemoteSessionBindingAsync(
            ZLinkInternalSpotNode node,
            ZLinkBackendActorRef actorRef,
            Function<ZLinkInternalSpotNode.RemoteSessionBindingTransition, CompletionStage<Boolean>>
                    transition) {
        Objects.requireNonNull(transition, "transition");
        return actorRegistry
                .actorAsync(actorRef.actorId())
                .thenCompose(
                        actor -> {
                            DefaultActorContext context =
                                    actor == null ? null : actorRegistry.context(actor);
                            if (context == null || !context.moving()) {
                                return CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "relocated Actor binding restore requires the"
                                                        + " move gate"));
                            }
                            // Relocation keeps handler admission closed through this restore. The
                            // move gate already owns the Actor until target publication completes.
                            try {
                                return Objects.requireNonNull(
                                        transition.apply(
                                                remoteSessionBindingTransition(node, actorRef)),
                                        "relocated Actor binding result");
                            } catch (RuntimeException | Error failure) {
                                return CompletableFuture.failedFuture(failure);
                            }
                        });
    }

    private ZLinkInternalSpotNode.RemoteSessionBindingTransition remoteSessionBindingTransition(
            ZLinkInternalSpotNode node, ZLinkBackendActorRef actorRef) {
        return remoteSessionBindingTransition(
                node,
                actorRef,
                (started, cancellation) -> CompletableFuture.completedFuture(Optional.empty()),
                (incoming, timeout) -> CompletableFuture.completedFuture(null));
    }

    private ZLinkInternalSpotNode.RemoteSessionBindingTransition remoteSessionBindingTransition(
            ZLinkInternalSpotNode node,
            ZLinkBackendActorRef actorRef,
            java.util.function.BiFunction<
                            Runnable,
                            ZLinkActorCallbackCancellation,
                            CompletionStage<Optional<String>>>
                    callback,
            java.util.function.BiFunction<
                            ZLinkSessionBindingIdentity, Duration, CompletionStage<Void>>
                    boundCallback) {
        return new ZLinkInternalSpotNode.RemoteSessionBindingTransition() {
            @Override
            public <T> CompletionStage<T> commit(Supplier<CompletionStage<T>> transition) {
                return inOwnerTurn(transition)
                        .thenCompose(
                                stage -> Objects.requireNonNull(stage, "binding commit stage"));
            }

            @Override
            public void bind(ZLinkInternalSpotNode.BoundSessionRoute route) {
                ZLinkActor actor = actorRegistry.actor(actorRef.actorId());
                if (actor == null) {
                    throw new ZLinkConfigurationException(
                            "Actor is not registered: " + actorRef.actorId());
                }
                bindNativeSessionOnLane(
                        actor, node, actorRef, route.sessionOwnerNodeRid(), route.sessionRid());
            }

            @Override
            public void retire(ZLinkInternalSpotNode.BoundSessionRoute route) {
                ZLinkActor actor = actorRegistry.actor(actorRef.actorId());
                DefaultActorContext context = actor == null ? null : actorRegistry.context(actor);
                if (context != null) {
                    clearSessionBindingOnLane(
                            context, context.state.sessionBindingToken(), route.sessionRid());
                }
            }

            @Override
            public CompletionStage<Boolean> acceptBinding(
                    ZLinkSessionBindingIdentity incoming,
                    RoutingId incomingSessionRid,
                    Function<
                                    ZLinkInternalSpotNode.RemoteSessionBindingTransition,
                                    CompletionStage<Boolean>>
                            transition) {
                ZLinkActor actor = actorRegistry.actor(actorRef.actorId());
                if (actor == null) {
                    return CompletableFuture.failedFuture(
                            new ZLinkConfigurationException(
                                    "Actor is not registered: " + actorRef.actorId()));
                }
                final boolean hasBoundCallback;
                final boolean hasDuplicateCallback;
                try {
                    hasBoundCallback =
                            hasBindingCallback(
                                    actor,
                                    "onSessionBound",
                                    ZLinkSessionBindingIdentity.class,
                                    ZLinkActorCallbackCancellation.class);
                    hasDuplicateCallback =
                            hasBindingCallback(
                                    actor,
                                    "onDuplicateBind",
                                    ZLinkSessionBindingIdentity.class,
                                    ZLinkSessionBindingIdentity.class,
                                    ZLinkActorCallbackCancellation.class);
                } catch (NoSuchMethodException failure) {
                    return CompletableFuture.failedFuture(failure);
                }
                if (!hasBoundCallback) {
                    var current = node.boundSessionRoute(actorRef);
                    if (!hasDuplicateCallback
                            || current.isEmpty()
                            || current.orElseThrow()
                                    .isSamePhysicalSession(incoming, incomingSessionRid)) {
                        return transition.apply(this);
                    }
                }
                // Bind completion progresses independently of the notification's Actor turn.
                var binding = new CompletableFuture<Boolean>();
                var turn =
                        enqueueActorLifecycleTurn(
                                actorRef.actorId(),
                                () -> {
                                    var callbackTurn = new ZLinkActorCallbackTurn();
                                    DefaultActorContext context = actorRegistry.context(actor);
                                    if (context == null || !context.state.active()) {
                                        return CompletableFuture.failedFuture(
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                        "Actor is terminating: "
                                                                + actorRef.actorId()));
                                    }
                                    return transition.apply(
                                            remoteSessionBindingTransition(
                                                    node,
                                                    actorRef,
                                                    (started, cancellation) -> {
                                                        var current =
                                                                node.boundSessionRoute(actorRef);
                                                        if (!hasDuplicateCallback
                                                                || current.isEmpty()
                                                                || current.orElseThrow()
                                                                        .isSamePhysicalSession(
                                                                                incoming,
                                                                                incomingSessionRid)) {
                                                            return CompletableFuture
                                                                    .completedFuture(
                                                                            Optional.empty());
                                                        }
                                                        started.run();
                                                        return invokeActorLifecycle(
                                                                actor,
                                                                () ->
                                                                        actor.onDuplicateBind(
                                                                                current.orElseThrow()
                                                                                        .sessionBindingIdentity(),
                                                                                incoming,
                                                                                cancellation));
                                                    },
                                                    (identity, timeout) -> {
                                                        binding.complete(true);
                                                        return hasBoundCallback
                                                                ? callbackTurn.run(
                                                                        () ->
                                                                                notifySessionBound(
                                                                                        actor,
                                                                                        context,
                                                                                        identity,
                                                                                        timeout))
                                                                : CompletableFuture.completedFuture(
                                                                        null);
                                                    }));
                                });
                turn.whenComplete(
                        (accepted, failure) -> {
                            if (failure == null) binding.complete(accepted);
                            else binding.completeExceptionally(failure);
                        });
                return binding;
            }

            @Override
            public CompletionStage<Void> sessionBound(
                    ZLinkSessionBindingIdentity incoming, Duration timeout) {
                return boundCallback.apply(incoming, timeout);
            }

            @Override
            public CompletionStage<Optional<String>> decideDuplicateBind(
                    ZLinkSessionBindingIdentity incoming,
                    RoutingId incomingSessionRid,
                    Runnable callbackStarted,
                    ZLinkActorCallbackCancellation cancellation) {
                return callback.apply(callbackStarted, cancellation);
            }
        };
    }

    private static boolean hasBindingCallback(
            ZLinkActor actor, String name, Class<?>... parameterTypes)
            throws NoSuchMethodException {
        Class<?> owner = actor.getClass().getMethod(name, parameterTypes).getDeclaringClass();
        if (owner == ZLinkActor.class) return false;
        // A Kotlin Java bridge is present even when its suspend callback is inherited unchanged.
        String suspendingName = name + "Suspending";
        for (Method method : actor.getClass().getMethods()) {
            if (!method.getName().equals(suspendingName)) continue;
            Class<?>[] types = method.getParameterTypes();
            if (types.length == parameterTypes.length + 1
                    && java.util.Arrays.equals(
                            parameterTypes, java.util.Arrays.copyOf(types, parameterTypes.length))
                    && types[types.length - 1].getName().equals("kotlin.coroutines.Continuation")) {
                return method.getDeclaringClass() != owner;
            }
        }
        return true;
    }

    private CompletionStage<Void> notifySessionBound(
            ZLinkActor actor,
            DefaultActorContext context,
            ZLinkSessionBindingIdentity incoming,
            Duration timeout) {
        // A callback failure is an outcome value; exceptional completion marks the deadline.
        var outcome = new CompletableFuture<Throwable>();
        ZLinkActorCallbackCancellation cancellation =
                () -> outcome.isCompletedExceptionally() || draining || !context.state.active();
        // Callback continuations retain the Actor turn while the infrastructure owns the deadline.
        ZLinkExecutionSubmission.orTimeout(outcome, timeout.toNanos(), TimeUnit.NANOSECONDS)
                .whenComplete(
                        (callbackFailure, deadlineFailure) -> {
                            Throwable failure =
                                    deadlineFailure == null ? callbackFailure : deadlineFailure;
                            if (failure != null) {
                                while (failure instanceof CompletionException
                                        && failure.getCause() != null) failure = failure.getCause();
                                boolean stopping = draining || !context.state.active();
                                if (stopping
                                        && (failure instanceof CancellationException
                                                || failure instanceof TimeoutException)) return;
                                new ZLinkRuntimeEventDispatcher()
                                        .publishRuntimeTaskFailure("actor.onSessionBound", failure);
                            }
                        });
        CompletionStage<Void> callback =
                invokeActorLifecycle(actor, () -> actor.onSessionBound(incoming, cancellation));
        callback.whenComplete((ignored, failure) -> outcome.complete(failure));
        return callback.handle((ignored, failure) -> null);
    }

    public CompletionStage<Message> handleEntrySpotRouteJoin(
            RoutingId sourceRoutingId, Message payload) {
        ZLinkActorEntrySpotRoutePackets.JoinRequest request =
                ZLinkActorEntrySpotRoutePackets.decodeJoinRequest(payload);
        return createLocalActor(request.actorId(), request.actorType(), ZLinkMessage.empty(), false)
                .thenApply(
                        actor -> {
                            ZLinkBackendActorRef actorRef = refFor(actor);
                            return ZLinkActorEntrySpotRoutePackets.encodeJoinReply(
                                    actor.context().actorId(),
                                    actorRegistry.actorTypeOrDefault(
                                            actor.context().actorId(), request.actorType()),
                                    actorRef.nodeRid(),
                                    actorRef.generation());
                        });
    }

    public Optional<ZLinkBackendActorRef> localActorRef(String actorId) {
        var entry = actorRegistry.entry(actorId);
        return entry == null ? Optional.empty() : Optional.of(entry.context().actorRef());
    }

    public Optional<ZLinkActor> localActor(String actorId) {
        return Optional.ofNullable(actorRegistry.actor(actorId));
    }

    public CompletionStage<Optional<ZLinkActor>> localActorAsync(String actorId) {
        return actorRegistry.actorAsync(actorId).thenApply(Optional::ofNullable);
    }

    public record DispatchLocation(Object incarnation, String spotId) {}

    /** A missing Actor has no location. Never look it up again after leaving the registry turn. */
    public DispatchLocation dispatchLocation(String actorId) {
        return actorRegistry.inStateLane(() -> actorRegistry.locationOnLane(actorId));
    }

    public CompletionStage<DispatchLocation> dispatchLocationAsync(String actorId) {
        return actorRegistry.stateLane.runNowOrQueue(() -> actorRegistry.locationOnLane(actorId));
    }

    public CompletionStage<ZLinkActor> getOrCreateManagedActor(String actorId, String actorType) {
        return getOrCreateManagedActor(actorId, actorType, true);
    }

    public CompletionStage<ZLinkActor> getOrCreateManagedActorWithoutLocationClaim(
            String actorId, String actorType) {
        ZLinkActor existing = actorRegistry.actor(actorId);
        if (existing != null) {
            return CompletableFuture.completedFuture(existing);
        }
        return createLocalActor(actorId, actorType, ZLinkMessage.empty(), false, false, null);
    }

    private CompletionStage<ZLinkActor> getOrCreateManagedActor(
            String actorId, String actorType, boolean notifyCreated) {
        ZLinkActor existing = actorRegistry.actor(actorId);
        if (existing != null) {
            return CompletableFuture.completedFuture(existing);
        }
        return createLocalActor(actorId, actorType, ZLinkMessage.empty(), false, notifyCreated);
    }

    public boolean hasBoundSession(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return context.hasBoundSession();
    }

    /**
     * The Actor's current binding record, read from the SpotNode that owns it. Session-Actor
     * binding §4: commands 42·51·54 send the Session owner identity stored there at bind.
     */
    public Optional<ZLinkInternalSpotNode.BoundSessionRoute> boundSessionRoute(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return Optional.ofNullable(context.boundSessionRoute());
    }

    public boolean hasBoundSession(
            ZLinkActor actor, RoutingId sourceNodeRid, RoutingId sourceSessionRid) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return context.hasBoundSession(sourceNodeRid, sourceSessionRid);
    }

    public Optional<String> spotId(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        return Optional.ofNullable(context.joinedSpotId());
    }

    public ZLinkBackendActorRef actorRef(ZLinkActor actor) {
        return refFor(actor);
    }

    ZLinkBackendActorRef actorRefForBoundSession(ZLinkActor actor) {
        DefaultActorContext context = actorRegistry.context(actor);
        ZLinkBackendActorRef ref = context == null ? null : context.actorRef();
        var authorityFailure = boundSessionAuthorityFailure(actor);
        if (authorityFailure != null) {
            throw authorityFailure;
        }
        if (ref == null) {
            throw ZLinkActorContextState.missingAuthority(actor.context().actorId());
        }
        return ref;
    }

    static ZLinkFrameworkException boundSessionAuthorityFailure(ZLinkActor actor) {
        return actor != null && actor.context() instanceof DefaultActorContext context
                ? context.state.boundSessionAuthorityFailure()
                : null;
    }

    public boolean canRouteRemoteJoinedSpot(String spotId) {
        return spotId != null
                && spotResolver.apply(spotId) == null
                && remoteAddressResolver != null
                && (routedTransport != null || actorJoinTransferTransport != null);
    }

    public void setMessageFollowNoticeSender(MessageFollowNoticeSender sender) {
        messageFollowNoticeSender = sender;
    }

    public boolean hasMessageFollowSource(String actorId) {
        return handoff.hasMessageFollowSource(actorId);
    }

    public ZLinkServiceM6BWireCodec.ActorRouteFence messageFollowSourceFence(
            ZLinkBackendActorRef actor) {
        return handoff.messageFollowSource(actor)
                .map(
                        route ->
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        actor,
                                        route.targetNodeGeneration(),
                                        route.authorityOwnerGeneration(),
                                        route.ownerLeaseGeneration()))
                .orElse(null);
    }

    /**
     * Relays one stale raw Actor record through the committed typed Actor route. The caller
     * transfers the received parts and admission lease only when this method returns true.
     */
    public boolean relayMessageFollow(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            WireRecord acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        // sourceNodeGeneration is a node lifecycle-generation opaque
        // equality token (.NET ulong, spec 01-glossary "Lifecycle
        // generation"): full range, only zero is unassigned. A signed
        // `<= 0` sentinel wrongly rejects a legitimate negative-as-long
        // value.
        if (sourceNodeRid == null
                || sourceNodeGeneration == 0
                || header == null
                || parts == null
                || parts.size() != 2) {
            return false;
        }
        ZLinkBackendActorRef staleActor = header.target().actor();
        // Presence includes staged tenures: the source installs its forward before the cut.
        // Keep this read on the handoff lane; an absent tenure needs no route allocation.
        ZLinkActorTransferHandoff.MessageFollowSource sameActor =
                handoff.messageFollowSource(staleActor.actorId(), false).orElse(null);
        if (sameActor == null) {
            return false;
        }
        ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute =
                messageFollowSourceRoute(header);
        ZLinkActorTransferHandoff.MessageFollowSource followSource =
                handoff.messageFollowSource(sourceRoute).orElse(null);
        if (followSource == null) {
            // A retained route can coexist with a new local stay. Only the complete current
            // authority fence may fall through to normal ingress.
            if (isCurrentLocalRoute(header.target())) {
                return false;
            }
            if (sameActor.sourceActorRef().generation() != staleActor.generation()) {
                return rejectRetainedMessageFollowIngress(
                        parts,
                        failure,
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        "Message Follow object generation does not match",
                        terminalRelease);
            }
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow source fence is unavailable or stale",
                    terminalRelease);
        }
        if (!followSource.matchesSourceRoute(sourceRoute)
                || followSource.targetActorRef().generation() != staleActor.generation()) {
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow source fence is unavailable or stale",
                    terminalRelease);
        }
        if (followSource.targetReady() != null) {
            return relayRawMessageFollow(
                    sourceNodeRid,
                    sourceNodeGeneration,
                    header,
                    sourceRoute,
                    followSource,
                    parts,
                    reply,
                    failure,
                    terminalRelease);
        }
        if (followSource.targetAddress() == null) {
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow target address is unavailable",
                    terminalRelease);
        }
        ZLinkStreamHeader streamHeader;
        try {
            streamHeader = ZLinkStreamHeaderCodec.decodeOrPlain(parts.get(0).toByteArray());
            if (streamHeader.requestSequence().isPresent() != header.request()
                    || (header.request()
                            && !streamHeader
                                    .requestSequence()
                                    .orElseThrow()
                                    .equals(header.correlation()))) {
                return rejectRetainedMessageFollowIngress(
                        parts,
                        failure,
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Message Follow request fence is invalid",
                        terminalRelease);
            }
        } catch (RuntimeException invalidHeader) {
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow stream header is invalid",
                    terminalRelease);
        }

        Message payload;
        try {
            payload = parts.get(1);
        } catch (RuntimeException invalidPayload) {
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow payload is invalid",
                    terminalRelease);
        }
        parts.get(0).close();

        Consumer<Throwable> onFailure = failure == null ? ignored -> {} : failure;
        int nextHop = header.messageFollowHopCount() + 1;
        if (nextHop > ServiceWireValidator.BOUNDS.messageFollowHopCount) {
            onFailure.accept(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Message Follow hop limit exceeded"));
            payload.close();
            terminalRelease.run();
            return true;
        }
        MessageFollowNoticeSender noticeSender = messageFollowNoticeSender;
        Optional<ZLinkMessageFollowSuppressionRegistry.Claim> noticeClaim =
                noticeSender == null
                        ? Optional.empty()
                        : followSource.beginMessageFollowNotice(sourceRoute);
        CompletionStage<ZLinkServiceMessageFollowWireCodec.ActorRoute> targetRoute =
                CompletableFuture.completedFuture(followSource.targetRoute());
        targetRoute
                .thenCompose(
                        route -> {
                            ZLinkActorTransferHandoff.MessageFollowSource current =
                                    handoff.messageFollowSource(staleActor.actorId()).orElse(null);
                            if (current != followSource) {
                                return CompletableFuture.<MessageFollowRelayResult>failedFuture(
                                        new ZLinkConfigurationException(
                                                "Message Follow route was replaced while"
                                                        + " relaying"));
                            }
                            return handoff.followWithQueueSnapshot(
                                            staleActor.actorId(),
                                            staleActor.generation(),
                                            payload.size(),
                                            () ->
                                                    dispatchRemoteJoinedActor(
                                                            followSource.targetActorRef(),
                                                            streamHeader,
                                                            payload,
                                                            followSource.targetAddress(),
                                                            ZLinkServiceFrozenRecordCodec
                                                                    .withActorMessageFollowHopCount(
                                                                            acceptedJournalRecord,
                                                                            nextHop)))
                                    .thenApply(
                                            follow ->
                                                    new MessageFollowRelayResult(
                                                            follow.value(), route, follow.queue()));
                        })
                .whenComplete(
                        (result, relayFailure) -> {
                            try {
                                if (relayFailure != null) {
                                    noticeClaim.ifPresent(followSource::abortMessageFollowNotice);
                                    onFailure.accept(unwrapCompletionFailure(relayFailure));
                                    return;
                                }
                                if (result.reply().isPresent()) {
                                    Message replyMessage = result.reply().orElseThrow();
                                    try {
                                        if (reply != null) {
                                            reply.accept(List.of(replyMessage));
                                        } else {
                                            replyMessage.close();
                                        }
                                    } catch (RuntimeException replyFailure) {
                                        replyMessage.close();
                                        onFailure.accept(replyFailure);
                                    }
                                }
                                if (noticeClaim.isPresent()) {
                                    sendMessageFollowNotice(
                                            noticeSender,
                                            followSource.targetMeshName(),
                                            sourceNodeRid,
                                            header,
                                            followSource,
                                            sourceRoute,
                                            result.route(),
                                            result.queue(),
                                            sourceNodeGeneration,
                                            noticeClaim.orElseThrow());
                                }
                            } finally {
                                payload.close();
                                terminalRelease.run();
                            }
                        });
        return true;
    }

    private static boolean rejectRetainedMessageFollowIngress(
            List<Message> parts,
            Consumer<Throwable> failure,
            ZLinkFrameworkErrorKind kind,
            String message,
            Runnable terminalRelease) {
        try {
            if (failure != null) {
                try {
                    failure.accept(new ZLinkFrameworkException(kind, message));
                } catch (RuntimeException callbackFailure) {
                    java.util.logging.Logger.getLogger(ZLinkActorRuntime.class.getName())
                            .log(
                                    java.util.logging.Level.WARNING,
                                    "Retained Message Follow failure callback failed",
                                    callbackFailure);
                }
            }
        } finally {
            parts.forEach(Message::close);
            terminalRelease.run();
        }
        return true;
    }

    private boolean relayRawMessageFollow(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkActorTransferHandoff.MessageFollowSource followSource,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable terminalRelease) {
        Consumer<Throwable> onFailure = failure == null ? ignored -> {} : failure;
        if (header.messageFollowHopCount() + 1
                > ServiceWireValidator.BOUNDS.messageFollowHopCount) {
            return rejectRetainedMessageFollowIngress(
                    parts,
                    failure,
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Message Follow hop limit exceeded",
                    terminalRelease);
        }
        long payloadBytes = parts.stream().mapToLong(Message::size).sum();
        handoff.followWithQueueSnapshot(
                        followSource,
                        header.target().actor().generation(),
                        payloadBytes,
                        () ->
                                followSource
                                        .targetReady()
                                        .exceptionally(
                                                notReady -> {
                                                    parts.forEach(Message::close);
                                                    throw new CompletionException(notReady);
                                                })
                                        .thenCompose(
                                                ignored -> {
                                                    var target = followSource.rawTargetRoute();
                                                    ZLinkInternalSpotNode targetNode =
                                                            ownerNode(
                                                                    followSource.targetMeshName());
                                                    if (target == null) {
                                                        parts.forEach(Message::close);
                                                        return CompletableFuture.failedFuture(
                                                                new ZLinkFrameworkException(
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        target == null
                                                                                ? "Message Follow"
                                                                                        + " has no"
                                                                                        + " current"
                                                                                        + " first-target"
                                                                                        + " route"
                                                                                : "Message Follow"
                                                                                        + " loop"
                                                                                        + " detected"));
                                                    }
                                                    if (messageFollowRoute(target)
                                                            .equals(sourceRoute)) {
                                                        parts.forEach(Message::close);
                                                        return CompletableFuture.failedFuture(
                                                                new ZLinkFrameworkException(
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        "Message Follow loop"
                                                                                + " detected"));
                                                    }
                                                    return targetNode.forwardMessageFollowActor(
                                                            header, target, parts);
                                                }))
                .whenComplete(
                        (result, relayFailure) -> {
                            try {
                                if (relayFailure != null) {
                                    onFailure.accept(unwrapCompletionFailure(relayFailure));
                                    return;
                                }
                                List<Message> replies = result.value();
                                if (!replies.isEmpty()
                                        || (header.request() && header.boundSession() != null)) {
                                    if (reply != null) {
                                        reply.accept(replies);
                                    } else {
                                        replies.forEach(Message::close);
                                    }
                                }
                                var noticeClaim =
                                        !followSource.committed()
                                                        || messageFollowNoticeSender == null
                                                ? Optional
                                                        .<ZLinkMessageFollowSuppressionRegistry
                                                                        .Claim>
                                                                empty()
                                                : followSource.beginMessageFollowNotice(
                                                        sourceRoute);
                                if (noticeClaim.isPresent()) {
                                    sendMessageFollowNotice(
                                            messageFollowNoticeSender,
                                            followSource.targetMeshName(),
                                            sourceNodeRid,
                                            header,
                                            followSource,
                                            sourceRoute,
                                            followSource.targetRoute(),
                                            result.queue(),
                                            sourceNodeGeneration,
                                            noticeClaim.orElseThrow());
                                }
                            } finally {
                                terminalRelease.run();
                            }
                        });
        return true;
    }

    private void sendMessageFollowNotice(
            MessageFollowNoticeSender noticeSender,
            String targetMeshName,
            RoutingId sourceNodeRid,
            ZLinkServiceM6BWireCodec.ActorMessage staleHeader,
            ZLinkActorTransferHandoff.MessageFollowSource followSource,
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            ZLinkActorTransferHandoff.MessageFollowQueueSnapshot queue,
            long sourceNodeGeneration,
            ZLinkMessageFollowSuppressionRegistry.Claim noticeClaim) {
        if (targetRoute == null
                || !targetRoute.actorId().equals(staleHeader.target().actor().actorId())
                || targetRoute.objectGeneration() != staleHeader.target().actor().generation()
                || !targetRoute.targetNodeRid().equals(followSource.targetActorRef().nodeRid())
                || targetRoute.targetNodeGeneration()
                        != (followSource.targetAddress() == null
                                ? followSource.rawTargetRoute().targetNodeGeneration()
                                : followSource.targetAddress().targetNodeGeneration())) {
            LOGGER.warning(
                    "Message Follow target route fence changed before notice "
                            + "for actor "
                            + staleHeader.target().actor().actorId());
            followSource.abortMessageFollowNotice(noticeClaim);
            return;
        }
        int hopCount = staleHeader.messageFollowHopCount() + 1;
        if (hopCount > ServiceWireValidator.BOUNDS.messageFollowHopCount) {
            followSource.abortMessageFollowNotice(noticeClaim);
            return;
        }
        ZLinkServiceMessageFollowWireCodec.Notice notice =
                messageFollowNotice(
                        sourceRoute,
                        targetRoute,
                        hopCount,
                        queue,
                        staleHeader.operationHigh(),
                        staleHeader.operationLow(),
                        staleHeader.request() ? staleHeader.correlation() : 0L);
        try {
            CreationMesh targetMesh =
                    targetMeshName == null ? null : creationMeshes.get(targetMeshName);
            CompletionStage<Void> sent =
                    Objects.requireNonNull(
                            targetMesh == null
                                    ? noticeSender.send(sourceNodeRid, notice)
                                    : targetMesh.node().sendMessageFollow(sourceNodeRid, notice),
                            "Message Follow notice sender returned null");
            sent.whenComplete(
                    (ignored, failure) -> {
                        completeMessageFollowNotice(followSource, noticeClaim, failure);
                        if (failure != null) {
                            LOGGER.warning(
                                    "Message Follow notice failed for actor "
                                            + staleHeader.target().actor().actorId()
                                            + " from "
                                            + sourceNodeRid
                                            + " sourceGeneration="
                                            + sourceNodeGeneration
                                            + ": "
                                            + unwrapCompletionFailure(failure));
                        }
                    });
        } catch (RuntimeException failure) {
            followSource.abortMessageFollowNotice(noticeClaim);
            LOGGER.warning(
                    "Message Follow notice submission failed for actor "
                            + staleHeader.target().actor().actorId()
                            + " from "
                            + sourceNodeRid
                            + ": "
                            + failure);
        }
    }

    static ZLinkServiceMessageFollowWireCodec.Notice messageFollowNotice(
            ZLinkServiceMessageFollowWireCodec.ActorRoute sourceRoute,
            ZLinkServiceMessageFollowWireCodec.ActorRoute targetRoute,
            int hopCount,
            ZLinkActorTransferHandoff.MessageFollowQueueSnapshot queue,
            long operationHigh,
            long operationLow,
            long correlation) {
        final long uint32Max = 0xffff_ffffL;
        return new ZLinkServiceMessageFollowWireCodec.Notice(
                sourceRoute,
                targetRoute,
                hopCount,
                Math.min(queue.messages(), uint32Max),
                Math.min(queue.bytes(), uint32Max),
                operationHigh,
                operationLow,
                correlation);
    }

    static void completeMessageFollowNotice(
            ZLinkActorTransferHandoff.MessageFollowSource followSource,
            ZLinkMessageFollowSuppressionRegistry.Claim noticeClaim,
            Throwable failure) {
        if (failure == null) {
            followSource.markMessageFollowNoticeSent(noticeClaim);
        } else {
            followSource.abortMessageFollowNotice(noticeClaim);
        }
    }

    private static ZLinkServiceMessageFollowWireCodec.ActorRoute messageFollowSourceRoute(
            ZLinkServiceM6BWireCodec.ActorMessage staleHeader) {
        return new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                staleHeader.target().actor().actorId(),
                staleHeader.target().actor().generation(),
                staleHeader.target().actor().nodeRid(),
                staleHeader.target().targetNodeGeneration(),
                staleHeader.target().authorityOwnerGeneration(),
                staleHeader.target().ownerLeaseGeneration());
    }

    static ZLinkServiceMessageFollowWireCodec.ActorRoute messageFollowRoute(
            ZLinkServiceM6BWireCodec.ActorRouteFence route) {
        return new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                route.actor().actorId(),
                route.actor().generation(),
                route.actor().nodeRid(),
                route.targetNodeGeneration(),
                route.authorityOwnerGeneration(),
                route.ownerLeaseGeneration());
    }

    private boolean isCurrentLocalRoute(ZLinkServiceM6BWireCodec.ActorRouteFence route) {
        Optional<ZLinkActor> local = localActor(route.actor().actorId());
        if (local.isEmpty() || !currentRef(local.orElseThrow()).equals(route.actor())) {
            return false;
        }
        ZLinkInternalSpotNode routeSpotNode = ownerNode(local.orElseThrow().context().meshName());
        return routeSpotNode.actorNodeGeneration(route.actor()) == route.targetNodeGeneration()
                && routeSpotNode.actorAuthorityOwnerGeneration(route.actor())
                        == route.authorityOwnerGeneration()
                && routeSpotNode.actorAuthorityOwnerLeaseGeneration(route.actor())
                        == route.ownerLeaseGeneration();
    }

    private ZLinkServiceMessageFollowWireCodec.ActorRoute localMessageFollowSourceRoute(
            ZLinkBackendActorRef sourceActor, String sourceMeshName) {
        ZLinkInternalSpotNode sourceSpotNode = ownerNode(sourceMeshName);
        long nodeGeneration = sourceSpotNode.actorNodeGeneration(sourceActor);
        long authorityOwnerGeneration = sourceSpotNode.actorAuthorityOwnerGeneration(sourceActor);
        long ownerLeaseGeneration = sourceSpotNode.actorAuthorityOwnerLeaseGeneration(sourceActor);
        // nodeGeneration is a node lifecycle-generation opaque equality
        // token (.NET ulong, spec 01-glossary "Lifecycle generation"): full
        // range, only zero is unassigned. A signed `<= 0` sentinel wrongly
        // rejects a legitimate negative-as-long value.
        // authorityOwnerGeneration/ownerLeaseGeneration are spec-bounded to
        // `1..long.MaxValue`/positive `long`, so `<= 0` is correct there.
        if (nodeGeneration == 0 || authorityOwnerGeneration <= 0 || ownerLeaseGeneration <= 0) {
            throw new ZLinkConfigurationException(
                    "committed Message Follow source route has an incomplete owner fence");
        }
        return new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                sourceActor.actorId(),
                sourceActor.generation(),
                sourceActor.nodeRid(),
                nodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration);
    }

    private static Throwable unwrapCompletionFailure(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause()
                : failure;
    }

    private record MessageFollowRelayResult(
            Optional<Message> reply,
            ZLinkServiceMessageFollowWireCodec.ActorRoute route,
            ZLinkActorTransferHandoff.MessageFollowQueueSnapshot queue) {}

    public CompletionStage<Optional<Message>> dispatchRemoteJoinedActor(
            ZLinkBackendActorRef actorRef,
            String spotId,
            ZLinkStreamHeader header,
            Message payload) {
        return dispatchRemoteJoinedActor(actorRef, spotId, header, payload, null);
    }

    public CompletionStage<Optional<Message>> dispatchRemoteJoinedActor(
            ZLinkBackendActorRef actorRef,
            String spotId,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord) {
        ZLinkActorTransferHandoff.MessageFollowSource followSource =
                handoff.messageFollowSource(actorRef.actorId()).orElse(null);
        if (followSource != null) {
            if (followSource.targetAddress() == null) {
                return CompletableFuture.failedFuture(
                        new ZLinkConfigurationException(
                                "committed Message Follow route has no target address"));
            }
            return handoff.follow(
                    actorRef.actorId(),
                    actorRef.generation(),
                    payload.size(),
                    () ->
                            dispatchRemoteJoinedActor(
                                    actorRef,
                                    header,
                                    payload,
                                    followSource.targetAddress(),
                                    acceptedJournalRecord));
        }
        if (!canRouteRemoteJoinedSpot(spotId)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("actor Spot is not routable: " + spotId));
        }
        return resolveHandle(spotId)
                .thenCompose(remoteAddressResolver::resolve)
                .thenCompose(
                        address ->
                                dispatchRemoteJoinedActor(
                                        actorRef,
                                        header,
                                        payload,
                                        address.orElseThrow(
                                                () ->
                                                        new ZLinkConfigurationException(
                                                                "SPOT transport address was not"
                                                                        + " found: "
                                                                        + spotId)),
                                        acceptedJournalRecord));
    }

    private CompletionStage<Optional<Message>> dispatchRemoteJoinedActor(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            SpotTransportAddress target,
            WireRecord acceptedJournalRecord) {
        boolean request =
                header.requestSequence().isPresent()
                        || header.kind() == ZLinkStreamMessageKind.REQUEST;
        var channelHeader =
                ZLinkChannelEnvelope.create(
                        request
                                ? ZLinkChannelEnvelope.KIND_REQUEST
                                : ZLinkChannelEnvelope.KIND_COMMAND,
                        target.routerChannelId(),
                        ZLinkActorSpotRoutePackets.ACTOR_PACKET_NAME,
                        BINARY_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null,
                        request ? ZLinkServiceOperationIds.next() : null,
                        request ? ZLinkRequestDeadline.after(defaultRequestTimeout) : null);
        List<Message> parts =
                ZLinkActorSpotRoutePackets.createActorPacketParts(
                        actorRef, header, payload, null, null, acceptedJournalRecord);
        List<Message> wireParts;
        try (var body =
                ZLinkFrameworkMultipartView.owned(ZLinkActorEntryTransferEnvelope.encode(parts))) {
            wireParts = ZLinkChannelEnvelope.encode(channelHeader, body);
        } finally {
            parts.forEach(Message::close);
        }
        if (!request) {
            return routedTransport
                    .sendOwnedPartsToSpotViaRouterChannel(
                            target.routerChannelId(),
                            target.targetNodeRid(),
                            target.spotId(),
                            target.spotGeneration(),
                            target.targetNodeGeneration(),
                            wireParts)
                    .thenApply(ignored -> Optional.<Message>empty());
        }
        try {
            return routedTransport
                    .requestToSpotViaRouterChannel(
                            target.routerChannelId(),
                            target.targetNodeRid(),
                            target.spotId(),
                            target.spotGeneration(),
                            target.targetNodeGeneration(),
                            wireParts,
                            defaultRequestTimeout,
                            null)
                    .thenApply(
                            replyParts -> {
                                try {
                                    if (replyParts.isEmpty()
                                            || ZLinkActorSpotRoutePackets.isHandoffDirectReplyAck(
                                                    replyParts.getFirst())) {
                                        return Optional.<Message>empty();
                                    }
                                    return Optional.of(Message.from(replyParts.getFirst()));
                                } finally {
                                    replyParts.forEach(Message::close);
                                }
                            });
        } finally {
            ZLinkFrameworkMultipartView.closeAll(wireParts);
        }
    }

    public boolean hasActorsInSpot(String spotId) {
        for (DefaultActorContext context : actorRegistry.contexts()) {
            if (spotId.equals(context.joinedSpotId())) {
                return true;
            }
        }
        return false;
    }

    public boolean isActorAtSpot(String actorId, String spotId) {
        ZLinkActor actor = actorRegistry.actor(actorId);
        DefaultActorContext context = actor == null ? null : actorRegistry.context(actor);
        return context != null
                && (Objects.equals(context.joinedSpotId(), spotId)
                        || (context.currentSpot() == null
                                && Objects.equals(context.entrySpotId(), spotId)));
    }

    ZLinkActor actorById(String actorId) {
        return actorRegistry.actor(actorId);
    }

    public List<String> actorIdsInSpot(String spotId) {
        Objects.requireNonNull(spotId, "spotId");
        return inStateLane(
                () ->
                        actorRegistry.entries().stream()
                                .filter(entry -> spotId.equals(entry.context().joinedSpotId()))
                                .map(entry -> entry.actor().context().actorId())
                                .sorted()
                                .toList());
    }

    public CompletionStage<Optional<ZLinkActor>> getOrCreateLocalActor(
            String actorId, Class<?> expectedActorType) {
        requireActorId(actorId);
        ZLinkActor existing = actorRegistry.actor(actorId);
        if (existing != null) {
            return CompletableFuture.completedFuture(
                    expectedActorType.isInstance(existing)
                            ? Optional.of(existing)
                            : Optional.empty());
        }
        if (factories.size() != 1) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        String actorType = factories.keySet().iterator().next();
        return createLocalActor(actorId, actorType, ZLinkMessage.empty(), false)
                .thenApply(
                        actor ->
                                expectedActorType.isInstance(actor)
                                        ? Optional.of(actor)
                                        : Optional.empty());
    }

    public CompletionStage<Void> submitActorDispatch(
            String actorId, Supplier<CompletionStage<Void>> operation) {
        return submitActorDispatch(actorId, null, operation);
    }

    public CompletionStage<Void> submitActorDispatch(
            String actorId,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation) {
        return submitActorDispatch(actorId, acceptedJournalRecord, operation, () -> {});
    }

    public CompletionStage<Void> submitActorDispatch(
            String actorId,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return submitActorDispatch(
                actorId, acceptedJournalRecord, operation, relocationRelease, null);
    }

    public CompletionStage<Void> submitActorDispatch(
            String actorId,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return submitActorDispatch(
                null,
                actorId,
                operation,
                admission,
                turn ->
                        acceptedJournalRecord == null
                                ? dispatches.enqueue(turn, operation)
                                : dispatches.enqueue(
                                        turn,
                                        acceptedJournalRecord,
                                        operation,
                                        relocationRelease,
                                        admission));
    }

    public CompletionStage<Void> submitActorDispatchLazyRecord(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return submitActorDispatchLazyRecord(
                null,
                actorId,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease);
    }

    public CompletionStage<Void> submitActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation) {
        return submitActorDispatch(target, actorId, operation, () -> {}, null, null, null);
    }

    public CompletionStage<Void> submitActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        return submitActorDispatch(
                target, actorId, operation, () -> {}, admission, header, payload);
    }

    /** A message from outside does not reach an Actor whose Ready is not confirmed yet (§7). */
    private boolean awaitsAuthority(String actorId, ZLinkBackendActorReceived header) {
        if (header == null) return false;
        DefaultActorContext context = actorRegistry.currentContext(actorId);
        return context != null
                && context.execution != null
                && !context.execution.authorityConfirmed();
    }

    private static CompletionStage<Void> authorityNotConfirmed(String actorId) {
        return CompletableFuture.failedFuture(
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        "Actor creation is not confirmed: " + actorId));
    }

    public CompletionStage<Void> submitActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        if (awaitsAuthority(actorId, header)) {
            if (release != null) release.run();
            return authorityNotConfirmed(actorId);
        }
        return submitActorDispatch(
                target,
                actorId,
                operation,
                admission,
                turn -> dispatches.enqueue(turn, operation, release, admission, header, payload));
    }

    public CompletionStage<Void> submitActorDispatchLazyRecord(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return submitActorDispatchLazyRecord(
                target,
                actorId,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                null,
                null,
                null);
    }

    public CompletionStage<Void> submitActorDispatchLazyRecord(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        if (awaitsAuthority(actorId, header)) {
            if (relocationRelease != null) relocationRelease.run();
            return authorityNotConfirmed(actorId);
        }
        return submitActorDispatch(
                target,
                actorId,
                operation,
                admission,
                turn ->
                        dispatches.enqueueLazyRecord(
                                turn,
                                acceptedJournalRecord,
                                acceptedJournalRecordSizeHint,
                                operation,
                                relocationRelease,
                                admission,
                                header,
                                payload));
    }

    private CompletionStage<Void> submitActorDispatch(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            java.util.function.Function<ZLinkActorDispatchTarget.QueuedTurn, CompletionStage<Void>>
                    enqueue) {
        if (dispatches.isCurrent(actorId)) {
            // The current turn of this Actor runs the dispatch in place: accepting it here is
            // its source-local admission (spec 01-execution/01-submit-and-completion §2).
            if (admission != null) admission.complete(null);
            try {
                return operation.get();
            } catch (RuntimeException ex) {
                return CompletableFuture.failedFuture(ex);
            }
        }
        return enterActorQueue(target, actorId, enqueue);
    }

    /**
     * Puts application work in the Actor queue in arrival order. The queue of a settled Actor is
     * known, so its work enters on the calling thread; otherwise it takes its place in the Actor's
     * arrival line.
     */
    private CompletionStage<Void> enterActorQueue(
            ZLinkActorDispatchTarget target,
            String actorId,
            Function<ZLinkActorDispatchTarget.QueuedTurn, CompletionStage<Void>> enqueue) {
        DefaultActorContext context = actorRegistry.currentContext(actorId);
        if (context == null) return CompletableFuture.failedFuture(unmanagedActor(actorId));
        try {
            if (context.arrivals.isEmpty() && !context.moving()) {
                var current =
                        target != null || context.actor() == null
                                ? target
                                : currentDispatchTarget.apply(context.actor());
                var turn = dispatches.currentTurn(actorId, current, context);
                if (turn != null) return observeQueued(enqueue.apply(turn));
            }
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
        ZLinkBackendActorRef sent = context.actorRef();
        return context.arrivals.add(
                () ->
                        prepareManagedActorDispatch(actorId, target)
                                .thenApply(turn -> requireSameActor(turn, sent)),
                enqueue);
    }

    /** The caller observes accepted work but cannot take it back out of the Actor queue. */
    private static CompletionStage<Void> observeQueued(CompletionStage<Void> queued) {
        var observed = new CompletableFuture<Void>();
        queued.whenComplete(
                (done, failure) -> {
                    if (failure == null) observed.complete(done);
                    else observed.completeExceptionally(failure);
                });
        return observed;
    }

    /**
     * A lookup by id can find the next Actor with that id. Waiting work follows its own Actor, also
     * when it left and came back, but never runs on another one.
     */
    private ZLinkActorDispatchTarget.QueuedTurn requireSameActor(
            ZLinkActorDispatchTarget.QueuedTurn turn, ZLinkBackendActorRef sent) {
        DefaultActorContext context = actorRegistry.currentContext(turn.actorId());
        ZLinkBackendActorRef current = context == null ? null : context.actorRef();
        if (sent != null && (current == null || current.generation() != sent.generation())) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.NOT_FOUND, "Actor is not registered");
        }
        return turn;
    }

    private static ZLinkConfigurationException unmanagedActor(String actorId) {
        return new ZLinkConfigurationException("actor is not managed by this runtime: " + actorId);
    }

    public CompletionStage<ZLinkActorDispatchTarget.QueuedTurn> prepareTransferredActorDispatch(
            PreparedTransferredActor prepared) {
        Objects.requireNonNull(prepared, "prepared");
        prepared.requireOwner(this);
        return prepareManagedActorDispatch(prepared.actorId, null)
                .thenApply(
                        turn -> {
                            if (turn.incarnation() != prepared.context)
                                throw new IllegalStateException(
                                        "prepared Actor dispatch incarnation differs");
                            return turn;
                        });
    }

    public CompletionStage<Void> submitActorDispatchLazyRecord(
            ZLinkActorDispatchTarget.QueuedTurn turn,
            Supplier<WireRecord> record,
            long size,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        Objects.requireNonNull(turn, "turn");
        return dispatches.enqueueLazyRecord(
                turn, record, size, operation, release, admission, null, null);
    }

    private CompletionStage<ZLinkActorDispatchTarget.QueuedTurn> prepareManagedActorDispatch(
            String actorId, ZLinkActorDispatchTarget target) {
        return actorRegistry
                .containsAsync(actorId)
                .thenCompose(
                        managed -> {
                            if (!managed)
                                return CompletableFuture.failedFuture(unmanagedActor(actorId));
                            return target == null
                                    ? dispatches.prepareAsync(actorId)
                                    : dispatches.prepareAsync(actorId, target);
                        });
    }

    /**
     * Runtime-internal relocation admission; the Actor FIFO owns payloads before any replay runs.
     */
    public CompletionStage<java.util.List<CompletableFuture<Void>>> admitRelocationPrefix(
            PreparedTransferredActor prepared,
            ZLinkActorDispatchTarget target,
            List<ZLinkQueuedWireRecord> records,
            java.util.function.BiFunction<
                            ZLinkQueuedWireRecord,
                            CompletableFuture<Void>,
                            java.util.function.Supplier<CompletionStage<Void>>>
                    replay,
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue jobs) {
        prepared.requireOwner(this);
        return dispatches
                .prepareAsync(
                        prepared.actorId,
                        new ZLinkActorDispatchTarget.ActivationSnapshot(target, prepared.context))
                .thenCompose(
                        turn ->
                                ZLinkSpotCloseCallAccess.admitDurablePrefix(
                                        turn.activation().relocationLane(),
                                        records,
                                        (record, terminal) -> {
                                            var operation = replay.apply(record, terminal);
                                            return ZLinkConfirmedReplay.wrap(
                                                    operation,
                                                    next -> () -> dispatches.runTurn(turn, next));
                                        },
                                        jobs));
    }

    public CompletionStage<ZLinkSerialExecutionQueue> actorRelocationLaneAsync(String actorId) {
        Objects.requireNonNull(actorId, "actorId");
        return dispatches.relocationLaneAsync(actorId);
    }

    public CompletionStage<Boolean> abortActorRelocationAsync(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return dispatches.abortAsync(actorId, seal);
    }

    public CompletionStage<
                    Optional<
                            systems.zlink.framework.runtime.internal.relocation
                                    .ZLinkRetainedSerialQueueCommit.Commit>>
            retainActorRelocationCommitAsync(String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return dispatches.retainCommitAsync(actorId, seal);
    }

    private <T> CompletionStage<T> enqueueActorLifecycleTurn(
            String actorId, Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(actorId, "actorId");
        Objects.requireNonNull(operation, "operation");
        if (dispatches.isCurrent(actorId)) {
            try {
                return Objects.requireNonNull(operation.get(), "Actor turn operation result");
            } catch (RuntimeException | Error failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        return dispatches
                .prepareAsync(actorId)
                .thenCompose(
                        turn -> {
                            CompletableFuture<T> result = new CompletableFuture<>();
                            Supplier<CompletionStage<Void>> queuedOperation =
                                    () -> {
                                        CompletionStage<T> operationResult =
                                                Objects.requireNonNull(
                                                        operation.get(),
                                                        "Actor turn operation result");
                                        return operationResult.handle(
                                                (value, failure) -> {
                                                    if (failure == null) {
                                                        result.complete(value);
                                                    } else {
                                                        result.completeExceptionally(failure);
                                                    }
                                                    return null;
                                                });
                                    };
                            CompletionStage<Void> queued =
                                    turn.activation()
                                            .executeLifecycle(
                                                    () ->
                                                            dispatches.runTurn(
                                                                    turn, queuedOperation));
                            queued.whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null) {
                                            result.completeExceptionally(failure);
                                        }
                                    });
                            return result;
                        });
    }

    public CompletionStage<Void> runActorDispatchTurn(
            ZLinkActorDispatchTarget target,
            String actorId,
            Supplier<CompletionStage<Void>> operation) {
        return enterActorQueue(target, actorId, turn -> dispatches.enqueue(turn, operation));
    }

    CompletionStage<Void> enqueueActorJoinCompletion(
            ZLinkActor actor, ZLinkActorJoinCompletion completion) {
        DefaultActorContext context = requireContext(actor);
        return enqueueActorLifecycleTurn(
                context.actorId(), () -> deliverActorJoinCompletion(context, completion));
    }

    public CompletionStage<Void> deliverActorJoinCompletion(
            PreparedTransferredActor prepared, ZLinkActorJoinCompletion completion) {
        prepared.requireOwner(this);
        return deliverActorJoinCompletion(prepared.context, completion);
    }

    CompletionStage<Void> deliverActorJoinCompletion(
            DefaultActorContext context, ZLinkActorJoinCompletion completion) {
        return deliverActorJoinCompletion(context, completion, () -> {});
    }

    CompletionStage<Void> deliverActorJoinCompletion(
            DefaultActorContext context,
            ZLinkActorJoinCompletion completion,
            Runnable beforeCallback) {
        ZLinkActor actor = context.actor();
        if (actor == null) {
            // Discarded Actor retires without invoking unstarted completion callbacks (§5.1).
            return CompletableFuture.completedFuture(null);
        }
        beforeCallback.run();
        CompletionStage<Void> callback =
                ZLinkSerialExecutionQueue.manageCurrent(
                        invokeActorLifecycle(
                                actor,
                                () -> {
                                    CompletionStage<Void> stage = actor.onJoinCompleted(completion);
                                    return stage == null
                                            ? CompletableFuture.completedFuture(null)
                                            : stage;
                                }));
        if (!(completion instanceof ZLinkActorJoinCompletion.Accepted)) return callback;
        return callback.exceptionally(
                failure -> {
                    // Keep the committed Join's handoff running and refuse application turns.
                    context.state.sealDeferredJoin();
                    Throwable cause = unwrap(failure);
                    if (flow != null) {
                        flow.reportFailure(
                                ZLinkDispatchErrorSurface.ACTOR_RELOCATION,
                                ZLinkDispatchMessageKind.CONTROL,
                                ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                ZLinkDispatchErrorAction.DROP,
                                "OnJoinCompleted",
                                context.actorId(),
                                cause);
                    }
                    LOGGER.log(Level.WARNING, "Actor Join completion callback failed", cause);
                    return null;
                });
    }

    public <T> CompletionStage<T> invokeActorLifecycle(
            ZLinkActor actor, Supplier<CompletionStage<T>> operation) {
        Objects.requireNonNull(actor, "actor");
        Objects.requireNonNull(operation, "operation");
        try (systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext.Scope
                ignored =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterActorDispatch(
                                actor.context().actorId())) {
            return Objects.requireNonNull(operation.get(), "Actor lifecycle callback result");
        } catch (RuntimeException | Error error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    CompletionStage<Void> submitDeferredJoinBarrier(
            String actorId, Supplier<CompletionStage<Void>> operation) {
        if (!actorRegistry.contains(actorId)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "actor is not managed by this runtime: " + actorId));
        }
        return dispatches.enqueueBarrier(actorId, operation);
    }

    void requireDeferredJoinRegistration(DefaultActorContext context) {
        localCreations.requireOpen("Actor join");
        ZLinkActor actor = context.actor();
        if (actor == null || actorRegistry.context(actor) != context) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor context does not represent the current local incarnation");
        }
        if (context.moving()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor already has a membership transition in progress");
        }
    }

    Object deferredJoinRuntimeScope() {
        return this;
    }

    Object deferredJoinIncarnation(DefaultActorContext context) {
        return context;
    }

    void continueAfterActorDispatch(ZLinkActor actor, Supplier<CompletionStage<Void>> operation) {
        dispatches
                .prepareAsync(actor.context().actorId())
                .thenCompose(
                        turn ->
                                dispatches.enqueue(
                                        turn,
                                        () ->
                                                ZLinkSerialExecutionQueue.yieldCurrent(
                                                        operation.get())))
                .whenComplete(
                        (ignored, error) -> {
                            if (error != null) {
                                failRemoteMove(actor, error);
                            }
                        });
    }

    public void setDisconnectedNotifier(
            Function<ZLinkActor, CompletionStage<Void>> disconnectedNotifier) {
        this.disconnectedNotifier =
                disconnectedNotifier == null
                        ? ignored -> CompletableFuture.completedFuture(null)
                        : disconnectedNotifier;
    }

    public void setLocalActorJoiner(LocalActorJoiner joiner) {
        Objects.requireNonNull(joiner, "joiner");
        localActorJoiner =
                joiner instanceof ZLinkLocalActorJoiner typed
                        ? typed
                        : (actor, spotId, request, contentType, deadline) ->
                                joiner.join(actor, spotId, request, deadline);
    }

    public CompletionStage<systems.zlink.framework.spots.ZLinkSpotActorJoinResult> joinLocalActor(
            ZLinkActor actor, String spotId, Message request) {
        return joinLocalActor(
                actor, spotId, request, System.nanoTime() + defaultRequestTimeout.toNanos());
    }

    public CompletionStage<systems.zlink.framework.spots.ZLinkSpotActorJoinResult> joinLocalActor(
            ZLinkActor actor, String spotId, Message request, long deadlineNanos) {
        return localActorJoiner.join(actor, spotId, request, deadlineNanos);
    }

    CompletionStage<systems.zlink.framework.spots.ZLinkSpotActorJoinResult> joinLocalActor(
            ZLinkActor actor,
            String spotId,
            Message request,
            String contentType,
            long deadlineNanos) {
        return localActorJoiner.join(actor, spotId, request, contentType, deadlineNanos);
    }

    public void setCreatedNotifier(CreatedNotifier createdNotifier) {
        this.createdNotifier =
                createdNotifier == null
                        ? (ignoredNode,
                                ignoredActor,
                                ignoredRequest,
                                ignoredContext,
                                ignoredDeadline) ->
                                CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept())
                        : createdNotifier;
    }

    private static final class ActorCreateRejected extends RuntimeException {
        private final ZLinkMessage reply;

        private ActorCreateRejected(ZLinkMessage reply) {
            super("actor creation was rejected by the Entry Spot");
            this.reply = reply;
        }

        private ZLinkMessage reply() {
            return reply;
        }
    }

    public void setActorCreateContextSupplier(Supplier<Object> actorCreateContextSupplier) {
        this.actorCreateContextSupplier =
                actorCreateContextSupplier == null ? () -> null : actorCreateContextSupplier;
    }

    public void registerCreationMesh(
            MeshNodeRegistration mesh,
            ZLinkInternalMeshNode node,
            ZLinkActorCreationCoordinator coordinator) {
        creationMeshes.put(
                mesh.meshName(),
                new CreationMesh(mesh.actorFactories(), actorTransfers, node, coordinator));
    }

    public void registerCreationMesh(
            MeshNodeRegistration mesh,
            ZLinkInternalMeshNode node,
            ZLinkActorCreationCoordinator coordinator,
            Map<String, Class<? extends ZLinkActorRelocationAdapter<?>>> transferAdapters) {
        creationMeshes.put(
                mesh.meshName(),
                new CreationMesh(
                        mesh.actorFactories(),
                        new ZLinkActorTransferRegistry(transferAdapters, handlerFactory),
                        node,
                        coordinator));
    }

    private Map<String, Class<? extends ZLinkActorFactory>> factoriesFor(String name) {
        var mesh = creationMeshes.get(name);
        return mesh == null ? factories : mesh.factories();
    }

    private ZLinkActorTransferRegistry actorTransfers(String name) {
        var mesh = creationMeshes.get(name);
        return mesh == null ? actorTransfers : mesh.transfers();
    }

    private ZLinkInternalMeshNode canonicalNode(String name) {
        var mesh = creationMeshes.get(name);
        if (mesh != null) return mesh.node();
        if (creationMeshes.isEmpty()) return primaryMeshNode;
        throw new ZLinkConfigurationException("Actor Mesh is not configured: " + name);
    }

    private ZLinkInternalSpotNode ownerNode(String name) {
        var mesh = name == null ? null : creationMeshes.get(name);
        if (mesh != null) return mesh.node().spotNode();
        if (creationMeshes.isEmpty()) return primarySpotNode;
        throw new ZLinkConfigurationException("Actor Mesh SpotNode is not configured: " + name);
    }

    ZLinkInternalSpotNode actorSpotNode(String name) {
        return ownerNode(name);
    }

    public void setCreationSubmitter(CreationSubmitter submitter) {
        creationSubmitter = submitter;
    }

    public void setEntrySpotTargetSelector(EntrySpotTargetSelector selector) {
        entrySpotTargetSelector = selector;
    }

    private CompletionStage<EntrySpotTarget> selectEntrySpotTarget(
            String name, String actorType, Duration timeout) {
        var selector = entrySpotTargetSelector;
        if (selector != null) return selector.select(actorType, timeout);
        var mesh = creationMeshes.get(name);
        if (mesh == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "eligible Entry Spot selection is unavailable"));
        }
        return mesh.coordinator().selectEntrySpotTarget(actorType, timeout);
    }

    public void setSpotResolver(Function<String, ZLinkSpot<?>> spotResolver) {
        this.spotResolver = spotResolver == null ? ignored -> null : spotResolver;
    }

    public void setSpotMeshResolver(Function<String, String> spotMeshResolver) {
        locations.setSpotMeshResolver(spotMeshResolver);
    }

    public void setRemoteAddressResolver(SpotTransportAddressResolver remoteAddressResolver) {
        this.remoteAddressResolver = remoteAddressResolver;
    }

    private CompletionStage<SpotHandle> resolveHandle(String spotId) {
        if (!(remoteAddressResolver instanceof SpotHandleResolver handles)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "SPOT transport resolver does not provide opaque handles"));
        }
        return handles.resolveSpotHandle(spotId)
                .thenApply(
                        handle ->
                                handle.orElseThrow(
                                        () ->
                                                new ZLinkConfigurationException(
                                                        "SPOT handle was not found: " + spotId)));
    }

    public void setLocationLifecycle(ZLinkLocationLifecycle lifecycle) {
        locations.setLifecycle(lifecycle);
    }

    public void setStoreLocationResolvers(ZLinkStoreLocationResolvers resolvers) {
        locations.setResolvers(resolvers);
    }

    public void setRoutedTransport(
            ZLinkChannelRuntime routedTransport, Supplier<String> sourceEntrySpotId) {
        this.routedTransport = routedTransport;
        this.sourceEntrySpotId = sourceEntrySpotId == null ? () -> "" : sourceEntrySpotId;
    }

    void setActorJoinTransferTransport(ZLinkActorSpotJoinCall.TransferTransport transferTransport) {
        actorJoinTransferTransport = transferTransport;
    }

    public void setActorRelocationPolicy(BiPredicate<String, String> relocationDisabled) {
        this.actorRelocationDisabled = Objects.requireNonNull(relocationDisabled);
    }

    public void setActorJoinCanonicalMeshNode(ZLinkInternalMeshNode meshNode) {
        primaryMeshNode = meshNode;
        if (meshNode != null && locations.hasStoreResolver()) {
            meshNode.setActorDestroyHandler(
                    fence -> locations.receiveDestroy(fence, ref -> destroyLocal(ref, null, null)));
        }
    }

    /** Compares the notification identity in the Actor turn (Session-Actor binding §7). */
    public CompletionStage<Void> notifyDisconnected(
            ZLinkActor actor, ZLinkSessionDisconnected identity) {
        return notifyDisconnected(actor, identity, 0);
    }

    CompletionStage<Void> notifyDisconnected(
            ZLinkActor actor, ZLinkSessionDisconnected identity, long expectedToken) {
        var started = new AtomicBoolean();
        Supplier<CompletionStage<Void>> notification =
                () -> {
                    started.set(true);
                    return notifyDisconnectedOnLane(actor, identity, expectedToken);
                };
        return submitActorDispatch(
                        null,
                        actor.context().actorId(),
                        notification,
                        null,
                        turn -> dispatches.enqueueDisconnect(turn, notification))
                // The closing runtime ends the Actor of a notification that it did not start.
                .exceptionallyCompose(
                        failure ->
                                closing() && !started.get()
                                        ? CompletableFuture.completedFuture(null)
                                        : CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<Void> notifyDisconnectedOnLane(
            ZLinkActor actor, ZLinkSessionDisconnected identity, long expectedToken) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) return CompletableFuture.completedFuture(null);
        long token = context.state.sessionBindingToken();
        if (expectedToken != 0 && token != expectedToken) {
            return CompletableFuture.completedFuture(null);
        }
        var current = context.boundSessionRoute();
        if (current != null
                && (!Objects.equals(current.sessionOwnerNodeRid(), identity.sessionOwnerNodeRid())
                        || current.sessionOwnerNodeGeneration()
                                != identity.sessionOwnerNodeGeneration()
                        || current.bindingGeneration() != identity.bindingGeneration())) {
            return CompletableFuture.completedFuture(null);
        }
        var node = context.state.bindingSpotNode();
        var ref = context.state.actorRef();
        return ZLinkHandlerStages.fromStageSupplier(() -> disconnectedNotifier.apply(actor))
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure ->
                                inOwnerTurn(
                                        () -> {
                                            if (current != null && node != null && ref != null) {
                                                node.retireDisconnectedSession(ref, current);
                                            }
                                            if (current != null || expectedToken != 0) {
                                                clearSessionBindingOnLane(
                                                        context,
                                                        token,
                                                        current == null
                                                                ? null
                                                                : current.sessionRid());
                                            }
                                            if (failure != null)
                                                throw new CompletionException(failure);
                                            return (Void) null;
                                        }));
    }

    private void markJoinedState(
            ZLinkActor actor, ZLinkBackendActorRef actorRef, String spotId, ZLinkSpot<?> spot) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        context.markJoined(actorRef, spotId, spot);
    }

    /** Applies the membership already selected by the canonical target CAS. */
    public void markRelocatedActorJoined(
            ZLinkActor actor, ZLinkBackendActorRef actorRef, String spotId, ZLinkSpot<?> spot) {
        markJoinedState(actor, actorRef, spotId, spot);
    }

    public CompletionStage<Long> bindNativeSession(
            ZLinkActor actor,
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid) {
        return inOwnerTurn(
                () ->
                        bindNativeSessionOnLane(
                                actor, spotNode, actorRef, sourceNodeRid, sourceSessionRid));
    }

    private long bindNativeSessionOnLane(
            ZLinkActor actor,
            ZLinkInternalSpotNode spotNode,
            ZLinkBackendActorRef actorRef,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid) {
        DefaultActorContext context = actorRegistry.context(actor);
        if (context == null) {
            throw new ZLinkConfigurationException(
                    "actor is not managed by this runtime: " + actor.context().actorId());
        }
        context.markNativeActorRef(actorRef);
        ZLinkNativeBoundSessionRuntime boundSession =
                new ZLinkNativeBoundSessionRuntime(
                        spotNode,
                        serializer,
                        this,
                        actor,
                        sourceNodeRid,
                        sourceSessionRid,
                        defaultRequestTimeout,
                        defaultStreamCodec,
                        metadataPolicy);
        return bindSessionOnLane(actor, boundSession, sourceNodeRid, sourceSessionRid);
    }

    public RoutingId entrySpotNodeRid(ZLinkActor actor) {
        return requireContext(actor).entrySpotNodeRid();
    }

    public String entrySpotId(ZLinkActor actor) {
        return requireContext(actor).entrySpotId();
    }

    public String entryRouterChannelId(ZLinkActor actor) {
        return requireContext(actor).entryRouterChannelId();
    }

    public void setEntrySpotNodeRid(ZLinkActor actor, RoutingId entrySpotNodeRid) {
        requireContext(actor).setEntrySpotNodeRid(entrySpotNodeRid);
    }

    public void setEntrySpotId(ZLinkActor actor, String entrySpotId) {
        requireContext(actor).setEntrySpotId(entrySpotId);
    }

    public void setEntryRouterChannelId(ZLinkActor actor, String entryRouterChannelId) {
        requireContext(actor).setEntryRouterChannelId(entryRouterChannelId);
    }

    public CompletionStage<Void> destroyFromEntrySpot(RoutingId entryNodeRid, ZLinkActor actor) {
        if (entryNodeRid == null) {
            throw new ZLinkConfigurationException("entryNodeRid is required");
        }
        if (actor == null) {
            throw new ZLinkConfigurationException("actor is required");
        }

        String actorId = actor.context().actorId();
        var context = actorRegistry.context(actor);
        var ref = context == null ? null : context.actorRef();
        if (ref == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (!ref.nodeRid().equals(entryNodeRid)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "Actor is not owned by this Entry Spot: " + actorId));
        }
        return ZLinkActorManagerCalls.resumeOnCallingTurn(
                destroyLocal(publicRefFor(actor), actor, ZLinkActorDispatchSerials.Caller.current())
                        .thenApply(ignored -> null));
    }

    /** Whether this runtime ends its Actors because the host stops. */
    public boolean closing() {
        return closeStage.get() != null;
    }

    public void close() {
        closeAsync();
    }

    public CompletionStage<Void> closeAsync() {
        CompletableFuture<Void> existing = closeStage.get();
        if (existing != null) {
            return existing;
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (!closeStage.compareAndSet(null, result)) {
            return closeStage.get();
        }
        try {
            beginDrain();
            ZLinkHandlerStages.completeAll(
                            List.of(
                                    () -> ZLinkHandlerStages.fromRunnable(handoff::close),
                                    () ->
                                            actorRegistry
                                                    .entriesAsync()
                                                    .thenCompose(
                                                            snapshot ->
                                                                    ZLinkHandlerStages.completeAll(
                                                                            snapshot.stream()
                                                                                    .<Supplier<
                                                                                                    ? extends
                                                                                                            CompletionStage<
                                                                                                                    Void>>>
                                                                                            map(
                                                                                                    entry ->
                                                                                                            () ->
                                                                                                                    closeActorEntry(
                                                                                                                            entry))
                                                                                    .toList()))))
                    .whenComplete(
                            (ignored, failure) -> {
                                populationMetrics
                                        .values()
                                        .forEach(
                                                systems.zlink.framework.runtime.internal.metrics
                                                                .ZLinkPopulationMetrics
                                                        ::close);
                                populationMetrics.clear();
                                if (failure == null) {
                                    result.complete(null);
                                } else {
                                    result.completeExceptionally(failure);
                                }
                            });
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
        }
        return result;
    }

    /**
     * Removes a committed relocation source without releasing its published authority, which
     * already belongs to the target owner.
     */
    public CompletionStage<Void> completeRelocationSource(String actorId) {
        RelocationSourceCheck source = relocationSource(actorId);
        if (source.result() != null) return source.result();
        DepartedStay departed = departedStay(source.context());
        return dispatches
                .registerTeardown(
                        actorId,
                        source.context(),
                        () -> CompletableFuture.completedFuture(null),
                        () ->
                                ZLinkHandlerStages.completeAll(
                                        List.of(
                                                () ->
                                                        retireRelocationSource(
                                                                actorId, source, departed),
                                                () -> disposeRelocationSource(source.context()))))
                .thenCompose(terminal -> terminal);
    }

    /** Ends membership inside the committed source operation; its queued teardown follows it. */
    public CompletionStage<Void> retireCommittedRelocationSource(String actorId) {
        RelocationSourceCheck source = relocationSource(actorId);
        if (source.result() != null) return source.result();
        DepartedStay departed = departedStay(source.context());
        return dispatches
                .registerTeardown(
                        actorId,
                        source.context(),
                        () -> retireRelocationSource(actorId, source, departed),
                        () -> disposeRelocationSource(source.context()))
                .thenCompose(
                        terminal -> {
                            terminal.whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null)
                                            LOGGER.log(
                                                    java.util.logging.Level.WARNING,
                                                    "committed Actor source teardown failed",
                                                    unwrap(failure));
                                    });
                            return CompletableFuture.completedFuture(null);
                        });
    }

    private RelocationSourceCheck relocationSource(String actorId) {
        Objects.requireNonNull(actorId, "actorId");
        return inStateLane(
                () -> {
                    ZLinkActor actor = actorRegistry.actor(actorId);
                    if (actor == null)
                        return new RelocationSourceCheck(
                                null, null, CompletableFuture.completedFuture(null));
                    DefaultActorContext context = actorRegistry.context(actor);
                    return context == null
                            ? new RelocationSourceCheck(
                                    null,
                                    null,
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException(
                                                    "relocation source Actor context is"
                                                            + " unavailable: "
                                                            + actorId)))
                            : new RelocationSourceCheck(actor, context, null);
                });
    }

    private CompletionStage<Void> retireRelocationSource(
            String actorId, RelocationSourceCheck source, DepartedStay departed) {
        source.context().state.endAuthority(AuthorityEnd.MOVED);
        return ZLinkHandlerStages.completeAll(
                List.of(
                        () -> retireDepartedActor(departed),
                        () -> removeActorSessionRouteForContext(source.context()),
                        () ->
                                ZLinkHandlerStages.fromRunnable(
                                        () ->
                                                inStateLane(
                                                        () -> {
                                                            actorRegistry.remove(
                                                                    actorId, source.actor());
                                                            return null;
                                                        }))));
    }

    private CompletionStage<Void> disposeRelocationSource(DefaultActorContext context) {
        return ZLinkHandlerStages.completeAll(
                List.of(
                        () -> ZLinkHandlerStages.fromRunnable(context::closeHandlerInstances),
                        () -> ZLinkHandlerStages.fromRunnable(context.state::clearRetiredState)));
    }

    /** A committed relocation ends the local Actor stay. The handoff owns its retained route. */
    private CompletionStage<Void> retireDepartedActor(DepartedStay departed) {
        return departed == null
                ? CompletableFuture.completedFuture(null)
                : ownerNode(departed.meshName())
                        .retireDepartedActor(
                                departed.actorRef(),
                                departed.sessionRid(),
                                departed.authorityOwnerGeneration());
    }

    private DepartedStay departedStay(DefaultActorContext context) {
        ZLinkBackendActorRef actorRef = context.actorRef();
        // The SpotNode record owns the binding of the departed stay.
        var binding = actorRef == null ? null : context.boundSessionRoute();
        RoutingId sessionRid = binding == null ? null : binding.sessionRid();
        return actorRef == null
                ? null
                : new DepartedStay(
                        actorRef,
                        sessionRid,
                        context.meshName(),
                        ownerNode(context.meshName()).actorAuthorityOwnerGeneration(actorRef));
    }

    /** The ActorRef, optional Session and authority generation of a committed relocation source. */
    private record DepartedStay(
            ZLinkBackendActorRef actorRef,
            RoutingId sessionRid,
            String meshName,
            long authorityOwnerGeneration) {}

    private CompletionStage<Void> closeActorEntry(ActorEntry entry) {
        ZLinkActor actor = entry.actor();
        DefaultActorContext context = entry.context();
        String actorId = actor.context().actorId();
        if (context.moving()) {
            context.failMove(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Actor runtime is closing"));
        }
        var teardown =
                dispatches.beginTeardown(
                        actorId,
                        context,
                        () -> {
                            context.state.endAuthority(AuthorityEnd.SHUTDOWN);
                            return ZLinkHandlerStages.completeAll(
                                    List.of(
                                            () ->
                                                    locations.releaseActor(
                                                            entry.actorType(), actorId),
                                            () -> actorRegistry.removeAsync(actorId, actor),
                                            () -> removeActorSessionRouteForContext(context),
                                            context::clearRetiredState));
                        });
        // Disposal can join this teardown. Wait only after the registry retires the turn.
        return teardown.exceptionallyCompose(ZLinkDiscardedExecutionException::awaitDisposal);
    }

    final class ActorRegistry {
        // Written on the lane. Admission also reads it from other threads.
        private final Map<String, ActorEntry> byId = new ConcurrentHashMap<>();
        private final Map<ZLinkActor, ActorEntry> byActor = new IdentityHashMap<>();
        final ZLinkStateLane stateLane = new ZLinkStateLane();

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }

        void register(
                String actorId, String actorType, ZLinkActor actor, DefaultActorContext context) {
            boolean added =
                    inStateLane(
                            () -> {
                                ActorEntry entry = new ActorEntry(actorType, actor, context);
                                ActorEntry previous = byId.put(actorId, entry);
                                if (previous != null) {
                                    byActor.remove(previous.actor());
                                }
                                byActor.put(actor, entry);
                                if (previous == null) recordActorCount(context.meshName(), 1);
                                return previous == null;
                            });
            if (added) signalCountChanged();
        }

        private RelocationActorSnapshot relocationSnapshot(String actorId) {
            return inStateLane(
                    () -> {
                        var entry = byId.get(actorId);
                        if (entry == null) return null;
                        var state = entry.context().state;
                        var ref = state.actorRef();
                        if (ref == null) return null;
                        return new RelocationActorSnapshot(
                                entry.actor(), ref.generation(), state::destroyedLocally);
                    });
        }

        DefaultActorContext currentContext(String actorId) {
            ActorEntry entry = byId.get(actorId);
            return entry == null ? null : entry.context();
        }

        CompletionStage<Boolean> containsAsync(String actorId) {
            return stateLane.runNowOrQueue(() -> byId.containsKey(actorId));
        }

        boolean contains(String actorId) {
            return inStateLane(() -> byId.containsKey(actorId));
        }

        ZLinkActor actor(String actorId) {
            return inStateLane(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        return entry == null ? null : entry.actor();
                    });
        }

        CompletionStage<ZLinkActor> actorAsync(String actorId) {
            return stateLane.runNowOrQueue(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        return entry == null ? null : entry.actor();
                    });
        }

        CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot> standaloneDispatchTarget(
                String actorId) {
            return stateLane.runNowOrQueue(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        return new ZLinkActorDispatchTarget.ActivationSnapshot(
                                null, entry == null ? null : entry.context());
                    });
        }

        DefaultActorContext context(ZLinkActor actor) {
            return inStateLane(
                    () -> {
                        ActorEntry entry = byActor.get(actor);
                        return entry == null ? null : entry.context();
                    });
        }

        String actorType(String actorId) {
            return inStateLane(() -> actorTypeOnLane(actorId));
        }

        CompletionStage<String> actorTypeAsync(String actorId) {
            return stateLane.runNowOrQueue(() -> actorTypeOnLane(actorId));
        }

        private String actorTypeOnLane(String actorId) {
            ActorEntry entry = byId.get(actorId);
            return entry == null ? null : entry.actorType();
        }

        String actorTypeOrDefault(String actorId, String fallback) {
            return inStateLane(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        return entry == null ? fallback : entry.actorType();
                    });
        }

        void markTransferred(String actorId) {
            inStateLane(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        if (entry == null) {
                            throw new ZLinkConfigurationException(
                                    "actor is not managed by this runtime: " + actorId);
                        }
                        entry.pendingTransfer = true;
                        return null;
                    });
        }

        boolean isPendingTransfer(String actorId) {
            return inStateLane(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        return entry != null && entry.pendingTransfer;
                    });
        }

        boolean clearPendingTransfer(String actorId) {
            return inStateLane(
                    () -> {
                        ActorEntry entry = byId.get(actorId);
                        if (entry == null || !entry.pendingTransfer) {
                            return false;
                        }
                        entry.pendingTransfer = false;
                        return true;
                    });
        }

        ActorEntry remove(String actorId) {
            ActorEntry removed =
                    inStateLane(
                            () -> {
                                ActorEntry entry = byId.remove(actorId);
                                if (entry != null) {
                                    byActor.remove(entry.actor());
                                    recordActorCount(entry.context().meshName(), -1);
                                    acceptedHandoffOperations.remove(actorId);
                                }
                                return entry;
                            });
            if (removed != null) signalCountChanged();
            return removed;
        }

        boolean remove(String actorId, ZLinkActor actor) {
            boolean removed = inStateLane(() -> removeExactOnLane(actorId, actor));
            if (removed) signalCountChanged();
            return removed;
        }

        CompletionStage<Void> removeAsync(String actorId, ZLinkActor actor) {
            return stateLane
                    .runNowOrQueue(() -> removeExactOnLane(actorId, actor))
                    .thenAccept(
                            removed -> {
                                if (removed) signalCountChanged();
                            });
        }

        private boolean removeExactOnLane(String actorId, ZLinkActor actor) {
            ActorEntry entry = byId.get(actorId);
            if (entry == null || entry.actor() != actor) {
                return false;
            }
            byId.remove(actorId);
            byActor.remove(actor);
            recordActorCount(entry.context().meshName(), -1);
            acceptedHandoffOperations.remove(actorId);
            return true;
        }

        private DispatchLocation locationOnLane(String actorId) {
            var entry = byId.get(actorId);
            if (entry == null) return null;
            var context = entry.context();
            return new DispatchLocation(context, context.spotId().orElseGet(context::entrySpotId));
        }

        ActorEntry entry(String actorId) {
            return inStateLane(() -> byId.get(actorId));
        }

        List<ActorEntry> entries() {
            return inStateLane(() -> List.copyOf(byId.values()));
        }

        CompletionStage<List<ActorEntry>> entriesAsync() {
            return stateLane.runNowOrQueue(() -> List.copyOf(byId.values()));
        }

        List<DefaultActorContext> contexts() {
            return inStateLane(() -> byId.values().stream().map(ActorEntry::context).toList());
        }
    }

    private final class ActorEntry {
        private final String actorType;
        private final ZLinkActor actor;
        private final DefaultActorContext context;
        private boolean pendingTransfer;

        private ActorEntry(String actorType, ZLinkActor actor, DefaultActorContext context) {
            this.actorType = actorType;
            this.actor = actor;
            this.context = context;
        }

        String actorType() {
            return actorType;
        }

        ZLinkActor actor() {
            return actor;
        }

        DefaultActorContext context() {
            return context;
        }

        /** Ready in the Store and neither moving nor joining. */
        boolean settled() {
            return !pendingTransfer
                    && context.membershipSettled().isDone()
                    && (context.execution == null || context.execution.authorityConfirmed());
        }
    }

    private record PublishPreparedTransfer(
            ZLinkActor actor,
            ZLinkBackendActorRef actorRef,
            String targetSpotId,
            long authorityOwnerGeneration) {}

    private record DetachedMessageFollow(
            ZLinkActorTransferHandoff.MessageFollowSource source, DefaultActorContext context) {}

    private record ActorStateSnapshot(
            ZLinkActor actor, DefaultActorContext context, String actorType) {}

    private record RelocationSourceCheck(
            ZLinkActor actor, DefaultActorContext context, CompletionStage<Void> result) {}

    final class DefaultActorContext implements ZLinkActorContext {
        private final ZLinkActorContextState state;
        final ZLinkActorArrivalLine arrivals = new ZLinkActorArrivalLine();
        final systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution;
        private final systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner
                handlerInstances;
        // The queue of the current activation; it reports a relocation until that settles.
        private volatile ZLinkSerialExecutionQueue relocationLane;

        DefaultActorContext(ZLinkBackendActorRef actorRef) {
            this(actorRef, ZLinkActorRuntime.this.meshName);
        }

        DefaultActorContext(ZLinkBackendActorRef actorRef, String meshName) {
            var mesh = creationMeshes.get(meshName);
            String configuredEntrySpotId =
                    mesh == null
                            ? sourceEntrySpotId.get()
                            : mesh.node().spotNode().entrySpot().spotId();
            this.state =
                    new ZLinkActorContextState(
                            actorRef,
                            meshName,
                            configuredEntrySpotId == null
                                            || configuredEntrySpotId.toString().isBlank()
                                    ? actorRef.nodeRid().toString()
                                    : configuredEntrySpotId);
            this.handlerInstances =
                    new systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner(
                            handlerFactory);
            this.execution =
                    locations.executionAsyncWithDetach(
                            actorRef.actorId(),
                            () ->
                                    state.steady()
                                            || !state.moving()
                                                    && dispatches.hasUncertainClosing(
                                                            actorRef.actorId(), this),
                            this::relocating,
                            () ->
                                    state.spot() == null
                                            ? null
                                            : ZLinkAuthorityKeyCodec.spot(state.spotId()),
                            markDetached -> discardExecution(this, markDetached));
        }

        void relocationLane(ZLinkSerialExecutionQueue lane) {
            relocationLane = lane;
        }

        private boolean relocating() {
            var lane = relocationLane;
            return lane != null && ZLinkSpotCloseCallAccess.relocating(lane);
        }

        ZLinkActor actor() {
            return state.actor();
        }

        void setActor(ZLinkActor actor) {
            synchronized (relocationDiscardLock) {
                executionDiscardedGenerations.remove(state.actorRef().actorId());
            }
            state.setActor(actor);
            systems.zlink.framework.runtime.internal.handlers.ZLinkActorHandlerInstances.bind(
                    actor, handlerInstances);
        }

        boolean tryClaimDeferredJoin(Object claim) {
            return state.tryClaimDeferredJoin(claim);
        }

        void releaseDeferredJoin(Object claim) {
            state.releaseDeferredJoin(claim);
        }

        void sealDeferredJoin() {
            state.sealDeferredJoin();
        }

        CompletableFuture<Void> membershipSettled() {
            return state.membershipSettled();
        }

        void requireApplicationExecution() {
            state.requireApplicationExecution();
        }

        void beginMove() {
            state.beginMove();
        }

        void endMove() {
            state.endMove();
            var settled = execution;
            if (settled != null) {
                state.moveCompletion()
                        .whenComplete((ignored, failure) -> settled.lifecycleSettled());
            }
        }

        void failMove(Throwable error) {
            state.failMove(error);
            if (execution != null) {
                execution.lifecycleSettled();
            }
        }

        boolean moving() {
            return state.moving();
        }

        CompletionStage<Void> moveCompletion() {
            return state.moveCompletion();
        }

        ZLinkBackendActorRef actorRef() {
            return state.actorRef();
        }

        String joinedSpotId() {
            return state.spotId();
        }

        ZLinkSpot<?> currentSpot() {
            return state.spot();
        }

        RoutingId boundSessionSourceSessionRid() {
            return state.boundSessionSourceSessionRid();
        }

        RoutingId entrySpotNodeRid() {
            return state.entrySpotNodeRid();
        }

        String entrySpotId() {
            return state.entrySpotId();
        }

        String entryRouterChannelId() {
            return state.entryRouterChannelId();
        }

        void setEntrySpotNodeRid(RoutingId entrySpotNodeRid) {
            state.setEntrySpotNodeRid(entrySpotNodeRid);
        }

        void setEntrySpotId(String entrySpotId) {
            state.setEntrySpotId(entrySpotId);
        }

        void setEntryRouterChannelId(String entryRouterChannelId) {
            state.setEntryRouterChannelId(entryRouterChannelId);
        }

        void markJoined(ZLinkBackendActorRef actorRef, String spotId, ZLinkSpot<?> spot) {
            state.markJoined(actorRef, spotId, spot);
        }

        void markMovedToEntrySpot(ZLinkBackendActorRef actorRef, EntrySpotTarget target) {
            state.markMovedToEntrySpot(actorRef, target.nodeRid(), target.spotId());
        }

        void markLeft() {
            state.markLeft();
        }

        void markNativeActorRef(ZLinkBackendActorRef actorRef) {
            state.markNativeActorRef(actorRef);
        }

        @Override
        public String actorId() {
            return state.actorId();
        }

        @Override
        public long objectGeneration() {
            return state.objectGeneration();
        }

        @Override
        public String meshName() {
            return state.meshName();
        }

        @Override
        public Optional<String> spotId() {
            return Optional.ofNullable(state.spotId());
        }

        @Override
        public ZLinkBoundSession boundSession() {
            return state.boundSessionOrUnbound();
        }

        @Override
        public ZLinkActorJoinCall joinEntrySpot() {
            return createJoinEntrySpotCall(
                    ZLinkActorSpotJoinCall.Request.empty(), defaultRequestTimeout);
        }

        @Override
        public ZLinkActorJoinCall joinEntrySpot(Object request) {
            if (request == null) {
                throw new ZLinkConfigurationException("request is required");
            }
            return createJoinEntrySpotCall(encodeJoinRequest(request), defaultRequestTimeout);
        }

        private ZLinkActorJoinCall createJoinEntrySpotCall(
                ZLinkActorSpotJoinCall.Request request, Duration timeout) {
            return new ZLinkActorSpotJoinCall(
                    this,
                    requestedTimeout ->
                            selectEntrySpotTarget(
                                            meshName(),
                                            actorRegistry.actorType(state.actorId()),
                                            requestedTimeout)
                                    .thenApply(EntrySpotTarget::address),
                    request,
                    timeout,
                    spotJoinServices(),
                    true);
        }

        @Override
        public ZLinkActorJoinCall joinSpot(String spotId) {
            if (spotId == null) {
                throw new ZLinkConfigurationException("spotId is required");
            }
            return createJoinSpotCall(
                    spotId, ZLinkActorSpotJoinCall.Request.empty(), defaultRequestTimeout);
        }

        @Override
        public ZLinkActorJoinCall joinSpot(String spotId, Object request) {
            if (spotId == null) {
                throw new ZLinkConfigurationException("spotId is required");
            }
            if (request == null) {
                throw new ZLinkConfigurationException("request is required");
            }
            return createJoinSpotCall(spotId, encodeJoinRequest(request), defaultRequestTimeout);
        }

        private ZLinkActorJoinCall createJoinSpotCall(
                String spotId, ZLinkActorSpotJoinCall.Request request, Duration timeout) {
            return new ZLinkActorSpotJoinCall(this, spotId, request, timeout, spotJoinServices());
        }

        ZLinkActorSpotJoinCall.Services spotJoinServices() {
            return new ZLinkActorSpotJoinCall.Services(
                    ownerNode(meshName()),
                    spotResolver,
                    remoteAddressResolver,
                    routedTransport,
                    actorJoinTransferTransport,
                    canonicalNode(meshName()),
                    serializer,
                    flow,
                    ZLinkActorRuntime.this,
                    ZLinkActorRuntime.this::renewActorJoinedLocation,
                    joinNanoTime);
        }

        private ZLinkActorSpotJoinCall.Request encodeJoinRequest(Object request) {
            // A received message can have a codec and no bytes; that is still a request.
            if (request instanceof ZLinkMessage message
                    && message.isEmpty()
                    && ZLinkReceivedPayload.contentType(message, null) == null) {
                return ZLinkActorSpotJoinCall.Request.empty();
            }
            ZLinkPayloadEncoding.EncodedPayload encoded =
                    ZLinkPayloadEncoding.encode(serializer, request);
            return new ZLinkActorSpotJoinCall.Request(
                    encoded.payload().getFirst(), encoded.contentType());
        }

        long bindSession(ZLinkBoundSession boundSession) {
            return state.bindSession(boundSession);
        }

        ZLinkInternalSpotNode.BoundSessionRoute boundSessionRoute() {
            return state.boundSessionRoute();
        }

        boolean clearBoundSession(long bindingToken, RoutingId expectedSessionRid) {
            return state.clearBoundSession(bindingToken, expectedSessionRid);
        }

        CompletionStage<Void> rebindNativeActor(
                ZLinkBackendActorRef targetActor, Duration timeout) {
            return state.rebindNativeActor(targetActor, timeout);
        }

        boolean hasBoundSession() {
            return state.hasBoundSession();
        }

        boolean hasBoundSession(RoutingId sourceNodeRid, RoutingId sourceSessionRid) {
            return state.hasBoundSession(sourceNodeRid, sourceSessionRid);
        }

        CompletionStage<Void> disconnectBoundSessionForDestroy() {
            return state.disconnectBoundSessionForDestroy();
        }

        CompletionStage<Void> closeDestroyResources() {
            if (execution != null) execution.close();
            return ZLinkHandlerStages.fromRunnable(this::closeHandlerInstances);
        }

        CompletionStage<Void> clearRetiredState() {
            return ZLinkHandlerStages.completeAll(
                    List.of(
                            this::closeDestroyResources,
                            () -> ZLinkHandlerStages.fromRunnable(state::clearRetiredState)));
        }

        void closeHandlerInstances() {
            systems.zlink.framework.runtime.internal.handlers.ZLinkActorHandlerInstances.unbind(
                    state.actor(), handlerInstances);
            handlerInstances.close();
        }

        ZLinkHandlerInstanceOwner handlerInstances() {
            return handlerInstances;
        }
    }
}
