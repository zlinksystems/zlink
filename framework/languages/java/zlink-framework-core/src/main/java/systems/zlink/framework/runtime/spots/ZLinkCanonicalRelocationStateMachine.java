package systems.zlink.framework.runtime.spots;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.binding.spot.MeshNodeState;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchFailure;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkTeardownExecutor;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregatePrepareRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator.TargetIngressAuthority;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityEntry;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityRelocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationStoreFailure;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkSpotTypeCapacityDelta;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.CanonicalRelocationPacket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.ArrayList;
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
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.CRC32C;

/** Owns the exact prepare/ready/state/data/cutover relocation attempt state. */
final class ZLinkCanonicalRelocationStateMachine
        implements ZLinkCanonicalRelocationTransitionOwner.StateMachine,
                ZLinkRelocationTransitionClient {
    private static final ZLinkStoreCancellation OPEN = () -> false;
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkCanonicalRelocationStateMachine.class.getName());
    private static final Duration STORE_RETRY_DELAY = Duration.ofMillis(25);

    private final ZLinkInternalMeshNode node;
    private final String meshName;
    private final String entrySpotId;
    private final ZLinkLocationRepository locations;
    private final ZLinkAggregateRelocationCoordinator coordinator;
    final ZLinkSpotRetireControl.TargetEndpoint target;
    private final RetentionScheduler retentionScheduler;
    private final LongSupplier monotonicNanos;
    private final InstantSource sourceClock;
    private final DelayScheduler delayScheduler;
    private final ZLinkRelocationPayloadTransfer.Options transferOptions;
    private final ZLinkRelocationPayloadTransfer.Budget budget;
    private final ZLinkDispatchErrorReporter dispatchErrors;
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final RoutingId localNodeRid;
    private final long localNodeGeneration;
    private final ZLinkStateLane stateLane;
    private final Map<Fence, SourceAttempt> sources = new HashMap<>();
    final Map<Fence, TargetAttempt> targets = new HashMap<>();
    private final Map<String, TargetAttempt> targetByAuthority = new HashMap<>();
    private final Map<UUID, ReplyRetention> replyRetention = new HashMap<>();
    private final Map<Fence, TerminalTarget> terminalTargets = new HashMap<>();
    private final AtomicInteger openSourceQuiescenceWindows = new AtomicInteger();
    private Runnable sourceQuiescenceChanged = () -> {};
    private final java.util.function.BooleanSupplier shutdownAdmissionSealed;
    private final Set<SettleRun> settleRuns = new HashSet<>();
    // Host relocation flow §14: after the stop deadline target settlement starts no new Store work.
    private final ZLinkStoreCancellation targetStoreSignal = this::stopDeadlineReached;
    private volatile ZLinkDrainDeadline stopDeadline;
    private boolean sourceSettlementClosed;
    private boolean targetAdmissionSealed;

    record AttemptCounts(int sources, int targets, int terminalTargets) {}

    AttemptCounts attemptCountsForTest() {
        return inStateLane(
                () -> new AttemptCounts(sources.size(), targets.size(), terminalTargets.size()));
    }

    @Override
    public Optional<CompletableFuture<Void>> targetPublication(UUID relocationId) {
        return inStateLane(
                () ->
                        targets.entrySet().stream()
                                .filter(entry -> entry.getKey().id().equals(relocationId))
                                .map(entry -> entry.getValue().joinPublication(target))
                                .findFirst());
    }

    @Override
    public Optional<CompletableFuture<Void>> actorPublication(String actorId, long generation) {
        var key = ZLinkAuthorityKeyCodec.actor(actorId);
        return inStateLane(
                () ->
                        targets.values().stream()
                                .filter(attempt -> attempt.includesActor(key, generation))
                                .map(attempt -> attempt.joinPublication(target))
                                .findFirst());
    }

    @Override
    public boolean sourceStopped() {
        return node.status().state() == MeshNodeState.STOPPED;
    }

    void onSourceQuiescenceChanged(Runnable listener) {
        sourceQuiescenceChanged = Objects.requireNonNull(listener, "listener");
    }

    InstantSource sourceClock() {
        return sourceClock;
    }

    CompletionStage<Void> awaitAcceptedTargetRelocations() {
        return inStateLane(
                () ->
                        CompletableFuture.allOf(
                                targets.values().stream()
                                        .map(TargetAttempt::terminal)
                                        .toArray(CompletableFuture[]::new)));
    }

    CompletionStage<Void> sealAcceptedTargetRelocations() {
        record SealedTargets(
                List<Map.Entry<Fence, TargetAttempt>> accepted,
                CompletionStage<Void> pendingReplies) {}
        var sealed =
                inStateLane(
                        () -> {
                            targetAdmissionSealed = true;
                            return new SealedTargets(
                                    targets.entrySet().stream()
                                            .map(
                                                    entry ->
                                                            Map.entry(
                                                                    entry.getKey(),
                                                                    entry.getValue()))
                                            .toList(),
                                    node.awaitPendingCanonicalPrepareReplies());
                        });
        for (var entry : sealed.accepted()) {
            discardTarget(entry.getKey(), entry.getValue(), targetShuttingDown());
        }
        var terminals =
                CompletableFuture.allOf(
                        sealed.accepted().stream()
                                .map(entry -> entry.getValue().terminal())
                                .toArray(CompletableFuture[]::new));
        return CompletableFuture.allOf(terminals, sealed.pendingReplies().toCompletableFuture());
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            java.util.function.BooleanSupplier shutdownAdmissionSealed) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                ZLinkCanonicalRelocationStateMachine::scheduleAt,
                ZLinkRelocationPayloadTransfer.Options.defaults(),
                shutdownAdmissionSealed);
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                ZLinkCanonicalRelocationStateMachine::scheduleAt,
                ZLinkRelocationPayloadTransfer.Options.defaults());
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                ZLinkRelocationPayloadTransfer.Options.defaults());
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                System::nanoTime,
                ZLinkCanonicalRelocationStateMachine::scheduleAfter);
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            LongSupplier monotonicNanos,
            DelayScheduler delayScheduler) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                monotonicNanos,
                delayScheduler,
                () -> false);
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            java.util.function.BooleanSupplier shutdownAdmissionSealed) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                System::nanoTime,
                ZLinkCanonicalRelocationStateMachine::scheduleAfter,
                shutdownAdmissionSealed);
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            java.util.function.BooleanSupplier shutdownAdmissionSealed,
            ZLinkDispatchErrorReporter dispatchErrors) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                System::nanoTime,
                ZLinkCanonicalRelocationStateMachine::scheduleAfter,
                shutdownAdmissionSealed,
                dispatchErrors,
                InstantSource.system());
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            LongSupplier monotonicNanos,
            DelayScheduler delayScheduler,
            ZLinkDispatchErrorReporter dispatchErrors) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                monotonicNanos,
                delayScheduler,
                () -> false,
                dispatchErrors,
                InstantSource.system());
    }

    private ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            LongSupplier monotonicNanos,
            DelayScheduler delayScheduler,
            java.util.function.BooleanSupplier shutdownAdmissionSealed) {
        this(
                node,
                meshName,
                entrySpotId,
                locations,
                coordinator,
                target,
                retentionScheduler,
                transferOptions,
                monotonicNanos,
                delayScheduler,
                shutdownAdmissionSealed,
                null,
                InstantSource.system());
    }

    ZLinkCanonicalRelocationStateMachine(
            ZLinkInternalMeshNode node,
            String meshName,
            String entrySpotId,
            ZLinkLocationRepository locations,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotRetireControl.TargetEndpoint target,
            RetentionScheduler retentionScheduler,
            ZLinkRelocationPayloadTransfer.Options transferOptions,
            LongSupplier monotonicNanos,
            DelayScheduler delayScheduler,
            java.util.function.BooleanSupplier shutdownAdmissionSealed,
            ZLinkDispatchErrorReporter dispatchErrors,
            InstantSource sourceClock) {
        this.sourceClock = Objects.requireNonNull(sourceClock, "sourceClock");
        this.shutdownAdmissionSealed =
                Objects.requireNonNull(shutdownAdmissionSealed, "shutdownAdmissionSealed");
        this.node = Objects.requireNonNull(node, "node");
        this.meshName = requireText(meshName, "meshName");
        this.entrySpotId = entrySpotId;
        this.locations = Objects.requireNonNull(locations, "locations");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.target = Objects.requireNonNull(target, "target");
        this.target.bindStopDeadline(this::stopDeadlineReached);
        var actorJoin = target.actorJoin();
        this.stateLane = actorJoin == null ? new ZLinkStateLane() : actorJoin.preparationLane();
        this.retentionScheduler = Objects.requireNonNull(retentionScheduler, "retentionScheduler");
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonicNanos");
        this.delayScheduler = Objects.requireNonNull(delayScheduler, "delayScheduler");
        this.transferOptions = Objects.requireNonNull(transferOptions, "transferOptions");
        this.dispatchErrors = dispatchErrors;
        this.telemetryHost = dispatchErrors == null ? null : dispatchErrors.flow().telemetryHost();
        this.budget =
                new ZLinkRelocationPayloadTransfer.Budget(
                        transferOptions.chunkLimitBytes(),
                        transferOptions.inFlightPayloadBudgetBytes(),
                        transferOptions.nodeInFlightPayloadBudgetBytes());
        localNodeRid = node.status().routingId();
        localNodeGeneration = node.status().lifecycleGeneration();
    }

    /**
     * Waits until a new relocation unit may apply its source admission seal — full in-flight budget
     * delays the seal, never the running unit (spec 28 §5.3).
     */
    CompletionStage<Void> awaitUnitAdmission() {
        return budget.awaitUnitAdmission();
    }

    /**
     * True when this source keeps no relocation payload or boundary batch copy and no Message
     * Follow route obligation — the SafeToShutdown component this machine owns (spec 30 §11).
     */
    boolean sourceQuiescent() {
        return openSourceQuiescenceWindows.get() == 0;
    }

    @Override
    public CompletionStage<Void> stage(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.StageRequest request,
            Duration timeout,
            Instant deadline) {
        return stage(targetNodeRid, request, timeout, deadline, false).thenApply(ignored -> null);
    }

    @Override
    public CompletionStage<Preparation> stageForHandoff(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.StageRequest request,
            Duration timeout,
            Instant deadline) {
        return stage(targetNodeRid, request, timeout, deadline, true);
    }

    private CompletionStage<Preparation> stage(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.StageRequest request,
            Duration timeout,
            Instant deadline,
            boolean settleUnknown) {
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(deadline, "deadline");
        requireTimeout(timeout);
        if (!targetNodeRid.equals(request.targetNodeRid())) {
            return failed(new IllegalArgumentException("canonical relocation target RID differs"));
        }
        return sourcePrepare(request, deadline)
                .exceptionallyCompose(
                        failure ->
                                failed(new ZLinkRelocationHandOff.ExplicitFailure(unwrap(failure))))
                .thenCompose(
                        created -> {
                            var prepare = created.prepare();
                            Fence fence =
                                    new Fence(prepare.id(), prepare.targetAttemptGeneration());
                            SourceAttempt current =
                                    inStateLane(
                                            () -> {
                                                SourceAttempt existing = sources.get(fence);
                                                if (existing == null) {
                                                    sources.put(fence, created);
                                                }
                                                return existing;
                                            });
                            SourceAttempt attempt = current == null ? created : current;
                            if (!attempt.request().equals(request)
                                    || !sourcePreserveStoreVersion(
                                                    attempt, created.sourceAuthority())
                                            .equals(created.sourceStoreVersion())
                                    || !attempt.prepare().equals(prepare)) {
                                return failed(
                                        new IllegalArgumentException(
                                                "duplicate canonical relocation prepare differs"));
                            }
                            attempt.activeWaiters().incrementAndGet();
                            var admission = new CompletableFuture<Void>();
                            return awaitReady(targetNodeRid, attempt, timeout, admission)
                                    .handle(
                                            (ignored, failure) -> {
                                                if (failure == null) return Preparation.READY;
                                                Throwable cause = unwrap(failure);
                                                if (settleUnknown
                                                        && admission.isDone()
                                                        && !admission.isCompletedExceptionally()
                                                        && !(cause
                                                                instanceof
                                                                ZLinkRelocationHandOff
                                                                        .ExplicitFailure)) {
                                                    return isConnectionUnavailableFailure(cause)
                                                            ? Preparation.UNKNOWN_UNAVAILABLE
                                                            : Preparation.UNKNOWN;
                                                }
                                                throw new CompletionException(cause);
                                            })
                                    .whenComplete(
                                            (ignored, failure) -> {
                                                int remaining =
                                                        attempt.activeWaiters().decrementAndGet();
                                                if (failure != null && remaining == 0) {
                                                    inStateLane(
                                                            () -> sources.remove(fence, attempt));
                                                }
                                            });
                        });
    }

    @Override
    public CompletionStage<Void> relay(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.Fence fence,
            WireRecord frozenRecord,
            Duration timeout) {
        Objects.requireNonNull(frozenRecord, "frozenRecord");
        requireTimeout(timeout);
        SourceAttempt attempt = requireSource(Fence.from(fence), targetNodeRid);
        var prepare = attempt.prepare();
        var data =
                new ZLinkCanonicalRelocationProtocol.Data(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        prepare.object(),
                        frozenRecord);
        var packet =
                new CanonicalRelocationPacket(
                        ZLinkCanonicalRelocationProtocol.buildData(data), frozenRecord.payload());
        attempt.batch().append(packet, node.observePeerRoute(targetNodeRid));
        return node.sendCanonicalRelocationControl(targetNodeRid, packet);
    }

    @Override
    public CompletionStage<Void> publish(
            RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Duration timeout) {
        requireTimeout(timeout);
        SourceAttempt attempt = requireSource(Fence.from(fence), targetNodeRid);
        var prepare = attempt.prepare();
        RelayBatch batch = attempt.batch();
        var cutover =
                new ZLinkCanonicalRelocationProtocol.Cutover(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        prepare.object(),
                        batch.recordCount(),
                        batch.checksumCrc32c());
        var encodedCutover = ZLinkCanonicalRelocationProtocol.buildCutover(cutover);
        //  Cutover submit terminal only: the source attempt, its payload and the whole
        //  boundary batch stay retained until settle() confirms authority (spec 28 §4.4).
        attempt.cutover(encodedCutover);
        batch.observeSubmission(node.observePeerRoute(targetNodeRid));
        return send(targetNodeRid, encodedCutover)
                .whenComplete(
                        (ignored, failure) ->
                                attempt.cutoverTerminalNanos().complete(System.nanoTime()));
    }

    /**
     * Settles the source side of one relocation attempt from the Location Store authority (spec 28
     * §4.4, spec 01 §10). Until shutdown admission is sealed or {@code preserveAt} is reached, the
     * source only reads the primary authority record. Then it runs the {@code Preserve} fence, an
     * expected-StoreVersion CAS that keeps the source owner. The source attempt, its payload and
     * the boundary batch stay retained until one of the outcomes is definitive. A transport
     * reconnect observed while waiting resends the whole boundary batch and the cutover.
     */
    @Override
    public CompletionStage<Settlement> settle(
            RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Instant preserveAt) {
        return settleAuthority(targetNodeRid, fence, preserveAt)
                .thenApply(AuthoritySettlement::outcome);
    }

    @Override
    public CompletionStage<AuthoritySettlement> settleAuthority(
            RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Instant preserveAt) {
        return settleAuthority(targetNodeRid, fence, preserveAt, null);
    }

    @Override
    public CompletionStage<AuthoritySettlement> settleAuthority(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.Fence fence,
            Instant preserveAt,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline) {
        return settleAuthority(targetNodeRid, fence, preserveAt, onStopDeadline, null);
    }

    @Override
    public CompletionStage<AuthoritySettlement> settleAuthority(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.Fence fence,
            Instant preserveAt,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
            ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt) {
        return settleAuthority(targetNodeRid, fence, preserveAt, onStopDeadline, receipt, false);
    }

    @Override
    public CompletionStage<AuthoritySettlement> settleAuthority(
            RoutingId targetNodeRid,
            ZLinkSpotRetireControl.Fence fence,
            Instant preserveAt,
            Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
            ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
            boolean preserveImmediately) {
        Objects.requireNonNull(preserveAt, "preserveAt");
        Fence key = Fence.from(fence);
        SourceAttempt attempt = requireSource(key, targetNodeRid);
        if (openSourceQuiescenceWindows.incrementAndGet() == 1) {
            sourceQuiescenceChanged.run();
        }
        SettleRun run = new SettleRun(preserveAt, onStopDeadline, receipt, preserveImmediately);
        boolean admitted = inStateLane(() -> !sourceSettlementClosed && settleRuns.add(run));
        if (!admitted) {
            releaseSourceQuiescenceWindow();
            return failed(sourceSettlementClosed());
        }
        settleSource(attempt, run);
        var deadline = stopDeadline;
        if (deadline != null) armStop(run, deadline);
        return run.terminal.whenComplete(
                (settlement, failure) -> {
                    inStateLane(
                            () -> {
                                settleRuns.remove(run);
                                return sources.remove(key, attempt);
                            });
                    if (settlement == null || settlement.outcome() != Settlement.TARGET_COMMITTED) {
                        releaseSourceQuiescenceWindow();
                        return;
                    }
                    //  Source quiescence (SafeToShutdown component) stays open for the
                    //  Message Follow route window after the target commit (spec 30 §11).
                    retentionScheduler.schedule(
                            Instant.now().plus(transferOptions.messageFollowDuration()),
                            () -> {
                                releaseSourceQuiescenceWindow();
                                long expiredNanos = System.nanoTime();
                                attempt.cutoverTerminalNanos()
                                        .thenAccept(
                                                submittedNanos ->
                                                        ZLinkRuntimeMetrics.record(
                                                                ZLinkRuntimeMetrics.Metric
                                                                        .RELOCATION_ROUTE_CONVERGENCE
                                                                        .metricName(),
                                                                Duration.ofNanos(
                                                                        Math.max(
                                                                                0L,
                                                                                expiredNanos
                                                                                        - submittedNanos)),
                                                                unitTags(attempt.prepare())));
                            });
                });
    }

    private void releaseSourceQuiescenceWindow() {
        if (openSourceQuiescenceWindows.decrementAndGet() == 0) {
            sourceQuiescenceChanged.run();
        }
    }

    /**
     * Records the host stop deadline. A unit still unsettled at that instant ends with {@code
     * Unavailable} for its Join caller, and the Store is not called or retried again for it (host
     * relocation flow §14, stop deadline paragraph). The Store signal remains cooperative for calls
     * admitted before the deadline.
     */
    void stopAt(ZLinkDrainDeadline deadline) {
        stopDeadline = Objects.requireNonNull(deadline, "deadline");
        var active = inStateLane(() -> List.copyOf(settleRuns));
        active.forEach(run -> armStop(run, deadline));
        inStateLane(() -> List.copyOf(targets.values()))
                .forEach(attempt -> armDiscardDeadline(attempt.discard, deadline));
    }

    private void armStop(SettleRun run, ZLinkDrainDeadline deadline) {
        if (run.result.isDone() || !run.stopArmed.compareAndSet(false, true)) return;
        ZLinkExecutionSubmission.scheduleAt(
                () -> Duration.ofNanos(deadline.remainingNanos()),
                delayScheduler::schedule,
                () -> run.stop(new ZLinkAuthorityUnsettledAtStopException()));
    }

    /** Seals source settlement and waits for its diagnostics to be handed off. */
    CompletionStage<Void> closeSourceSettlements() {
        var active =
                inStateLane(
                        () -> {
                            sourceSettlementClosed = true;
                            return List.copyOf(settleRuns);
                        });
        boolean expired = stopDeadlineReached();
        for (SettleRun run : active) {
            if (!run.result.isDone()) {
                ZLinkTeardownExecutor.execute(
                        () ->
                                run.stop(
                                        expired
                                                ? new ZLinkAuthorityUnsettledAtStopException()
                                                : sourceSettlementClosed()));
            }
        }
        return CompletableFuture.allOf(
                active.stream()
                        .map(run -> run.terminal.handle((settlement, failure) -> null))
                        .toArray(CompletableFuture[]::new));
    }

    private static ZLinkFrameworkException sourceSettlementClosed() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Relocation source settlement is closed");
    }

    private boolean stopDeadlineReached() {
        var deadline = stopDeadline;
        return deadline != null && deadline.expired();
    }

    private boolean settlementStopped(SettleRun run) {
        if (stopDeadlineReached()) {
            run.stop(new ZLinkAuthorityUnsettledAtStopException());
            return true;
        }
        return run.result.isCompletedExceptionally();
    }

    private final class SettleRun {
        final CompletableFuture<AuthoritySettlement> result = new CompletableFuture<>();
        final CompletableFuture<AuthoritySettlement> terminal;
        final AtomicBoolean stopArmed = new AtomicBoolean();
        final ZLinkStoreCancellation.Admission storeSignal =
                () -> stopDeadlineReached() || result.isCompletedExceptionally();
        final Instant restoreDeadline;
        final ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt;
        final boolean preserveImmediately;

        SettleRun(
                Instant restoreDeadline,
                Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
                ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt,
                boolean preserveImmediately) {
            this.restoreDeadline = restoreDeadline;
            this.receipt = receipt;
            this.preserveImmediately = preserveImmediately;
            terminal =
                    onStopDeadline == null
                            ? result
                            : result.whenComplete(
                                    (settlement, failure) -> {
                                        if (failure
                                                instanceof
                                                ZLinkAuthorityUnsettledAtStopException unsettled) {
                                            onStopDeadline.accept(unsettled);
                                        }
                                    });
        }

        void stop(ZLinkFrameworkException cause) {
            result.completeExceptionally(cause);
        }
    }

    private void settleSource(SourceAttempt attempt, SettleRun run) {
        CompletableFuture<AuthoritySettlement> result = run.result;
        if (result.isDone() || settlementStopped(run)) return;
        var prepare = attempt.prepare();
        String key = primary(attempt.request().participants()).authorityKey();
        // Host relocation §14 starts Preserve when shutdown seals admission;
        // relocation flow §9 starts Preserve immediately before cutover when PREPARE has no reply.
        boolean fence =
                run.preserveImmediately
                        || shutdownAdmissionSealed.getAsBoolean()
                        || !sourceClock.instant().isBefore(run.restoreDeadline);
        CompletionStage<Optional<AuthoritySettlement>> step =
                locations
                        .read(key, run.storeSignal)
                        .thenCompose(
                                read ->
                                        sourceSettlementOf(read, attempt, run)
                                                .thenCompose(
                                                        observed -> {
                                                            if (observed.isPresent()) {
                                                                return CompletableFuture
                                                                        .completedFuture(observed);
                                                            }
                                                            return advanceSourceSettlement(
                                                                    attempt, key, read, fence, run);
                                                        }));
        step.whenComplete(
                (settled, failure) -> {
                    if (result.isDone() || settlementStopped(run)) return;
                    if (failure == null && settled.isPresent()) {
                        if (settled.get().outcome() == Settlement.SOURCE_PRESERVED) {
                            //  Release the target's pending aggregate reservation; the fence
                            //  already decided authority, so this cleanup is best effort.
                            coordinator
                                    .releaseSourceReservation(
                                            attempt.sourceAuthority(),
                                            attempt.request().participants().size(),
                                            ZLinkAggregateFence.markerlessRelocation(prepare.id()),
                                            run.storeSignal)
                                    .exceptionally(ignored -> null);
                        }
                        result.complete(settled.get());
                        return;
                    }
                    // Relocation §4.4: compare against the route used by any retained
                    // boundary record, including a cutover with no relay records.
                    var route = node.observePeerRoute(attempt.targetNodeRid());
                    boolean replace =
                            route.ready()
                                    && route.selectedGeneration()
                                            != attempt.batch().submittedRoute()
                                    && !fence;
                    CompletionStage<Void> resend =
                            replace
                                    ? retransmitBoundaryBatch(attempt)
                                    : CompletableFuture.completedFuture(null);
                    resend.whenComplete(
                            (ignored, resendFailure) -> {
                                if (replace && resendFailure == null)
                                    attempt.batch().resubmitted(route.selectedGeneration());
                                delayScheduler.schedule(
                                        STORE_RETRY_DELAY, () -> settleSource(attempt, run));
                            });
                });
    }

    private CompletionStage<Optional<AuthoritySettlement>> advanceSourceSettlement(
            SourceAttempt attempt,
            String key,
            ZLinkAuthorityReadResult read,
            boolean fence,
            SettleRun run) {
        if (settlementStopped(run)) return failed(new CancellationException());
        var owner = attempt.prepare().coordinator();
        if (!coordinator.holdsOwnerLease(
                new ZLinkLocationOwnerToken(owner.ownerId(), owner.ownerLeaseGeneration()))) {
            return CompletableFuture.completedFuture(
                    Optional.of(new AuthoritySettlement(Settlement.SOURCE_LEASE_EXPIRED, null)));
        }
        if (settlementStopped(run)) return failed(new CancellationException());
        if (fence && read instanceof ZLinkAuthoritySnapshot current) {
            var relocation = sourceRelocationOf(current, attempt.request());
            if (relocation != null && !relocation.hasReached("committed")) {
                String expected = sourcePreserveStoreVersion(attempt, current);
                if (expected.equals(current.storeVersion())) {
                    return preserveSource(key, attempt, expected, current, relocation, run);
                }
            }
        }
        return CompletableFuture.completedFuture(Optional.empty());
    }

    private String sourcePreserveStoreVersion(
            SourceAttempt attempt, ZLinkAuthorityReadResult current) {
        var request = attempt.request();
        var prepare = attempt.prepare();
        return coordinator.sourcePreserveStoreVersion(
                attempt.sourceAuthority(),
                request.participants().size(),
                current,
                new ZLinkAggregateFence(prepare.id(), prepare.targetAttemptGeneration()),
                new ZLinkLocationOwnerToken(
                        request.targetOwnerId(), request.targetOwnerLeaseGeneration()),
                request.targetNodeRid(),
                request.targetNodeGeneration(),
                prepare.coordinator().expectedAuthorityStoreVersion());
    }

    /** Preserve races NewOwner on the current version of the same relocation (§10). */
    private CompletionStage<Optional<AuthoritySettlement>> preserveSource(
            String key,
            SourceAttempt attempt,
            String expected,
            ZLinkAuthoritySnapshot current,
            ZLinkAuthorityRelocation relocation,
            SettleRun run) {
        return locations
                .compareExchange(
                        key,
                        new ZLinkAuthorityExpectFound(expected),
                        ZLinkAuthorityPut.relocation(
                                current.payload(), relocation.phase("aborted")),
                        run.storeSignal)
                .thenCompose(
                        written -> {
                            if (written instanceof ZLinkAuthorityStored stored) {
                                // Membership §11 / Location runtime §5.1: Preserve is decided by
                                // the Store write. Do not re-read the Store; check this host's
                                // monotonic lease right before resuming.
                                if (settlementStopped(run)) {
                                    return failed(new CancellationException());
                                }
                                var owner = attempt.prepare().coordinator();
                                var ownerToken =
                                        new ZLinkLocationOwnerToken(
                                                owner.ownerId(), owner.ownerLeaseGeneration());
                                if (!coordinator.holdsOwnerLease(ownerToken)) {
                                    return CompletableFuture.completedFuture(
                                            Optional.of(
                                                    new AuthoritySettlement(
                                                            Settlement.SOURCE_LEASE_EXPIRED,
                                                            null)));
                                }
                                return coordinator
                                        .recordAuthorityWrite(key, () -> stored.snapshot(key))
                                        .thenApply(
                                                ignored ->
                                                        Optional.of(
                                                                new AuthoritySettlement(
                                                                        Settlement.SOURCE_PRESERVED,
                                                                        null)));
                            }
                            return written instanceof ZLinkAuthorityConflict conflict
                                    ? sourceSettlementOf(conflict.current(), attempt, run)
                                    : CompletableFuture.completedFuture(Optional.empty());
                        });
    }

    private CompletionStage<Optional<AuthoritySettlement>> sourceSettlementOf(
            ZLinkAuthorityReadResult read, SourceAttempt attempt, SettleRun run) {
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            Instant missingAt = sourceClock.instant();
            return ZLinkHandlerStages.fromStageSupplier(
                            () -> settleMissingSource(attempt, missingAt, run))
                    .whenComplete(
                            (settlement, failure) -> {
                                if (failure != null) {
                                    run.result.completeExceptionally(unwrap(failure));
                                }
                            });
        }
        var ownerSettlement = ownerSettlementOf(snapshot, attempt.request());
        if (ownerSettlement.isPresent()) {
            return CompletableFuture.completedFuture(ownerSettlement);
        }
        var relocation = sourceRelocationOf(snapshot, attempt.request());
        // A different relocation with the same owner is reobserved until settlement or stop.
        if (relocation == null || !relocation.aborted()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        // An observed abort needs a live source lease.
        boolean live =
                coordinator.holdsOwnerLease(
                        new ZLinkLocationOwnerToken(
                                snapshot.ownerId(), snapshot.ownerLeaseGeneration()));
        return CompletableFuture.completedFuture(
                Optional.of(
                        new AuthoritySettlement(
                                live
                                        ? Settlement.SOURCE_PRESERVED
                                        : Settlement.SOURCE_LEASE_EXPIRED,
                                null)));
    }

    /** Retains the first Missing observation and waits on membership, the deadline or stop. */
    private CompletionStage<Optional<AuthoritySettlement>> settleMissingSource(
            SourceAttempt attempt, Instant missingAt, SettleRun run) {
        if (settlementStopped(run)) return failed(new CancellationException());
        var expired = Optional.of(new AuthoritySettlement(Settlement.SOURCE_LEASE_EXPIRED, null));
        var receipt = run.receipt;
        if (receipt == null) return CompletableFuture.completedFuture(expired);
        var leaseDeadline = receipt.ownerAdmissionDeadline();
        if (leaseDeadline.isEmpty()) return CompletableFuture.completedFuture(expired);
        Instant deadline =
                leaseDeadline.get().isBefore(run.restoreDeadline)
                        ? leaseDeadline.get()
                        : run.restoreDeadline;
        // Sample time before observing the registry so a receipt recorded by the deadline wins.
        Instant now = sourceClock.instant();
        return receipt.observe()
                .thenCompose(
                        observation -> {
                            if (settlementStopped(run)) return failed(new CancellationException());
                            Instant arrived = observation.arrivedAt();
                            if (arrived != null
                                    && attempt.cutover() != null
                                    && (!arrived.isAfter(missingAt)
                                            || arrived.isBefore(deadline))) {
                                return CompletableFuture.completedFuture(
                                        Optional.of(
                                                new AuthoritySettlement(
                                                        Settlement.TARGET_COMMITTED, null)));
                            }
                            if (!now.isBefore(deadline) || observation.wake() == null) {
                                return CompletableFuture.completedFuture(expired);
                            }
                            var deadlineWake = new CompletableFuture<Void>();
                            Duration remaining = Duration.between(sourceClock.instant(), deadline);
                            delayScheduler.schedule(
                                    remaining.isNegative() ? Duration.ZERO : remaining,
                                    () -> deadlineWake.complete(null));
                            var wake =
                                    arrived == null
                                            ? CompletableFuture.anyOf(
                                                    run.result, deadlineWake, observation.wake())
                                            : CompletableFuture.anyOf(run.result, deadlineWake);
                            return wake.thenCompose(
                                    ignored -> settleMissingSource(attempt, missingAt, run));
                        });
    }

    private static ZLinkAuthorityRelocation sourceRelocationOf(
            ZLinkAuthoritySnapshot snapshot, ZLinkSpotRetireControl.StageRequest request) {
        var relocation = snapshot.relocation();
        return relocation != null && relocation.relocationId().equals(request.fence().aggregateId())
                ? relocation
                : null;
    }

    /** Classifies owner changes, including later owners of the same object (§10). */
    private static Optional<AuthoritySettlement> ownerSettlementOf(
            ZLinkAuthorityReadResult read, ZLinkSpotRetireControl.StageRequest request) {
        return ownerSettlementOf(read, request, primary(request.participants()));
    }

    private static Optional<AuthoritySettlement> ownerSettlementOf(
            ZLinkAuthorityReadResult read,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkSpotRetireControl.ParticipantFence source) {
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            return Optional.of(new AuthoritySettlement(Settlement.SOURCE_LEASE_EXPIRED, null));
        }
        boolean sourceOwner =
                snapshot.ownerId().equals(request.sourceOwnerId())
                        && snapshot.ownerLeaseGeneration() == request.sourceOwnerLeaseGeneration();
        if (snapshot.objectGeneration() == source.objectGeneration()
                && snapshot.authorityOwnerGeneration() > source.sourceAuthorityOwnerGeneration()
                && !sourceOwner) {
            boolean firstTarget =
                    snapshot.ownerId().equals(request.targetOwnerId())
                            && snapshot.ownerLeaseGeneration()
                                    == request.targetOwnerLeaseGeneration();
            return Optional.of(
                    new AuthoritySettlement(
                            Settlement.TARGET_COMMITTED, firstTarget ? snapshot : null));
        }
        if (!sourceOwner
                || snapshot.objectGeneration() != source.objectGeneration()
                || snapshot.authorityOwnerGeneration() != source.sourceAuthorityOwnerGeneration())
            return Optional.of(new AuthoritySettlement(Settlement.SOURCE_LEASE_EXPIRED, null));
        return Optional.empty();
    }

    /** Resends the whole boundary batch and the cutover after a transport reconnect. */
    private CompletionStage<Void> retransmitBoundaryBatch(SourceAttempt attempt) {
        var cutover = attempt.cutover();
        if (cutover == null) {
            return CompletableFuture.completedFuture(null);
        }
        RoutingId targetRid = attempt.targetNodeRid();
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (var packet : attempt.batch().records()) {
            chain =
                    chain.thenCompose(
                            ignored -> node.sendCanonicalRelocationControl(targetRid, packet));
        }
        return chain.thenCompose(ignored -> send(targetRid, cutover));
    }

    private CompletionStage<Void> cleanupSource(SourceAttempt attempt) {
        var primary = primary(attempt.request().participants());
        var expected =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        primary.authorityKey(),
                        primary.objectGeneration(),
                        primary.sourceAuthorityOwnerGeneration());
        return coordinator.abortSource(
                expected,
                attempt.sourceAuthority(),
                attempt.request().participants().size(),
                ZLinkAggregateFence.markerlessRelocation(attempt.request().fence().aggregateId()),
                OPEN);
    }

    @Override
    public CompletionStage<Void> abort(
            RoutingId targetNodeRid, ZLinkSpotRetireControl.Fence fence, Duration timeout) {
        requireTimeout(timeout);
        Fence key = Fence.from(fence);
        SourceAttempt attempt = inStateLane(() -> sources.get(key));
        if (attempt == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (!attempt.request().targetNodeRid().equals(targetNodeRid)) {
            return failed(
                    new IllegalArgumentException("canonical relocation abort target differs"));
        }
        inStateLane(() -> sources.remove(key, attempt));
        return cleanupSource(attempt);
    }

    @Override
    public CompletionStage<Void> applyRecord(
            RoutingId source,
            ServiceWireV1.ServiceRecord record,
            byte[] payload,
            ByteString frozenFieldBytes) {
        return switch (record.getCommandCase()) {
            case RELOCATION_DATA ->
                    onData(
                            source,
                            ZLinkCanonicalRelocationProtocol.projectData(
                                    record.getRelocationData(), payload, frozenFieldBytes));
            case RELOCATION_READY ->
                    onReady(
                            source,
                            ZLinkCanonicalRelocationProtocol.projectReady(
                                    record.getRelocationReady()));
            case RELOCATION_FAILED ->
                    onFailed(
                            source,
                            ZLinkCanonicalRelocationProtocol.projectFailed(
                                    record.getRelocationFailed()));
            case RELOCATION_CUTOVER ->
                    onCutover(
                            source,
                            ZLinkCanonicalRelocationProtocol.projectCutover(
                                    record.getRelocationCutover()));
            case RELOCATION_STATE ->
                    onState(
                            source,
                            ZLinkCanonicalRelocationProtocol.projectState(
                                    record.getRelocationState()));
            default ->
                    throw new IllegalArgumentException("unsupported canonical relocation command");
        };
    }

    @Override
    public <T> T receiveCanonicalRecord(Supplier<T> receive) {
        if (target.actorJoin() == null) return receive.get();
        // Dequeue and submit the PREPARE turn before expiry can submit to the same lane.
        synchronized (stateLane) {
            return receive.get();
        }
    }

    @Override
    public Instant prepareArrivalTime() {
        var actorJoin = target.actorJoin();
        return actorJoin == null ? null : actorJoin.preparationTime();
    }

    @Override
    public CompletionStage<ServiceWireV1.ServiceRecord> claimPrepare(
            RoutingId transportSource,
            Long requestSequence,
            ServiceWireV1.RelocationPrepare record,
            Instant arrivedAt) {
        var prepare = ZLinkCanonicalRelocationProtocol.projectPrepare(record);
        if (arrivedAt == null) {
            return onPrepare(transportSource, prepare);
        }
        validatePrepareSource(transportSource, prepare);
        var fence = new Fence(prepare.id(), prepare.targetAttemptGeneration());
        var selection = stateLane.runAsync(() -> selectPrepare(fence, prepare, arrivedAt));
        return selection.thenComposeAsync(
                selected -> continuePrepare(transportSource, prepare, fence, selected),
                ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private CompletionStage<ServiceWireV1.ServiceRecord> onPrepare(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        validatePrepareSource(transportSource, prepare);
        Fence fence = new Fence(prepare.id(), prepare.targetAttemptGeneration());
        var selection = inStateLane(() -> selectPrepare(fence, prepare, null));
        return continuePrepare(transportSource, prepare, fence, selection);
    }

    private void validatePrepareSource(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        validateTarget(prepare.target());
        if (!transportSource.equals(prepare.sourceNodeRid())
                || prepare.initiatorRole() != ZLinkCanonicalRelocationProtocol.SOURCE) {
            throw new IllegalArgumentException("canonical relocation prepare source differs");
        }
    }

    private PrepareSelection selectPrepare(
            Fence fence, ZLinkCanonicalRelocationProtocol.Prepare prepare, Instant arrivedAt) {
        TerminalTarget terminal = terminalTargets.get(fence);
        if (terminal != null) return new PrepareSelection(terminal, null, null);
        TargetAttempt existing = targets.get(fence);
        if (existing != null) return new PrepareSelection(existing, null, null);
        TargetAttempt created = new TargetAttempt(prepare, telemetryHost);
        MeshNodeState state = node.status().state();
        if (targetAdmissionSealed
                || shutdownAdmissionSealed.getAsBoolean()
                || state == MeshNodeState.DRAINING
                || state == MeshNodeState.STOPPED
                || state == MeshNodeState.ERROR) {
            return new PrepareSelection(created, created, null);
        }
        targets.put(fence, created);
        var begun = arrivedAt == null ? null : beginTarget(fence, created, arrivedAt);
        return new PrepareSelection(null, created, begun);
    }

    private CompletionStage<Boolean> beginTarget(
            Fence fence, TargetAttempt attempt, Instant arrivedAt) {
        try {
            return target.beginPrepare(
                    fence.id(),
                    arrivedAt,
                    attempt.terminal(),
                    () ->
                            discardTarget(
                                    fence,
                                    attempt,
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "canonical relocation target was superseded")));
        } catch (RuntimeException failure) {
            return failed(failure);
        }
    }

    private record PrepareSelection(
            Object current, TargetAttempt created, CompletionStage<Boolean> begun) {}

    private CompletionStage<ServiceWireV1.ServiceRecord> continuePrepare(
            RoutingId transportSource,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            Fence fence,
            PrepareSelection selection) {
        Object current = selection.current();
        TargetAttempt created = selection.created();
        if (current instanceof TerminalTarget terminal) {
            if (terminal.source().equals(transportSource) && terminal.prepare().equals(prepare)) {
                ZLinkTelemetryOwner.log(
                        telemetryHost,
                        LOGGER,
                        Level.WARNING,
                        () -> "Late or duplicate canonical PREPARE is a no-op: " + fence.id(),
                        null);
                if (terminal.encodedCutover() == null) {
                    return CompletableFuture.completedFuture(
                            encodeFailed(
                                    prepare,
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "The prepared target has been discarded.")));
                }
                return CompletableFuture.completedFuture(encodeReady(prepare));
            }
            return CompletableFuture.completedFuture(
                    prepareMismatchReply(terminal.prepare(), prepare));
        }
        if (current == created) {
            ZLinkFrameworkException rejected = targetShuttingDown();
            created.ready().completeExceptionally(rejected);
            created.request().completeExceptionally(rejected);
            created.prepared().completeExceptionally(rejected);
            return replyReady(created);
        }
        TargetAttempt attempt = current == null ? created : (TargetAttempt) current;
        if (!attempt.prepare().equals(prepare)) {
            return CompletableFuture.completedFuture(
                    prepareMismatchReply(attempt.prepare(), prepare));
        }
        if (current != null) {
            return replyReady(attempt);
        }

        withTargetPreparationStage(
                        selection.begun() == null
                                ? beginTarget(fence, attempt, null)
                                : selection.begun(),
                        "temporary_queue")
                .thenCompose(claimed -> prepareTarget(prepare, attempt, claimed))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                attempt.completePreparation();
                                scheduleCutoverWarning(fence, attempt);
                            } else {
                                TargetPreparationFailure preparationFailure =
                                        targetPreparationFailure(failure);
                                Throwable cause =
                                        preparationFailure == null
                                                ? unwrap(failure)
                                                : preparationFailure.getCause();
                                reportTargetPreparationFailure(
                                        attempt,
                                        preparationFailure == null
                                                ? "prepare_admission"
                                                : preparationFailure.stage(),
                                        cause);
                                attempt.request().completeExceptionally(cause);
                                attempt.prepared().completeExceptionally(cause);
                                discardTarget(fence, attempt, cause);
                                if (attempt.receivedCutover() != null) {
                                    // CUTOVER holds the publication, so PREPARE is answered here.
                                    attempt.terminal()
                                            .whenComplete(
                                                    (settled, settleFailure) ->
                                                            attempt.ready()
                                                                    .completeExceptionally(cause));
                                }
                            }
                        });
        return replyReady(attempt);
    }

    private void reportTargetPreparationFailure(
            TargetAttempt attempt, String stage, Throwable failure) {
        // A forced host stop ends the owned wait; it is not a target preparation failure.
        if (SpotActivationBase.isTargetShutdownCancellation(failure)) {
            return;
        }
        ZLinkDispatchErrorReporter reporter = dispatchErrors;
        if (reporter == null || !reporter.errorsEnabled()) {
            return;
        }
        var prepare = attempt.prepare();
        var object = prepare.object();
        String relocationIdentity = prepare.id() + "/attempt/" + prepare.targetAttemptGeneration();
        boolean spot = object.objectKind() != ZLinkPlacementObjectKind.ACTOR;
        reporter.report(
                new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.ACTOR_RELOCATION,
                        ZLinkDispatchMessageKind.CONTROL,
                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                        ZLinkDispatchErrorAction.FAIL_CALLER,
                        "target_prepare_" + stage,
                        null,
                        null,
                        spot ? object.objectId() : null,
                        spot ? null : object.objectId(),
                        prepare.sourceNodeRid().toString(),
                        relocationIdentity,
                        null,
                        null,
                        meshName,
                        prepare.target().nodeRid().toString(),
                        failure));
    }

    private static <T> CompletionStage<T> withTargetPreparationStage(
            CompletionStage<T> stage, String name) {
        return stage.handle(
                (value, failure) -> {
                    if (failure != null) {
                        throw new CompletionException(
                                new TargetPreparationFailure(name, unwrap(failure)));
                    }
                    return value;
                });
    }

    private static TargetPreparationFailure targetPreparationFailure(Throwable failure) {
        Throwable cause = unwrap(failure);
        return cause instanceof TargetPreparationFailure preparationFailure
                ? preparationFailure
                : null;
    }

    private static final class TargetPreparationFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private final String stage;

        TargetPreparationFailure(String stage, Throwable cause) {
            super(cause);
            this.stage = stage;
        }

        String stage() {
            return stage;
        }
    }

    private CompletionStage<Void> prepareTarget(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            TargetAttempt attempt,
            boolean claimed) {
        var securedRoutes = attempt.securedRoutes;
        return withTargetPreparationStage(
                        claimed
                                ? awaitTargetAssembly(attempt, securedRoutes)
                                : attempt.assembler().assembled(),
                        "assembly")
                .thenCompose(payload -> resolveAndClaim(attempt, payload))
                .thenCompose(
                        restore -> {
                            return withTargetPreparationStage(
                                            target.stage(
                                                    restore.request(),
                                                    new TargetIngressAuthority(
                                                            () -> attempt.prepared().getNow(null),
                                                            attempt::committed)),
                                            "restore")
                                    .thenRun(() -> attempt.request().complete(restore.request()))
                                    .thenCompose(
                                            ignored ->
                                                    withTargetPreparationStage(
                                                            secureSessionRoutes(
                                                                    restore.request(),
                                                                    attempt,
                                                                    securedRoutes,
                                                                    claimed),
                                                            "session_route"))
                                    .thenCompose(
                                            ignored ->
                                                    withTargetPreparationStage(
                                                            coordinator.prepare(
                                                                    restore.authority(),
                                                                    restore.capturedAuthority(),
                                                                    targetStoreSignal),
                                                            "store_prepare"))
                                    .thenAccept(
                                            prepared -> {
                                                attempt.predecessor = null;
                                                attempt.prepared().complete(prepared);
                                                if (stopDeadlineReached()) {
                                                    throw new CompletionException(
                                                            targetShuttingDown());
                                                }
                                            });
                        });
    }

    private CompletionStage<TargetRestore> resolveAndClaim(
            TargetAttempt attempt, StreamPayload payload) {
        return withTargetPreparationStage(reconstruct(attempt.prepare(), payload), "reconstruct")
                .thenCompose(
                        restore -> {
                            var claim =
                                    stateLane.runAsync(
                                            () -> claimInventory(attempt, restore.request()));
                            return claim.thenCompose(
                                    previous -> {
                                        if (previous == null)
                                            return CompletableFuture.completedFuture(restore);
                                        return awaitPrevious(attempt, previous)
                                                .thenCompose(
                                                        ignored ->
                                                                resolveAndClaim(attempt, payload));
                                    });
                        });
    }

    // Only the state lane reads or writes inventory ownership. A waiter holds no keys.
    private TargetAttempt claimInventory(
            TargetAttempt attempt, ZLinkSpotRetireControl.StageRequest request) {
        if (attempt.publication() != null && attempt.receivedCutover() == null)
            throw targetShuttingDown();
        Set<String> keys = new HashSet<>();
        for (var participant : request.participants()) keys.add(participant.authorityKey());
        // A replacement inherited the previous keys. Revalidate them in this same turn.
        if (!attempt.keys.isEmpty()) releaseInventory(attempt);
        for (String conflict : keys) {
            var other = targetByAuthority.get(conflict);
            if (other == null) continue;
            if (other.terminal().isDone()) {
                String detail =
                        "Relocation staging retained "
                                + conflict
                                + " after "
                                + other.fence()
                                + " before "
                                + attempt.fence();
                ZLinkTelemetryOwner.log(telemetryHost, LOGGER, Level.WARNING, () -> detail, null);
                throw new ZLinkFrameworkException(ZLinkFrameworkErrorKind.UNAVAILABLE, detail);
            }
            var incoming = attempt.prepare();
            var prior = other.prepare();
            if (incoming.id().equals(prior.id())) {
                if (incoming.targetAttemptGeneration() != prior.targetAttemptGeneration() + 1
                        || !incoming.coordinator().equals(prior.coordinator())
                        || !incoming.target().equals(prior.target())
                        || !incoming.object().equals(prior.object())
                        || !keys.equals(other.keys))
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.ALREADY_EXISTS,
                            "Relocation target attempt conflicts with its predecessor");
                if (other.publication() != null)
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Relocation target attempt is closing");
            }
            return other;
        }
        assignInventory(attempt, keys);
        return null;
    }

    private void assignInventory(TargetAttempt attempt, Set<String> keys) {
        attempt.keys = keys;
        for (String key : keys) targetByAuthority.put(key, attempt);
    }

    private void releaseInventory(TargetAttempt attempt) {
        for (String key : attempt.keys) targetByAuthority.remove(key, attempt);
        attempt.keys = Set.of();
    }

    private void releaseTarget(Fence fence, TargetAttempt attempt) {
        var request = completedValue(attempt.request());
        if (request != null && target.hasHiddenStage(request.fence())) return;
        if (!targets.remove(fence, attempt)) return;
        var next = attempt.replacement;
        if (next != null && targets.get(next.fence()) == next && !next.waiting.isDone())
            assignInventory(next, attempt.keys);
        releaseInventory(attempt);
    }

    private CompletionStage<Void> awaitPrevious(TargetAttempt attempt, TargetAttempt previous) {
        var wait = new CompletableFuture<Void>();
        attempt.waiting = wait;
        if (attempt.publication() != null && attempt.receivedCutover() == null) {
            wait.completeExceptionally(targetShuttingDown());
        } else if (scheduleSourceDeadline(attempt, wait)) {
            previous.terminal().whenComplete((ignored, failure) -> wait.complete(null));
            previous.prepared()
                    .whenComplete(
                            (prepared, failure) -> {
                                // Failed Restore owns rollback through the same terminal.
                                if (failure != null || wait.isDone()) return;
                                if (attempt.prepare().id().equals(previous.prepare().id())) {
                                    replaceTarget(attempt, previous, wait);
                                } else if (previous.publication() == null) {
                                    observeParticipants(prepared, previous.request().getNow(null))
                                            .whenComplete(
                                                    (changed, readFailure) -> {
                                                        // An inconclusive read leaves the previous
                                                        // owner and its watcher intact.
                                                        if (readFailure == null
                                                                && changed
                                                                && !wait.isDone()) {
                                                            discardTarget(
                                                                    previous.fence(),
                                                                    previous,
                                                                    new TargetSettlementEnded(
                                                                            TargetAuthority
                                                                                    .SOURCE_PRESERVED));
                                                        }
                                                    });
                                }
                            });
        }
        return wait;
    }

    private void replaceTarget(
            TargetAttempt attempt, TargetAttempt previous, CompletableFuture<Void> wait) {
        // Publish the handover before checking cancellation. The successor can fail
        // while the predecessor still owns its local rollback.
        var handover = new CompletableFuture<TargetAttempt>();
        attempt.predecessor = handover;
        boolean claimed = false;
        try {
            if (wait.isDone()) return;
            claimed =
                    discardTarget(
                            previous.fence(),
                            previous,
                            new TargetSettlementEnded(TargetAuthority.SUPERSEDED),
                            attempt);
        } finally {
            handover.complete(claimed ? previous : null);
        }
        if (!claimed) {
            wait.completeExceptionally(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Relocation target attempt is closing"));
        }
    }

    private CompletionStage<Boolean> observeParticipants(
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            ZLinkSpotRetireControl.StageRequest request) {
        CompletionStage<Boolean> changed = CompletableFuture.completedFuture(false);
        for (var participant : request.participants()) {
            String key = participant.authorityKey();
            changed =
                    changed.thenCompose(
                            settled -> {
                                if (settled) return CompletableFuture.completedFuture(true);
                                var read = locations.read(key, targetStoreSignal);
                                return read.thenApply(
                                        row -> {
                                            if (row instanceof ZLinkAuthorityMissing) return true;
                                            if (!(row instanceof ZLinkAuthoritySnapshot snapshot)
                                                    || snapshot.storeVersion()
                                                            .equals(
                                                                    prepared.expectedStoreVersion(
                                                                            key))) return false;
                                            return ownerSettlementOf(snapshot, request, participant)
                                                    .map(settlement -> settlement.target() == null)
                                                    .orElse(true);
                                        });
                            });
        }
        return changed;
    }

    private CompletionStage<StreamPayload> awaitTargetAssembly(
            TargetAttempt attempt, CompletableFuture<Void> securedRoutes) {
        var assembly = attempt.assembler().assembled().toCompletableFuture();
        securedRoutes.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        assembly.completeExceptionally(failure);
                    }
                });
        return scheduleSourceDeadline(attempt, securedRoutes)
                ? assembly
                : securedRoutes.thenCompose(ignored -> assembly);
    }

    // The command 40 deadline bounds assembly after takeover and any Session route wait.
    private boolean scheduleSourceDeadline(
            TargetAttempt attempt, CompletableFuture<Void> securedRoutes) {
        long deadlineUnixMs = attempt.prepare().deadlineUnixMs();
        Instant deadline =
                Instant.ofEpochSecond(
                        Long.divideUnsigned(deadlineUnixMs, 1000L),
                        Long.remainderUnsigned(deadlineUnixMs, 1000L) * 1_000_000L);
        Duration remaining = Duration.between(sourceClock.instant(), deadline);
        Runnable expire =
                () ->
                        securedRoutes.completeExceptionally(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                        "canonical relocation source operation deadline exceeded"));
        if (remaining.isNegative() || remaining.isZero()) {
            expire.run();
            return false;
        }
        delayScheduler.schedule(remaining, expire);
        return true;
    }

    /** Relocation §4.3: relay-ready waits for the remote Session owners' routes. */
    private CompletionStage<Void> secureSessionRoutes(
            ZLinkSpotRetireControl.StageRequest request,
            TargetAttempt attempt,
            CompletableFuture<Void> securedRoutes,
            boolean claimed) {
        CompletableFuture<?>[] routes =
                request.sessionRoutes().stream()
                        .filter(route -> !route.sessionOwnerNodeRid().equals(localNodeRid))
                        .map(
                                route ->
                                        node.secureSessionOwnerRoute(
                                                        route.sessionOwnerNodeRid(),
                                                        route.sessionOwnerNodeGeneration())
                                                .toCompletableFuture())
                        .toArray(CompletableFuture[]::new);
        var allRoutes = CompletableFuture.allOf(routes);
        if (!claimed && allRoutes.isDone()) return allRoutes;
        securedRoutes.whenComplete(
                (ignored, failure) -> {
                    for (CompletableFuture<?> route : routes) {
                        route.cancel(false);
                    }
                });
        allRoutes.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) {
                        securedRoutes.complete(null);
                    } else {
                        securedRoutes.completeExceptionally(failure);
                    }
                });
        if (!claimed) scheduleSourceDeadline(attempt, securedRoutes);
        return securedRoutes;
    }

    private static <T> T completedValue(CompletableFuture<T> future) {
        return future.isDone() && !future.isCompletedExceptionally() && !future.isCancelled()
                ? future.getNow(null)
                : null;
    }

    private static void scheduleAt(Instant deadline, Runnable cleanup) {
        long delay = Math.max(1L, Duration.between(Instant.now(), deadline).toMillis());
        ZLinkExecutionSubmission.delayedExecutor(delay, TimeUnit.MILLISECONDS).execute(cleanup);
    }

    static void scheduleAfter(Duration delay, Runnable work) {
        ZLinkExecutionSubmission.delayedExecutor(
                        TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS)
                .execute(work);
    }

    private static ServiceWireV1.ServiceRecord encodeReady(
            ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        return ZLinkCanonicalRelocationProtocol.buildReady(
                new ZLinkCanonicalRelocationProtocol.Ready(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        prepare.target(),
                        prepare.object(),
                        ZLinkCanonicalRelocationProtocol.TARGET));
    }

    private CompletionStage<ServiceWireV1.ServiceRecord> replyReady(TargetAttempt attempt) {
        return attempt.ready()
                .handleAsync(
                        (ignored, failure) -> {
                            if (failure != null) {
                                return encodeFailed(attempt.prepare(), failure);
                            }
                            return encodeReady(attempt.prepare());
                        },
                        ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private static ServiceWireV1.ServiceRecord prepareMismatchReply(
            ZLinkCanonicalRelocationProtocol.Prepare accepted,
            ZLinkCanonicalRelocationProtocol.Prepare incoming) {
        if (!accepted.sourceNodeRid().equals(incoming.sourceNodeRid())
                || accepted.sourceNodeGeneration() != incoming.sourceNodeGeneration()
                || !accepted.coordinator().equals(incoming.coordinator())
                || !accepted.target().equals(incoming.target())
                || !accepted.object().equals(incoming.object())) {
            return null;
        }
        return encodeFailed(
                incoming,
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DATA_LOST,
                        "canonical relocation prepare manifest differs"));
    }

    private static ServiceWireV1.ServiceRecord encodeFailed(
            ZLinkCanonicalRelocationProtocol.Prepare prepare, Throwable failure) {
        return ZLinkCanonicalRelocationProtocol.buildFailed(
                new ZLinkCanonicalRelocationProtocol.Failed(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        prepare.target(),
                        prepare.object(),
                        ZLinkCanonicalRelocationProtocol.TARGET,
                        wireFailureCode(unwrap(failure))));
    }

    private static ZLinkFrameworkException targetShuttingDown() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                "canonical relocation target is shutting down");
    }

    /** Uses the same failure-code mapping as other Framework replies. */
    static int wireFailureCode(Throwable cause) {
        return cause instanceof ZLinkAggregateRelocationCoordinator.RelocationDataLostException
                ? ZLinkRequestFailureMapping.outgoingCode(
                        ZLinkFrameworkErrorKind.DATA_LOST,
                        ZLinkRequestFailureMapping.causeCode(cause))
                : ZLinkRequestFailureMapping.outgoingCode(cause);
    }

    static ZLinkFrameworkErrorKind wireFailureKind(int failureCode) {
        ZLinkFrameworkErrorKind kind = ZLinkRequestFailureMapping.incoming(failureCode);
        return kind != null ? kind : ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
    }

    private CompletionStage<Void> onReady(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Ready ready) {
        Fence fence = new Fence(ready.id(), ready.targetAttemptGeneration());
        SourceAttempt attempt = inStateLane(() -> sources.get(fence));
        if (attempt == null) {
            return CompletableFuture.completedFuture(null);
        }
        var prepare = attempt.prepare();
        if (!transportSource.equals(prepare.target().nodeRid())
                || !ready.coordinator().equals(prepare.coordinator())
                || !ready.target().equals(prepare.target())
                || !ready.object().equals(prepare.object())
                || ready.senderRole() != ZLinkCanonicalRelocationProtocol.TARGET) {
            return failed(new IllegalArgumentException("canonical relocation ready fence differs"));
        }
        attempt.ready().complete(null);
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> onFailed(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Failed failure) {
        Fence fence = new Fence(failure.id(), failure.targetAttemptGeneration());
        SourceAttempt attempt = inStateLane(() -> sources.get(fence));
        if (attempt == null) {
            return CompletableFuture.completedFuture(null);
        }
        var prepare = attempt.prepare();
        if (!transportSource.equals(prepare.target().nodeRid())
                || !failure.coordinator().equals(prepare.coordinator())
                || !failure.target().equals(prepare.target())
                || !failure.object().equals(prepare.object())
                || failure.senderRole() != ZLinkCanonicalRelocationProtocol.TARGET) {
            return failed(
                    new IllegalArgumentException("canonical relocation failure fence differs"));
        }
        //  Decode the wire failure code back to the typed framework error
        //  kind the target classified, mirroring node/cpp, so the caller
        //  sees the same public classification in every language.
        attempt.ready()
                .completeExceptionally(
                        new ZLinkRelocationHandOff.ExplicitFailure(
                                ZLinkRequestFailureMapping.receivedFailure(
                                        wireFailureKind(failure.failureCode()),
                                        "target rejected canonical relocation: "
                                                + ZLinkRequestFailureMapping.failureName(
                                                        failure.failureCode()),
                                        failure.failureCode(),
                                        java.util.Map.of())));
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> onState(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.State state) {
        Fence fence = new Fence(state.id(), state.targetAttemptGeneration());
        TargetAttempt attempt = inStateLane(() -> targets.get(fence));
        if (attempt == null
                || !attempt.prepare().sourceNodeRid().equals(transportSource)
                || !state.coordinator().equals(attempt.prepare().coordinator())
                || !state.object().equals(attempt.prepare().object())) {
            //  A chunk with a different exact identity is discarded and never
            //  connected to a running assembly (spec 28 §4.3).
            return CompletableFuture.completedFuture(null);
        }
        // The assembler validates this chunk before the transport releases it (spec 28 §4.3).
        attempt.assembler().accept(state.chunkOrdinal(), state.chunkData());
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> onData(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Data data) {
        TargetAttempt attempt =
                requireTarget(
                        new Fence(data.id(), data.targetAttemptGeneration()), transportSource);
        if (!data.coordinator().equals(attempt.prepare().coordinator())
                || !data.object().equals(attempt.prepare().object())) {
            return failed(new IllegalArgumentException("canonical relocation data fence differs"));
        }
        if (attempt.receivedCutover() != null) {
            //  A resent batch after the verified cutover is a late duplicate.
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "Late canonical relay DATA after a verified CUTOVER is a no-op",
                    null);
            return CompletableFuture.completedFuture(null);
        }
        //  The pre-boundary section is staged only after the cutover verifies it,
        //  so a resent whole batch replaces a partially received one (spec 28 §4.4).
        attempt.boundary().append(data);
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> onCutover(
            RoutingId transportSource, ZLinkCanonicalRelocationProtocol.Cutover cutover) {
        Fence fence = new Fence(cutover.id(), cutover.targetAttemptGeneration());
        TargetAttempt attempt = inStateLane(() -> targets.get(fence));
        if (attempt == null) {
            TerminalTarget terminal = inStateLane(() -> terminalTargets.get(fence));
            if (terminal != null
                    && terminal.source().equals(transportSource)
                    && (terminal.encodedCutover() == null
                            || terminal.encodedCutover().equals(cutover))) {
                ZLinkTelemetryOwner.log(
                        telemetryHost,
                        LOGGER,
                        Level.WARNING,
                        () -> "Late or duplicate canonical CUTOVER is a no-op: " + fence.id(),
                        null);
                return CompletableFuture.completedFuture(null);
            }
            return failed(new IllegalStateException("canonical target relocation is unavailable"));
        }
        if (!attempt.prepare().sourceNodeRid().equals(transportSource)) {
            return failed(
                    new IllegalArgumentException("canonical relocation cutover source differs"));
        }
        if (!cutover.coordinator().equals(attempt.prepare().coordinator())
                || !cutover.object().equals(attempt.prepare().object())
                || cutover.senderRole() != ZLinkCanonicalRelocationProtocol.SOURCE) {
            return failed(
                    new IllegalArgumentException("canonical relocation cutover fence differs"));
        }
        CompletableFuture<Void> publication = new CompletableFuture<>();
        PublicationClaim claim =
                attempt.claimPublication(
                        publication,
                        cutover,
                        record -> target.requireReplayable(attempt.prepare().object(), record));
        if (!claim.owner()) {
            ZLinkTelemetryOwner.log(
                    telemetryHost,
                    LOGGER,
                    Level.WARNING,
                    () -> "Late or duplicate canonical CUTOVER is a no-op: " + fence.id(),
                    null);
            return CompletableFuture.completedFuture(null);
        }
        return publishTarget(fence, attempt, claim.verifiedBatch(), publication);
    }

    /**
     * The cutover wait is a Warning threshold only (spec 28 §4.4): it never starts the target CAS
     * or dispatch. From then on the target also reads the Location Store so a confirmed source
     * {@code Preserve} or a lost target lease discards the staging (spec 01 §10).
     */
    private void scheduleCutoverWarning(Fence fence, TargetAttempt attempt) {
        delayScheduler.schedule(
                transferOptions.cutoverWaitTimeout(),
                () -> {
                    if (attempt.publication() != null) {
                        return;
                    }
                    ZLinkTelemetryOwner.log(
                            telemetryHost,
                            LOGGER,
                            Level.WARNING,
                            () ->
                                    "cutover_timeout: relay-ready wait elapsed without a verified"
                                            + " CUTOVER; target CAS and dispatch stay closed: "
                                            + fence.id(),
                            null);
                    ZLinkRuntimeMetrics.increment(
                            ZLinkRuntimeMetrics.Metric.RELOCATION_CUTOVER_TIMEOUT.metricName(),
                            unitTags(attempt.prepare()));
                    watchUnverifiedTarget(fence, attempt);
                });
    }

    private void watchUnverifiedTarget(Fence fence, TargetAttempt attempt) {
        if (attempt.publication() != null) {
            return;
        }
        ZLinkSpotRetireControl.StageRequest request = completedValue(attempt.request());
        var prepared = completedValue(attempt.prepared());
        if (request == null || prepared == null) {
            return;
        }
        observeTarget(prepared, request)
                .whenComplete(
                        (observed, failure) -> {
                            if (failure == null
                                    && (observed == TargetAuthority.SOURCE_PRESERVED
                                            || observed == TargetAuthority.TARGET_LEASE_LOST)) {
                                discardTarget(fence, attempt, new TargetSettlementEnded(observed));
                                return;
                            }
                            delayScheduler.schedule(
                                    STORE_RETRY_DELAY, () -> watchUnverifiedTarget(fence, attempt));
                        });
    }

    private void discardTarget(Fence fence, TargetAttempt attempt, Throwable cause) {
        discardTarget(fence, attempt, cause, null);
    }

    private boolean discardTarget(
            Fence fence, TargetAttempt attempt, Throwable cause, TargetAttempt replacement) {
        CompletableFuture<Void> created = new CompletableFuture<>();
        if (!attempt.claimPublication(created, null, null).owner()) return false;
        if (replacement != null)
            inStateLane(
                    () -> {
                        attempt.replacement = replacement;
                        return null;
                    });
        settleTargetTerminal(fence, attempt, created, failed(cause));
        // End an incomplete payload at the same terminal claim. An accepted restore
        // already running still owns installation and must settle before cleanup.
        var waiting = attempt.waiting;
        if (waiting != null) waiting.completeExceptionally(cause);
        attempt.securedRoutes.completeExceptionally(cause);
        attempt.assembler().assembled().toCompletableFuture().completeExceptionally(cause);
        attempt.terminal()
                .whenComplete(
                        (ignored, cleanupFailure) -> {
                            if (cleanupFailure != null) {
                                Throwable failure = unwrap(cleanupFailure);
                                if (failure != cause) cause.addSuppressed(failure);
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () ->
                                                "Canonical relocation failed-stage cleanup "
                                                        + "could not complete before the FAILED reply: "
                                                        + failure,
                                        null);
                            }
                            attempt.ready().completeExceptionally(cause);
                        });
        return true;
    }

    private CompletionStage<Void> settleTargetTerminal(
            Fence fence,
            TargetAttempt attempt,
            CompletableFuture<Void> publication,
            CompletionStage<ZLinkAggregateRelocationCoordinator.Published> commit) {
        commit.handle(
                        (published, failure) ->
                                failure == null && stopDeadlineReached()
                                        ? discardStagedTarget(
                                                fence, attempt, new CancellationException())
                                        : failure == null
                                                ? publishCommittedTarget(fence, attempt, published)
                                                : abortTarget(fence, attempt, unwrap(failure)))
                .thenCompose(settlement -> settlement)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) publication.complete(null);
                            else publication.completeExceptionally(unwrap(failure));
                        });
        return publication;
    }

    private static void armDiscardDeadline(
            CompletableFuture<?> discard, ZLinkDrainDeadline deadline) {
        if (discard == null || deadline == null || discard.isDone()) return;
        ZLinkExecutionSubmission.orTimeout(
                discard,
                deadline.remainingNanos(),
                TimeUnit.NANOSECONDS,
                CancellationException::new);
    }

    private CompletionStage<ZLinkAggregateRelocationCoordinator.Published> settleDiscard(
            TargetAttempt attempt, TargetAttempt owner) {
        if (owner == null || stopDeadlineReached()) return CompletableFuture.completedFuture(null);
        var prepared = owner.prepared().getNow(null);
        var result = new CompletableFuture<ZLinkAggregateRelocationCoordinator.Published>();
        attempt.discard = result;
        armDiscardDeadline(result, stopDeadline);
        submitUntilSettled(
                owner, prepared, () -> coordinator.abort(prepared, targetStoreSignal), result);
        return result;
    }

    private CompletionStage<Void> abortTarget(Fence fence, TargetAttempt attempt, Throwable cause) {
        if (cause instanceof TargetSettlementEnded) {
            return discardStagedTarget(fence, attempt, cause);
        }
        return attempt.prepared()
                .handle(
                        (prepared, failure) -> {
                            var previous = attempt.predecessor;
                            return prepared == null && previous != null
                                    ? previous
                                    : CompletableFuture.completedFuture(
                                            prepared == null ? null : attempt);
                        })
                .thenCompose(owner -> owner)
                .thenCompose(owner -> settleDiscard(attempt, owner))
                .handle(
                        (published, failure) -> {
                            if (failure == null && published != null) {
                                return publishCommittedTarget(fence, attempt, published);
                            }
                            var error = failure == null ? null : unwrap(failure);
                            if (error instanceof TargetSettlementEnded
                                    || error instanceof CancellationException
                                            && stopDeadlineReached()) {
                                error = null;
                            }
                            return discardStagedTarget(fence, attempt, cause, error);
                        })
                .thenCompose(settlement -> settlement);
    }

    private CompletionStage<Void> discardStagedTarget(
            Fence fence, TargetAttempt attempt, Throwable cause) {
        return discardStagedTarget(fence, attempt, cause, null);
    }

    private CompletionStage<Void> discardStagedTarget(
            Fence fence, TargetAttempt attempt, Throwable cause, Throwable settlementFailure) {
        return attempt.request()
                .handle((request, stageFailure) -> request)
                .thenCompose(
                        request ->
                                request == null
                                        ? CompletableFuture.completedFuture(null)
                                        : target.abort(request))
                .handle(
                        (discarded, discardFailure) -> {
                            if (discardFailure != null) {
                                var error = unwrap(discardFailure);
                                if (settlementFailure != null && settlementFailure != error)
                                    error.addSuppressed(settlementFailure);
                                completeTargetTerminal(fence, attempt, error);
                            } else if (settlementFailure != null) {
                                completeTargetTerminal(fence, attempt, settlementFailure);
                            } else {
                                retainTerminalTarget(fence, attempt, null);
                            }
                            return null;
                        })
                .thenCompose(
                        ignored ->
                                attempt.terminal()
                                        .thenCompose(
                                                terminalIgnored ->
                                                        ZLinkCanonicalRelocationStateMachine
                                                                .<Void>failed(cause)));
    }

    private CompletionStage<Void> publishTarget(
            Fence fence,
            TargetAttempt attempt,
            List<WireRecord> verifiedBatch,
            CompletableFuture<Void> publication) {
        //  Publish the claim before completed prepare/commit stages can run
        //  inline and make the target attempt observable again.
        var commit =
                attempt.request()
                        .thenCompose(
                                request -> {
                                    target.openSubscriptions(request);
                                    CompletionStage<Void> chain =
                                            CompletableFuture.completedFuture(null);
                                    for (WireRecord record : verifiedBatch) {
                                        chain =
                                                chain.thenCompose(
                                                        ignored ->
                                                                target.stageRelayedRecord(
                                                                        request, record));
                                    }
                                    return chain.thenCompose(ignored -> attempt.prepared())
                                            .thenCompose(
                                                    prepared -> {
                                                        var completions =
                                                                target.prepareCompletions(
                                                                        request,
                                                                        verifiedBatch,
                                                                        work ->
                                                                                delayScheduler
                                                                                        .schedule(
                                                                                                STORE_RETRY_DELAY,
                                                                                                work));
                                                        attempt.completions(completions);
                                                        return submitUntilSettled(
                                                                attempt,
                                                                prepared,
                                                                () ->
                                                                        coordinator.commit(
                                                                                prepared,
                                                                                completions
                                                                                        .acceptedRows(),
                                                                                targetStoreSignal,
                                                                                () ->
                                                                                        isTargetAttemptActiveForAdoption(
                                                                                                fence,
                                                                                                attempt)));
                                                    });
                                });

        return settleTargetTerminal(fence, attempt, publication, commit);
    }

    private CompletionStage<Void> publishCommittedTarget(
            Fence fence,
            TargetAttempt attempt,
            ZLinkAggregateRelocationCoordinator.Published published) {
        //  S2 — target owner CAS confirmed.
        attempt.committed(published);
        attempt.committedNanos(System.nanoTime());
        return attempt.request()
                .thenCompose(
                        request ->
                                advanceActivatingAfterCommit(
                                                request, published.request().targetOwner())
                                        .thenCompose(
                                                ignored ->
                                                        target.publish(
                                                                request,
                                                                publishedCompletions(
                                                                        attempt, request,
                                                                        published))))
                .thenApply(
                        ignored -> {
                            //  S3 — application dispatch opened on the target.
                            long committedNanos = attempt.committedNanos();
                            if (committedNanos != 0) {
                                ZLinkRuntimeMetrics.record(
                                        ZLinkRuntimeMetrics.Metric.RELOCATION_TARGET_RESUME
                                                .metricName(),
                                        Duration.ofNanos(System.nanoTime() - committedNanos),
                                        unitTags(attempt.prepare()));
                            }
                            return ignored;
                        })
                .handle(
                        (ignored, failure) -> {
                            CompletionStage<Void> release = CompletableFuture.completedFuture(null);
                            if (failure != null) {
                                var request = attempt.request().toCompletableFuture().getNow(null);
                                if (request != null) {
                                    release =
                                            ZLinkHandlerStages.fromStageSupplier(
                                                    () ->
                                                            target.releaseUnpublishedTarget(
                                                                    request.fence()));
                                }
                            }
                            return release.whenComplete(
                                            (r, cleanupFailure) -> {
                                                if (cleanupFailure != null
                                                        && failure != null
                                                        && unwrap(cleanupFailure)
                                                                != unwrap(failure)) {
                                                    failure.addSuppressed(unwrap(cleanupFailure));
                                                }
                                                retainTerminalTarget(
                                                        fence, attempt, attempt.receivedCutover());
                                            })
                                    .<Void>handle(
                                            (r, cleanupFailure) -> {
                                                if (failure != null) {
                                                    throw failure instanceof CompletionException ce
                                                            ? ce
                                                            : new CompletionException(failure);
                                                }
                                                return null;
                                            });
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<Void> advanceActivatingAfterCommit(
            ZLinkSpotRetireControl.StageRequest request, ZLinkLocationOwnerToken targetOwner) {
        var expected =
                request.participants().stream()
                        .map(
                                participant ->
                                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                                participant.authorityKey(),
                                                participant.objectGeneration(),
                                                participant.sourceAuthorityOwnerGeneration()))
                        .toList();
        var fence = ZLinkAggregateFence.markerlessRelocation(request.fence().aggregateId());
        return retryAfterCommit(
                "activating phase",
                cancellation ->
                        coordinator.advancePublished(expected, fence, "activating", cancellation),
                () ->
                        isPostCommitRetryStopped(
                                this::stopDeadlineReached,
                                target::isTargetClosing,
                                coordinator,
                                targetOwner),
                delayScheduler,
                telemetryHost,
                LOGGER);
    }

    static boolean isPostCommitRetryStopped(
            BooleanSupplier stopDeadlineReached,
            BooleanSupplier targetClosing,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkLocationOwnerToken targetOwner) {
        return stopDeadlineReached.getAsBoolean()
                || targetClosing.getAsBoolean()
                || !coordinator.holdsOwnerLease(targetOwner);
    }

    static <T> CompletionStage<T> retryAfterCommit(
            String step,
            java.util.function.Function<ZLinkStoreCancellation, CompletionStage<T>> operation,
            BooleanSupplier stopped,
            DelayScheduler delayScheduler,
            ZLinkTelemetryOwner.Host telemetryHost,
            Logger logger) {
        return retryAfterCommit(
                step,
                operation,
                stopped,
                delayScheduler,
                telemetryHost,
                logger,
                new AtomicBoolean());
    }

    private static <T> CompletionStage<T> retryAfterCommit(
            String step,
            java.util.function.Function<ZLinkStoreCancellation, CompletionStage<T>> operation,
            BooleanSupplier stopped,
            DelayScheduler delayScheduler,
            ZLinkTelemetryOwner.Host telemetryHost,
            Logger logger,
            AtomicBoolean warned) {
        if (stopped.getAsBoolean()) {
            return failed(new CancellationException("Post-commit relocation " + step + " stopped"));
        }
        ZLinkStoreCancellation cancellation = stopped::getAsBoolean;
        CompletionStage<T> attempt;
        try {
            attempt = operation.apply(cancellation);
        } catch (RuntimeException failure) {
            attempt = CompletableFuture.failedFuture(failure);
        }
        return attempt.handle(
                        (value, failure) -> {
                            if (failure == null) {
                                return stopped.getAsBoolean()
                                        ? ZLinkCanonicalRelocationStateMachine.<T>failed(
                                                new CancellationException(
                                                        "Post-commit relocation "
                                                                + step
                                                                + " stopped"))
                                        : CompletableFuture.completedFuture(value);
                            }
                            Throwable cause = unwrap(failure);
                            if (!isRetryablePostCommitFailure(cause) || stopped.getAsBoolean()) {
                                return ZLinkCanonicalRelocationStateMachine.<T>failed(cause);
                            }
                            if (warned.compareAndSet(false, true)) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        logger,
                                        Level.WARNING,
                                        () ->
                                                "Retrying post-commit relocation "
                                                        + step
                                                        + " after failure",
                                        cause);
                            }
                            CompletableFuture<T> retried = new CompletableFuture<>();
                            try {
                                delayScheduler.schedule(
                                        STORE_RETRY_DELAY,
                                        () -> {
                                            if (stopped.getAsBoolean()) {
                                                retried.completeExceptionally(cause);
                                                return;
                                            }
                                            retryAfterCommit(
                                                            step,
                                                            operation,
                                                            stopped,
                                                            delayScheduler,
                                                            telemetryHost,
                                                            logger,
                                                            warned)
                                                    .whenComplete(
                                                            (retryValue, retryFailure) -> {
                                                                if (retryFailure == null) {
                                                                    retried.complete(retryValue);
                                                                } else {
                                                                    retried.completeExceptionally(
                                                                            retryFailure);
                                                                }
                                                            });
                                        });
                            } catch (RejectedExecutionException rejected) {
                                retried.completeExceptionally(cause);
                            }
                            return retried;
                        })
                .thenCompose(stage -> stage);
    }

    private static boolean isRetryablePostCommitFailure(Throwable cause) {
        if (cause instanceof ZLinkLocationStoreFailure) {
            return true;
        }
        if (cause
                instanceof
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException conflict) {
            return conflict.result() instanceof ZLinkAuthorityConflict rejected
                    && rejected.current() instanceof ZLinkAuthoritySnapshot
                    && rejected.membershipFailure() == null;
        }
        return false;
    }

    /**
     * The reply rows committed with the aggregate batch. A committed result reached without a
     * prepared reply set (an abort that observed the commit) carries no accepted request.
     */
    private ZLinkTargetRelocationReplies publishedCompletions(
            TargetAttempt attempt,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkAggregateRelocationCoordinator.Published published) {
        var completions = attempt.completions();
        if (completions == null) {
            completions =
                    target.prepareCompletions(
                            request,
                            List.of(),
                            work -> delayScheduler.schedule(STORE_RETRY_DELAY, work));
            attempt.completions(completions);
        }
        if (!completions.acceptedRows().isEmpty()) {
            registerReplyRetention(
                    published.fence().aggregateId(), published.request().targetOwner());
        }
        return completions;
    }

    void registerReplyRetention(UUID id, ZLinkLocationOwnerToken writer) {
        inStateLane(() -> replyRetention.put(id, new ReplyRetention(writer, Instant.MIN)));
    }

    CompletionStage<Void> renewReplyRows(Instant storeNow) {
        var due =
                inStateLane(
                        () ->
                                replyRetention.entrySet().stream()
                                        .filter(entry -> !entry.getValue().due().isAfter(storeNow))
                                        .map(entry -> Map.entry(entry.getKey(), entry.getValue()))
                                        .toList());
        CompletionStage<Void> renewal = CompletableFuture.completedFuture(null);
        for (var entry : due) {
            renewal =
                    renewal.thenCompose(
                            ignored -> renewReplyRows(entry.getKey(), entry.getValue(), storeNow));
        }
        return renewal;
    }

    private CompletionStage<Void> renewReplyRows(
            UUID id, ReplyRetention retention, Instant storeNow) {
        if (!coordinator.holdsOwnerLease(retention.writer())) {
            inStateLane(() -> replyRetention.remove(id, retention));
            return CompletableFuture.completedFuture(null);
        }
        return locations
                .readActiveRelocationReplies(id, OPEN)
                .thenCompose(
                        rows -> {
                            if (rows.isEmpty()) {
                                inStateLane(() -> replyRetention.remove(id, retention));
                                return CompletableFuture.completedFuture(null);
                            }
                            CompletionStage<Void> writes = CompletableFuture.completedFuture(null);
                            Instant next = storeNow.plus(ZLinkRelocationReplyRow.ACTIVE_RETENTION);
                            for (var stored : rows) {
                                if (stored.renewAfter().isAfter(storeNow)) {
                                    if (stored.renewAfter().isBefore(next))
                                        next = stored.renewAfter();
                                    continue;
                                }
                                writes =
                                        writes.thenCompose(
                                                ignored ->
                                                        locations
                                                                .updateRelocationReply(
                                                                        stored.row().accepted(),
                                                                        OPEN)
                                                                .thenAccept(updated -> {}));
                                Instant renewed =
                                        storeNow.plus(ZLinkRelocationReplyRow.RENEWAL_THRESHOLD);
                                if (renewed.isBefore(next)) next = renewed;
                            }
                            Instant nextDue = next;
                            return writes.thenRun(
                                    () ->
                                            inStateLane(
                                                    () ->
                                                            replyRetention.replace(
                                                                    id,
                                                                    retention,
                                                                    new ReplyRetention(
                                                                            retention.writer(),
                                                                            nextDue))));
                        });
    }

    private record ReplyRetention(ZLinkLocationOwnerToken writer, Instant due) {}

    private boolean isTargetAttemptActiveForAdoption(Fence fence, TargetAttempt attempt) {
        return inStateLane(
                () ->
                        targets.get(fence) == attempt
                                && !terminalTargets.containsKey(fence)
                                && !attempt.terminal().isDone());
    }

    private void retainTerminalTarget(
            Fence fence,
            TargetAttempt attempt,
            ZLinkCanonicalRelocationProtocol.Cutover committedCutover) {
        var prepare = attempt.prepare();
        TerminalTarget terminal =
                new TerminalTarget(prepare.sourceNodeRid(), prepare, committedCutover);
        TerminalTarget current =
                inStateLane(
                        () -> {
                            TerminalTarget existing = terminalTargets.get(fence);
                            if (existing == null) {
                                terminalTargets.put(fence, terminal);
                            }
                            return existing;
                        });
        if (current == null) {
            retentionScheduler.schedule(
                    Instant.now().plus(transferOptions.messageFollowDuration()),
                    () -> {
                        inStateLane(() -> terminalTargets.remove(fence, terminal));
                        target.messageFollowEnded(fence.id());
                    });
        }
        completeTargetTerminal(fence, attempt, null);
    }

    private void completeTargetTerminal(Fence fence, TargetAttempt attempt, Throwable failure) {
        ZLinkHandlerStages.fromStageSupplier(
                        () -> target.endPrepare(fence.id(), attempt.terminal()))
                .handle(
                        (ignored, cleanupFailure) -> {
                            Throwable cause = failure != null ? failure : cleanupFailure;
                            if (failure != null && cleanupFailure != null) {
                                if (failure != unwrap(cleanupFailure))
                                    failure.addSuppressed(unwrap(cleanupFailure));
                            }
                            return cause;
                        })
                .thenCompose(
                        cause ->
                                stateLane.runAsync(
                                        () -> {
                                            releaseTarget(fence, attempt);
                                            return cause;
                                        }))
                .whenComplete(
                        (cause, completionFailure) -> {
                            Throwable terminalFailure =
                                    completionFailure == null ? cause : completionFailure;
                            if (terminalFailure == null) attempt.terminal().complete(null);
                            else attempt.terminal().completeExceptionally(unwrap(terminalFailure));
                        });
    }

    private CompletionStage<ZLinkAggregateRelocationCoordinator.Published> submitUntilSettled(
            TargetAttempt attempt,
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            Supplier<CompletionStage<ZLinkAggregateRelocationCoordinator.Published>> submit) {
        CompletableFuture<ZLinkAggregateRelocationCoordinator.Published> result =
                new CompletableFuture<>();
        submitUntilSettled(attempt, prepared, submit, result);
        return result;
    }

    /**
     * Target authority settlement resubmits the original CAS with the same RelocationId and
     * expected StoreVersion. A transient or indeterminate result is resubmitted while the target
     * owner lease is valid — no separate timeout and no fixed count. A definitive conflict (after
     * the coordinator's reconciliation), a confirmed source {@code Preserve} fence or a lost target
     * lease discards the staging.
     */
    private void submitUntilSettled(
            TargetAttempt attempt,
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            Supplier<CompletionStage<ZLinkAggregateRelocationCoordinator.Published>> submit,
            CompletableFuture<ZLinkAggregateRelocationCoordinator.Published> result) {
        if (result.isDone()) return;
        CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                stopDeadlineReached()
                                        ? failed(new CancellationException())
                                        : submit.get())
                .whenComplete(
                        (published, failure) -> {
                            if (result.isDone()) return;
                            if (failure == null) {
                                result.complete(published);
                                return;
                            }
                            Throwable cause = unwrap(failure);
                            if (stopDeadlineReached()) {
                                result.completeExceptionally(new CancellationException());
                                return;
                            }
                            if (cause
                                            instanceof
                                            ZLinkAggregateRelocationCoordinator
                                                    .AuthorityConflictException
                                    || cause instanceof ZLinkFrameworkException framework
                                            && (framework.kind()
                                                            == ZLinkFrameworkErrorKind.DATA_LOST
                                                    || framework.kind()
                                                            == ZLinkFrameworkErrorKind
                                                                    .INTERNAL_FAILURE)) {
                                result.completeExceptionally(cause);
                                return;
                            }
                            attempt.request()
                                    .thenCompose(request -> observeTarget(prepared, request))
                                    .whenComplete(
                                            (authority, readFailure) -> {
                                                if (readFailure == null
                                                        && authority != TargetAuthority.SUBMIT) {
                                                    result.completeExceptionally(
                                                            new TargetSettlementEnded(authority));
                                                    return;
                                                }
                                                delayScheduler.schedule(
                                                        STORE_RETRY_DELAY,
                                                        () ->
                                                                submitUntilSettled(
                                                                        attempt, prepared, submit,
                                                                        result));
                                            });
                        });
    }

    /**
     * Reads the authority the target settlement depends on: the primary record against the source
     * fence, then the target owner lease.
     */
    private CompletionStage<TargetAuthority> observeTarget(
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            ZLinkSpotRetireControl.StageRequest request) {
        String key = primary(request.participants()).authorityKey();
        String expected = prepared.expectedStoreVersion(key);
        return locations
                .read(key, targetStoreSignal)
                .thenCompose(
                        read -> {
                            var settled = ownerSettlementOf(read, request);
                            if (settled.isPresent()) {
                                return CompletableFuture.completedFuture(
                                        settled.get().outcome() == Settlement.TARGET_COMMITTED
                                                ? TargetAuthority.SUBMIT
                                                : TargetAuthority.SOURCE_PRESERVED);
                            }
                            if (read instanceof ZLinkAuthoritySnapshot snapshot
                                    && !snapshot.storeVersion().equals(expected)) {
                                return CompletableFuture.completedFuture(
                                        TargetAuthority.SOURCE_PRESERVED);
                            }
                            if (stopDeadlineReached()) {
                                return failed(new CancellationException());
                            }
                            boolean live =
                                    coordinator.holdsOwnerLease(
                                            new ZLinkLocationOwnerToken(
                                                    request.targetOwnerId(),
                                                    request.targetOwnerLeaseGeneration()));
                            return CompletableFuture.completedFuture(
                                    live
                                            ? TargetAuthority.SUBMIT
                                            : TargetAuthority.TARGET_LEASE_LOST);
                        });
    }

    /** Target-side reading of the Location Store authority (spec 01 §10). */
    private enum TargetAuthority {
        /** Submit the original CAS again: no definitive outcome and the target lease is valid. */
        SUBMIT,
        SOURCE_PRESERVED,
        TARGET_LEASE_LOST,
        SUPERSEDED
    }

    private static final class TargetSettlementEnded extends IllegalStateException {
        private TargetSettlementEnded(TargetAuthority authority) {
            super("relocation target staging ends: " + authority);
        }
    }

    private CompletionStage<SourceAttempt> sourcePrepare(
            ZLinkSpotRetireControl.StageRequest request, Instant deadline) {
        ZLinkSpotRetireControl.ParticipantFence primary = primary(request.participants());
        CompletionStage<ZLinkAuthorityReadResult> authority =
                locations.read(primary.authorityKey(), OPEN);
        return authority.thenCompose(
                read -> {
                    if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                            || !snapshot.ownerId().equals(request.sourceOwnerId())
                            || snapshot.ownerLeaseGeneration()
                                    != request.sourceOwnerLeaseGeneration())
                        return failed(
                                new IllegalStateException(
                                        "Source relocation owner fence is stale"));
                    long requestedAttempt = request.fence().aggregateGeneration();
                    var publication =
                            ZLinkAuthorityRelocation.publication(snapshot, requestedAttempt);
                    long previousAttempt =
                            publication != null
                                            && publication
                                                    .aggregateId()
                                                    .equals(request.fence().aggregateId())
                                    ? publication.targetAttemptGeneration()
                                    : 0;
                    if (!ZLinkAuthorityRelocation.acceptsTargetAttempt(
                            previousAttempt, requestedAttempt)) {
                        return failed(
                                ZLinkRequestFailureMapping.receivedFailure(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "relocation target attempt does not follow authority state",
                                        FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                                        Map.of()));
                    }
                    var payload = request.payload();
                    var aggregateFence =
                            ZLinkAggregateFence.markerlessRelocation(request.fence().aggregateId());
                    return coordinator
                            .captureSource(
                                    request.participants().stream()
                                            .map(
                                                    participant ->
                                                            new ZLinkAggregateRelocationCoordinator
                                                                    .ExpectedParticipant(
                                                                    participant.authorityKey(),
                                                                    participant.objectGeneration(),
                                                                    participant
                                                                            .sourceAuthorityOwnerGeneration()))
                                            .toList(),
                                    primary.authorityKey(),
                                    snapshot,
                                    aggregateFence,
                                    payload.applicationVersion(),
                                    OPEN)
                            .thenApply(
                                    captured ->
                                            sourceAttempt(
                                                    request, deadline, primary, payload, captured));
                });
    }

    private SourceAttempt sourceAttempt(
            ZLinkSpotRetireControl.StageRequest request,
            Instant deadline,
            ZLinkSpotRetireControl.ParticipantFence primary,
            StreamPayload payload,
            ZLinkAuthorityReadResult captured) {
        if (!(captured instanceof ZLinkAuthoritySnapshot capturedSnapshot)
                || capturedSnapshot.objectGeneration() != primary.objectGeneration()
                || capturedSnapshot.authorityOwnerGeneration()
                        != primary.sourceAuthorityOwnerGeneration()
                || !capturedSnapshot.ownerId().equals(request.sourceOwnerId())
                || capturedSnapshot.ownerLeaseGeneration()
                        != request.sourceOwnerLeaseGeneration()) {
            throw new IllegalStateException("source relocation authority fence is stale");
        }
        long targetAttemptGeneration = request.fence().aggregateGeneration();
        var object = payload.object();
        var prepare =
                new ZLinkCanonicalRelocationProtocol.Prepare(
                        request.fence().aggregateId(),
                        targetAttemptGeneration,
                        new ZLinkCanonicalRelocationProtocol.Coordinator(
                                request.sourceOwnerId(),
                                request.sourceOwnerLeaseGeneration(),
                                request.sourceNodeRid(),
                                request.sourceNodeGeneration(),
                                capturedSnapshot.relocation().coordinatorExpectedStoreVersion()),
                        new ZLinkCanonicalRelocationProtocol.Target(
                                request.targetNodeRid(),
                                request.targetNodeGeneration(),
                                request.targetOwnerId(),
                                request.targetOwnerLeaseGeneration()),
                        ZLinkCanonicalRelocationProtocol.SOURCE,
                        new ZLinkCanonicalRelocationProtocol.ObjectFence(
                                primary.placementKind(),
                                primary.objectId(),
                                object.stableType(),
                                primary.objectGeneration(),
                                object.expectedAuthorityOwnerGeneration()),
                        request.sourceNodeRid(),
                        request.sourceNodeGeneration(),
                        ZLinkRelocationPayloadTransfer.manifest(
                                payload.bytes(),
                                budget.effectiveChunkBytes(
                                        request.advertisedReceiveChunkLimitBytes())),
                        payload.applicationVersion(),
                        deadline.toEpochMilli());
        return new SourceAttempt(request, prepare, capturedSnapshot);
    }

    private CompletionStage<TargetRestore> reconstruct(
            ZLinkCanonicalRelocationProtocol.Prepare prepare, StreamPayload payload) {
        Objects.requireNonNull(payload, "payload");
        // The wire object names the source representative. Binding the sealed inventory
        // verifies that identity against its canonical participants.
        String primaryKey =
                prepare.object().objectKind() == ZLinkPlacementObjectKind.ACTOR
                        ? ZLinkAuthorityKeyCodec.actor(prepare.object().objectId())
                        : ZLinkAuthorityKeyCodec.spot(prepare.object().objectId());
        var fence = ZLinkAggregateFence.markerlessRelocation(prepare.id());
        return coordinator
                .readCapturedAuthority(
                        prepare.id(),
                        primaryKey,
                        new ZLinkLocationOwnerToken(
                                prepare.target().ownerId(),
                                prepare.target().ownerLeaseGeneration()),
                        prepare.target().nodeRid(),
                        prepare.target().nodeGeneration(),
                        OPEN)
                .thenCompose(
                        primary ->
                                coordinator.reconstructTarget(
                                        fence,
                                        primary,
                                        actor -> restoreActor(prepare, payload, actor),
                                        inventory ->
                                                targetProfile(
                                                                prepare,
                                                                payload,
                                                                inventory.stream()
                                                                        .map(
                                                                                ZLinkAggregateRelocationCoordinator
                                                                                                .SealedParticipant
                                                                                        ::authority)
                                                                        .toList())
                                                        .thenApply(
                                                                profile ->
                                                                        new TargetRestore(
                                                                                profile.request(),
                                                                                authorityRequest(
                                                                                        prepare,
                                                                                                payload,
                                                                                        inventory,
                                                                                                profile),
                                                                                primary
                                                                                        .snapshot())),
                                        OPEN));
    }

    private CompletionStage<TargetRestore> restoreActor(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            StreamPayload payload,
            ZLinkAuthorityEntry primary) {
        return targetProfile(prepare, payload, List.of(primary))
                .thenApply(
                        profile -> {
                            var request = profile.request();
                            byte[] authorityPayload =
                                    new ZLinkActorAuthorityPayloadCodec()
                                            .encodeRelocationTarget(
                                                    request.stableType(),
                                                    prepare.object().objectId(),
                                                    request.spotId(),
                                                    profile.actorSpotGeneration(),
                                                    profile.actorSpotKind(),
                                                    request.targetOwnerId(),
                                                    request.targetOwnerLeaseGeneration(),
                                                    request.meshName(),
                                                    request.targetNodeRid(),
                                                    request.targetNodeGeneration());
                            var inventory =
                                    ZLinkAggregateRelocationCoordinator.reconstructActorInventory(
                                            primary,
                                            ZLinkAggregateRelocationCoordinator
                                                    .inventoryAuthorityPayload(primary.snapshot()),
                                            authorityPayload);
                            return new TargetRestore(
                                    request,
                                    authorityRequest(prepare, payload, inventory, profile),
                                    primary.snapshot());
                        });
    }

    private CompletionStage<ZLinkSpotRetireControl.TargetProfile> targetProfile(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            StreamPayload payload,
            List<ZLinkAuthorityEntry> entries) {
        var profile = stageRequest(prepare, payload, entries);
        return target.applyTargetProfile(profile, () -> awaitShellPublication(profile));
    }

    private CompletionStage<Void> awaitShellPublication(
            ZLinkSpotRetireControl.TargetProfile profile) {
        var request = profile.request();
        return locations
                .read(ZLinkAuthorityKeyCodec.spot(request.spotId()), OPEN)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot shell)
                                    || shell.objectGeneration() != profile.actorSpotGeneration()
                                    || shell.allocation().objectKind()
                                            != ZLinkPlacementObjectKind.USER_SPOT
                                    || !shell.ownerId().equals(request.targetOwnerId())
                                    || shell.ownerLeaseGeneration()
                                            != request.targetOwnerLeaseGeneration()
                                    || !shell.allocation().descriptor().rid().equals(localNodeRid)
                                    || shell.allocation().descriptorLifecycleGeneration()
                                            != localNodeGeneration) {
                                return failed(
                                        new IllegalStateException(
                                                "Actor relocation target does not own the PerActor"
                                                        + " Spot shell"));
                            }
                            var committed = ZLinkAuthorityRelocation.publication(shell, 0);
                            if (committed == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            var fence =
                                    new Fence(
                                            committed.aggregateId(),
                                            committed.targetAttemptGeneration());
                            TargetAttempt shellAttempt = inStateLane(() -> targets.get(fence));
                            // Authority commits before the receiving Spot publishes its queue.
                            CompletionStage<Void> publication =
                                    shellAttempt == null ? null : shellAttempt.publication();
                            return publication == null
                                    ? CompletableFuture.completedFuture(null)
                                    : publication;
                        });
    }

    private ZLinkAggregateRelocationCoordinator.Request authorityRequest(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            StreamPayload root,
            List<ZLinkAggregateRelocationCoordinator.SealedParticipant> entries,
            ZLinkSpotRetireControl.TargetProfile profile) {
        ZLinkSpotRetireControl.StageRequest request = profile.request();
        boolean standalone = prepare.object().objectKind() == ZLinkPlacementObjectKind.ACTOR;
        String representative = primary(request.participants()).authorityKey();
        List<ZLinkAggregateRelocationCoordinator.Participant> participants =
                entries.stream()
                        .map(
                                entry -> {
                                    ZLinkAuthoritySnapshot snapshot = entry.authority().snapshot();
                                    return new ZLinkAggregateRelocationCoordinator.Participant(
                                            entry.authority().key(),
                                            snapshot.allocation().objectKind(),
                                            snapshot.objectGeneration(),
                                            snapshot.authorityOwnerGeneration(),
                                            entry.expectedStoreVersion(),
                                            entry.ownerTransition(),
                                            entry.authorityPayload(),
                                            entry.membershipMutation(),
                                            entry.authority().key().equals(representative)
                                                    ? snapshot.storeVersion()
                                                    : entry.expectedStoreVersion());
                                })
                        .toList();
        long actorCount =
                participants.stream()
                        .filter(value -> value.objectKind() == ZLinkPlacementObjectKind.ACTOR)
                        .count();
        ZLinkPlacementCapacityBundle capacity =
                standalone
                        ? ZLinkPlacementCapacityBundle.actor(1)
                        : new ZLinkPlacementCapacityBundle(
                                Math.toIntExact(actorCount),
                                1,
                                Optional.of(
                                        new ZLinkSpotTypeCapacityDelta(
                                                entries.stream()
                                                        .map(
                                                                entry ->
                                                                        entry.authority()
                                                                                .snapshot()
                                                                                .allocation()
                                                                                .objectKind())
                                                        .filter(
                                                                kind ->
                                                                        kind
                                                                                != ZLinkPlacementObjectKind
                                                                                        .ACTOR)
                                                        .findFirst()
                                                        .orElseThrow(),
                                                request.stableType(),
                                                1)));
        return new ZLinkAggregateRelocationCoordinator.Request(
                prepare.id(),
                ZLinkAggregateFence.markerlessRelocation(prepare.id()).aggregateGeneration(),
                prepare.targetAttemptGeneration(),
                participants,
                root,
                new ZLinkMeshNodeDescriptorKey(meshName, localNodeRid),
                localNodeGeneration,
                capacity,
                new ZLinkLocationOwnerToken(
                        request.targetOwnerId(), request.targetOwnerLeaseGeneration()),
                prepare.coordinator().expectedAuthorityStoreVersion());
    }

    private ZLinkSpotRetireControl.TargetProfile stageRequest(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            StreamPayload payload,
            List<ZLinkAuthorityEntry> entries) {
        var envelope = payload.envelope();
        if (envelope.relocationHigh() != prepare.id().getMostSignificantBits()
                || envelope.relocationLow() != prepare.id().getLeastSignificantBits()
                || envelope.object().objectKind() != prepare.object().objectKind()
                || !envelope.object().objectId().equals(prepare.object().objectId())
                || envelope.object().objectGeneration() != prepare.object().objectGeneration()
                || !envelope.object().stableType().equals(prepare.object().stableType())
                || envelope.object().expectedAuthorityOwnerGeneration()
                        != prepare.object().expectedAuthorityOwnerGeneration()
                || envelope.applicationVersion() != prepare.applicationVersion()
                || entries.size() != envelope.applicationStates().size()) {
            throw new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                    "target relocation inventory differs from root"
                            + relocationInventoryDiagnostic(prepare, envelope, entries));
        }
        Map<Long, Boolean> restore = new HashMap<>();
        for (var state : envelope.applicationStates()) {
            restore.put(state.participantId(), state.hasState());
        }
        List<ZLinkSpotRetireControl.ParticipantFence> participants =
                new ArrayList<>(entries.size());
        var spotCodec = new ZLinkServiceAuthorityPayloadCodec();
        String stableType = null;
        String targetSpotId = entrySpotId;
        long actorSpotGeneration = localNodeGeneration;
        int actorSpotKind = 1;
        boolean restorePrimary = false;
        ZLinkAuthoritySnapshot primarySnapshot = null;
        for (int index = 0; index < entries.size(); index++) {
            ZLinkAuthorityEntry entry = entries.get(index);
            ZLinkAuthoritySnapshot snapshot = entry.snapshot();
            boolean hasState = Boolean.TRUE.equals(restore.get(index + 1L));
            if (!snapshot.ownerId().equals(prepare.coordinator().ownerId())
                    || snapshot.ownerLeaseGeneration()
                            != prepare.coordinator().ownerLeaseGeneration()
                    || !snapshot.allocation().descriptor().meshName().equals(meshName)
                    || !snapshot.allocation().descriptor().rid().equals(prepare.sourceNodeRid())
                    || snapshot.allocation().descriptorLifecycleGeneration()
                            != prepare.sourceNodeGeneration()) {
                throw new IllegalStateException("target relocation source authority fence differs");
            }
            int kind = snapshot.allocation().objectKind().value();
            String objectId;
            String objectType;
            if (kind != ZLinkPlacementObjectKind.ACTOR.value()) {
                var decoded =
                        spotCodec
                                .decode(snapshot.payload())
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "Spot authority payload is invalid"));
                objectId = decoded.spotId();
                objectType = decoded.stableType();
                targetSpotId = objectId;
            } else {
                objectId = ZLinkAuthorityKeyCodec.decode(entry.key()).id();
                objectType = snapshot.allocation().stableType();
            }
            participants.add(
                    new ZLinkSpotRetireControl.ParticipantFence(
                            entry.key(),
                            kind,
                            objectId,
                            objectType,
                            hasState,
                            snapshot.objectGeneration(),
                            snapshot.authorityOwnerGeneration()));
            if (kind == prepare.object().objectKind().value()
                    && objectId.equals(prepare.object().objectId())) {
                stableType = objectType;
                restorePrimary = hasState;
                primarySnapshot = snapshot;
                if (kind == ZLinkPlacementObjectKind.ACTOR.value()) {
                    var membership = snapshot.requireActor(objectId);
                    if (membership.currentSpotKind() == 2) {
                        targetSpotId = membership.currentSpotId();
                        actorSpotGeneration = membership.currentSpotGeneration();
                        actorSpotKind = membership.currentSpotKind();
                    }
                }
            }
        }
        validateResolvedPrimary(prepare, participants);
        var coordinatorFence = prepare.coordinator();
        // The recorded coordinator version predates the two source phase CASes.
        var canonical =
                primarySnapshot == null
                        ? null
                        : ZLinkAuthorityRelocation.publication(
                                primarySnapshot, prepare.targetAttemptGeneration());
        boolean coordinatorFenceMatches =
                canonical != null
                        && coordinatorFence
                                .nodeRid()
                                .equals(primarySnapshot.allocation().descriptor().rid())
                        && coordinatorFence.nodeGeneration()
                                == primarySnapshot.allocation().descriptorLifecycleGeneration()
                        && canonical.coordinatorOwnerId().equals(coordinatorFence.ownerId())
                        && canonical.coordinatorLeaseGeneration()
                                == coordinatorFence.ownerLeaseGeneration()
                        && canonical.coordinatorNodeRid().equals(coordinatorFence.nodeRid())
                        && canonical.coordinatorNodeGeneration()
                                == coordinatorFence.nodeGeneration()
                        && canonical
                                .coordinatorExpectedStoreVersion()
                                .equals(coordinatorFence.expectedAuthorityStoreVersion());
        if (!coordinatorFenceMatches) {
            throw new IllegalStateException("relocation coordinator authority version differs");
        }
        var request =
                new ZLinkSpotRetireControl.StageRequest(
                        new ZLinkSpotRetireControl.Fence(
                                prepare.id(), prepare.targetAttemptGeneration()),
                        prepare.sourceNodeRid(),
                        prepare.sourceNodeGeneration(),
                        prepare.coordinator().ownerId(),
                        prepare.coordinator().ownerLeaseGeneration(),
                        prepare.target().nodeRid(),
                        prepare.target().nodeGeneration(),
                        prepare.target().ownerId(),
                        prepare.target().ownerLeaseGeneration(),
                        meshName,
                        targetSpotId,
                        stableType,
                        prepare.object().objectKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT,
                        restorePrimary,
                        payload,
                        participants,
                        envelope.sessionBindings().stream()
                                .map(
                                        binding -> {
                                            if (binding.getParticipantId() <= 0
                                                    || binding.getParticipantId()
                                                            > participants.size())
                                                throw new IllegalArgumentException(
                                                        "Session binding participant is outside"
                                                                + " inventory");
                                            var participant =
                                                    participants.get(
                                                            Math.toIntExact(
                                                                    binding.getParticipantId()
                                                                            - 1));
                                            if (participant.objectKind()
                                                    != ZLinkPlacementObjectKind.ACTOR.value())
                                                throw new IllegalArgumentException(
                                                        "Session binding participant is not an"
                                                                + " Actor");
                                            return new ZLinkSpotRetireControl.SessionRouteFence(
                                                    participant.objectId(),
                                                    participant.objectGeneration(),
                                                    participant.sourceAuthorityOwnerGeneration(),
                                                    prepare.coordinator()
                                                            .expectedAuthorityStoreVersion(),
                                                    RoutingId.from(
                                                            binding.getSessionOwnerNodeRid()
                                                                    .toByteArray()),
                                                    binding.getSessionOwnerNodeGeneration(),
                                                    binding.getSessionOwnerId(),
                                                    binding.getSessionOwnerLeaseGeneration(),
                                                    RoutingId.from(
                                                            binding.getSessionRid().toByteArray()),
                                                    binding.getBindingGeneration());
                                        })
                                .toList());
        return new ZLinkSpotRetireControl.TargetProfile(
                request, actorSpotGeneration, actorSpotKind);
    }

    private static String relocationInventoryDiagnostic(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            ZLinkServiceRelocationEnvelopeCodec.Envelope envelope,
            List<ZLinkAuthorityEntry> entries) {
        StringBuilder value =
                new StringBuilder(" [root={id=")
                        .append(envelope.relocationHigh())
                        .append(':')
                        .append(envelope.relocationLow())
                        .append(",kind=")
                        .append(envelope.object().objectKind().value())
                        .append(",objectId=")
                        .append(envelope.object().objectId())
                        .append(",objectGeneration=")
                        .append(envelope.object().objectGeneration())
                        .append(",authorityOwnerGeneration=")
                        .append(envelope.object().expectedAuthorityOwnerGeneration())
                        .append(",applicationVersion=")
                        .append(envelope.applicationVersion())
                        .append(",states=")
                        .append(envelope.applicationStates().size())
                        .append("},prepare={id=")
                        .append(prepare.id().getMostSignificantBits())
                        .append(':')
                        .append(prepare.id().getLeastSignificantBits())
                        .append(",kind=")
                        .append(prepare.object().objectKind().value())
                        .append(",objectId=")
                        .append(prepare.object().objectId())
                        .append(",stableType=")
                        .append(prepare.object().stableType())
                        .append(",objectGeneration=")
                        .append(prepare.object().objectGeneration())
                        .append(",authorityOwnerGeneration=")
                        .append(prepare.object().expectedAuthorityOwnerGeneration())
                        .append(",applicationVersion=")
                        .append(prepare.applicationVersion())
                        .append("},authorities=[");
        var spotCodec = new ZLinkServiceAuthorityPayloadCodec();
        for (int index = 0; index < entries.size(); index++) {
            if (index != 0) {
                value.append(';');
            }
            var entry = entries.get(index);
            var snapshot = entry.snapshot();
            int kind = snapshot.allocation().objectKind().value();
            String objectId = "<invalid>";
            String stableType = "<invalid>";
            if (kind != ZLinkPlacementObjectKind.ACTOR.value()) {
                var decoded = spotCodec.decode(snapshot.payload());
                if (decoded.isPresent()) {
                    objectId = decoded.get().spotId();
                    stableType = decoded.get().stableType();
                }
            } else if (kind == 1) {
                objectId = ZLinkAuthorityKeyCodec.decode(entry.key()).id();
                stableType = snapshot.allocation().stableType();
            }
            value.append("{index=")
                    .append(index + 1)
                    .append(",keyUtf8Hex=")
                    .append(
                            java.util.HexFormat.of()
                                    .formatHex(entry.key().getBytes(StandardCharsets.UTF_8)))
                    .append(",key=")
                    .append(entry.key())
                    .append(",kind=")
                    .append(kind)
                    .append(",objectId=")
                    .append(objectId)
                    .append(",stableType=")
                    .append(stableType)
                    .append(",objectGeneration=")
                    .append(snapshot.objectGeneration())
                    .append(",authorityOwnerGeneration=")
                    .append(snapshot.authorityOwnerGeneration())
                    .append(",storeVersion=")
                    .append(snapshot.storeVersion())
                    .append('}');
        }
        return value.append("]]").toString();
    }

    private static void validateResolvedPrimary(
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            List<ZLinkSpotRetireControl.ParticipantFence> participants) {
        ZLinkSpotRetireControl.ParticipantFence primary =
                participants.stream()
                        .filter(
                                value ->
                                        value.objectKind() == prepare.object().objectKind().value()
                                                && value.objectId()
                                                        .equals(prepare.object().objectId()))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "relocation primary authority is missing"));
        if (primary.objectGeneration() != prepare.object().objectGeneration()
                || (primary.objectKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT.value()
                        ? !primary.stableType().equals(prepare.object().stableType())
                        : primary.sourceAuthorityOwnerGeneration()
                                != prepare.object().expectedAuthorityOwnerGeneration())) {
            throw new IllegalStateException("relocation primary authority generation differs");
        }
    }

    private void validateTarget(ZLinkCanonicalRelocationProtocol.Target targetFence) {
        if (!targetFence.nodeRid().equals(localNodeRid)
                || targetFence.nodeGeneration() != localNodeGeneration) {
            throw new IllegalArgumentException("canonical relocation target node fence is stale");
        }
    }

    private SourceAttempt requireSource(Fence fence, RoutingId targetRid) {
        SourceAttempt attempt = inStateLane(() -> sources.get(fence));
        if (attempt == null || !attempt.request().targetNodeRid().equals(targetRid)) {
            throw new IllegalStateException("canonical source relocation is unavailable");
        }
        return attempt;
    }

    private TargetAttempt requireTarget(Fence fence, RoutingId sourceRid) {
        TargetAttempt attempt = inStateLane(() -> targets.get(fence));
        if (attempt == null || !attempt.prepare().sourceNodeRid().equals(sourceRid)) {
            throw new IllegalStateException("canonical target relocation is unavailable");
        }
        return attempt;
    }

    private CompletionStage<Void> send(RoutingId targetRid, ServiceWireV1.ServiceRecord command) {
        return node.sendCanonicalRelocationControl(
                targetRid, new CanonicalRelocationPacket(command, null));
    }

    private static ZLinkSpotRetireControl.ParticipantFence primary(
            List<ZLinkSpotRetireControl.ParticipantFence> participants) {
        return participants.get(
                ZLinkAggregatePrepareRequest.representativeIndex(
                        participants, ZLinkSpotRetireControl.ParticipantFence::authorityKey));
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + " must not be blank");
        }
        return value;
    }

    private static void requireTimeout(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) {
            throw new IllegalArgumentException("relocation timeout must be positive");
        }
    }

    /** The PREPARE request owns its deadline and is submitted once (Actor model §8.1). */
    private CompletionStage<Void> awaitReady(
            RoutingId targetNodeRid,
            SourceAttempt attempt,
            Duration timeout,
            CompletableFuture<Void> admission) {
        if (attempt.ready().isDone()) {
            return attempt.ready()
                    .exceptionallyCompose(failure -> failed(readyFailure(unwrap(failure))));
        }
        // Each stage caller owns its request terminal. A duplicate caller's transport
        // timeout must not fail the transaction's shared protocol-ready notification.
        var completion = new CompletableFuture<Void>();
        java.util.function.BiConsumer<Void, Throwable> finish =
                (ignored, failure) -> {
                    if (failure == null) {
                        completion.complete(null);
                        return;
                    }
                    completion.completeExceptionally(readyFailure(unwrap(failure)));
                };
        attempt.ready().whenComplete(finish);
        CompletionStage<ServiceWireV1.ServiceRecord> reply =
                node.requestCanonicalRelocationPrepare(
                        targetNodeRid,
                        ZLinkCanonicalRelocationProtocol.buildPrepare(attempt.prepare())
                                .getRelocationPrepare(),
                        timeout,
                        admission,
                        attempt.prepare().target().nodeGeneration());
        reply.thenCompose(record -> applyRecord(targetNodeRid, record, null, ByteString.EMPTY))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) finish.accept(null, failure);
                        });
        admission
                .thenCompose(ignored -> sendStateChunks(targetNodeRid, attempt))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) finish.accept(null, failure);
                        });
        completion.whenComplete((ignored, failure) -> reply.toCompletableFuture().cancel(false));
        return completion;
    }

    private static Throwable readyFailure(Throwable cause) {
        if (cause instanceof ZLinkRelocationHandOff.ExplicitFailure explicit) {
            Throwable original = explicit.getCause();
            Throwable mapped = readyFailure(original);
            return original == mapped
                    ? explicit
                    : new ZLinkRelocationHandOff.ExplicitFailure(mapped);
        }
        if (cause instanceof ZLinkFrameworkException framework
                && framework.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED) {
            var timeoutFailure = new TimeoutException(framework.getMessage());
            timeoutFailure.initCause(framework);
            return timeoutFailure;
        }
        return cause;
    }

    /**
     * Streams the captured payload as command 52 chunks on the same ordered connection, one
     * submission at a time, each charged against the in-flight payload budget until its transport
     * terminal (spec 28 §4.2, §5.3). The chunks are submitted once with their PREPARE.
     */
    private CompletionStage<Void> sendStateChunks(RoutingId targetNodeRid, SourceAttempt attempt) {
        if (attempt.ready().isDone()) {
            return CompletableFuture.completedFuture(null);
        }
        var prepare = attempt.prepare();
        List<byte[]> chunks =
                ZLinkRelocationPayloadTransfer.chunks(
                        attempt.request().relocationPayload(),
                        budget.effectiveChunkBytes(
                                attempt.request().advertisedReceiveChunkLimitBytes()));
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (int index = 0; index < chunks.size(); index++) {
            byte[] chunk = chunks.get(index);
            long ordinal = index;
            chain =
                    chain.thenCompose(
                            ignored ->
                                    budget.acquire(targetNodeRid, chunk.length)
                                            .thenCompose(
                                                    admitted ->
                                                            send(
                                                                            targetNodeRid,
                                                                            ZLinkCanonicalRelocationProtocol
                                                                                    .buildState(
                                                                                            new ZLinkCanonicalRelocationProtocol
                                                                                                    .State(
                                                                                                    prepare
                                                                                                            .id(),
                                                                                                    prepare
                                                                                                            .targetAttemptGeneration(),
                                                                                                    prepare
                                                                                                            .coordinator(),
                                                                                                    ZLinkCanonicalRelocationProtocol
                                                                                                            .SOURCE,
                                                                                                    prepare
                                                                                                            .object(),
                                                                                                    ordinal,
                                                                                                    chunk)))
                                                                    .whenComplete(
                                                                            (result, failure) ->
                                                                                    budget.release(
                                                                                            targetNodeRid,
                                                                                            chunk.length))));
        }
        return chain;
    }

    private static boolean isConnectionUnavailableFailure(Throwable failure) {
        Set<Throwable> seen =
                java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        ZLinkFrameworkErrorKind frameworkFallback = null;
        Throwable current = failure;
        while (current != null && seen.add(current)) {
            if (current instanceof ZlinkRequestException request) {
                RequestResult result = request.getResult();
                return result == RequestResult.NOT_CONNECTED || result == RequestResult.NOT_FOUND;
            }
            if (current instanceof ZlinkSubmitException submit) {
                SubmitResult result = submit.getResult();
                return result == SubmitResult.NOT_CONNECTED || result == SubmitResult.NOT_FOUND;
            }
            if (current instanceof ZLinkFrameworkException framework && frameworkFallback == null) {
                frameworkFallback = framework.kind();
            }
            current = current.getCause();
        }
        return frameworkFallback == ZLinkFrameworkErrorKind.UNAVAILABLE;
    }

    static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    private static <T> T awaitStateLane(
            ZLinkStateLane stateLane, java.util.function.Supplier<T> work) {
        if (stateLane.isOnLane()) return work.get();
        return stateLane.awaitResult(work);
    }

    private <T> T inStateLane(java.util.function.Supplier<T> work) {
        return awaitStateLane(stateLane, work);
    }

    private static Map<String, String> unitTags(ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        return ZLinkRuntimeMetrics.relocationUnitTags(prepare.object().objectKind().value());
    }

    private record PublicationClaim(
            CompletionStage<Void> publication, boolean owner, List<WireRecord> verifiedBatch) {
        PublicationClaim(CompletionStage<Void> publication, boolean owner) {
            this(publication, owner, List.of());
        }
    }

    record Fence(UUID id, long attempt) {
        static Fence from(ZLinkSpotRetireControl.Fence fence) {
            return new Fence(fence.aggregateId(), fence.aggregateGeneration());
        }
    }

    private record SourceAttempt(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            ZLinkAuthoritySnapshot sourceAuthority,
            CompletableFuture<Void> ready,
            AtomicInteger activeWaiters,
            RelayBatch batch,
            AtomicReference<ServiceWireV1.ServiceRecord> encodedCutover,
            CompletableFuture<Long> cutoverTerminalNanos) {
        SourceAttempt(
                ZLinkSpotRetireControl.StageRequest request,
                ZLinkCanonicalRelocationProtocol.Prepare prepare,
                ZLinkAuthoritySnapshot sourceAuthority) {
            this(
                    request,
                    prepare,
                    sourceAuthority,
                    new CompletableFuture<>(),
                    new AtomicInteger(),
                    new RelayBatch(),
                    new AtomicReference<>(),
                    new CompletableFuture<>());
        }

        String sourceStoreVersion() {
            return sourceAuthority.storeVersion();
        }

        RoutingId targetNodeRid() {
            return request.targetNodeRid();
        }

        ServiceWireV1.ServiceRecord cutover() {
            return encodedCutover.get();
        }

        void cutover(ServiceWireV1.ServiceRecord value) {
            encodedCutover.set(value);
        }
    }

    /**
     * Source-side pre-boundary relay batch: the retransmission copy plus the running record count
     * and CRC-32C the cutover carries (spec 28 §4.4).
     */
    private static final class RelayBatch {
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final List<CanonicalRelocationPacket> records = new ArrayList<>();
        private final CRC32C checksum = new CRC32C();
        private OptionalLong submittedRoute = OptionalLong.empty();

        void observeSubmission(ZLinkInternalMeshNode.PeerRouteObservation route) {
            inStateLane(
                    () -> {
                        captureFirstRoute(route);
                        return null;
                    });
        }

        long submittedRoute() {
            return inStateLane(() -> submittedRoute.orElse(0));
        }

        void resubmitted(long generation) {
            inStateLane(
                    () -> {
                        submittedRoute = OptionalLong.of(generation);
                        return null;
                    });
        }

        private void captureFirstRoute(ZLinkInternalMeshNode.PeerRouteObservation route) {
            if (submittedRoute.isEmpty()) {
                // An attempted boundary with no ready route is distinct from no attempt.
                // Cutover cannot overwrite that pending delivery with its later ready route.
                submittedRoute = OptionalLong.of(route.ready() ? route.selectedGeneration() : 0);
            }
        }

        void append(
                CanonicalRelocationPacket packet,
                ZLinkInternalMeshNode.PeerRouteObservation route) {
            inStateLane(
                    () -> {
                        captureFirstRoute(route);
                        checksum.update(packet.frozenField().asReadOnlyByteBuffer());
                        records.add(packet);
                        return null;
                    });
        }

        long recordCount() {
            return inStateLane(() -> (long) records.size());
        }

        long checksumCrc32c() {
            return inStateLane(checksum::getValue);
        }

        List<CanonicalRelocationPacket> records() {
            return inStateLane(() -> List.copyOf(records));
        }

        private <T> T inStateLane(java.util.function.Supplier<T> work) {
            return awaitStateLane(stateLane, work);
        }
    }

    /** Target-side pre-boundary relay accounting the cutover is checked against (spec 28 §4.4). */
    private static final class RelayBoundary {
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final List<ZLinkCanonicalRelocationProtocol.Data> records = new ArrayList<>();

        void append(ZLinkCanonicalRelocationProtocol.Data data) {
            inStateLane(() -> records.add(data));
        }

        /**
         * Returns the whole pre-boundary batch the cutover describes: the last {@code count}
         * received records whose CRC-32C matches. A partially received section before a resent
         * whole batch is replaced, never merged (spec 28 §4.4).
         */
        Optional<List<WireRecord>> verifiedBatch(long count, long checksumCrc32c) {
            return inStateLane(
                    () -> {
                        if (count < 0 || count > records.size()) {
                            return Optional.<List<WireRecord>>empty();
                        }
                        var batch = records.subList(records.size() - (int) count, records.size());
                        CRC32C checksum = new CRC32C();
                        for (var record : batch) {
                            checksum.update(
                                    record.frozen().receivedHeader().asReadOnlyByteBuffer());
                        }
                        return checksum.getValue() == checksumCrc32c
                                ? Optional.of(
                                        batch.stream()
                                                .map(ZLinkCanonicalRelocationProtocol.Data::frozen)
                                                .toList())
                                : Optional.<List<WireRecord>>empty();
                    });
        }

        private <T> T inStateLane(java.util.function.Supplier<T> work) {
            return awaitStateLane(stateLane, work);
        }
    }

    private record TargetRestore(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkAggregateRelocationCoordinator.Request authority,
            ZLinkAuthoritySnapshot capturedAuthority) {}

    private record TerminalTarget(
            RoutingId source,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            ZLinkCanonicalRelocationProtocol.Cutover encodedCutover) {
        private TerminalTarget {
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(prepare, "prepare");
        }
    }

    @FunctionalInterface
    interface RetentionScheduler {
        void schedule(Instant deadline, Runnable cleanup);
    }

    @FunctionalInterface
    interface DelayScheduler {
        void schedule(Duration delay, Runnable work);
    }

    static final class TargetAttempt {
        private final ZLinkTelemetryOwner.Host telemetryHost;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final ZLinkCanonicalRelocationProtocol.Prepare prepare;
        private final ZLinkRelocationPayloadTransfer.Assembler assembler;
        private Set<String> keys = Set.of();
        private TargetAttempt replacement;
        private volatile CompletableFuture<TargetAttempt> predecessor;
        private volatile CompletableFuture<Void> waiting;
        private volatile CompletableFuture<ZLinkAggregateRelocationCoordinator.Published> discard;

        private Fence fence() {
            return new Fence(prepare.id(), prepare.targetAttemptGeneration());
        }

        private final RelayBoundary boundary = new RelayBoundary();
        // Completes with the request only after endpoint stage installation succeeds.
        // An exceptional completion means that this attempt installed no endpoint stage.
        private final CompletableFuture<ZLinkSpotRetireControl.StageRequest> request =
                new CompletableFuture<>();
        private final CompletableFuture<ZLinkAggregateRelocationCoordinator.Prepared> prepared =
                new CompletableFuture<>();
        private final CompletableFuture<Void> ready = new CompletableFuture<>();
        private final CompletableFuture<Void> terminal = new CompletableFuture<>();
        private final CompletableFuture<Void> securedRoutes = new CompletableFuture<>();
        private CompletionStage<Void> publication;
        private ZLinkAggregateRelocationCoordinator.Published committed;
        private ZLinkTargetRelocationReplies completions;
        private volatile long committedNanos;
        private ZLinkCanonicalRelocationProtocol.Cutover receivedCutover;

        TargetAttempt(
                ZLinkCanonicalRelocationProtocol.Prepare prepare,
                ZLinkTelemetryOwner.Host telemetryHost) {
            this.telemetryHost = telemetryHost;
            this.prepare = prepare;
            this.assembler = new ZLinkRelocationPayloadTransfer.Assembler(prepare.manifest());
        }

        ZLinkCanonicalRelocationProtocol.Prepare prepare() {
            return prepare;
        }

        ZLinkRelocationPayloadTransfer.Assembler assembler() {
            return assembler;
        }

        RelayBoundary boundary() {
            return boundary;
        }

        ZLinkTargetRelocationReplies completions() {
            return inStateLane(() -> completions);
        }

        void completions(ZLinkTargetRelocationReplies value) {
            inStateLane(
                    () -> {
                        completions = value;
                        return null;
                    });
        }

        long committedNanos() {
            return inStateLane(() -> committedNanos);
        }

        void committedNanos(long value) {
            inStateLane(
                    () -> {
                        committedNanos = value;
                        return null;
                    });
        }

        ZLinkCanonicalRelocationProtocol.Cutover receivedCutover() {
            return inStateLane(() -> receivedCutover);
        }

        CompletableFuture<ZLinkSpotRetireControl.StageRequest> request() {
            return request;
        }

        CompletableFuture<Void> ready() {
            return ready;
        }

        CompletableFuture<Void> terminal() {
            return terminal;
        }

        CompletableFuture<ZLinkAggregateRelocationCoordinator.Prepared> prepared() {
            return prepared;
        }

        boolean includesActor(String key, long generation) {
            if (!request.isDone() || request.isCompletedExceptionally()) return false;
            return request.join().participants().stream()
                    .anyMatch(
                            participant ->
                                    participant.authorityKey().equals(key)
                                            && participant.objectGeneration() == generation);
        }

        // A subsequent Join needs the publication result. Drain only waits for release.
        CompletableFuture<Void> joinPublication(ZLinkSpotRetireControl.TargetEndpoint target) {
            return terminal()
                    .thenCompose(
                            ignored -> {
                                var result = publication();
                                return result == null
                                        ? CompletableFuture.completedFuture(null)
                                        : result;
                            })
                    .thenRun(target::checkAdmissionAfterPublication);
        }

        CompletionStage<Void> publication() {
            return inStateLane(() -> publication);
        }

        void completePreparation() {
            inStateLane(
                    () -> {
                        if (publication == null || receivedCutover != null) ready.complete(null);
                        return null;
                    });
        }

        PublicationClaim claimPublication(
                CompletableFuture<Void> created,
                ZLinkCanonicalRelocationProtocol.Cutover cutover,
                Consumer<WireRecord> requireReplayable) {
            return inStateLane(
                    () -> {
                        if (publication != null) {
                            return new PublicationClaim(publication, false);
                        }
                        List<WireRecord> verifiedBatch = List.of();
                        if (cutover != null) {
                            Optional<List<WireRecord>> batch =
                                    boundary.verifiedBatch(
                                            cutover.boundaryRecordCount(),
                                            cutover.boundaryChecksumCrc32c());
                            if (batch.isEmpty()) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.SEVERE,
                                        () ->
                                                "Canonical CUTOVER boundary record count or"
                                                        + " checksum differs from the received relay"
                                                        + " section: "
                                                        + prepare.id(),
                                        null);
                                throw new IllegalStateException(
                                        "canonical relocation cutover boundary differs");
                            }
                            verifiedBatch = batch.get();
                            try {
                                verifiedBatch.forEach(requireReplayable);
                            } catch (RuntimeException unsupported) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.SEVERE,
                                        () ->
                                                "Canonical CUTOVER boundary has a relay record this"
                                                        + " target cannot run: "
                                                        + prepare.id(),
                                        unsupported);
                                throw new IllegalStateException(
                                        "canonical relocation cutover boundary cannot run",
                                        unsupported);
                            }
                            receivedCutover = cutover;
                        }
                        // Verification and staging termination share this attempt owner turn.
                        publication = created;
                        return new PublicationClaim(created, true, verifiedBatch);
                    });
        }

        ZLinkAggregateRelocationCoordinator.Published committed() {
            return inStateLane(() -> committed);
        }

        void committed(ZLinkAggregateRelocationCoordinator.Published value) {
            inStateLane(
                    () -> {
                        committed = value;
                        return null;
                    });
        }

        private <T> T inStateLane(java.util.function.Supplier<T> work) {
            return awaitStateLane(stateLane, work);
        }
    }
}
