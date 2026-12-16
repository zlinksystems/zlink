package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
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
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityRelocation;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkSpotTypeCapacityDelta;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;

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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
                                .map(entry -> entry.getValue().terminal())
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
        var accepted =
                inStateLane(
                        () ->
                                targets.entrySet().stream()
                                        .map(entry -> Map.entry(entry.getKey(), entry.getValue()))
                                        .toList());
        for (var entry : accepted) {
            discardTarget(
                    entry.getKey(),
                    entry.getValue(),
                    new IllegalStateException("relocation target admission is sealed"));
        }
        return CompletableFuture.allOf(
                accepted.stream()
                        .map(entry -> entry.getValue().terminal())
                        .toArray(CompletableFuture[]::new));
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
        Objects.requireNonNull(targetNodeRid, "targetNodeRid");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(deadline, "deadline");
        requireTimeout(timeout);
        if (!targetNodeRid.equals(request.targetNodeRid())) {
            return failed(new IllegalArgumentException("canonical relocation target RID differs"));
        }
        return sourcePrepare(request, deadline)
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
                                    || !java.util.Arrays.equals(
                                            ZLinkCanonicalRelocationProtocol.encodePrepare(
                                                    attempt.prepare()),
                                            ZLinkCanonicalRelocationProtocol.encodePrepare(
                                                    prepare))) {
                                return failed(
                                        new IllegalArgumentException(
                                                "duplicate canonical relocation prepare differs"));
                            }
                            attempt.activeWaiters().incrementAndGet();
                            return awaitReady(targetNodeRid, attempt, timeout)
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
            byte[] frozenRecord,
            Duration timeout) {
        Objects.requireNonNull(frozenRecord, "frozenRecord");
        requireTimeout(timeout);
        SourceAttempt attempt = requireSource(Fence.from(fence), targetNodeRid);
        var prepare = attempt.prepare();
        byte[] encoded =
                ZLinkCanonicalRelocationProtocol.encodeData(
                        new ZLinkCanonicalRelocationProtocol.Data(
                                prepare.id(),
                                prepare.targetAttemptGeneration(),
                                prepare.coordinator(),
                                ZLinkCanonicalRelocationProtocol.SOURCE,
                                prepare.object(),
                                frozenRecord));
        attempt.batch().append(frozenRecord, encoded, node.observePeerRoute(targetNodeRid));
        return send(targetNodeRid, encoded);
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
        byte[] encodedCutover = ZLinkCanonicalRelocationProtocol.encodeCutover(cutover);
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
        Objects.requireNonNull(preserveAt, "preserveAt");
        Fence key = Fence.from(fence);
        SourceAttempt attempt = requireSource(key, targetNodeRid);
        if (openSourceQuiescenceWindows.incrementAndGet() == 1) {
            sourceQuiescenceChanged.run();
        }
        SettleRun run = new SettleRun(preserveAt, onStopDeadline, receipt);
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

        SettleRun(
                Instant restoreDeadline,
                Consumer<ZLinkAuthorityUnsettledAtStopException> onStopDeadline,
                ZLinkActorJoinCanonicalAdapter.SourceLeaveReceipt receipt) {
            this.restoreDeadline = restoreDeadline;
            this.receipt = receipt;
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
        // Host relocation §14 starts Preserve when shutdown seals admission.
        boolean fence =
                shutdownAdmissionSealed.getAsBoolean()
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
        return leaseLive(owner.ownerId(), owner.ownerLeaseGeneration(), run.storeSignal)
                .thenCompose(
                        live -> {
                            if (!live) {
                                return CompletableFuture.completedFuture(
                                        Optional.of(
                                                new AuthoritySettlement(
                                                        Settlement.SOURCE_LEASE_EXPIRED, null)));
                            }
                            if (settlementStopped(run)) return failed(new CancellationException());
                            if (fence && read instanceof ZLinkAuthoritySnapshot current) {
                                var relocation = sourceRelocationOf(current, attempt.request());
                                if (relocation != null && !relocation.hasReached("committed")) {
                                    String expected = sourcePreserveStoreVersion(attempt, current);
                                    if (expected.equals(current.storeVersion())) {
                                        return preserveSource(
                                                key, attempt, expected, current, relocation, run);
                                    }
                                }
                            }
                            return CompletableFuture.completedFuture(Optional.empty());
                        });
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
                            if (written instanceof ZLinkAuthorityStored) {
                                // CAS proves same owner and relocation; no read or lease check.
                                return CompletableFuture.completedFuture(
                                        Optional.of(
                                                new AuthoritySettlement(
                                                        Settlement.SOURCE_PRESERVED, null)));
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
        return leaseLive(snapshot.ownerId(), snapshot.ownerLeaseGeneration(), run.storeSignal)
                .thenApply(
                        live ->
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
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
            return Optional.of(new AuthoritySettlement(Settlement.SOURCE_LEASE_EXPIRED, null));
        }
        var source = primary(request.participants());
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
        byte[] cutover = attempt.cutover();
        if (cutover == null) {
            return CompletableFuture.completedFuture(null);
        }
        RoutingId targetRid = attempt.targetNodeRid();
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (byte[] frame : attempt.batch().encodedFrames()) {
            chain = chain.thenCompose(ignored -> send(targetRid, frame));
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

    public CompletionStage<Void> apply(RoutingId transportSource, int command, byte[] encoded) {
        return apply(transportSource, null, command, encoded).thenApply(ignored -> null);
    }

    @Override
    public CompletionStage<byte[]> apply(
            RoutingId transportSource, Long requestSequence, int command, byte[] encoded) {
        try {
            return switch (command) {
                case ServiceWireConstants.COMMAND_RELOCATION_PREPARE -> {
                    if (target.actorJoin() != null) {
                        yield receiveCanonicalRecord(
                                () ->
                                        claimPrepare(
                                                transportSource,
                                                requestSequence,
                                                encoded,
                                                prepareArrivalTime()));
                    }
                    yield onPrepare(
                            transportSource,
                            ZLinkCanonicalRelocationProtocol.decodePrepare(encoded),
                            requestSequence != null);
                }
                case ServiceWireConstants.COMMAND_RELOCATION_READY ->
                        oneWay(
                                requestSequence,
                                onReady(
                                        transportSource,
                                        ZLinkCanonicalRelocationProtocol.decodeReady(encoded)));
                case ServiceWireConstants.COMMAND_RELOCATION_FAILED ->
                        oneWay(
                                requestSequence,
                                onFailed(
                                        transportSource,
                                        ZLinkCanonicalRelocationProtocol.decodeFailed(encoded)));
                case ServiceWireConstants.COMMAND_RELOCATION_DATA ->
                        oneWay(
                                requestSequence,
                                onData(
                                        transportSource,
                                        ZLinkCanonicalRelocationProtocol.decodeData(encoded)));
                case ServiceWireConstants.COMMAND_RELOCATION_CUTOVER ->
                        oneWay(
                                requestSequence,
                                onCutover(
                                        transportSource,
                                        ZLinkCanonicalRelocationProtocol.decodeCutover(encoded)));
                case ServiceWireConstants.COMMAND_RELOCATION_STATE ->
                        oneWay(
                                requestSequence,
                                onState(
                                        transportSource,
                                        ZLinkCanonicalRelocationProtocol.decodeState(encoded)));
                default ->
                        failed(
                                new IllegalArgumentException(
                                        "unsupported canonical relocation command"));
            };
        } catch (RuntimeException failure) {
            return failed(failure);
        }
    }

    private static CompletionStage<byte[]> oneWay(
            Long requestSequence, CompletionStage<Void> operation) {
        if (requestSequence != null) {
            return failed(
                    new IllegalArgumentException(
                            "only canonical relocation prepare is request/reply"));
        }
        return operation.thenApply(ignored -> null);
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
    public CompletionStage<byte[]> claimPrepare(
            RoutingId transportSource, Long requestSequence, byte[] encoded, Instant arrivedAt) {
        if (arrivedAt == null) {
            return apply(
                    transportSource,
                    requestSequence,
                    ServiceWireConstants.COMMAND_RELOCATION_PREPARE,
                    encoded);
        }
        var prepare = ZLinkCanonicalRelocationProtocol.decodePrepare(encoded);
        validatePrepareSource(transportSource, prepare);
        var fence = new Fence(prepare.id(), prepare.targetAttemptGeneration());
        var selection = stateLane.runAsync(() -> selectPrepare(fence, prepare, arrivedAt));
        return selection.thenComposeAsync(
                selected ->
                        continuePrepare(
                                transportSource, prepare, requestSequence != null, fence, selected),
                ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private CompletionStage<byte[]> onPrepare(
            RoutingId transportSource,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            boolean request) {
        validatePrepareSource(transportSource, prepare);
        Fence fence = new Fence(prepare.id(), prepare.targetAttemptGeneration());
        var selection = inStateLane(() -> selectPrepare(fence, prepare, null));
        return continuePrepare(transportSource, prepare, request, fence, selection);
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
        if (shutdownAdmissionSealed.getAsBoolean()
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

    private CompletionStage<byte[]> continuePrepare(
            RoutingId transportSource,
            ZLinkCanonicalRelocationProtocol.Prepare prepare,
            boolean request,
            Fence fence,
            PrepareSelection selection) {
        Object current = selection.current();
        TargetAttempt created = selection.created();
        if (current instanceof TerminalTarget terminal) {
            if (terminal.source().equals(transportSource)
                    && java.util.Arrays.equals(
                            terminal.encodedPrepare(),
                            ZLinkCanonicalRelocationProtocol.encodePrepare(prepare))) {
                ZLinkTelemetryOwner.log(
                        telemetryHost,
                        LOGGER,
                        Level.WARNING,
                        () -> "Late or duplicate canonical PREPARE is a no-op: " + fence.id(),
                        null);
                return request
                        ? CompletableFuture.completedFuture(encodeReady(prepare))
                        : CompletableFuture.completedFuture(null);
            }
            return CompletableFuture.completedFuture(
                    prepareMismatchReply(
                            ZLinkCanonicalRelocationProtocol.decodePrepare(
                                    terminal.encodedPrepare()),
                            prepare));
        }
        if (current == created) {
            ZLinkFrameworkException rejected =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            "canonical relocation target is shutting down");
            created.ready().completeExceptionally(rejected);
            created.request().completeExceptionally(rejected);
            created.prepared().completeExceptionally(rejected);
            return request
                    ? replyReady(fence, created)
                    : publishFailure(fence, created, transportSource, rejected, true)
                            .thenApply(ignored -> null);
        }
        TargetAttempt attempt = current == null ? created : (TargetAttempt) current;
        if (!java.util.Arrays.equals(
                ZLinkCanonicalRelocationProtocol.encodePrepare(attempt.prepare()),
                ZLinkCanonicalRelocationProtocol.encodePrepare(prepare))) {
            return CompletableFuture.completedFuture(
                    prepareMismatchReply(attempt.prepare(), prepare));
        }
        if (current != null) {
            if (request) {
                return replyReady(fence, attempt);
            }
            submitReady(fence, attempt, transportSource);
            return CompletableFuture.completedFuture(null);
        }

        if (!request) {
            attempt.ready()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    publishFailure(
                                                    fence,
                                                    attempt,
                                                    transportSource,
                                                    unwrap(failure),
                                                    true)
                                            .exceptionally(
                                                    publicationFailure -> {
                                                        ZLinkTelemetryOwner.log(
                                                                telemetryHost,
                                                                LOGGER,
                                                                Level.WARNING,
                                                                () ->
                                                                        "Canonical relocation"
                                                                                + " failure reply could"
                                                                                + " not be sent: "
                                                                                + unwrap(
                                                                                        publicationFailure),
                                                                null);
                                                        return null;
                                                    });
                                }
                            });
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
                                attempt.ready().complete(null);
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
                                if (request) {
                                    publishFailure(fence, attempt, transportSource, cause, false)
                                            .whenComplete(
                                                    (cleanup, cleanupFailure) -> {
                                                        attempt.ready()
                                                                .completeExceptionally(cause);
                                                    });
                                } else {
                                    discardTarget(fence, attempt, cause);
                                }
                            }
                        });
        // PREPARE is only the ordered registration point.  It must return
        // before relay-ready so command 52 chunks can follow on this same
        // connection; READY or FAILED is published asynchronously after the
        // target finishes assembly and restore.
        if (request) {
            return replyReady(fence, attempt);
        }
        submitReady(fence, attempt, transportSource);
        return CompletableFuture.completedFuture(null);
    }

    private void submitReady(Fence fence, TargetAttempt attempt, RoutingId source) {
        publishReady(fence, attempt, source)
                .exceptionally(
                        failure -> {
                            ZLinkTelemetryOwner.log(
                                    telemetryHost,
                                    LOGGER,
                                    Level.WARNING,
                                    () ->
                                            "Canonical relocation READY publication failed: "
                                                    + unwrap(failure),
                                    null);
                            return null;
                        });
    }

    private void reportTargetPreparationFailure(
            TargetAttempt attempt, String stage, Throwable failure) {
        ZLinkDispatchErrorReporter reporter = dispatchErrors;
        if (reporter == null || !reporter.errorsEnabled()) {
            return;
        }
        var prepare = attempt.prepare();
        var object = prepare.object();
        String relocationIdentity = prepare.id() + "/attempt/" + prepare.targetAttemptGeneration();
        boolean spot = object.kind() != ZLinkPlacementObjectKind.ACTOR.value();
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
        CompletableFuture<Void> securedRoutes = new CompletableFuture<>();
        attempt.ready()
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                securedRoutes.completeExceptionally(failure);
                            }
                        });
        return withTargetPreparationStage(
                        claimed
                                ? awaitTargetAssembly(attempt, securedRoutes)
                                : attempt.assembler().assembled(),
                        "assembly")
                .thenCompose(
                        payload ->
                                withTargetPreparationStage(
                                        reconstruct(prepare, payload), "reconstruct"))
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
                                                attempt.prepared().complete(prepared);
                                                if (stopDeadlineReached()) {
                                                    throw new CompletionException(
                                                            new CancellationException());
                                                }
                                            });
                        });
    }

    private CompletionStage<byte[]> awaitTargetAssembly(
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
        Duration remaining = Duration.between(Instant.now(), deadline);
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

    CompletionStage<Void> publishReady(Fence fence, TargetAttempt attempt, RoutingId source) {
        CompletableFuture<Void> created = new CompletableFuture<>();
        PublicationClaim claim = attempt.claimReadyPublication(created);
        if (!claim.owner()) {
            return claim.publication();
        }
        CompletableFuture<Void> publication = created;
        publication.whenComplete(
                (ignored, failure) -> {
                    if (failure != null && !attempt.relayReadyAccepted()) {
                        // READY is a one-way submission. Its transport or source-side
                        // conflict failure leaves the prepared target intact so an
                        // exact PREPARE can submit READY again with the same fence.
                        attempt.clearReadyPublication(publication);
                    }
                });
        //  The placeholder is visible before an already-completed ready
        //  stage may run this chain's synchronous prefix and reenter here.
        attempt.ready()
                .thenCompose(ignored -> sendReady(source, attempt.prepare()))
                .thenRun(() -> acceptRelayReady(fence, attempt))
                .exceptionallyCompose(failure -> failed(unwrap(failure)))
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                publication.complete(null);
                            } else {
                                publication.completeExceptionally(failure);
                            }
                        });
        return publication;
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

    private static void scheduleAfter(Duration delay, Runnable work) {
        ZLinkExecutionSubmission.delayedExecutor(
                        TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS)
                .execute(work);
    }

    private CompletionStage<Void> sendReady(
            RoutingId source, ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        return send(source, encodeReady(prepare));
    }

    private static byte[] encodeReady(ZLinkCanonicalRelocationProtocol.Prepare prepare) {
        return ZLinkCanonicalRelocationProtocol.encodeReady(
                new ZLinkCanonicalRelocationProtocol.Ready(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        prepare.target(),
                        prepare.object(),
                        ZLinkCanonicalRelocationProtocol.TARGET));
    }

    private CompletionStage<byte[]> replyReady(Fence fence, TargetAttempt attempt) {
        return attempt.ready()
                .handle(
                        (ignored, failure) -> {
                            if (failure != null) {
                                return encodeFailed(attempt.prepare(), failure);
                            }
                            acceptRelayReady(fence, attempt);
                            return encodeReady(attempt.prepare());
                        });
    }

    private static byte[] prepareMismatchReply(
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

    private static byte[] encodeFailed(
            ZLinkCanonicalRelocationProtocol.Prepare prepare, Throwable failure) {
        return ZLinkCanonicalRelocationProtocol.encodeFailed(
                new ZLinkCanonicalRelocationProtocol.Failed(
                        prepare.id(),
                        prepare.targetAttemptGeneration(),
                        prepare.coordinator(),
                        prepare.target(),
                        prepare.object(),
                        ZLinkCanonicalRelocationProtocol.TARGET,
                        wireFailureCode(unwrap(failure))));
    }

    private void acceptRelayReady(Fence fence, TargetAttempt attempt) {
        attempt.relayReadyAccepted(true);
        scheduleCutoverWarning(fence, attempt);
    }

    private CompletionStage<Void> publishFailure(
            Fence fence,
            TargetAttempt attempt,
            RoutingId source,
            Throwable failure,
            boolean sendFailure) {
        discardTarget(fence, attempt, failure);
        return attempt.terminal()
                .handle(
                        (ignored, cleanupFailure) -> {
                            if (cleanupFailure != null) {
                                Throwable cause = unwrap(cleanupFailure);
                                failure.addSuppressed(cause);
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () ->
                                                "Canonical relocation failed-stage cleanup could"
                                                        + " not complete; sending FAILED reply: "
                                                        + cause,
                                        null);
                                return cause;
                            }
                            return null;
                        })
                .thenCompose(
                        discardFailure ->
                                (sendFailure
                                                ? send(
                                                        source,
                                                        encodeFailed(attempt.prepare(), failure))
                                                : CompletableFuture.<Void>completedFuture(null))
                                        .thenCompose(
                                                ignored ->
                                                        discardFailure == null
                                                                ? CompletableFuture.completedFuture(
                                                                        null)
                                                                : CompletableFuture.failedFuture(
                                                                        discardFailure)));
    }

    /** Uses the same failure-code mapping as other Framework replies. */
    static long wireFailureCode(Throwable cause) {
        ZLinkFrameworkErrorKind kind =
                cause instanceof ZLinkAggregateRelocationCoordinator.RelocationDataLostException
                        ? ZLinkFrameworkErrorKind.DATA_LOST
                        : cause instanceof ZLinkFrameworkException framework
                                ? framework.kind()
                                : ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
        return ZLinkRequestFailureMapping.outgoingCode(
                kind, ZLinkRequestFailureMapping.causeCode(cause));
    }

    static ZLinkFrameworkErrorKind wireFailureKind(long failureCode) {
        ZLinkFrameworkErrorKind kind = ZLinkRequestFailureMapping.incoming((int) failureCode);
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
                        ZLinkRequestFailureMapping.receivedFailure(
                                wireFailureKind(failure.failureCode()),
                                "target rejected canonical relocation: " + failure.failureCode(),
                                (int) failure.failureCode(),
                                java.util.Map.of()));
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
        //  The assembler copies the chunk before this turn returns, so the
        //  transport buffer never outlives the call (spec 28 §4.3).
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
        attempt.boundary().append(data.frozenRecord());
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
                            || java.util.Arrays.equals(
                                    terminal.encodedCutover(),
                                    ZLinkCanonicalRelocationProtocol.encodeCutover(cutover)))) {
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
        PublicationClaim claim = attempt.claimPublication(publication, cutover);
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
        CompletableFuture<Void> created = new CompletableFuture<>();
        if (!attempt.claimPublication(created, null).owner()) {
            return;
        }
        settleTargetTerminal(fence, attempt, created, failed(cause));
        // End an incomplete payload at the same terminal claim. An accepted restore
        // already running still owns installation and must settle before cleanup.
        attempt.assembler().assembled().toCompletableFuture().completeExceptionally(cause);
        attempt.ready().completeExceptionally(cause);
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

    private CompletionStage<Void> abortTarget(Fence fence, TargetAttempt attempt, Throwable cause) {
        if (cause instanceof TargetSettlementEnded) {
            return discardStagedTarget(fence, attempt, cause);
        }
        return attempt.prepared()
                .handle((prepared, prepareFailure) -> prepared)
                .thenCompose(
                        prepared ->
                                prepared == null
                                        ? CompletableFuture
                                                .<ZLinkAggregateRelocationCoordinator.Published>
                                                        completedFuture(null)
                                        : stopDeadlineReached()
                                                ? CompletableFuture.completedFuture(null)
                                                : submitUntilSettled(
                                                        attempt,
                                                        prepared,
                                                        () ->
                                                                coordinator.abort(
                                                                        prepared,
                                                                        targetStoreSignal)))
                .handle(
                        (published, failure) -> {
                            if (failure == null && published != null) {
                                return publishCommittedTarget(fence, attempt, published);
                            }
                            if (failure == null
                                    || unwrap(failure) instanceof TargetSettlementEnded) {
                                return discardStagedTarget(fence, attempt, cause);
                            }
                            completeTargetTerminal(fence, attempt, unwrap(failure));
                            return ZLinkCanonicalRelocationStateMachine.<Void>failed(cause);
                        })
                .thenCompose(settlement -> settlement);
    }

    private CompletionStage<Void> discardStagedTarget(
            Fence fence, TargetAttempt attempt, Throwable cause) {
        return attempt.request()
                .handle((request, stageFailure) -> request)
                .thenCompose(
                        request ->
                                request == null
                                        ? CompletableFuture.completedFuture(null)
                                        : target.abort(request))
                .handle(
                        (discarded, discardFailure) -> {
                            if (discardFailure == null) {
                                retainTerminalTarget(fence, attempt);
                            } else {
                                completeTargetTerminal(fence, attempt, unwrap(discardFailure));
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
            List<byte[]> verifiedBatch,
            CompletableFuture<Void> publication) {
        //  Publish the claim before completed prepare/commit stages can run
        //  inline and make the target attempt observable again.
        var commit =
                attempt.request()
                        .thenCompose(
                                request -> {
                                    CompletionStage<Void> chain =
                                            CompletableFuture.completedFuture(null);
                                    for (byte[] record : verifiedBatch) {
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
                                                                                targetStoreSignal));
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
                                coordinator
                                        .advancePublished(
                                                request.participants().stream()
                                                        .map(
                                                                participant ->
                                                                        new ZLinkAggregateRelocationCoordinator
                                                                                .ExpectedParticipant(
                                                                                participant
                                                                                        .authorityKey(),
                                                                                participant
                                                                                        .objectGeneration(),
                                                                                participant
                                                                                        .sourceAuthorityOwnerGeneration()))
                                                        .toList(),
                                                ZLinkAggregateFence.markerlessRelocation(
                                                        request.fence().aggregateId()),
                                                "activating",
                                                targetStoreSignal)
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
                .whenComplete((ignored, failure) -> retainTerminalTarget(fence, attempt));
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
        if (!coordinator.isTargetLeaseValid(retention.writer())) {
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

    private void retainTerminalTarget(Fence fence, TargetAttempt attempt) {
        var prepare = attempt.prepare();
        TerminalTarget terminal =
                new TerminalTarget(
                        prepare.sourceNodeRid(),
                        ZLinkCanonicalRelocationProtocol.encodePrepare(prepare),
                        attempt.receivedCutover());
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
                    () -> inStateLane(() -> terminalTargets.remove(fence, terminal)));
        }
        completeTargetTerminal(fence, attempt, null);
    }

    private void completeTargetTerminal(Fence fence, TargetAttempt attempt, Throwable failure) {
        target.endPrepare(fence.id(), attempt.terminal())
                .handle(
                        (ignored, cleanupFailure) -> {
                            Throwable cause = failure != null ? failure : cleanupFailure;
                            if (failure != null && cleanupFailure != null) {
                                failure.addSuppressed(unwrap(cleanupFailure));
                            }
                            return cause;
                        })
                .thenCompose(
                        cause ->
                                stateLane.runAsync(
                                        () -> {
                                            targets.remove(fence, attempt);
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
        CompletableFuture.completedFuture(null)
                .thenCompose(
                        ignored ->
                                stopDeadlineReached()
                                        ? failed(new CancellationException())
                                        : submit.get())
                .whenComplete(
                        (published, failure) -> {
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
                            return leaseLive(
                                            request.targetOwnerId(),
                                            request.targetOwnerLeaseGeneration())
                                    .thenApply(
                                            live -> {
                                                if (stopDeadlineReached()) {
                                                    throw new CancellationException();
                                                }
                                                return live
                                                        ? TargetAuthority.SUBMIT
                                                        : TargetAuthority.TARGET_LEASE_LOST;
                                            });
                        });
    }

    private CompletionStage<Boolean> leaseLive(String ownerId, long leaseGeneration) {
        return leaseLive(ownerId, leaseGeneration, OPEN);
    }

    private CompletionStage<Boolean> leaseLive(
            String ownerId, long leaseGeneration, ZLinkStoreCancellation cancellation) {
        return locations
                .readOwnerLease(ownerId, cancellation)
                .thenApply(
                        read ->
                                read instanceof ZLinkOwnerLeaseFound found
                                        && found.token().leaseGeneration() == leaseGeneration
                                        && found.leaseExpiresAt().isAfter(found.storeNow()));
    }

    /** Target-side reading of the Location Store authority (spec 01 §10). */
    private enum TargetAuthority {
        /** Submit the original CAS again: no definitive outcome and the target lease is valid. */
        SUBMIT,
        SOURCE_PRESERVED,
        TARGET_LEASE_LOST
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
        return authority
                .thenCompose(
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
                                    ZLinkAuthorityRelocation.publication(
                                            snapshot, requestedAttempt);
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
                                                "relocation target attempt does not follow"
                                                        + " authority state",
                                                (int)
                                                        ServiceWireConstants
                                                                .FRAMEWORK_ERROR_ACTOR_LOCATION_STALE,
                                                Map.of()));
                            }
                            var envelope =
                                    ZLinkServiceRelocationEnvelopeCodec.decode(
                                            request.relocationPayload());
                            var aggregateFence =
                                    ZLinkAggregateFence.markerlessRelocation(
                                            request.fence().aggregateId());
                            return coordinator.captureSource(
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
                                    aggregateFence,
                                    envelope.applicationVersion(),
                                    OPEN);
                        })
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.objectGeneration() != primary.objectGeneration()
                                    || snapshot.authorityOwnerGeneration()
                                            != primary.sourceAuthorityOwnerGeneration()
                                    || !snapshot.ownerId().equals(request.sourceOwnerId())
                                    || snapshot.ownerLeaseGeneration()
                                            != request.sourceOwnerLeaseGeneration()) {
                                throw new IllegalStateException(
                                        "source relocation authority fence is stale");
                            }
                            byte[] payload = request.relocationPayload();
                            var envelope = ZLinkServiceRelocationEnvelopeCodec.decode(payload);
                            long targetAttemptGeneration = request.fence().aggregateGeneration();
                            var prepare =
                                    new ZLinkCanonicalRelocationProtocol.Prepare(
                                            request.fence().aggregateId(),
                                            targetAttemptGeneration,
                                            new ZLinkCanonicalRelocationProtocol.Coordinator(
                                                    request.sourceOwnerId(),
                                                    request.sourceOwnerLeaseGeneration(),
                                                    request.sourceNodeRid(),
                                                    request.sourceNodeGeneration(),
                                                    snapshot.relocation()
                                                            .coordinatorExpectedStoreVersion()),
                                            new ZLinkCanonicalRelocationProtocol.Target(
                                                    request.targetNodeRid(),
                                                    request.targetNodeGeneration(),
                                                    request.targetOwnerId(),
                                                    request.targetOwnerLeaseGeneration()),
                                            ZLinkCanonicalRelocationProtocol.SOURCE,
                                            new ZLinkCanonicalRelocationProtocol.ObjectFence(
                                                    primary.objectKind(),
                                                    primary.objectId(),
                                                    envelope.object().stableType(),
                                                    primary.objectGeneration(),
                                                    envelope.object()
                                                            .expectedAuthorityOwnerGeneration()),
                                            request.sourceNodeRid(),
                                            request.sourceNodeGeneration(),
                                            ZLinkRelocationPayloadTransfer.manifest(
                                                    payload,
                                                    budget.effectiveChunkBytes(
                                                            request
                                                                    .advertisedReceiveChunkLimitBytes())),
                                            envelope.applicationVersion(),
                                            deadline.toEpochMilli());
                            return new SourceAttempt(request, prepare, snapshot);
                        });
    }

    private CompletionStage<TargetRestore> reconstruct(
            ZLinkCanonicalRelocationProtocol.Prepare prepare, byte[] payload) {
        Objects.requireNonNull(payload, "payload");
        // The wire object names the source representative. Binding the sealed inventory
        // verifies that identity against its canonical participants.
        String primaryKey =
                prepare.object().kind() == ZLinkPlacementObjectKind.ACTOR.value()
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
            byte[] payload,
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
            byte[] payload,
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
            byte[] root,
            List<ZLinkAggregateRelocationCoordinator.SealedParticipant> entries,
            ZLinkSpotRetireControl.TargetProfile profile) {
        ZLinkSpotRetireControl.StageRequest request = profile.request();
        boolean standalone = prepare.object().kind() == ZLinkPlacementObjectKind.ACTOR.value();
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
            byte[] rootBytes,
            List<ZLinkAuthorityEntry> entries) {
        var envelope = ZLinkServiceRelocationEnvelopeCodec.decode(rootBytes);
        if (envelope.relocationHigh() != prepare.id().getMostSignificantBits()
                || envelope.relocationLow() != prepare.id().getLeastSignificantBits()
                || envelope.object().kind() != prepare.object().kind()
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
            if (kind == prepare.object().kind() && objectId.equals(prepare.object().objectId())) {
                stableType = objectType;
                restorePrimary = hasState;
                primarySnapshot = snapshot;
                if (kind == ZLinkPlacementObjectKind.ACTOR.value()) {
                    var actor = new ZLinkActorAuthorityPayloadCodec().decode(snapshot.payload());
                    if (actor.isPresent() && actor.orElseThrow().currentSpotKind() == 2) {
                        var membership = actor.orElseThrow();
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
                        prepare.object().kind() == ZLinkPlacementObjectKind.INSTANCE_SPOT.value(),
                        restorePrimary,
                        rootBytes,
                        participants,
                        envelope.sessionBindings().stream()
                                .map(
                                        binding -> {
                                            if (binding.participantId() <= 0
                                                    || binding.participantId()
                                                            > participants.size())
                                                throw new IllegalArgumentException(
                                                        "Session binding participant is outside"
                                                                + " inventory");
                                            var participant =
                                                    participants.get(
                                                            Math.toIntExact(
                                                                    binding.participantId() - 1));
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
                                                    RoutingId.from(binding.sessionOwnerNodeRid()),
                                                    binding.sessionOwnerNodeGeneration(),
                                                    binding.sessionOwnerId(),
                                                    binding.sessionOwnerLeaseGeneration(),
                                                    RoutingId.from(binding.sessionRid()),
                                                    binding.bindingGeneration());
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
                        .append(envelope.object().kind())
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
                        .append(prepare.object().kind())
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
                                        value.objectKind() == prepare.object().kind()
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

    private CompletionStage<Void> send(RoutingId targetRid, byte[] command) {
        return node.sendCanonicalRelocationControl(targetRid, command);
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
            RoutingId targetNodeRid, SourceAttempt attempt, Duration timeout) {
        if (attempt.ready().isDone()) return attempt.ready();
        // Each stage caller owns its request terminal. A duplicate caller's transport
        // timeout must not fail the transaction's shared protocol-ready notification.
        var completion = new CompletableFuture<Void>();
        java.util.function.BiConsumer<Void, Throwable> finish =
                (ignored, failure) -> {
                    if (failure == null) {
                        completion.complete(null);
                        return;
                    }
                    Throwable cause = unwrap(failure);
                    // The host relocation owner consumes TimeoutException as DeadlineExceeded.
                    if (cause instanceof ZLinkFrameworkException framework
                            && framework.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED) {
                        var timeoutFailure = new TimeoutException(framework.getMessage());
                        timeoutFailure.initCause(framework);
                        cause = timeoutFailure;
                    }
                    completion.completeExceptionally(cause);
                };
        attempt.ready().whenComplete(finish);
        var admission = new CompletableFuture<Void>();
        CompletionStage<byte[]> reply =
                node.requestCanonicalRelocationPrepare(
                        targetNodeRid,
                        ZLinkCanonicalRelocationProtocol.encodePrepare(attempt.prepare()),
                        timeout,
                        admission,
                        attempt.prepare().target().nodeGeneration());
        reply.thenCompose(encoded -> apply(targetNodeRid, Byte.toUnsignedInt(encoded[3]), encoded))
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
                                                                                    .encodeState(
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

    private static Throwable unwrap(Throwable failure) {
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
        return ZLinkRuntimeMetrics.relocationUnitTags(prepare.object().kind());
    }

    private record PublicationClaim(
            CompletionStage<Void> publication, boolean owner, List<byte[]> verifiedBatch) {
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
            AtomicReference<byte[]> encodedCutover,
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

        byte[] cutover() {
            return encodedCutover.get();
        }

        void cutover(byte[] value) {
            encodedCutover.set(value.clone());
        }
    }

    static void appendBoundaryFrozenRecord(CRC32C checksum, byte[] frozenRecord) {
        checksum.update(frozenRecord, 0, frozenRecord.length);
    }

    /**
     * Source-side pre-boundary relay batch: the retransmission copy plus the running record count
     * and CRC-32C the cutover carries (spec 28 §4.4).
     */
    private static final class RelayBatch {
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final List<byte[]> encodedFrames = new ArrayList<>();
        private final CRC32C checksum = new CRC32C();
        private long recordCount;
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
                byte[] frozenRecord,
                byte[] encodedFrame,
                ZLinkInternalMeshNode.PeerRouteObservation route) {
            inStateLane(
                    () -> {
                        captureFirstRoute(route);
                        appendBoundaryFrozenRecord(checksum, frozenRecord);
                        recordCount++;
                        encodedFrames.add(encodedFrame.clone());
                        return null;
                    });
        }

        long recordCount() {
            return inStateLane(() -> recordCount);
        }

        long checksumCrc32c() {
            return inStateLane(checksum::getValue);
        }

        List<byte[]> encodedFrames() {
            return inStateLane(() -> List.copyOf(encodedFrames));
        }

        private <T> T inStateLane(java.util.function.Supplier<T> work) {
            return awaitStateLane(stateLane, work);
        }
    }

    /** Target-side pre-boundary relay accounting the cutover is checked against (spec 28 §4.4). */
    private static final class RelayBoundary {
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final List<byte[]> records = new ArrayList<>();

        void append(byte[] frozenRecord) {
            inStateLane(() -> records.add(frozenRecord.clone()));
        }

        /**
         * Returns the whole pre-boundary batch the cutover describes: the last {@code count}
         * received records whose CRC-32C matches. A partially received section before a resent
         * whole batch is replaced, never merged (spec 28 §4.4).
         */
        Optional<List<byte[]>> verifiedBatch(long count, long checksumCrc32c) {
            return inStateLane(
                    () -> {
                        if (count < 0 || count > records.size()) {
                            return Optional.<List<byte[]>>empty();
                        }
                        List<byte[]> batch =
                                List.copyOf(
                                        records.subList(
                                                records.size() - (int) count, records.size()));
                        CRC32C checksum = new CRC32C();
                        for (byte[] record : batch) {
                            appendBoundaryFrozenRecord(checksum, record);
                        }
                        return checksum.getValue() == checksumCrc32c
                                ? Optional.of(batch)
                                : Optional.<List<byte[]>>empty();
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

    private record TerminalTarget(RoutingId source, byte[] encodedPrepare, byte[] encodedCutover) {
        private TerminalTarget {
            Objects.requireNonNull(source, "source");
            encodedPrepare = Objects.requireNonNull(encodedPrepare, "encodedPrepare").clone();
            encodedCutover = encodedCutover == null ? null : encodedCutover.clone();
        }

        @Override
        public byte[] encodedPrepare() {
            return encodedPrepare.clone();
        }

        @Override
        public byte[] encodedCutover() {
            return encodedCutover == null ? null : encodedCutover.clone();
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
        private final RelayBoundary boundary = new RelayBoundary();
        // Completes with the request only after endpoint stage installation succeeds.
        // An exceptional completion means that this attempt installed no endpoint stage.
        private final CompletableFuture<ZLinkSpotRetireControl.StageRequest> request =
                new CompletableFuture<>();
        private final CompletableFuture<ZLinkAggregateRelocationCoordinator.Prepared> prepared =
                new CompletableFuture<>();
        private final CompletableFuture<Void> ready = new CompletableFuture<>();
        private final CompletableFuture<Void> terminal = new CompletableFuture<>();
        private CompletionStage<Void> publication;
        CompletionStage<Void> readyPublication;
        private boolean relayReadyAccepted;
        private ZLinkAggregateRelocationCoordinator.Published committed;
        private ZLinkTargetRelocationReplies completions;
        private volatile long committedNanos;
        byte[] receivedCutover;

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

        byte[] receivedCutover() {
            return inStateLane(
                    () -> {
                        byte[] value = receivedCutover;
                        return value == null ? null : value.clone();
                    });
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

        CompletionStage<Void> publication() {
            return inStateLane(() -> publication);
        }

        CompletionStage<Void> readyPublication() {
            return inStateLane(() -> readyPublication);
        }

        PublicationClaim claimReadyPublication(CompletableFuture<Void> created) {
            return inStateLane(
                    () -> {
                        if (readyPublication != null) {
                            return new PublicationClaim(readyPublication, false);
                        }
                        readyPublication = created;
                        return new PublicationClaim(created, true);
                    });
        }

        void clearReadyPublication(CompletableFuture<Void> publication) {
            inStateLane(
                    () -> {
                        if (readyPublication == publication) {
                            readyPublication = null;
                        }
                        return null;
                    });
        }

        PublicationClaim claimPublication(
                CompletableFuture<Void> created, ZLinkCanonicalRelocationProtocol.Cutover cutover) {
            return inStateLane(
                    () -> {
                        if (publication != null) {
                            return new PublicationClaim(publication, false);
                        }
                        List<byte[]> verifiedBatch = List.of();
                        if (cutover != null) {
                            Optional<List<byte[]>> batch =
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
                            receivedCutover =
                                    ZLinkCanonicalRelocationProtocol.encodeCutover(cutover);
                        }
                        // Verification and staging termination share this attempt owner turn.
                        publication = created;
                        return new PublicationClaim(created, true, verifiedBatch);
                    });
        }

        boolean relayReadyAccepted() {
            return inStateLane(() -> relayReadyAccepted);
        }

        void relayReadyAccepted(boolean value) {
            inStateLane(
                    () -> {
                        relayReadyAccepted = value;
                        return null;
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
