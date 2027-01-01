package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.actors.ZLinkActorSerialExecutor;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

/** Coordinates the Spot queue and its named timer execution queues. */
public final class ZLinkSpotSerialExecutor implements ZLinkActorDispatchTarget {
    static final String SPOT_LANE = "spot";
    static final String TIMER_LANE_PREFIX = "timer:";
    final ZLinkSerialExecutionQueue spotQueue;
    private final ZLinkSerialExecutionQueue infrastructureQueue;
    private final Executor serialExecutor;
    private final boolean sharedSpotGate;
    private final boolean entrySpot;
    private final ZLinkSerialExecutionQueue.SharedSpotGate sharedExecution;
    private final AtomicReference<CompletableFuture<Void>> closeStage = new AtomicReference<>();
    // Named child queues are C2 state: clearing this map and completing its
    // queues must happen as one state-lane turn when Spot shutdown is wired.
    private final ZLinkStateLane stateLane;
    private final Map<String, ZLinkSerialExecutionQueue> timerQueues = new LinkedHashMap<>();
    final Map<String, ZLinkActorSerialExecutor> actorQueues = new LinkedHashMap<>();
    // State lane only. Set by the clearing turn; later lookups must not create open queues.
    private boolean childQueuesCompleted;

    public ZLinkSpotSerialExecutor(
            ZLinkSerialExecutionQueue spotQueue,
            Executor infrastructureExecutor,
            Executor serialExecutor,
            ZLinkUserSpotExecutionMode executionMode,
            boolean instanceSpot) {
        this(
                spotQueue,
                new ZLinkSerialExecutionQueue(
                        infrastructureExecutor, ZLinkExecutionLanePolicy.spot()),
                serialExecutor,
                executionMode,
                instanceSpot);
    }

    public ZLinkSpotSerialExecutor(
            ZLinkSerialExecutionQueue spotQueue,
            ZLinkSerialExecutionQueue infrastructureQueue,
            Executor serialExecutor,
            ZLinkUserSpotExecutionMode executionMode,
            boolean instanceSpot) {
        this(
                spotQueue,
                infrastructureQueue,
                serialExecutor,
                executionMode,
                instanceSpot,
                new ZLinkStateLane());
    }

    ZLinkSpotSerialExecutor(
            ZLinkSerialExecutionQueue spotQueue,
            ZLinkSerialExecutionQueue infrastructureQueue,
            Executor serialExecutor,
            ZLinkUserSpotExecutionMode executionMode,
            boolean instanceSpot,
            ZLinkStateLane stateLane) {
        this(
                spotQueue,
                infrastructureQueue,
                serialExecutor,
                instanceSpot || executionMode == ZLinkUserSpotExecutionMode.SPOT_WIDE,
                false,
                stateLane);
    }

    /** The queues of an Entry Spot, whose Actors each own their gate. */
    static ZLinkSpotSerialExecutor forEntrySpot(
            ZLinkSerialExecutionQueue spotQueue,
            ZLinkSerialExecutionQueue infrastructureQueue,
            Executor serialExecutor) {
        return new ZLinkSpotSerialExecutor(
                spotQueue, infrastructureQueue, serialExecutor, false, true, new ZLinkStateLane());
    }

    private ZLinkSpotSerialExecutor(
            ZLinkSerialExecutionQueue spotQueue,
            ZLinkSerialExecutionQueue infrastructureQueue,
            Executor serialExecutor,
            boolean sharedSpotGate,
            boolean entrySpot,
            ZLinkStateLane stateLane) {
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
        this.spotQueue = Objects.requireNonNull(spotQueue, "spotQueue");
        this.infrastructureQueue =
                Objects.requireNonNull(infrastructureQueue, "infrastructureQueue");
        this.serialExecutor = Objects.requireNonNull(serialExecutor, "serialExecutor");
        this.sharedSpotGate = sharedSpotGate;
        this.entrySpot = entrySpot;
        this.sharedExecution =
                sharedSpotGate ? new ZLinkSerialExecutionQueue.SharedSpotGate(spotQueue) : null;
    }

    public void requireExecution(boolean application) {
        ZLinkSpotCloseCallAccess.requireExecution(spotQueue, application);
    }

    public void requireStartedExecution(boolean application) {
        ZLinkSpotCloseCallAccess.requireStartedExecution(spotQueue, application);
    }

    public ZLinkSpotCloseCallAccess.StartOutcome tryStartExecution(boolean application) {
        return ZLinkSpotCloseCallAccess.tryStartExecution(spotQueue, application);
    }

    CompletionStage<Void> executeSpot(Supplier<CompletionStage<Void>> operation) {
        return ZLinkSpotCloseCallAccess.enqueueApplication(spotQueue, operation, null);
    }

    CompletionStage<Void> executeInfrastructure(Supplier<CompletionStage<Void>> operation) {
        return ZLinkSpotCloseCallAccess.enqueueApplication(infrastructureQueue, operation, null);
    }

    @Override
    public CompletionStage<ZLinkActorSerialExecutor> claimActorQueue(String actorId) {
        try {
            return actorQueueAsync(actorId);
        } catch (IllegalStateException failure) {
            // A claim after lane closure never reaches actorQueueOnLane.
            if (closeStage.get() != null && ZLinkSpotCloseCallAccess.relocated(spotQueue))
                throw new ZLinkSerialExecutionQueue.RelocatedOwnerException();
            throw failure;
        }
    }

    @Override
    public CompletionStage<Void> executeActor(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return submitActor(
                () ->
                        claimActorQueue(actorId)
                                .thenCompose(
                                        activation ->
                                                enqueueActor(
                                                        activation,
                                                        operation,
                                                        () -> {},
                                                        admission)),
                null);
    }

    public CompletionStage<Void> executeActor(
            ZLinkActorSerialExecutor activation,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return executeActor(activation, operation, () -> {}, admission);
    }

    @Override
    public CompletionStage<Void> executeActor(
            ZLinkActorSerialExecutor activation,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return submitActor(() -> enqueueActor(activation, operation, release, admission), null);
    }

    @Override
    public CompletionStage<Void> executeActorDisconnect(
            ZLinkActorSerialExecutor activation, Supplier<CompletionStage<Void>> operation) {
        return submitActor(() -> activation.executeActorDisconnect(operation), null);
    }

    private CompletionStage<Void> enqueueActor(
            ZLinkActorSerialExecutor activation,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission) {
        return activation.executeActor(operation, release, admission);
    }

    @Override
    public CompletionStage<Void> executeActor(
            String actorId,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return submitActor(
                () ->
                        claimActorQueue(actorId)
                                .thenCompose(
                                        activation ->
                                                enqueueActor(
                                                        activation,
                                                        acceptedJournalRecord,
                                                        operation,
                                                        relocationRelease,
                                                        admission)),
                admission);
    }

    @Override
    public CompletionStage<Void> executeActor(
            ZLinkActorSerialExecutor activation,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return submitActor(
                () ->
                        enqueueActor(
                                activation,
                                acceptedJournalRecord,
                                operation,
                                relocationRelease,
                                admission),
                admission);
    }

    private CompletionStage<Void> enqueueActor(
            ZLinkActorSerialExecutor activation,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return activation.executeActor(
                acceptedJournalRecord, operation, relocationRelease, admission);
    }

    @Override
    public CompletionStage<Void> executeActorLazyRecord(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return submitActor(
                () ->
                        claimActorQueue(actorId)
                                .thenCompose(
                                        activation ->
                                                enqueueActorLazyRecord(
                                                        activation,
                                                        acceptedJournalRecord,
                                                        acceptedJournalRecordSizeHint,
                                                        operation,
                                                        relocationRelease,
                                                        admission)),
                null);
    }

    @Override
    public CompletionStage<Void> executeActorLazyRecord(
            ZLinkActorSerialExecutor activation,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return submitActor(
                () ->
                        enqueueActorLazyRecord(
                                activation,
                                acceptedJournalRecord,
                                acceptedJournalRecordSizeHint,
                                operation,
                                relocationRelease,
                                admission),
                null);
    }

    private CompletionStage<Void> enqueueActorLazyRecord(
            ZLinkActorSerialExecutor activation,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return activation.executeActorLazyRecord(
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                admission);
    }

    private CompletionStage<Void> submitActor(
            Supplier<CompletionStage<Void>> submission, CompletableFuture<Void> admission) {
        CompletionStage<Void> queued;
        try {
            queued = submission.get();
        } catch (RuntimeException failure) {
            queued = CompletableFuture.failedFuture(failure);
        }
        completeAdmissionOnFailure(queued, admission);
        return sharedSpotGate && spotQueue.isCurrent()
                ? ZLinkSerialExecutionQueue.yieldCurrent(queued)
                : queued;
    }

    @Override
    public CompletionStage<Void> executeActorLifecycle(
            String actorId, Supplier<CompletionStage<Void>> operation) {
        return actorQueueAsync(actorId)
                .thenCompose(actorQueue -> actorQueue.executeLifecycle(operation));
    }

    @Override
    public CompletionStage<Void> executeActorLifecycleNext(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        CompletionStage<Void> queued =
                actorQueueAsync(actorId)
                        .thenCompose(
                                actorQueue ->
                                        actorQueue.executeLifecycleNext(operation, admission));
        completeAdmissionOnFailure(queued, admission);
        return queued;
    }

    @Override
    public boolean isEntrySpotTurn(ZLinkHandlerTurn turn) {
        return entrySpot && turn.belongsTo(spotQueue);
    }

    @Override
    public CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealActorRelocation(
            String actorId) {
        return stateLane
                .runNowOrQueue(() -> actorQueueOnLane(actorId))
                .thenCompose(ZLinkActorSerialExecutor::trySealRelocation);
    }

    @Override
    public CompletionStage<Boolean> abortActorRelocation(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return abortActorRelocationAsync(actorId, seal);
    }

    @Override
    public CompletionStage<Boolean> abortActorRelocationAsync(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        Objects.requireNonNull(actorId, "actorId");
        return stateLane
                .runNowOrQueue(
                        () ->
                                Optional.ofNullable(actorQueues.get(actorId))
                                        .map(queue -> queue.abortRelocation(seal))
                                        .orElseGet(() -> CompletableFuture.completedFuture(false)))
                .thenCompose(stage -> stage);
    }

    @Override
    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitActorRelocation(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return stateLane
                .runNowOrQueue(() -> Optional.ofNullable(actorQueues.get(actorId)))
                .thenCompose(
                        queue ->
                                queue.map(owner -> owner.commitRelocation(seal))
                                        .orElseGet(
                                                () ->
                                                        CompletableFuture.completedFuture(
                                                                Optional.empty())));
    }

    @Override
    public CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>>
            retainActorRelocationCommit(String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return retainActorRelocationCommitAsync(actorId, seal);
    }

    @Override
    public CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>>
            retainActorRelocationCommitAsync(String actorId, ZLinkQueuedWireRecord.Seal seal) {
        Objects.requireNonNull(actorId, "actorId");
        return stateLane
                .runNowOrQueue(
                        () ->
                                Optional.ofNullable(actorQueues.get(actorId))
                                        .map(queue -> queue.retainRelocationCommit(seal))
                                        .orElseGet(
                                                () ->
                                                        CompletableFuture.completedFuture(
                                                                Optional.empty())))
                .thenCompose(stage -> stage);
    }

    @Override
    public CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> freezeActorRelocationIngress(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return stateLane
                .runNowOrQueue(() -> Optional.ofNullable(actorQueues.get(actorId)))
                .thenCompose(
                        queue ->
                                queue.map(owner -> owner.freezeRelocationIngress(seal))
                                        .orElseGet(
                                                () ->
                                                        CompletableFuture.completedFuture(
                                                                Optional.empty())));
    }

    @Override
    public CompletionStage<Void> awaitActorQuiescence(String actorId) {
        Objects.requireNonNull(actorId, "actorId");
        return stateLane
                .runNowOrQueue(() -> Optional.ofNullable(actorQueues.get(actorId)))
                .thenCompose(
                        actorQueue ->
                                actorQueue
                                        .map(ZLinkActorSerialExecutor::awaitQuiescence)
                                        .orElseGet(() -> CompletableFuture.completedFuture(null)));
    }

    @Override
    public void removeActorQueue(String actorId) {
        var removed = removeActorQueueAsync(actorId).toCompletableFuture();
        assert removed.isDone() || ZLinkStateLane.assertMayBlock();
        removed.join();
    }

    @Override
    public CompletionStage<Void> removeActorQueueAsync(String actorId) {
        return removeActorQueueAsync(actorId, null);
    }

    @Override
    public CompletionStage<Void> removeActorQueueAsync(
            String actorId, ZLinkActorSerialExecutor activation) {
        if (activation != null) activation.relocationLane().sealClosingAdmission();
        var removed = new CompletableFuture<Void>();
        if (!stateLane.tryPost(
                () ->
                        ZLinkHandlerStages.fromRunnable(
                                        () -> {
                                            if (activation == null) actorQueues.remove(actorId);
                                            else actorQueues.remove(actorId, activation);
                                        })
                                .whenComplete(
                                        (ignored, failure) -> {
                                            if (failure == null) removed.complete(null);
                                            else removed.completeExceptionally(failure);
                                        }))) {
            return Objects.requireNonNull(closeStage.get(), "Spot close stage");
        }
        var published = new CompletableFuture<Void>();
        ZLinkStateLane.publishOutsideLane(
                removed,
                (ignored, failure) -> {
                    if (failure == null) published.complete(null);
                    else published.completeExceptionally(failure);
                });
        return published;
    }

    @Override
    public ZLinkSerialExecutionQueue actorRelocationLane(String actorId) {
        return actorQueue(actorId).relocationLane();
    }

    @Override
    public CompletionStage<ZLinkSerialExecutionQueue> actorRelocationLaneAsync(String actorId) {
        return actorQueueAsync(actorId).thenApply(ZLinkActorSerialExecutor::relocationLane);
    }

    CompletionStage<Void> executeTimer(
            String timerName, Function<Boolean, CompletionStage<Void>> operation) {
        if (sharedSpotGate) {
            return executeSpot(() -> operation.apply(true));
        }
        ZLinkSerialExecutionQueue queue;
        try {
            queue = timerQueue(timerName);
        } catch (ZLinkFrameworkException refused) {
            return CompletableFuture.failedFuture(refused);
        }
        return ZLinkSpotCloseCallAccess.enqueueApplication(
                queue, () -> operation.apply(false), null);
    }

    <T> CompletionStage<T> prepareRelocationTarget(Supplier<CompletionStage<T>> operation) {
        return prepareRelocationTarget(spotQueue, operation);
    }

    /** Seals the target queue's active turn before preparing a relocation target on it. */
    static <T> CompletionStage<T> prepareRelocationTarget(
            ZLinkSerialExecutionQueue queue, Supplier<CompletionStage<T>> operation) {
        return queue.prepareActivation(
                () ->
                        ZLinkSpotCloseCallAccess.trySealActiveRelocation(
                                        queue, queue.captureActiveTurnSealHandle().orElseThrow())
                                .thenCompose(
                                        seal -> {
                                            if (seal.isEmpty())
                                                return CompletableFuture.failedFuture(
                                                        new IllegalStateException(
                                                                "relocation target preparation could not be sealed"));
                                            return operation.get();
                                        }));
    }

    CompletionStage<Void> continueActivationPreparation(Supplier<CompletionStage<Void>> operation) {
        return spotQueue.continueActivationPreparation(operation);
    }

    CompletionStage<ZLinkQueuedWireRecord.Seal> relocationPreparationSeal() {
        return ZLinkSpotCloseCallAccess.relocationPreparationSeal(spotQueue)
                .thenApply(
                        seal ->
                                seal.orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "target preparation has no staging seal")));
    }

    CompletionStage<Void> releaseRelocationPreparation() {
        return ZLinkSpotCloseCallAccess.relocationPreparationSeal(spotQueue)
                .thenCompose(
                        seal ->
                                seal.isEmpty()
                                        ? CompletableFuture.completedFuture(null)
                                        : abortRelocation(seal.orElseThrow())
                                                .thenAccept(
                                                        restored -> {
                                                            if (!restored)
                                                                throw new IllegalStateException(
                                                                        "relocation target staging"
                                                                                + " seal was lost");
                                                        }));
    }

    <T> CompletionStage<T> prepareActivation(Supplier<CompletionStage<T>> operation) {
        return spotQueue.prepareActivation(operation);
    }

    CompletionStage<Void> finishActivationPreparation() {
        return spotQueue.finishActivationPreparation().thenCompose(ignored -> resumeTimerQueues());
    }

    CompletionStage<Void> discardActivationPreparation() {
        return spotQueue.discardActivationPreparation();
    }

    /** Lease recovery can finish after Close did; a closed executor has no queue to resume. */
    void resumeExecution() {
        spotQueue.resumePending();
        resumeTimerQueues();
    }

    CompletionStage<Void> resumeTimerQueues() {
        return timerQueuesForLifecycle()
                .thenAccept(queues -> queues.forEach(ZLinkSerialExecutionQueue::resumePending));
    }

    private CompletionStage<List<ZLinkSerialExecutionQueue>> timerQueuesForLifecycle() {
        return stateLane
                .submitTurn(
                        () -> CompletableFuture.completedFuture(List.copyOf(timerQueues.values())),
                        true)
                .handle(
                        (queues, failure) -> {
                            if (failure == null) return queues;
                            if (isClosedStateLane(failure)) {
                                return List.<ZLinkSerialExecutionQueue>of();
                            }
                            throw failure instanceof CompletionException wrapped
                                    ? wrapped
                                    : new CompletionException(failure);
                        });
    }

    private boolean isClosedStateLane(Throwable failure) {
        Throwable cause =
                failure instanceof CompletionException && failure.getCause() != null
                        ? failure.getCause()
                        : failure;
        return closeStage.get() != null
                && cause instanceof IllegalStateException
                && "state lane is closed".equals(cause.getMessage());
    }

    /** For a caller that waits: inside a turn of this Spot the operation joins that turn. */
    CompletionStage<Void> executeLifecycle(Supplier<CompletionStage<Void>> operation) {
        return executeLifecycle(operation, () -> spotQueue.enqueueLifecycleBarrier(operation));
    }

    /** Runs OnClosing after the accepted turns and after a relocation that seals this Spot. */
    CompletionStage<Void> executeClosing(Supplier<CompletionStage<Void>> operation) {
        return executeLifecycle(
                operation, () -> ZLinkSpotCloseCallAccess.enqueueClosing(spotQueue, operation));
    }

    private CompletionStage<Void> executeLifecycle(
            Supplier<CompletionStage<Void>> operation, Supplier<CompletionStage<Void>> enqueue) {
        if (spotQueue.isCurrent()) {
            return ZLinkHandlerStages.fromStageSupplier(operation);
        }
        boolean ownsDependencyTurn =
                !sharedSpotGate && ZLinkSerialExecutionQueue.isCurrentTimerOf(spotQueue);
        CompletionStage<Void> lifecycle = awaitTimerTurns().thenCompose(ignored -> enqueue.get());
        return ownsDependencyTurn ? ZLinkSerialExecutionQueue.yieldCurrent(lifecycle) : lifecycle;
    }

    /** Always gives the operation a turn of its own; a caller that does not wait uses this. */
    CompletionStage<Void> requestLifecycle(Supplier<CompletionStage<Void>> operation) {
        return awaitTimerTurns()
                .thenCompose(ignored -> spotQueue.enqueueLifecycleBarrier(operation));
    }

    private CompletionStage<Void> awaitTimerTurns() {
        CompletionStage<List<ZLinkSerialExecutionQueue>> timers =
                sharedSpotGate
                        ? CompletableFuture.completedFuture(List.of())
                        : stateLane.runNowOrQueue(() -> List.copyOf(timerQueues.values()));
        return timers.thenCompose(
                snapshot ->
                        CompletableFuture.allOf(
                                snapshot.stream()
                                        .map(
                                                queue ->
                                                        queue.enqueue(
                                                                        () ->
                                                                                CompletableFuture
                                                                                        .completedFuture(
                                                                                                null),
                                                                        null)
                                                                .toCompletableFuture())
                                        .toArray(CompletableFuture[]::new)));
    }

    CompletionStage<Void> executeAcceptedSpot(
            WireRecord acceptedJournalRecord,
            Function<Boolean, CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return ZLinkSpotCloseCallAccess.enqueueRelocatable(
                spotQueue,
                acceptedJournalRecord,
                () -> operation.apply(sharedSpotGate),
                relocationRelease,
                null);
    }

    CompletionStage<Void> executeAcceptedSpotLazyRecord(
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                spotQueue,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                admission);
    }

    boolean usesSharedExecutionGate() {
        return sharedSpotGate;
    }

    CompletionStage<Void> enqueueSpotBarrierNext(Supplier<CompletionStage<Void>> operation) {
        // Readiness keeps application admission held while seal preparation yields the gate
        // (Spot model §5.1). The queue's existing transition owns that admission decision.
        CompletionStage<Void> transition =
                spotQueue.enqueueLifecycleTransition(
                        operation,
                        ignored -> CompletableFuture.completedFuture(null),
                        () -> false,
                        ignored -> false);
        if (!sharedSpotGate) {
            transition.whenComplete(
                    (ignored, failure) ->
                            spotQueue
                                    .enqueueLifecycleBarrier(
                                            () -> CompletableFuture.completedFuture(null))
                                    .whenComplete((done, err) -> resumeTimerQueues()));
        }
        return transition;
    }

    CompletionStage<Void> enqueueSpotLifecycleAdmission(Supplier<CompletionStage<Void>> operation) {
        return spotQueue.enqueueLifecycleAdmission(operation);
    }

    CompletionStage<Void> enqueueClose(
            Supplier<CompletionStage<Void>> operation,
            java.util.function.BooleanSupplier committed) {
        CompletionStage<Void> close =
                spotQueue.enqueueCloseTransition(
                        () ->
                                sharedSpotGate
                                        ? operation.get()
                                        : awaitTimerTurnsForClose()
                                                .thenCompose(ignored -> operation.get()),
                        ignored -> CompletableFuture.completedFuture(null),
                        committed,
                        ignored -> false);
        if (!sharedSpotGate) {
            close.whenComplete(
                    (ignored, failure) -> {
                        if (!committed.getAsBoolean()) {
                            spotQueue
                                    .enqueueLifecycleBarrier(
                                            () -> CompletableFuture.completedFuture(null))
                                    .whenComplete((done, err) -> resumeTimerQueues());
                        }
                    });
        }
        return close;
    }

    private CompletionStage<Void> awaitTimerTurnsForClose() {
        return timerQueuesForLifecycle()
                .thenCompose(
                        snapshot ->
                                CompletableFuture.allOf(
                                        snapshot.stream()
                                                .map(
                                                        queue ->
                                                                queue.enqueueLifecycleTransition(
                                                                                () ->
                                                                                        CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null),
                                                                                ignored ->
                                                                                        CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null),
                                                                                () -> false,
                                                                                ignored -> false)
                                                                        .toCompletableFuture())
                                                .toArray(CompletableFuture[]::new)));
    }

    CompletionStage<Void> discardApplications() {
        return spotQueue
                .discardApplications()
                .thenCompose(
                        ignored -> stateLane.runNowOrQueue(() -> List.copyOf(timerQueues.values())))
                .thenCompose(
                        timers ->
                                CompletableFuture.allOf(
                                        timers.stream()
                                                .map(
                                                        timer ->
                                                                timer.discardApplications()
                                                                        .toCompletableFuture())
                                                .toArray(CompletableFuture[]::new)));
    }

    CompletionStage<Void> commitClose() {
        return spotQueue.commitLifecycleTransition();
    }

    CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation() {
        return ZLinkSpotCloseCallAccess.trySealRelocation(spotQueue, null);
    }

    void sealClosingAdmission() {
        spotQueue.sealClosingAdmission();
    }

    CompletionStage<Void> admitIngress(Supplier<CompletionStage<Void>> admission) {
        return spotQueue.admitIngress(admission);
    }

    CompletionStage<Void> admitActorIngress(Supplier<CompletionStage<Void>> admission) {
        return ZLinkSpotCloseCallAccess.admitIngress(spotQueue, admission, sharedSpotGate);
    }

    boolean tryEnqueueSpotLazyRecord(
            Supplier<WireRecord> record,
            Supplier<CompletionStage<Void>> operation,
            Runnable release) {
        return ZLinkSpotCloseCallAccess.tryEnqueueRelocatableLazyRecord(
                spotQueue, record, operation, release);
    }

    CompletionStage<Boolean> abortRelocation(ZLinkQueuedWireRecord.Seal seal) {
        return abortRelocation(seal, () -> {});
    }

    CompletionStage<Boolean> abortRelocation(
            ZLinkQueuedWireRecord.Seal seal, Runnable beforeDispatch) {
        return ZLinkSpotCloseCallAccess.abortRelocation(spotQueue, seal, beforeDispatch)
                .thenCompose(restored -> resumeTimerQueues().thenApply(ignored -> restored));
    }

    CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
            ZLinkQueuedWireRecord.Seal seal) {
        return ZLinkSpotCloseCallAccess.commitRelocation(spotQueue, seal);
    }

    void collectRunning(List<String> items, String id) {
        inStateLane(
                () -> {
                    ZLinkSpotCloseCallAccess.collectRunning(spotQueue, items, "spot " + id);
                    ZLinkSpotCloseCallAccess.collectRunning(
                            infrastructureQueue, items, "spot " + id);
                    timerQueues.forEach(
                            (timer, queue) ->
                                    ZLinkSpotCloseCallAccess.collectRunning(
                                            queue, items, "spot " + id + " timer " + timer));
                    actorQueues.forEach(
                            (actor, queue) ->
                                    ZLinkSpotCloseCallAccess.collectRunning(
                                            queue.relocationLane(), items, "actor " + actor));
                    return null;
                });
    }

    CompletionStage<Void> awaitAllLanes(ZLinkSerialExecutionQueue.Quiescence spotScope) {
        List<CompletionStage<Void>> queues = new ArrayList<>();
        queues.add(spotQueue.awaitQuiescence(spotScope));
        queues.add(infrastructureQueue.awaitQuiescence());
        return stateLane
                .runAsync(
                        () -> {
                            timerQueues
                                    .values()
                                    .forEach(queue -> queues.add(queue.awaitQuiescence()));
                            actorQueues
                                    .values()
                                    .forEach(queue -> queues.add(queue.awaitQuiescence()));
                            return queues;
                        })
                .thenCompose(
                        pending ->
                                CompletableFuture.allOf(
                                        pending.stream()
                                                .map(CompletionStage::toCompletableFuture)
                                                .toArray(CompletableFuture[]::new)));
    }

    void close() {
        CompletableFuture<Void> closing = closeAsync().toCompletableFuture();
        assert closing.isDone() || ZLinkStateLane.assertMayBlock();
        closing.join();
    }

    CompletionStage<Void> closeAsync() {
        var result = new CompletableFuture<Void>();
        if (!closeStage.compareAndSet(null, result)) return closeStage.get();
        ZLinkHandlerStages.fromStageSupplier(
                        () -> {
                            CompletionStage<Runnable> prepared =
                                    stateLane.runAsync(
                                            () -> {
                                                List<ZLinkSerialExecutionQueue> timers =
                                                        List.copyOf(timerQueues.values());
                                                List<ZLinkActorSerialExecutor> actors =
                                                        List.copyOf(actorQueues.values());
                                                timerQueues.clear();
                                                actorQueues.clear();
                                                childQueuesCompleted = true;
                                                return (Runnable)
                                                        () -> {
                                                            timers.forEach(
                                                                    ZLinkSerialExecutionQueue
                                                                            ::close);
                                                            actors.forEach(
                                                                    ZLinkActorSerialExecutor
                                                                            ::close);
                                                            spotQueue.close();
                                                            ZLinkSpotCloseCallAccess
                                                                    .closeInfrastructure(
                                                                            infrastructureQueue,
                                                                            spotQueue);
                                                        };
                                            });
                            CompletionStage<Void> laneClosed = stateLane.closeAsync();
                            return prepared.thenComposeAsync(
                                    closeQueues -> {
                                        closeQueues.run();
                                        return laneClosed;
                                    },
                                    ZLinkExecutionSubmission.infrastructureExecutor());
                        })
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) result.complete(null);
                            else result.completeExceptionally(failure);
                        });
        return result;
    }

    Optional<ZLinkSerialExecutionQueue.ActiveTurnSealHandle> captureSpotActiveTurnSealHandle() {
        return spotQueue.captureActiveTurnSealHandle();
    }

    CompletionStage<Map<String, ZLinkSerialExecutionQueue>> relocationLanesAsync(
            List<String> participantActorIds) {
        return stateLane.runNowOrQueue(
                () -> {
                    LinkedHashMap<String, ZLinkSerialExecutionQueue> lanes = new LinkedHashMap<>();
                    lanes.put(SPOT_LANE, spotQueue);
                    for (String actorId : participantActorIds) {
                        if (lanes.putIfAbsent(
                                        "actor:" + actorId,
                                        actorQueueOnLane(actorId).relocationLane())
                                != null) {
                            throw new IllegalStateException(
                                    "duplicate User Spot relocation lane: actor:" + actorId);
                        }
                    }
                    return Collections.unmodifiableMap(lanes);
                });
    }

    /**
     * The turns accepted by the timer queues. A sealed Spot queue starts no further timer callback,
     * so a completed result means that none is running.
     */
    CompletionStage<CompletableFuture<Void>> timerTurns() {
        return stateLane.runNowOrQueue(
                () ->
                        CompletableFuture.allOf(
                                timerQueues.values().stream()
                                        .map(queue -> queue.awaitQuiescence().toCompletableFuture())
                                        .toArray(CompletableFuture[]::new)));
    }

    private ZLinkSerialExecutionQueue timerQueue(String timerName) {
        Objects.requireNonNull(timerName, "timerName");
        return inStateLane(
                () -> {
                    requireChildQueuesOpen();
                    return timerQueues.computeIfAbsent(
                            timerName,
                            ignored ->
                                    ZLinkSerialExecutionQueue.spotTimer(serialExecutor, spotQueue));
                });
    }

    private List<ZLinkActorSerialExecutor> actorSnapshot() {
        return inStateLane(() -> List.copyOf(actorQueues.values()));
    }

    private ZLinkActorSerialExecutor actorQueue(String actorId) {
        Objects.requireNonNull(actorId, "actorId");
        return inStateLane(() -> actorQueueOnLane(actorId));
    }

    private CompletionStage<ZLinkActorSerialExecutor> actorQueueAsync(String actorId) {
        Objects.requireNonNull(actorId, "actorId");
        return stateLane.runNowOrQueue(() -> actorQueueOnLane(actorId));
    }

    private static void completeAdmissionOnFailure(
            CompletionStage<Void> queued, CompletableFuture<Void> admission) {
        if (admission != null) {
            queued.whenComplete(
                    (ignored, failure) -> {
                        if (failure != null) admission.completeExceptionally(failure);
                    });
        }
    }

    // The one decision for lookups after the clearing turn (.NET ZLinkSpotSerialExecutor.cs:1932).
    private void requireChildQueuesOpen() {
        if (childQueuesCompleted) {
            throw ZLinkFrameworkErrorOrigin.closingSpot(ZLinkFrameworkErrorKind.SHUTTING_DOWN);
        }
    }

    private ZLinkActorSerialExecutor actorQueueOnLane(String actorId) {
        if (childQueuesCompleted && ZLinkSpotCloseCallAccess.relocated(spotQueue))
            throw new ZLinkSerialExecutionQueue.RelocatedOwnerException();
        requireChildQueuesOpen();
        return actorQueues.computeIfAbsent(
                actorId,
                ignored ->
                        sharedSpotGate
                                ? new ZLinkActorSerialExecutor(serialExecutor, sharedExecution)
                                : new ZLinkActorSerialExecutor(serialExecutor));
    }

    private <T> T inStateLane(Supplier<T> operation) {
        try {
            CompletableFuture<T> turn = stateLane.runAsync(operation).toCompletableFuture();
            assert turn.isDone() || ZLinkStateLane.assertMayBlock();
            return turn.join();
        } catch (CompletionException failure) {
            Throwable cause = failure.getCause();
            if (cause instanceof RuntimeException runtimeFailure) throw runtimeFailure;
            if (cause instanceof Error error) throw error;
            throw failure;
        }
    }
}
