package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkDiscardedExecutionException;
import systems.zlink.framework.runtime.internal.execution.ZLinkHandlerTurn;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace.UncertainClosingOutcome;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;

final class ZLinkActorDispatchSerials {
    private static final CompletionStage<Void> COMPLETED = CompletableFuture.completedFuture(null);
    private final Object runtimeScope;
    private final ZLinkActorDispatchTarget legacyTarget;
    private final Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>
            targetResolver;
    // Retain accepted Actor turns until retirement, including turns that still
    // belong to the source Spot after membership moves to another Spot.
    // Written on the lane. Admission also reads it from other threads, so preparation stores a turn
    // only after initializeOnRegistry has put its lifecycle barrier in the queue.
    private final Map<String, QueuedTurn> actorTargets = new ConcurrentHashMap<>();
    final ZLinkStateLane stateLane;
    // Changed only on the state lane. hasUncertainClosing reads it from other lanes.
    private final Map<String, TeardownSetup> teardowns = new ConcurrentHashMap<>();
    // A deferred Join barrier is queued on the Actor's dispatch target at
    // registration time, but a same-node Join re-targets the Actor to the
    // target Spot as soon as that Spot admits it (spec 05-spot-actor-membership
    // §4.2 step 2), before OnJoinedActor and the completion callback ran.
    // Spec 05 §4 lets no Actor payload run before the completion callback
    // ended, so the barrier must stay in front of the Actor across that
    // re-target: every later dispatch target starts behind it.
    private final Map<String, CompletableFuture<Void>> lifecycleBarriers = new HashMap<>();

    ZLinkActorDispatchSerials() {
        this(ZLinkDeferredActorJoinScope.legacyRuntimeScope(), null, null);
    }

    ZLinkActorDispatchSerials(
            Object runtimeScope,
            Executor executor,
            Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>
                    targetResolver) {
        this(runtimeScope, executor, targetResolver, new ZLinkStateLane());
    }

    ZLinkActorDispatchSerials(
            Object runtimeScope,
            Executor executor,
            Function<String, CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>>
                    targetResolver,
            ZLinkStateLane stateLane) {
        this.stateLane = Objects.requireNonNull(stateLane, "stateLane");
        this.runtimeScope = Objects.requireNonNull(runtimeScope, "runtimeScope");
        this.legacyTarget = createLegacyTarget(executor);
        this.targetResolver =
                targetResolver == null
                        ? actorId ->
                                CompletableFuture.completedFuture(
                                        new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                legacyTarget, actorId))
                        : targetResolver;
    }

    private static ZLinkActorDispatchTarget createLegacyTarget(Executor executor) {
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        return new ZLinkSpotSerialExecutor(
                queue,
                executor == null ? Runnable::run : executor,
                executor == null ? Runnable::run : executor,
                ZLinkUserSpotExecutionMode.PER_ACTOR,
                false);
    }

    private CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot> targetAsync(
            String actorId) {
        return targetResolver
                .apply(actorId)
                .thenCompose(
                        snapshot -> {
                            if (snapshot == null || snapshot.incarnation() == null) {
                                return CompletableFuture.failedFuture(
                                        ZLinkFrameworkErrorOrigin.framework(
                                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                                "Actor is not registered"));
                            }
                            return CompletableFuture.completedFuture(
                                    snapshot.target() == null
                                            ? new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                    legacyTarget, snapshot.incarnation())
                                            : snapshot);
                        });
    }

    private CompletionStage<QueuedTurn> resolveTurnAsync(
            String actorId, ZLinkActorDispatchTarget.ActivationSnapshot snapshot) {
        return snapshot.target()
                .claimActorQueue(actorId)
                .thenApply(
                        activation ->
                                new QueuedTurn(
                                        actorId,
                                        snapshot.target(),
                                        snapshot.incarnation(),
                                        activation));
    }

    private CompletionStage<QueuedTurn> trackedTurnAsync(String actorId) {
        return onRegistry(() -> actorTargets.get(actorId))
                .thenCompose(
                        tracked -> {
                            if (tracked != null) return CompletableFuture.completedFuture(tracked);
                            return targetAsync(actorId)
                                    .thenCompose(snapshot -> resolveTurnAsync(actorId, snapshot))
                                    .thenCompose(
                                            resolved ->
                                                    onRegistry(() -> trackOnRegistry(resolved)));
                        });
    }

    private QueuedTurn trackOnRegistry(QueuedTurn resolved) {
        QueuedTurn tracked = actorTargets.get(resolved.actorId());
        if (tracked != null) return tracked;
        QueuedTurn turn = initializeOnRegistry(resolved);
        actorTargets.put(turn.actorId(), turn);
        return turn;
    }

    private <T> CompletionStage<T> onRegistry(Supplier<T> work) {
        return stateLane.runNowOrQueue(work);
    }

    /**
     * Where a destroy was called.
     *
     * @param turn the live handler turn of the calling code, or null when it runs in no known turn
     * @param actorId the Actor whose turn or callback it is, if any
     */
    record Caller(ZLinkHandlerTurn turn, String actorId) {
        static Caller current() {
            return new Caller(
                    ZLinkSpotCloseCallAccess.currentHandlerTurn(),
                    ZLinkSuspendInvocationContext.currentActorDispatch());
        }
    }

    /**
     * The calling turn when the rest of the teardown can need its end, or null (spec
     * 03-spot-actor/04-actor-model §6.8): the Actor's own turn, or a turn of the Entry Spot that
     * the Actor is in. The rest of the teardown then follows that turn, and a create call of the
     * same ActorId in that turn is rejected (§6.5).
     */
    private static ZLinkHandlerTurn turnToFollow(
            String actorId, ZLinkActorDispatchTarget place, Caller caller) {
        ZLinkHandlerTurn turn = caller == null ? null : caller.turn();
        boolean needed =
                turn != null
                        && (actorId.equals(caller.actorId())
                                || place != null && place.isEntrySpotTurn(turn));
        return needed ? turn : null;
    }

    boolean isCurrent(String actorId) {
        return actorId.equals(ZLinkSuspendInvocationContext.currentActorDispatch());
    }

    CompletionStage<QueuedTurn> prepareAsync(String actorId) {
        return targetAsync(actorId).thenCompose(snapshot -> prepareAsync(actorId, snapshot));
    }

    CompletionStage<QueuedTurn> prepareAsync(String actorId, ZLinkActorDispatchTarget target) {
        return targetAsync(actorId)
                .thenCompose(
                        snapshot ->
                                prepareAsync(
                                        actorId,
                                        new ZLinkActorDispatchTarget.ActivationSnapshot(
                                                Objects.requireNonNull(target, "target"),
                                                snapshot.incarnation())));
    }

    CompletionStage<QueuedTurn> prepareAsync(
            String actorId, ZLinkActorDispatchTarget.ActivationSnapshot snapshot) {
        return onRegistry(() -> prepareOnRegistry(actorId, snapshot, null))
                .thenCompose(
                        previous ->
                                previous != null
                                        ? CompletableFuture.completedFuture(previous)
                                        : resolveTurnAsync(actorId, snapshot)
                                                .thenCompose(
                                                        resolved ->
                                                                onRegistry(
                                                                        () ->
                                                                                prepareOnRegistry(
                                                                                        actorId,
                                                                                        snapshot,
                                                                                        resolved))));
    }

    /** The turn of this Actor on this target, or null when it has to be looked up. */
    QueuedTurn currentTurn(String actorId, ZLinkActorDispatchTarget target, Object incarnation) {
        QueuedTurn turn = actorTargets.get(actorId);
        return turn != null && turn.target() == target && turn.incarnation() == incarnation
                ? turn
                : null;
    }

    private QueuedTurn prepareOnRegistry(
            String actorId,
            ZLinkActorDispatchTarget.ActivationSnapshot snapshot,
            QueuedTurn resolved) {
        QueuedTurn current = currentTurn(actorId, snapshot.target(), snapshot.incarnation());
        if (current == null && teardowns.containsKey(actorId)) current = actorTargets.get(actorId);
        if (current != null) {
            installMoveBarrierOnRegistry(current, true);
            return current;
        }
        if (resolved == null) return null;
        QueuedTurn turn = initializeOnRegistry(resolved);
        actorTargets.put(actorId, turn);
        return turn;
    }

    private QueuedTurn initializeOnRegistry(QueuedTurn turn) {
        if (turn.incarnation() instanceof ZLinkActorRuntime.DefaultActorContext context) {
            ZLinkSpotCloseCallAccess.executionPolicy(
                    turn.activation().relocationLane(),
                    new IncarnationExecution(
                            turn.target() != legacyTarget
                                            && turn.target() instanceof ZLinkSpotSerialExecutor spot
                                    ? spot
                                    : null,
                            context));
            context.relocationLane(turn.activation().relocationLane());
        }
        installMoveBarrierOnRegistry(turn, false);
        return turn;
    }

    private void installMoveBarrierOnRegistry(QueuedTurn turn, boolean existingTurn) {
        CompletionStage<Void> barrier = lifecycleBarriers.get(turn.actorId());
        if (barrier != null && existingTurn) return;
        if (barrier == null
                && turn.incarnation() instanceof ZLinkActorRuntime.DefaultActorContext context) {
            CompletionStage<Void> moving = context.moveCompletion();
            if (!moving.toCompletableFuture().isDone()) {
                CompletableFuture<Void> released = new CompletableFuture<>();
                retainLifecycleBarrierOnRegistry(turn.actorId(), released);
                moving.whenComplete((ignored, failure) -> released.complete(null));
                barrier = released;
            }
        }
        if (barrier != null) {
            // Both a restored activation and a retargeted activation accept payloads behind
            // their existing lifecycle completion. Admission belongs to the queue commit.
            CompletionStage<Void> lifecycle = barrier;
            turn.activation()
                    .executeLifecycleNext(
                            () -> ZLinkSerialExecutionQueue.yieldCurrent(lifecycle), null);
        }
    }

    private record IncarnationExecution(
            ZLinkSpotSerialExecutor spot, ZLinkActorRuntime.DefaultActorContext context)
            implements ZLinkSpotCloseCallAccess.ExecutionPolicy,
                    systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability {
        @Override
        public void check(boolean application) {
            if (spot != null) spot.requireExecution(application);
            if (context.execution != null) context.execution.check(application);
            if (application) context.requireApplicationExecution();
        }

        @Override
        public void checkStarted(boolean application) {
            if (spot != null) spot.requireStartedExecution(application);
            if (context.execution != null) context.execution.checkStarted(application);
            if (application) context.requireApplicationExecution();
        }

        @Override
        public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
            boolean paused = false;
            if (spot != null
                    && spot.tryStartExecution(application)
                            == ZLinkSpotCloseCallAccess.StartOutcome.PAUSED) {
                paused = true;
            }
            if (context.execution != null
                    && context.execution.tryStart(application)
                            == ZLinkSpotCloseCallAccess.StartOutcome.PAUSED) {
                paused = true;
            }
            if (application) context.requireApplicationExecution();
            return paused
                    ? ZLinkSpotCloseCallAccess.StartOutcome.PAUSED
                    : ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
        }

        @Override
        public boolean paused() {
            return context.execution != null && context.execution.paused();
        }

        @Override
        public void onResume(Runnable resume) {
            if (context.execution != null) context.execution.onResume(resume);
        }

        @Override
        public void lifecycleSettled() {
            if (context.execution != null) context.execution.lifecycleSettled();
        }
    }

    private void retainLifecycleBarrierOnRegistry(
            String actorId, CompletableFuture<Void> released) {
        lifecycleBarriers.put(actorId, released);
        released.whenComplete(
                (ignored, failure) -> {
                    if (stateLane.isOnLane()) lifecycleBarriers.remove(actorId, released);
                    else onRegistry(() -> lifecycleBarriers.remove(actorId, released));
                });
    }

    CompletionStage<ZLinkSerialExecutionQueue> relocationLaneAsync(String actorId) {
        return trackedTurnAsync(actorId).thenApply(turn -> turn.activation().relocationLane());
    }

    CompletionStage<Void> removeAsync(String actorId) {
        return removeAsync(actorId, null, false);
    }

    CompletionStage<Void> removeAsync(String actorId, Object incarnation) {
        return removeAsync(actorId, Objects.requireNonNull(incarnation, "incarnation"), true);
    }

    private CompletionStage<Void> removeAsync(
            String actorId, Object incarnation, boolean matchIncarnation) {
        CompletableFuture<Void> terminal = new CompletableFuture<>();
        return onRegistry(
                        () -> {
                            TeardownSetup existing = teardowns.get(actorId);
                            if (existing != null) {
                                if (existing.uncertain() == null) {
                                    return !matchIncarnation
                                                    || existing.incarnation() == incarnation
                                            ? new RemovalClaim(
                                                    null,
                                                    existing.teardown(),
                                                    null,
                                                    null,
                                                    null,
                                                    null,
                                                    null,
                                                    null)
                                            : new RemovalClaim(
                                                    null, COMPLETED, null, null, null, null, null,
                                                    null);
                                }
                                if (matchIncarnation && existing.incarnation() != incarnation) {
                                    return new RemovalClaim(
                                            null, COMPLETED, null, null, null, null, null, null);
                                }
                                UncertainClosing uncertain = existing.uncertain();
                                CompletableFuture<UncertainClosingOutcome> inFlight =
                                        uncertain.inFlight;
                                uncertain.inFlight = null;
                                QueuedTurn tracked = actorTargets.get(actorId);
                                ZLinkActorDispatchTarget target =
                                        tracked != null
                                                ? tracked.target()
                                                : uncertain.claimed.target();
                                ZLinkActorSerialExecutor activation =
                                        tracked != null
                                                ? tracked.activation()
                                                : uncertain.claimed.activation();
                                ZLinkActorDispatchTarget previousTarget =
                                        uncertain.registered.target();
                                ZLinkActorSerialExecutor previousActivation =
                                        uncertain.registered.activation();
                                if (previousActivation == activation) {
                                    previousTarget = null;
                                    previousActivation = null;
                                }
                                teardowns.put(
                                        actorId,
                                        new TeardownSetup(
                                                null,
                                                terminal,
                                                target,
                                                terminal,
                                                existing.incarnation(),
                                                null,
                                                activation,
                                                new HashSet<>(),
                                                null));
                                return new RemovalClaim(
                                        target,
                                        null,
                                        lifecycleBarriers.remove(actorId),
                                        existing.barrier(),
                                        activation,
                                        previousTarget,
                                        previousActivation,
                                        inFlight);
                            }
                            QueuedTurn tracked = actorTargets.get(actorId);
                            if (matchIncarnation
                                    && (tracked == null || tracked.incarnation() != incarnation)) {
                                return new RemovalClaim(
                                        null, COMPLETED, null, null, null, null, null, null);
                            }
                            teardowns.put(
                                    actorId,
                                    new TeardownSetup(
                                            null,
                                            terminal,
                                            null,
                                            terminal,
                                            tracked == null ? null : tracked.incarnation(),
                                            null,
                                            null,
                                            new HashSet<>(),
                                            null));
                            return new RemovalClaim(
                                    tracked == null ? null : tracked.target(),
                                    null,
                                    lifecycleBarriers.remove(actorId),
                                    null,
                                    tracked == null ? null : tracked.activation(),
                                    null,
                                    null,
                                    null);
                        })
                .thenCompose(
                        claim -> {
                            if (claim.barrier() != null) claim.barrier().complete(null);
                            if (claim.existingBarrier() != null) {
                                claim.existingBarrier().complete(null);
                            }
                            if (claim.inFlight() != null) {
                                claim.inFlight().complete(UncertainClosingOutcome.STILL_UNCERTAIN);
                            }
                            if (claim.existing() != null) {
                                // Local disposal joined a teardown that retires the queue even
                                // when its lifecycle turn was rejected by the execution gate.
                                return matchIncarnation
                                        ? claim.existing()
                                                .exceptionallyCompose(
                                                        ZLinkDiscardedExecutionException
                                                                ::afterRetirement)
                                        : claim.existing();
                            }
                            CompletionStage<Void> removed;
                            try {
                                CompletionStage<Void> primary =
                                        claim.target() == null
                                                ? CompletableFuture.completedFuture(null)
                                                : claim.target()
                                                        .removeActorQueueAsync(
                                                                actorId, claim.activation());
                                removed =
                                        claim.previousTarget() == null
                                                        || claim.previousActivation() == null
                                                ? primary
                                                : ZLinkHandlerStages.completeAll(
                                                        List.of(
                                                                () -> primary,
                                                                () ->
                                                                        claim.previousTarget()
                                                                                .removeActorQueueAsync(
                                                                                        actorId,
                                                                                        claim
                                                                                                .previousActivation())));
                            } catch (RuntimeException | Error failure) {
                                removed = CompletableFuture.failedFuture(failure);
                            }
                            removed.whenComplete(
                                    (ignored, removalFailure) ->
                                            onRegistry(
                                                            () -> {
                                                                if (removalFailure == null) {
                                                                    actorTargets.computeIfPresent(
                                                                            actorId,
                                                                            (id, turn) ->
                                                                                    turn
                                                                                                            .activation()
                                                                                                    == claim
                                                                                                            .activation()
                                                                                            ? null
                                                                                            : turn);
                                                                }
                                                                teardowns.computeIfPresent(
                                                                        actorId,
                                                                        (id, setup) ->
                                                                                setup.terminal()
                                                                                                == terminal
                                                                                        ? null
                                                                                        : setup);
                                                                return null;
                                                            })
                                                    .whenComplete(
                                                            (nothing, registrationFailure) -> {
                                                                Throwable failure =
                                                                        removalFailure == null
                                                                                ? registrationFailure
                                                                                : removalFailure;
                                                                if (failure == null) {
                                                                    terminal.complete(null);
                                                                } else {
                                                                    terminal.completeExceptionally(
                                                                            failure);
                                                                }
                                                            }));
                            return terminal;
                        });
    }

    CompletionStage<Void> enqueue(QueuedTurn turn, Supplier<CompletionStage<Void>> operation) {
        return enqueue(turn, null, operation);
    }

    CompletionStage<Void> enqueue(
            QueuedTurn turn,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> requestAdmission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Supplier<CompletionStage<Void>> turnOperation = () -> runTurn(turn, operation);
        CompletableFuture<Void> admission =
                requestAdmission == null ? new CompletableFuture<>() : requestAdmission;
        return enqueueAfterAdmission(
                admission,
                header,
                payload,
                accepted ->
                        turn.target()
                                .executeActor(
                                        turn.activation(),
                                        turnOperation,
                                        relocationRelease,
                                        accepted));
    }

    /** Enqueues a disconnect notification, which a running destroy of the Actor holds or drops. */
    CompletionStage<Void> enqueueDisconnect(
            QueuedTurn turn, Supplier<CompletionStage<Void>> operation) {
        return enqueueAfterAdmission(
                new CompletableFuture<>(),
                ignored ->
                        turn.target()
                                .executeActorDisconnect(
                                        turn.activation(), () -> runTurn(turn, operation)));
    }

    CompletionStage<Void> enqueue(
            QueuedTurn turn,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation) {
        return enqueue(turn, acceptedJournalRecord, operation, () -> {}, null);
    }

    CompletionStage<Void> enqueue(
            QueuedTurn turn,
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> submitAdmission) {
        Supplier<CompletionStage<Void>> turnOperation = () -> runTurn(turn, operation);
        CompletableFuture<Void> admission =
                submitAdmission == null ? new CompletableFuture<>() : submitAdmission;
        return enqueueAfterAdmission(
                admission,
                accepted ->
                        acceptedJournalRecord == null
                                ? turn.target()
                                        .executeActor(
                                                turn.activation(),
                                                turnOperation,
                                                relocationRelease,
                                                accepted)
                                : turn.target()
                                        .executeActor(
                                                turn.activation(),
                                                acceptedJournalRecord,
                                                turnOperation,
                                                relocationRelease,
                                                accepted));
    }

    CompletionStage<Void> enqueueLazyRecord(
            QueuedTurn turn,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return enqueueLazyRecord(
                turn,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                null,
                null,
                null);
    }

    CompletionStage<Void> enqueueLazyRecord(
            QueuedTurn turn,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> requestAdmission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Supplier<CompletionStage<Void>> turnOperation =
                ZLinkConfirmedReplay.wrap(operation, replay -> () -> runTurn(turn, replay));
        CompletableFuture<Void> admission =
                requestAdmission == null ? new CompletableFuture<>() : requestAdmission;
        return enqueueAfterAdmission(
                admission,
                header,
                payload,
                accepted ->
                        turn.target()
                                .executeActorLazyRecord(
                                        turn.activation(),
                                        acceptedJournalRecord,
                                        acceptedJournalRecordSizeHint,
                                        turnOperation,
                                        relocationRelease,
                                        accepted));
    }

    CompletionStage<Void> awaitTeardown(String actorId) {
        return onRegistry(
                        () -> {
                            TeardownSetup existing = teardowns.get(actorId);
                            return existing == null ? COMPLETED : existing.teardown();
                        })
                .thenCompose(terminal -> terminal);
    }

    /**
     * What a create call must see before it reads the Location Store (spec
     * 03-spot-actor/04-actor-model §6.5): the acceptance of the unfinished teardown that {@code
     * turn} asked for, or null when it asked for none.
     */
    CompletionStage<Void> acceptanceAskedBy(String actorId, ZLinkHandlerTurn turn) {
        return stateLane.awaitResult(
                () -> {
                    TeardownSetup running = teardowns.get(actorId);
                    return running == null
                                    || !running.turns().contains(turn)
                                    || running.teardown().toCompletableFuture().isDone()
                            ? null
                            : acceptance(running);
                });
    }

    /** The teardowns that have not ended, by Actor. */
    Map<String, CompletableFuture<Void>> runningTeardowns() {
        return stateLane.awaitResult(
                () -> {
                    var running = new HashMap<String, CompletableFuture<Void>>();
                    teardowns.forEach(
                            (actorId, setup) -> {
                                var teardown = setup.teardown().toCompletableFuture();
                                if (!teardown.isDone()) running.put(actorId, teardown);
                            });
                    return running;
                });
    }

    /**
     * Returns the {@code Closing} CAS decision stage for {@code actorId}, or {@code null} when no
     * teardown is registered. A teardown without a {@code Closing} CAS is accepted at registration.
     * When the previous CAS outcome is uncertain, this starts or joins an authority re-read.
     */
    CompletionStage<Boolean> closingDecision(String actorId) {
        Supplier<CompletionStage<Boolean>> decision =
                stateLane.awaitResult(
                        () -> {
                            TeardownSetup setup = teardowns.get(actorId);
                            if (setup == null) {
                                return null;
                            }
                            if (setup.uncertain() != null) {
                                var uncertain = setup.uncertain();
                                var resolution = claimUncertainResolutionLocked(actorId, uncertain);
                                return () ->
                                        driveUncertainResolution(
                                                        actorId, setup.uncertain(), resolution)
                                                .thenCompose(
                                                        outcome ->
                                                                switch (outcome) {
                                                                    case CLOSING ->
                                                                            CompletableFuture
                                                                                    .completedFuture(
                                                                                            true);
                                                                    case READY ->
                                                                            CompletableFuture
                                                                                    .completedFuture(
                                                                                            false);
                                                                    case STILL_UNCERTAIN ->
                                                                            CompletableFuture
                                                                                    .failedFuture(
                                                                                            uncertain
                                                                                                    .failure);
                                                                });
                            }
                            CompletionStage<Boolean> active = closingDecisionOf(setup);
                            return () -> active;
                        });
        return decision == null ? null : decision.get();
    }

    /**
     * Re-reads Store authority for every Actor teardown whose {@code Closing} CAS was uncertain.
     */
    CompletionStage<Void> reconcileUncertainDestroys() {
        return stateLane
                .runNowOrQueue(
                        () -> {
                            var work =
                                    new java.util.ArrayList<
                                            java.util.function.Supplier<
                                                    CompletionStage<UncertainClosingOutcome>>>();
                            teardowns.forEach(
                                    (actorId, setup) -> {
                                        if (setup.uncertain() != null) {
                                            var resolution =
                                                    claimUncertainResolutionLocked(
                                                            actorId, setup.uncertain());
                                            work.add(
                                                    () ->
                                                            driveUncertainResolution(
                                                                    actorId,
                                                                    setup.uncertain(),
                                                                    resolution));
                                        }
                                    });
                            return work;
                        })
                .thenCompose(
                        work ->
                                CompletableFuture.allOf(
                                        work.stream()
                                                .map(
                                                        start ->
                                                                start.get()
                                                                        .toCompletableFuture()
                                                                        .handle(
                                                                                (ignored,
                                                                                        failure) ->
                                                                                        null))
                                                .toArray(CompletableFuture[]::new)));
    }

    /** Snapshot of pending and accepted destroys for host relocation inventory (§12). */
    record DestroyClosingState(
            java.util.Set<String> accepted, List<CompletableFuture<Void>> pendingDecisions) {}

    /**
     * Whether the {@code Closing} write of this incarnation is still undecided. The execution right
     * asks this while it holds its own lane, so this must not wait for the registry.
     */
    boolean hasUncertainClosing(String actorId, Object incarnation) {
        TeardownSetup setup = teardowns.get(actorId);
        return setup != null && setup.uncertain() != null && setup.incarnation() == incarnation;
    }

    DestroyClosingState destroyClosingState() {
        return stateLane.awaitResult(
                () -> {
                    var accepted = new HashSet<String>();
                    var pending = new java.util.ArrayList<CompletableFuture<Void>>();
                    teardowns.forEach(
                            (actorId, setup) -> {
                                var accept = setup.accepted();
                                if (setup.uncertain() != null) {
                                    pending.add(new CompletableFuture<>());
                                } else if (accept == null) {
                                    accepted.add(actorId);
                                } else if (!accept.isDone()) {
                                    pending.add(accept);
                                } else if (!accept.isCompletedExceptionally()) {
                                    accepted.add(actorId);
                                }
                            });
                    return new DestroyClosingState(
                            java.util.Set.copyOf(accepted), List.copyOf(pending));
                });
    }

    /**
     * Waits for every in-flight {@code Closing} CAS and starts or joins authority re-reads for any
     * teardown whose previous {@code Closing} CAS was uncertain.
     */
    CompletionStage<Void> awaitPendingDestroyDecisions() {
        return stateLane
                .runNowOrQueue(
                        () -> {
                            var pending = new java.util.ArrayList<CompletionStage<?>>();
                            teardowns.forEach(
                                    (actorId, setup) -> {
                                        if (setup.uncertain() != null) {
                                            var resolution =
                                                    claimUncertainResolutionLocked(
                                                            actorId, setup.uncertain());
                                            pending.add(
                                                    driveUncertainResolution(
                                                            actorId,
                                                            setup.uncertain(),
                                                            resolution));
                                        } else if (setup.accepted() != null
                                                && !setup.accepted().isDone()) {
                                            pending.add(setup.accepted());
                                        }
                                    });
                            return pending;
                        })
                .thenCompose(
                        pending ->
                                CompletableFuture.allOf(
                                        pending.stream()
                                                .map(
                                                        stage ->
                                                                stage.toCompletableFuture()
                                                                        .handle(
                                                                                (ignored,
                                                                                        failure) ->
                                                                                        null))
                                                .toArray(CompletableFuture[]::new)));
    }

    private static CompletionStage<Boolean> closingDecisionOf(TeardownSetup setup) {
        var accept = setup.accepted();
        if (accept == null) {
            return CompletableFuture.completedFuture(true);
        }
        return accept.handle(
                        (ignored, failure) -> {
                            if (failure == null) {
                                return CompletableFuture.completedFuture(true);
                            }
                            if (ZLinkRelocationClosingRace.isUncertainCommit(failure)) {
                                return CompletableFuture.<Boolean>failedFuture(failure);
                            }
                            return CompletableFuture.completedFuture(false);
                        })
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> beginTeardown(String actorId, Supplier<CompletionStage<Void>> cleanup) {
        return beginTeardown(actorId, null, cleanup);
    }

    CompletionStage<Void> beginTeardown(
            String actorId, Object incarnation, Supplier<CompletionStage<Void>> cleanup) {
        ZLinkHandlerTurn ownTurn = turnToFollow(actorId, null, Caller.current());
        return registerAcceptedTeardown(actorId, incarnation, () -> COMPLETED, cleanup, ownTurn)
                // Stop and ownership loss wait for the terminal. A call in the Actor's own turn
                // would wait for itself.
                .thenCompose(setup -> ownTurn == null ? setup.teardown() : acceptance(setup));
    }

    /**
     * Registers this teardown or joins one that is accepted. A joined destroy whose Closing CAS
     * failed left the Actor as it was and is no longer registered, so the registration is made
     * again; each repetition follows a different refused destroy. A destroy whose Closing CAS has
     * an unknown result stays registered, and this teardown takes it over.
     */
    private CompletionStage<TeardownSetup> registerAcceptedTeardown(
            String actorId,
            Object incarnation,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup,
            ZLinkHandlerTurn ownTurn) {
        return registerTeardown(actorId, incarnation, beforeStart, cleanup, null, null, ownTurn)
                .thenCompose(
                        setup ->
                                acceptance(setup)
                                        .<CompletionStage<TeardownSetup>>handle(
                                                (accepted, refused) ->
                                                        refused == null
                                                                ? CompletableFuture.completedFuture(
                                                                        setup)
                                                                : afterRefusedDestroy(
                                                                        actorId,
                                                                        incarnation,
                                                                        beforeStart,
                                                                        cleanup,
                                                                        ownTurn))
                                        .thenCompose(registered -> registered));
    }

    private CompletionStage<TeardownSetup> afterRefusedDestroy(
            String actorId,
            Object incarnation,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup,
            ZLinkHandlerTurn ownTurn) {
        return onRegistry(
                        () -> {
                            var registered = teardowns.get(actorId);
                            return registered == null ? null : registered.uncertain();
                        })
                .thenCompose(
                        uncertain -> {
                            if (uncertain == null) {
                                return registerAcceptedTeardown(
                                        actorId, incarnation, beforeStart, cleanup, ownTurn);
                            }
                            return takeOverUncertainClosing(
                                            actorId, uncertain, null, beforeStart, cleanup, ownTurn)
                                    .thenCompose(
                                            active ->
                                                    active != null
                                                            ? CompletableFuture.completedFuture(
                                                                    active)
                                                            : settled(uncertain)
                                                                    .thenCompose(
                                                                            ignored ->
                                                                                    registerAcceptedTeardown(
                                                                                            actorId,
                                                                                            incarnation,
                                                                                            beforeStart,
                                                                                            cleanup,
                                                                                            ownTurn)));
                        });
    }

    /** Ends when the admission of the destroy is open again. That needs no Store. */
    private CompletionStage<Void> settled(UncertainClosing uncertain) {
        return this.<CompletableFuture<UncertainClosingOutcome>>onRegistry(
                        () -> uncertain.reopening ? uncertain.inFlight : null)
                .thenCompose(
                        reopening ->
                                reopening == null
                                        ? COMPLETED
                                        : reopening.copy().thenApply(ignored -> null));
    }

    CompletionStage<CompletionStage<Void>> registerTeardown(
            String actorId,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup) {
        return registerTeardown(actorId, null, beforeStart, cleanup);
    }

    CompletionStage<CompletionStage<Void>> registerTeardown(
            String actorId,
            Object incarnation,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup) {
        return registerAcceptedTeardown(actorId, incarnation, beforeStart, cleanup, null)
                .thenApply(TeardownSetup::teardown);
    }

    /**
     * Returns with the result of the Closing CAS, wherever it was called and whether it started the
     * destroy or joined it (spec 03-spot-actor/04-actor-model §6.8).
     *
     * @param place the dispatch target of the Spot that the Actor is in, or null when unknown
     * @param caller where the public call was made, or null for a command of another node
     * @param reportCleanupFailure receives a failure of the steps after the Closing CAS, which no
     *     call returns, once for each destroy that was started
     */
    CompletionStage<Void> destroy(
            String actorId,
            Object incarnation,
            ZLinkActorDispatchTarget place,
            Caller caller,
            Supplier<CompletionStage<Void>> publishClosing,
            Consumer<BooleanSupplier> closeAdmission,
            Supplier<CompletionStage<Void>> reopenAdmission,
            Supplier<CompletionStage<Void>> cleanup,
            Consumer<Throwable> reportCleanupFailure) {
        return destroy(
                actorId,
                incarnation,
                place,
                caller,
                publishClosing,
                () -> CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN),
                closeAdmission,
                reopenAdmission,
                cleanup,
                reportCleanupFailure);
    }

    CompletionStage<Void> destroy(
            String actorId,
            Object incarnation,
            ZLinkActorDispatchTarget place,
            Caller caller,
            Supplier<CompletionStage<Void>> publishClosing,
            Supplier<CompletionStage<UncertainClosingOutcome>> resolveClosing,
            Consumer<BooleanSupplier> closeAdmission,
            Supplier<CompletionStage<Void>> reopenAdmission,
            Supplier<CompletionStage<Void>> cleanup,
            Consumer<Throwable> reportCleanupFailure) {
        return registerTeardown(
                        actorId,
                        incarnation,
                        publishClosing,
                        resolveClosing,
                        cleanup,
                        closeAdmission,
                        reopenAdmission,
                        reportCleanupFailure,
                        turnToFollow(actorId, place, caller))
                .thenCompose(
                        setup -> {
                            if (setup.terminal() != null) {
                                setup.accepted()
                                        .thenRun(
                                                () ->
                                                        setup.terminal()
                                                                .whenComplete(
                                                                        (ended, failure) -> {
                                                                            if (failure != null)
                                                                                reportCleanupFailure
                                                                                        .accept(
                                                                                                failure);
                                                                        }));
                            } else if (setup.uncertain() != null) {
                                var uncertain = setup.uncertain();
                                var resolution =
                                        onRegistry(
                                                () ->
                                                        claimUncertainResolutionLocked(
                                                                actorId, uncertain));
                                return resolution
                                        .thenCompose(
                                                claimed ->
                                                        driveUncertainResolution(
                                                                actorId,
                                                                setup.uncertain(),
                                                                claimed))
                                        .thenCompose(
                                                outcome ->
                                                        switch (outcome) {
                                                            case CLOSING -> COMPLETED;
                                                            case READY ->
                                                                    destroy(
                                                                            actorId,
                                                                            incarnation,
                                                                            place,
                                                                            caller,
                                                                            publishClosing,
                                                                            resolveClosing,
                                                                            closeAdmission,
                                                                            reopenAdmission,
                                                                            cleanup,
                                                                            reportCleanupFailure);
                                                            case STILL_UNCERTAIN ->
                                                                    CompletableFuture.failedFuture(
                                                                            uncertain.failure);
                                                        });
                            }
                            return acceptance(setup);
                        });
    }

    /** Starts a teardown or joins the running one. Only the call that started it has a terminal. */
    private CompletionStage<TeardownSetup> registerTeardown(
            String actorId,
            Object incarnation,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup,
            Consumer<BooleanSupplier> closeAdmission,
            Supplier<CompletionStage<Void>> reopenAdmission,
            ZLinkHandlerTurn turn) {
        return registerTeardown(
                actorId,
                incarnation,
                beforeStart,
                () -> CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN),
                cleanup,
                closeAdmission,
                reopenAdmission,
                ignored -> {},
                turn);
    }

    private CompletionStage<TeardownSetup> registerTeardown(
            String actorId,
            Object incarnation,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<UncertainClosingOutcome>> resolveClosing,
            Supplier<CompletionStage<Void>> cleanup,
            Consumer<BooleanSupplier> closeAdmission,
            Supplier<CompletionStage<Void>> reopenAdmission,
            Consumer<Throwable> reportCleanupFailure,
            ZLinkHandlerTurn turn) {
        return onRegistry(
                        () -> {
                            TeardownSetup existing = teardowns.get(actorId);
                            QueuedTurn tracked = actorTargets.get(actorId);
                            Object current =
                                    existing != null
                                            ? existing.incarnation()
                                            : tracked == null ? incarnation : tracked.incarnation();
                            requireSameIncarnation(incarnation, current);
                            if (existing != null) {
                                // A failed teardown stays registered; no turn waits for it.
                                if (turn != null
                                        && !existing.teardown().toCompletableFuture().isDone()) {
                                    existing.turns().add(turn);
                                }
                                if (existing.uncertain() != null) {
                                    return existing.asJoiner(current);
                                }
                                return new TeardownSetup(
                                        existing.accepted(),
                                        existing.teardown(),
                                        null,
                                        null,
                                        current,
                                        null,
                                        null,
                                        existing.turns(),
                                        null);
                            }
                            CompletableFuture<Void> terminal = new CompletableFuture<>();
                            TeardownSetup setup =
                                    new TeardownSetup(
                                            closeAdmission == null
                                                    ? null
                                                    : new CompletableFuture<>(),
                                            terminal,
                                            tracked == null ? null : tracked.target(),
                                            terminal,
                                            current,
                                            closeAdmission == null
                                                    ? lifecycleBarriers.remove(actorId)
                                                    : lifecycleBarriers.get(actorId),
                                            tracked == null ? null : tracked.activation(),
                                            new HashSet<>(),
                                            null);
                            if (turn != null) setup.turns().add(turn);
                            // Reserve the operation before consulting another registry or claiming
                            // a queue.
                            // Concurrent lifecycle requests join this terminal even while
                            // resolution waits.
                            teardowns.put(actorId, setup);
                            return setup;
                        })
                .thenCompose(
                        setup -> {
                            if (setup.terminal() == null)
                                return CompletableFuture.completedFuture(setup);
                            if (closeAdmission == null && setup.barrier() != null) {
                                setup.barrier().complete(null);
                            }
                            CompletionStage<ZLinkActorDispatchTarget.ActivationSnapshot>
                                    resolution =
                                            ZLinkHandlerStages.fromStageSupplier(
                                                    () -> targetResolver.apply(actorId));
                            return resolution
                                    .thenCompose(
                                            snapshot ->
                                                    onRegistry(
                                                            () -> {
                                                                Object current =
                                                                        snapshot == null
                                                                                ? null
                                                                                : snapshot
                                                                                        .incarnation();
                                                                requireSameIncarnation(
                                                                        setup.incarnation(),
                                                                        current);
                                                                return current == null
                                                                        ? null
                                                                        : new TeardownSetup(
                                                                                setup.accepted(),
                                                                                setup.teardown(),
                                                                                snapshot.target()
                                                                                                == null
                                                                                        ? legacyTarget
                                                                                        : snapshot
                                                                                                .target(),
                                                                                setup.terminal(),
                                                                                current,
                                                                                setup.barrier(),
                                                                                setup.activation(),
                                                                                setup.turns(),
                                                                                null);
                                                            }))
                                    .thenCompose(
                                            resolved -> {
                                                if (resolved == null) {
                                                    if (setup.accepted() != null) {
                                                        throw ZLinkFrameworkErrorOrigin.framework(
                                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                                "Actor disappeared before destroy");
                                                    }
                                                    completeTeardown(actorId, setup, null, null);
                                                    return CompletableFuture.<Void>completedFuture(
                                                            null);
                                                }
                                                CompletionStage<ZLinkActorSerialExecutor>
                                                        activation =
                                                                ZLinkHandlerStages
                                                                        .fromStageSupplier(
                                                                                () ->
                                                                                        resolved.target()
                                                                                                .claimActorQueue(
                                                                                                        actorId));
                                                return activation.thenCompose(
                                                        accepted -> {
                                                            TeardownSetup claimed =
                                                                    new TeardownSetup(
                                                                            resolved.accepted(),
                                                                            resolved.teardown(),
                                                                            resolved.target(),
                                                                            resolved.terminal(),
                                                                            resolved.incarnation(),
                                                                            resolved.barrier(),
                                                                            accepted,
                                                                            resolved.turns(),
                                                                            null);
                                                            return onRegistry(
                                                                            () ->
                                                                                    actorTargets
                                                                                            .put(
                                                                                                    actorId,
                                                                                                    new QueuedTurn(
                                                                                                            actorId,
                                                                                                            claimed
                                                                                                                    .target(),
                                                                                                            claimed
                                                                                                                    .incarnation(),
                                                                                                            accepted)))
                                                                    .thenCompose(
                                                                            previousTurn ->
                                                                                    closeAdmission
                                                                                                    != null
                                                                                            ? publishDestroy(
                                                                                                    actorId,
                                                                                                    claimed,
                                                                                                    setup,
                                                                                                    beforeStart,
                                                                                                    resolveClosing,
                                                                                                    closeAdmission,
                                                                                                    reopenAdmission,
                                                                                                    previousTurn,
                                                                                                    turn,
                                                                                                    cleanup,
                                                                                                    reportCleanupFailure)
                                                                                            : startRegisteredTeardown(
                                                                                                    actorId,
                                                                                                    claimed,
                                                                                                    setup,
                                                                                                    beforeStart,
                                                                                                    cleanup));
                                                        });
                                            })
                                    .handle(
                                            (ignored, failure) -> {
                                                if (failure != null) {
                                                    if (setup.accepted() == null) {
                                                        completeTeardown(
                                                                actorId, setup, null, failure);
                                                    } else {
                                                        rejectDestroy(
                                                                actorId, setup, failure, COMPLETED,
                                                                () -> {});
                                                    }
                                                }
                                                return setup;
                                            });
                        });
    }

    /** A teardown without a Closing CAS (stop, ownership loss) is accepted by its registration. */
    private static CompletionStage<Void> acceptance(TeardownSetup setup) {
        return setup.accepted() == null ? COMPLETED : setup.accepted();
    }

    private void rejectDestroy(
            String actorId,
            TeardownSetup setup,
            Throwable failure,
            CompletionStage<Void> reopenAdmission,
            Runnable rollbackOnRegistry) {
        reopenAdmission
                .handle(
                        (ignored, rollbackFailure) -> {
                            if (rollbackFailure != null && rollbackFailure != failure) {
                                failure.addSuppressed(rollbackFailure);
                            }
                            return null;
                        })
                .thenCompose(
                        ignored ->
                                onRegistry(
                                        () -> {
                                            rollbackOnRegistry.run();
                                            return teardowns.remove(actorId, setup);
                                        }))
                .whenComplete(
                        (removed, error) -> {
                            if (error != null && error != failure) {
                                failure.addSuppressed(error);
                            }
                            setup.accepted().completeExceptionally(failure);
                            setup.terminal().completeExceptionally(failure);
                            if (setup.incarnation()
                                            instanceof ZLinkActorRuntime.DefaultActorContext context
                                    && context.execution != null) {
                                context.execution.lifecycleSettled();
                            }
                        });
    }

    private CompletionStage<Void> startRegisteredTeardown(
            String actorId,
            TeardownSetup claimed,
            TeardownSetup registered,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup) {
        return ZLinkHandlerStages.fromStageSupplier(beforeStart)
                .handle(
                        (ignored, failure) -> {
                            var teardown =
                                    failure == null
                                            ? cleanup
                                            : (Supplier<CompletionStage<Void>>)
                                                    () ->
                                                            ZLinkHandlerStages.completeAll(
                                                                    List.of(
                                                                            () ->
                                                                                    CompletableFuture
                                                                                            .failedFuture(
                                                                                                    failure),
                                                                            cleanup));
                            startTeardown(actorId, claimed, registered, teardown);
                            return null;
                        });
    }

    private CompletionStage<Void> publishDestroy(
            String actorId,
            TeardownSetup claimed,
            TeardownSetup registered,
            Supplier<CompletionStage<Void>> publishClosing,
            Supplier<CompletionStage<UncertainClosingOutcome>> resolveClosing,
            Consumer<BooleanSupplier> closeAdmission,
            Supplier<CompletionStage<Void>> reopenAdmission,
            QueuedTurn previousTurn,
            ZLinkHandlerTurn startingTurn,
            Supplier<CompletionStage<Void>> cleanup,
            Consumer<Throwable> reportCleanupFailure) {
        var lane = claimed.activation().relocationLane();
        var attempt = registered.accepted();
        try {
            if (ZLinkSpotCloseCallAccess.relocating(lane)) {
                throw ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Actor is sealed for relocation: " + actorId);
            }
            closeAdmission.accept(
                    () -> ZLinkSpotCloseCallAccess.sealActorDestroyAdmission(lane, attempt));
        } catch (RuntimeException failure) {
            // Admission was refused before this attempt sealed anything; return the claimed turn.
            rejectDestroy(
                    actorId,
                    registered,
                    failure,
                    COMPLETED,
                    () -> actorTargets.compute(actorId, (id, turn) -> previousTurn));
            return COMPLETED;
        }
        var previous = registered.activation();
        if (previous != null && previous.relocationLane() != lane) {
            ZLinkSpotCloseCallAccess.sealActorDestroyAdmission(previous.relocationLane(), attempt);
        }
        return ZLinkHandlerStages.fromStageSupplier(publishClosing)
                .<CompletionStage<Void>>handle(
                        (ignored, failure) -> {
                            if (failure != null) {
                                if (ZLinkRelocationClosingRace.isUncertainCommit(failure)) {
                                    // Commit state is unknown: keep admission sealed and attach the
                                    // recovery record so heartbeat, retry destroy, and relocation
                                    // share the same authority re-read.
                                    var uncertain =
                                            new UncertainClosing(
                                                    claimed,
                                                    registered,
                                                    previousTurn,
                                                    resolveClosing,
                                                    reopenAdmission,
                                                    cleanup,
                                                    reportCleanupFailure,
                                                    failure);
                                    var uncertainSetup = registered.withUncertain(uncertain);
                                    return this.<Void>onRegistry(
                                                    () -> {
                                                        teardowns.computeIfPresent(
                                                                actorId,
                                                                (id, current) ->
                                                                        current.terminal()
                                                                                        == registered
                                                                                                .terminal()
                                                                                ? uncertainSetup
                                                                                : current);
                                                        return null;
                                                    })
                                            .whenComplete(
                                                    (done, error) -> {
                                                        registered
                                                                .accepted()
                                                                .completeExceptionally(failure);
                                                        registered
                                                                .terminal()
                                                                .completeExceptionally(failure);
                                                    });
                                }
                                rejectDestroy(
                                        actorId,
                                        registered,
                                        failure,
                                        ZLinkHandlerStages.fromStageSupplier(reopenAdmission),
                                        () -> {
                                            // The previous dispatch target still owns its barrier.
                                            actorTargets.compute(
                                                    actorId, (id, turn) -> previousTurn);
                                            for (var closingLane :
                                                    closingLanes(claimed, registered)) {
                                                ZLinkSpotCloseCallAccess
                                                        .reopenActorDestroyAdmission(
                                                                closingLane, attempt);
                                            }
                                        });
                            } else {
                                if (registered.barrier() != null) {
                                    registered.barrier().complete(null);
                                }
                                // The seal above already refuses new work. The rest of the
                                // destroy follows the turn that started it (§6.8).
                                (startingTurn == null ? COMPLETED : startingTurn.ended())
                                        .whenComplete(
                                                (ended, ignoredFailure) ->
                                                        startTeardown(
                                                                actorId,
                                                                claimed,
                                                                registered,
                                                                cleanup));
                                claimed.accepted().complete(null);
                            }
                            return COMPLETED;
                        })
                .thenCompose(stage -> stage);
    }

    private ClaimedResolution claimUncertainResolutionLocked(
            String actorId, UncertainClosing uncertain) {
        var registered = teardowns.get(actorId);
        if (registered == null || registered.uncertain() != uncertain) {
            return new ClaimedResolution(
                    CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN),
                    false);
        }
        if (uncertain.inFlight != null) {
            return new ClaimedResolution(uncertain.inFlight, false);
        }
        var created = new CompletableFuture<UncertainClosingOutcome>();
        uncertain.inFlight = created;
        return new ClaimedResolution(created, true);
    }

    private CompletionStage<UncertainClosingOutcome> driveUncertainResolution(
            String actorId, UncertainClosing uncertain, ClaimedResolution claimed) {
        if (!claimed.owner() || claimed.future().isDone()) {
            return claimed.future().copy();
        }
        var result = claimed.future();
        CompletionStage<UncertainClosingOutcome> read;
        try {
            read = uncertain.resolve.get();
        } catch (RuntimeException failure) {
            read = CompletableFuture.completedFuture(UncertainClosingOutcome.STILL_UNCERTAIN);
        }
        read.handle(
                        (outcome, error) ->
                                error != null || outcome == null
                                        ? UncertainClosingOutcome.STILL_UNCERTAIN
                                        : outcome)
                .whenComplete(
                        (outcome, ignored) -> {
                            switch (outcome) {
                                case CLOSING -> promoteUncertainClosing(actorId, uncertain, result);
                                case READY -> reopenUncertainClosing(actorId, uncertain, result);
                                case STILL_UNCERTAIN ->
                                        leaveUncertainClosing(uncertain, result, outcome);
                            }
                        });
        return result.copy();
    }

    private void promoteUncertainClosing(
            String actorId,
            UncertainClosing uncertain,
            CompletableFuture<UncertainClosingOutcome> result) {
        takeOverUncertainClosing(
                        actorId,
                        uncertain,
                        CompletableFuture.completedFuture(null),
                        () -> COMPLETED,
                        uncertain.cleanup,
                        null)
                .whenComplete(
                        (active, error) -> {
                            if (active != null) {
                                active.terminal()
                                        .whenComplete(
                                                (ended, cleanupError) -> {
                                                    if (cleanupError != null) {
                                                        uncertain.reportCleanupFailure.accept(
                                                                cleanupError);
                                                    }
                                                });
                            }
                            result.complete(UncertainClosingOutcome.CLOSING);
                        });
    }

    /**
     * Replaces the registration of a destroy whose Closing CAS has an unknown result with a
     * teardown that runs {@code cleanup}. Returns null when that destroy is no longer registered or
     * its admission is being opened again.
     */
    private CompletionStage<TeardownSetup> takeOverUncertainClosing(
            String actorId,
            UncertainClosing uncertain,
            CompletableFuture<Void> accepted,
            Supplier<CompletionStage<Void>> beforeStart,
            Supplier<CompletionStage<Void>> cleanup,
            ZLinkHandlerTurn turn) {
        return onRegistry(
                        () -> {
                            var registered = teardowns.get(actorId);
                            if (uncertain.reopening
                                    || registered == null
                                    || registered.uncertain() != uncertain) {
                                return null;
                            }
                            if (turn != null) registered.turns().add(turn);
                            var terminal = new CompletableFuture<Void>();
                            var active =
                                    new TeardownSetup(
                                            accepted,
                                            terminal,
                                            uncertain.claimed.target(),
                                            terminal,
                                            uncertain.claimed.incarnation(),
                                            registered.barrier(),
                                            uncertain.claimed.activation(),
                                            registered.turns(),
                                            null);
                            teardowns.put(actorId, active);
                            return active;
                        })
                .thenCompose(
                        active -> {
                            if (active == null) return CompletableFuture.completedFuture(null);
                            if (active.barrier() != null) active.barrier().complete(null);
                            return startRegisteredTeardown(
                                            actorId,
                                            active,
                                            uncertain.registered,
                                            beforeStart,
                                            cleanup)
                                    .thenApply(ignored -> active);
                        });
    }

    private void reopenUncertainClosing(
            String actorId,
            UncertainClosing uncertain,
            CompletableFuture<UncertainClosingOutcome> result) {
        onRegistry(
                        () -> {
                            var registered = teardowns.get(actorId);
                            uncertain.reopening =
                                    registered != null && registered.uncertain() == uncertain;
                            return uncertain.reopening;
                        })
                .thenCompose(
                        owned ->
                                owned
                                        ? ZLinkHandlerStages.fromStageSupplier(
                                                        uncertain.reopenAdmission)
                                                .thenCompose(
                                                        ignored ->
                                                                removeReopenedDestroy(
                                                                        actorId, uncertain))
                                        : COMPLETED)
                .whenComplete(
                        (ignored, error) -> {
                            if (error != null) {
                                uncertain.failure.addSuppressed(error);
                                leaveUncertainClosing(
                                        uncertain, result, UncertainClosingOutcome.STILL_UNCERTAIN);
                                return;
                            }
                            result.complete(UncertainClosingOutcome.READY);
                        });
    }

    private CompletionStage<Void> removeReopenedDestroy(
            String actorId, UncertainClosing uncertain) {
        return onRegistry(
                        () -> {
                            var registered = teardowns.get(actorId);
                            if (registered == null || registered.uncertain() != uncertain) {
                                return null;
                            }
                            actorTargets.compute(actorId, (id, turn) -> uncertain.previousTurn);
                            var attempt = uncertain.registered.accepted();
                            for (var lane : closingLanes(uncertain.claimed, uncertain.registered)) {
                                ZLinkSpotCloseCallAccess.reopenActorDestroyAdmission(lane, attempt);
                            }
                            teardowns.remove(actorId, registered);
                            return registered.incarnation();
                        })
                .thenAccept(
                        incarnation -> {
                            if (incarnation instanceof ZLinkActorRuntime.DefaultActorContext context
                                    && context.execution != null) {
                                context.execution.lifecycleSettled();
                            }
                        });
    }

    private void leaveUncertainClosing(
            UncertainClosing uncertain,
            CompletableFuture<UncertainClosingOutcome> result,
            UncertainClosingOutcome outcome) {
        onRegistry(
                        () -> {
                            if (uncertain.inFlight == result) {
                                uncertain.inFlight = null;
                                uncertain.reopening = false;
                            }
                            return null;
                        })
                .whenComplete((ignored, error) -> result.complete(outcome));
    }

    private static void requireSameIncarnation(Object expected, Object current) {
        if (expected != null && current != null && current != expected) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor teardown does not match the current incarnation");
        }
    }

    CompletionStage<Void> enqueueBarrier(
            String actorId, Supplier<CompletionStage<Void>> operation) {
        CompletableFuture<Void> released = new CompletableFuture<>();
        return trackedTurnAsync(actorId)
                .thenCompose(
                        resolved ->
                                onRegistry(
                                        () -> {
                                            QueuedTurn tracked =
                                                    actorTargets.computeIfAbsent(
                                                            actorId, ignored -> resolved);
                                            retainLifecycleBarrierOnRegistry(actorId, released);
                                            return tracked;
                                        }))
                .thenCompose(
                        turn ->
                                turn.activation()
                                        .executeLifecycleNext(() -> runTurn(turn, operation), null))
                .whenComplete(
                        (ignored, error) -> {
                            released.complete(null);
                        });
    }

    CompletionStage<Boolean> abortAsync(String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return trackedTurnAsync(actorId)
                .thenCompose(turn -> turn.activation().abortRelocation(seal));
    }

    CompletionStage<Optional<ZLinkRetainedSerialQueueCommit.Commit>> retainCommitAsync(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return trackedTurnAsync(actorId)
                .thenCompose(turn -> turn.activation().retainRelocationCommit(seal));
    }

    CompletionStage<Void> awaitQuiescence() {
        return onRegistry(
                        () ->
                                Map.entry(
                                        Map.copyOf(actorTargets),
                                        teardowns.values().stream()
                                                .map(TeardownSetup::teardown)
                                                .toList()))
                .thenCompose(
                        snapshot -> {
                            CompletableFuture<?>[] barriers =
                                    Stream.concat(
                                                    snapshot.getKey().entrySet().stream()
                                                            .map(
                                                                    entry ->
                                                                            entry.getValue()
                                                                                    .activation()
                                                                                    .awaitQuiescence()),
                                                    snapshot.getValue().stream())
                                            .map(CompletionStage::toCompletableFuture)
                                            .toArray(CompletableFuture[]::new);
                            return CompletableFuture.allOf(barriers);
                        });
    }

    <T> CompletionStage<T> runTurn(QueuedTurn turn, Supplier<CompletionStage<T>> operation) {
        String actorId = turn.actorId();
        try (systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext.Scope
                        ignored =
                                systems.zlink.framework.runtime.internal.handlers
                                        .ZLinkSuspendInvocationContext.enterActorDispatch(actorId);
                ZLinkDeferredActorJoinScope.Scope joins =
                        ZLinkDeferredActorJoinScope.enter(
                                runtimeScope,
                                Objects.requireNonNull(turn.incarnation(), "actor incarnation"),
                                actorId)) {
            CompletionStage<T> handler = operation.get();
            CompletableFuture<T> completed = new CompletableFuture<>();
            joins.finish(handler, null)
                    .whenComplete(
                            (nothing, error) -> {
                                if (error != null) {
                                    completed.completeExceptionally(error);
                                    return;
                                }
                                handler.whenComplete(
                                        (value, handlerError) -> {
                                            if (handlerError != null) {
                                                completed.completeExceptionally(handlerError);
                                            } else {
                                                completed.complete(value);
                                            }
                                        });
                            });
            return completed;
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private CompletionStage<Void> enqueueAfterAdmission(
            CompletableFuture<Void> admission,
            Function<CompletableFuture<Void>, CompletionStage<Void>> enqueue) {
        return enqueueAfterAdmission(admission, null, null, enqueue);
    }

    private CompletionStage<Void> enqueueAfterAdmission(
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload,
            Function<CompletableFuture<Void>, CompletionStage<Void>> enqueue) {
        var ownership =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                        .transferToQueuedJob();
        CompletionStage<Void> queued;
        try {
            try (var scope =
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .enterQueued(ownership)) {
                queued = enqueue.apply(admission);
            }
        } catch (RuntimeException | Error failure) {
            queued = CompletableFuture.failedFuture(failure);
        }
        CompletableFuture<Void> closed =
                systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                        .newCancellationFuture();
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                closed, queued);
        queued.whenComplete(
                (ignored, error) -> {
                    if (ownership != null) ownership.close();
                    if (error == null) {
                        closed.complete(null);
                        return;
                    }
                    Throwable cause = error;
                    while ((cause instanceof CompletionException
                                    || cause instanceof ExecutionException)
                            && cause.getCause() != null) cause = cause.getCause();
                    if (header != null && header.relocationRedirect() != null) {
                        if (ZLinkRelocatedOwnerFailure.matches(cause)) {
                            // The local candidate never ran. Preserve its operation and reply route
                            // through Message Follow (routing spec §2.5), and complete admission
                            // only after the relay accepts the frames.
                            try {
                                if (header.tryRedirect(payload)) {
                                    admission.complete(null);
                                    closed.complete(null);
                                    return;
                                }
                            } catch (RuntimeException redirectFailure) {
                                cause.addSuppressed(redirectFailure);
                            }
                        }
                        admission.completeExceptionally(cause);
                        closed.completeExceptionally(cause);
                        return;
                    }
                    admission.completeExceptionally(error);
                    closed.completeExceptionally(error);
                });
        return closed;
    }

    private static List<ZLinkSerialExecutionQueue> closingLanes(
            TeardownSetup setup, TeardownSetup previous) {
        return Stream.of(previous.activation(), setup.activation())
                .filter(Objects::nonNull)
                .map(ZLinkActorSerialExecutor::relocationLane)
                .distinct()
                .toList();
    }

    private void startTeardown(
            String actorId,
            TeardownSetup setup,
            TeardownSetup previous,
            Supplier<CompletionStage<Void>> cleanup) {
        try {
            var lanes = closingLanes(setup, previous);
            lanes.forEach(ZLinkSerialExecutionQueue::sealClosingAdmission);
            ZLinkHandlerStages.completeAll(
                            lanes.stream()
                                    .<Supplier<? extends CompletionStage<Void>>>map(
                                            lane ->
                                                    () ->
                                                            lane.awaitQuiescence(
                                                                    ZLinkSerialExecutionQueue
                                                                            .Quiescence
                                                                            .APPLICATION))
                                    .toList())
                    .thenCompose(
                            ignored ->
                                    setup.activation()
                                            .executeLifecycle(
                                                    () -> {
                                                        try (var actorTurn =
                                                                systems.zlink.framework.runtime
                                                                        .internal.handlers
                                                                        .ZLinkSuspendInvocationContext
                                                                        .enterActorDispatch(
                                                                                actorId)) {
                                                            return cleanup.get();
                                                        }
                                                    }))
                    .whenComplete(
                            (ignored, error) -> completeTeardown(actorId, setup, previous, error));
        } catch (RuntimeException failure) {
            completeTeardown(actorId, setup, previous, failure);
        }
    }

    private void completeTeardown(
            String actorId, TeardownSetup setup, TeardownSetup previous, Throwable error) {
        var retirements =
                previous == null || previous.activation() == setup.activation()
                        ? List.of(setup)
                        : List.of(previous, setup);
        CompletionStage<Void> removed =
                ZLinkHandlerStages.completeAll(
                        retirements.stream()
                                .filter(retired -> retired.activation() != null)
                                .<Supplier<? extends CompletionStage<Void>>>map(
                                        retired ->
                                                () ->
                                                        retired.target()
                                                                .removeActorQueueAsync(
                                                                        actorId,
                                                                        retired.activation()))
                                .toList());
        removed.whenComplete(
                (ignored, removalFailure) -> {
                    CompletionStage<Void> registration;
                    try {
                        registration =
                                onRegistry(
                                        () -> {
                                            teardowns.computeIfPresent(
                                                    actorId,
                                                    (id, current) ->
                                                            current.terminal() == setup.terminal()
                                                                            && (setup.accepted()
                                                                                            == null
                                                                                    || error == null
                                                                                            && removalFailure
                                                                                                    == null)
                                                                    ? null
                                                                    : current);
                                            if (removalFailure == null) {
                                                actorTargets.computeIfPresent(
                                                        actorId,
                                                        (id, turn) ->
                                                                turn.activation()
                                                                                == setup
                                                                                        .activation()
                                                                        ? null
                                                                        : turn);
                                            }
                                            return null;
                                        });
                    } catch (RuntimeException | Error failure) {
                        registration = CompletableFuture.failedFuture(failure);
                    }
                    registration.whenComplete(
                            (nothing, registrationFailure) -> {
                                Throwable terminalFailure = error == null ? removalFailure : error;
                                if (error != null
                                        && removalFailure != null
                                        && error != removalFailure) {
                                    error.addSuppressed(removalFailure);
                                }
                                if (terminalFailure == null) {
                                    terminalFailure = registrationFailure;
                                } else if (registrationFailure != null) {
                                    terminalFailure.addSuppressed(registrationFailure);
                                }
                                if (terminalFailure == null) {
                                    setup.terminal().complete(null);
                                } else {
                                    setup.terminal().completeExceptionally(terminalFailure);
                                }
                            });
                });
    }

    private record ClaimedResolution(
            CompletableFuture<UncertainClosingOutcome> future, boolean owner) {}

    private static final class UncertainClosing {
        final TeardownSetup claimed;
        final TeardownSetup registered;
        final QueuedTurn previousTurn;
        final Supplier<CompletionStage<UncertainClosingOutcome>> resolve;
        final Supplier<CompletionStage<Void>> reopenAdmission;
        final Supplier<CompletionStage<Void>> cleanup;
        final Consumer<Throwable> reportCleanupFailure;
        final Throwable failure;
        // Registry lane only.
        CompletableFuture<UncertainClosingOutcome> inFlight;
        boolean reopening;

        UncertainClosing(
                TeardownSetup claimed,
                TeardownSetup registered,
                QueuedTurn previousTurn,
                Supplier<CompletionStage<UncertainClosingOutcome>> resolve,
                Supplier<CompletionStage<Void>> reopenAdmission,
                Supplier<CompletionStage<Void>> cleanup,
                Consumer<Throwable> reportCleanupFailure,
                Throwable failure) {
            this.claimed = claimed;
            this.registered = registered;
            this.previousTurn = previousTurn;
            this.resolve = resolve;
            this.reopenAdmission = reopenAdmission;
            this.cleanup = cleanup;
            this.reportCleanupFailure = reportCleanupFailure;
            this.failure = failure;
        }
    }

    private record TeardownSetup(
            CompletableFuture<Void> accepted,
            CompletionStage<Void> teardown,
            ZLinkActorDispatchTarget target,
            CompletableFuture<Void> terminal,
            Object incarnation,
            CompletableFuture<Void> barrier,
            ZLinkActorSerialExecutor activation,
            // Registry lane only: the calling turns that the teardown can need the end of.
            Set<ZLinkHandlerTurn> turns,
            UncertainClosing uncertain) {
        TeardownSetup withUncertain(UncertainClosing state) {
            return new TeardownSetup(
                    accepted,
                    teardown,
                    target,
                    terminal,
                    incarnation,
                    barrier,
                    activation,
                    turns,
                    state);
        }

        TeardownSetup asJoiner(Object current) {
            return new TeardownSetup(
                    accepted, teardown, null, null, current, null, null, turns, uncertain);
        }
    }

    private record RemovalClaim(
            ZLinkActorDispatchTarget target,
            CompletionStage<Void> existing,
            CompletableFuture<Void> barrier,
            CompletableFuture<Void> existingBarrier,
            ZLinkActorSerialExecutor activation,
            ZLinkActorDispatchTarget previousTarget,
            ZLinkActorSerialExecutor previousActivation,
            CompletableFuture<UncertainClosingOutcome> inFlight) {}
}
