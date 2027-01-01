package systems.zlink.framework.execution;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.fixtureRecord;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.relocation.ZLinkCompositeRelocationBarrier;
import systems.zlink.framework.runtime.internal.relocation.ZLinkCompositeRelocationBarrierTestAccess;
import systems.zlink.framework.runtime.internal.relocation.ZLinkPendingRelocationBoundaries;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkCompositeRelocationBarrierTest {

    @Test
    void sharedSpotBoundaryAllowsYieldedContinuationToFinishBeforeCapture() throws Exception {
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.actorDelivery());
        var gate = new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        actor.bindSharedSpotGate(gate);
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> yielded = new CompletableFuture<>();

        CompletableFuture<Void> dispatch =
                actor.enqueue(
                                () -> {
                                    CompletionStage<Void> continuation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                    yielded.complete(null);
                                    return continuation;
                                },
                                null)
                        .toCompletableFuture();
        yielded.get(3, TimeUnit.SECONDS);
        var sealing =
                barrier.sealAtTurnBoundary(
                                java.util.Map.of("spot", spot, "actor:a", actor), () -> false)
                        .toCompletableFuture();
        assertFalse(sealing.isDone());

        remote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        var seal = sealing.get(3, TimeUnit.SECONDS).orElseThrow();
        assertEquals(2, seal.laneIds().size());
        assertTrue(barrier.abort(seal).toCompletableFuture().get(3, TimeUnit.SECONDS));
    }

    @Test
    void sealAndAbortCompleteAfterTransitionStateClears() throws Exception {
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        var seal =
                barrier.trySeal(
                                lanes(
                                        new ZLinkSerialExecutionQueue(),
                                        new ZLinkSerialExecutionQueue(),
                                        new ZLinkSerialExecutionQueue()))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS)
                        .orElseThrow();
        assertNull(ZLinkCompositeRelocationBarrierTestAccess.transition(barrier));
        assertTrue(barrier.abort(seal).toCompletableFuture().get(3, TimeUnit.SECONDS));
        assertNull(ZLinkCompositeRelocationBarrierTestAccess.transition(barrier));
    }

    @Test
    void transitionDependentOperationsExposeAsynchronousCompletion() throws Exception {
        assertEquals(
                CompletionStage.class,
                ZLinkCompositeRelocationBarrier.class
                        .getMethod("abort", ZLinkCompositeRelocationBarrier.Seal.class)
                        .getReturnType());
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> pending = new CompletableFuture<>();
        ZLinkCompositeRelocationBarrierTestAccess.transition(barrier, pending);

        CompletableFuture<Boolean> abort = barrier.abort(null).toCompletableFuture();
        assertFalse(abort.isDone());
        ZLinkCompositeRelocationBarrierTestAccess.transition(barrier, null);
        pending.complete(null);
        assertFalse(abort.get(3, TimeUnit.SECONDS));
    }

    @Test
    void sealsSpotActorAndTimerAsOneGeneration() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();

        var seal =
                barrier.trySeal(lanes(spot, actor, timer))
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        assertEquals(1L, seal.generation());
        assertEquals(List.of("spot", "actor:a", "timer:t"), seal.laneIds());

        CompletableFuture<Void> spotHeld =
                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                spot,
                                fixtureRecord(new byte[] {1}),
                                () ->
                                        CompletableFuture.failedFuture(
                                                new AssertionError("held Spot ingress ran")),
                                () -> {},
                                null)
                        .toCompletableFuture();
        CompletableFuture<Void> actorHeld =
                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                actor,
                                fixtureRecord(new byte[] {2}),
                                () ->
                                        CompletableFuture.failedFuture(
                                                new AssertionError("held Actor ingress ran")),
                                () -> {},
                                null)
                        .toCompletableFuture();
        CompletableFuture<Void> timerHeld =
                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                timer,
                                fixtureRecord(new byte[] {3}),
                                () ->
                                        CompletableFuture.failedFuture(
                                                new AssertionError("held timer ingress ran")),
                                () -> {},
                                null)
                        .toCompletableFuture();

        assertEquals(
                "captured",
                barrier.runCapture(seal, () -> CompletableFuture.completedFuture("captured"))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS));

        var committed = barrier.commit(seal).toCompletableFuture().join().orElseThrow();
        CompletableFuture.allOf(spotHeld, actorHeld, timerHeld).get(3, TimeUnit.SECONDS);
        assertEquals(1, committed.get("spot").size());
        assertEquals(1, committed.get("actor:a").size());
        assertEquals(1, committed.get("timer:t").size());
        assertTrue(barrier.commit(seal).toCompletableFuture().join().isEmpty());
    }

    /** Host relocation §14: freeing retained work needs no readable record. */
    @Test
    void discardFreesEveryLaneAfterAFailedCapture() throws Exception {
        var spot = new ZLinkSerialExecutionQueue();
        var actor = new ZLinkSerialExecutionQueue();
        var barrier = new ZLinkCompositeRelocationBarrier();
        var seal =
                barrier.trySeal(java.util.Map.of("spot", spot, "actor:a", actor))
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        var released = new java.util.concurrent.atomic.AtomicInteger();
        List<CompletableFuture<Void>> held = new java.util.ArrayList<>();
        for (var lane : List.of(spot, actor))
            held.add(
                    lane.enqueueMessage(
                                    "held",
                                    ignored -> true,
                                    () -> {
                                        throw new IllegalStateException("record cannot be read");
                                    },
                                    () ->
                                            CompletableFuture.failedFuture(
                                                    new AssertionError("held ingress ran")),
                                    released::incrementAndGet,
                                    null)
                            .toCompletableFuture());
        var retained = barrier.retainCommit(seal).toCompletableFuture().join().orElseThrow();
        assertTrue(retained.capture().toCompletableFuture().isCompletedExceptionally());

        retained.discard().toCompletableFuture().get(3, TimeUnit.SECONDS);
        CompletableFuture.allOf(held.toArray(CompletableFuture[]::new)).get(3, TimeUnit.SECONDS);
        assertEquals(2, released.get());
        for (var lane : List.of(spot, actor)) {
            assertTrue(lane.awaitQuiescence().toCompletableFuture().isDone());
            assertFalse(lane.steady());
        }
        assertFalse(retained.abort().toCompletableFuture().join(), "freed work cannot return");
    }

    @Test
    void failedLaneRollsBackEveryEarlierSeal() throws Exception {
        ManualExecutor spotExecutor = new ManualExecutor();
        ManualExecutor actorExecutor = new ManualExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(spotExecutor, ZLinkExecutionLanePolicy.generic());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(actorExecutor, ZLinkExecutionLanePolicy.generic());
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> actorActive = new CompletableFuture<>();
        actor.enqueue(() -> actorActive, null);
        actorExecutor.take().run();

        assertTrue(
                barrier.trySeal(lanes(spot, actor, timer)).toCompletableFuture().join().isEmpty());
        CompletableFuture<Void> spotIngress =
                spot.enqueue(() -> CompletableFuture.completedFuture(null), null)
                        .toCompletableFuture();
        spotExecutor.take().run();
        spotIngress.get(3, TimeUnit.SECONDS);
        spot.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);

        actorActive.complete(null);
        actor.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);
        var seal =
                barrier.trySeal(lanes(spot, actor, timer))
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        assertTrue(barrier.abort(seal).toCompletableFuture().join());
        assertFalse(barrier.abort(seal).toCompletableFuture().join());
    }

    @Test
    void yieldedActorContinuationPreventsPartialAggregateSeal() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> yielded = new CompletableFuture<>();

        CompletableFuture<Void> dispatch =
                actor.enqueue(
                                () -> {
                                    var continuation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                    yielded.complete(null);
                                    return continuation;
                                },
                                null)
                        .toCompletableFuture();
        yielded.get(3, TimeUnit.SECONDS);

        assertTrue(
                barrier.trySeal(lanes(spot, actor, timer)).toCompletableFuture().join().isEmpty());
        remote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        actor.awaitQuiescence().toCompletableFuture().get(3, TimeUnit.SECONDS);

        var seal =
                barrier.trySeal(lanes(spot, actor, timer))
                        .toCompletableFuture()
                        .join()
                        .orElseThrow();
        assertThrows(
                IllegalStateException.class,
                () -> barrier.runCapture(null, () -> CompletableFuture.completedFuture(null)));
        assertTrue(barrier.abort(seal).toCompletableFuture().join());
    }

    @Test
    void turnBoundarySealWaitsForActiveTurnAndCapturesAcceptedQueue() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> active = new CompletableFuture<>();
        CompletableFuture<Void> started = new CompletableFuture<>();

        actor.enqueue(
                () -> {
                    started.complete(null);
                    return active;
                },
                null);
        started.get(3, TimeUnit.SECONDS);
        AtomicBoolean acceptedRan = new AtomicBoolean();
        CompletableFuture<Void> accepted =
                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                actor,
                                fixtureRecord(new byte[] {7}),
                                () -> {
                                    acceptedRan.set(true);
                                    return CompletableFuture.completedFuture(null);
                                },
                                () -> {},
                                null)
                        .toCompletableFuture();

        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), () -> false)
                        .toCompletableFuture();

        assertFalse(sealing.isDone());
        active.complete(null);
        var seal = sealing.get(3, TimeUnit.SECONDS).orElseThrow();
        assertEquals(
                1,
                barrier.captured(seal)
                        .toCompletableFuture()
                        .join()
                        .orElseThrow()
                        .get("actor:a")
                        .size());
        assertFalse(acceptedRan.get());
        assertTrue(barrier.abort(seal).toCompletableFuture().join());
        accepted.get(3, TimeUnit.SECONDS);
        assertTrue(acceptedRan.get());
    }

    @Test
    void cancelledTurnBoundaryRestoresAcceptedQueueWithoutPartialSeal() throws Exception {
        ManualExecutor spotExecutor = new ManualExecutor();
        ManualExecutor actorExecutor = new ManualExecutor();
        ManualExecutor timerExecutor = new ManualExecutor();
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(spotExecutor, ZLinkExecutionLanePolicy.generic());
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(actorExecutor, ZLinkExecutionLanePolicy.generic());
        ZLinkSerialExecutionQueue timer =
                new ZLinkSerialExecutionQueue(timerExecutor, ZLinkExecutionLanePolicy.generic());
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> active = new CompletableFuture<>();
        AtomicBoolean cancelled = new AtomicBoolean();

        actor.enqueue(() -> active, null);
        actorExecutor.take().run();
        CompletableFuture<Void> accepted =
                ZLinkSpotCloseCallAccess.enqueueRelocatable(
                                actor,
                                fixtureRecord(new byte[] {9}),
                                () -> CompletableFuture.completedFuture(null),
                                () -> {},
                                null)
                        .toCompletableFuture();
        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), cancelled::get)
                        .toCompletableFuture();

        spotExecutor.take().run();
        assertFalse(sealing.isDone());
        active.complete(null);
        actorExecutor.take().run();
        assertFalse(accepted.isDone());
        assertFalse(sealing.isDone());

        // Keep the timer boundary pending until the Actor boundary has suspended,
        // so restored work always needs a separately controlled executor task.
        cancelled.set(true);
        timerExecutor.take().run();
        assertTrue(sealing.get(3, TimeUnit.SECONDS).isEmpty());
        assertFalse(accepted.isDone());

        CompletableFuture<Void> quiescent = actor.awaitQuiescence().toCompletableFuture();
        CompletableFuture<Void> completionObserved = new CompletableFuture<>();
        CompletableFuture<Void> releaseCompletion = new CompletableFuture<>();
        CompletableFuture<Void> completionCallback =
                accepted.thenRun(
                        () -> {
                            // CompletableFuture runs this dependent before invokeInline can
                            // release the gate; the test observes that interval from outside it.
                            completionObserved.complete(null);
                            releaseCompletion.join();
                        });
        CompletableFuture<Void> acceptedDrain = CompletableFuture.runAsync(actorExecutor.take());
        try {
            completionObserved.get(3, TimeUnit.SECONDS);
            accepted.get(3, TimeUnit.SECONDS);
            assertFalse(quiescent.isDone());
            assertTrue(
                    barrier.trySeal(lanes(spot, actor, timer))
                            .toCompletableFuture()
                            .join()
                            .isEmpty());
        } finally {
            releaseCompletion.complete(null);
        }
        completionCallback.get(3, TimeUnit.SECONDS);
        acceptedDrain.get(3, TimeUnit.SECONDS);
        quiescent.get(3, TimeUnit.SECONDS);
        assertTrue(
                barrier.trySeal(lanes(spot, actor, timer))
                        .toCompletableFuture()
                        .join()
                        .isPresent());
    }

    @Test
    void turnBoundarySealWaitsForYieldedTerminalContinuation() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spotReturningGate());
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> yielded = new CompletableFuture<>();

        CompletableFuture<Void> dispatch =
                actor.enqueue(
                                () -> {
                                    CompletionStage<Void> continuation =
                                            ZLinkSerialExecutionQueue.yieldCurrent(remote);
                                    yielded.complete(null);
                                    return continuation;
                                },
                                null)
                        .toCompletableFuture();
        yielded.get(3, TimeUnit.SECONDS);

        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), () -> false)
                        .toCompletableFuture();
        assertFalse(sealing.isDone());

        remote.complete(null);
        dispatch.get(3, TimeUnit.SECONDS);
        var seal = sealing.get(3, TimeUnit.SECONDS).orElseThrow();
        assertTrue(barrier.abort(seal).toCompletableFuture().join());
    }

    @Test
    void turnBoundarySealCompletesWhenReturningActorReachesBeforeTimer() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ManualExecutor actorExecutor = new ManualExecutor();
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(
                        actorExecutor, ZLinkExecutionLanePolicy.spotReturningGate());
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        CompletableFuture<Void> timerStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseTimer = new CompletableFuture<>();
        timer.enqueue(
                () -> {
                    timerStarted.complete(null);
                    return releaseTimer;
                },
                null);
        timerStarted.get(3, TimeUnit.SECONDS);

        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), () -> false)
                        .toCompletableFuture();
        actorExecutor.take().run();
        assertFalse(sealing.isDone());

        releaseTimer.complete(null);
        var seal = sealing.get(3, TimeUnit.SECONDS).orElseThrow();
        assertTrue(barrier.abort(seal).toCompletableFuture().get(3, TimeUnit.SECONDS));
    }

    @Test
    void withdrawingPendingSharedSpotBoundaryWakesQueuedTurns() throws Exception {
        ZLinkSerialExecutionQueue spot =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        ZLinkSerialExecutionQueue actor =
                new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.actorDelivery());
        actor.bindSharedSpotGate(gate);
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> remote = new CompletableFuture<>();
        CompletableFuture<Void> yielded = new CompletableFuture<>();
        CompletionStage<Void> actorTurn =
                actor.enqueue(
                        () -> {
                            CompletionStage<Void> continuation =
                                    ZLinkSerialExecutionQueue.yieldCurrent(remote);
                            yielded.complete(null);
                            return continuation;
                        },
                        null);
        yielded.get(3, TimeUnit.SECONDS);

        long spotNext = ZLinkSerialExecutionQueueTestAccess.nextSequence(spot);
        LinkedHashMap<String, ZLinkSerialExecutionQueue> map = new LinkedHashMap<>();
        map.put("spot", spot);
        map.put("actor:a", actor);
        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(map, () -> false, pending).toCompletableFuture();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (ZLinkSerialExecutionQueueTestAccess.nextSequence(spot) == spotNext
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(
                ZLinkSerialExecutionQueueTestAccess.nextSequence(spot) > spotNext,
                "shared gate boundary must be reserved while actor turn is yielded");

        CompletableFuture<Void> queuedRan = new CompletableFuture<>();
        spot.enqueue(
                () -> {
                    queuedRan.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        assertFalse(queuedRan.isDone());

        pending.cancelPending().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(pending.cancelledByDirectClose());
        assertTrue(sealing.get(3, TimeUnit.SECONDS).isEmpty());
        queuedRan.get(3, TimeUnit.SECONDS);

        remote.complete(null);
        actorTurn.toCompletableFuture().get(3, TimeUnit.SECONDS);
        var nextBoundary =
                gate.reserveBoundary(java.util.List.of(spot, actor))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(2, nextBoundary.size());
        nextBoundary.values().forEach(ZLinkSerialExecutionQueue.RelocationBoundary::release);
    }

    @Test
    void withdrawingPartialCompositeBoundaryReleasesReachedSharedGateAndWakesQueuedTurns()
            throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        actor.bindSharedSpotGate(gate);
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> timerStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseTimer = new CompletableFuture<>();
        CompletionStage<Void> timerTurn =
                timer.enqueue(
                        () -> {
                            timerStarted.complete(null);
                            return releaseTimer;
                        },
                        null);
        timerStarted.get(3, TimeUnit.SECONDS);

        long timerNext = ZLinkSerialExecutionQueueTestAccess.nextSequence(timer);
        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), () -> false, pending)
                        .toCompletableFuture();

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while ((ZLinkSerialExecutionQueueTestAccess.activeRecord(spot) == null
                        || ZLinkSerialExecutionQueueTestAccess.nextSequence(timer) == timerNext)
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(
                ZLinkSerialExecutionQueueTestAccess.activeRecord(spot) != null,
                "shared gate boundary must already be reached");
        assertTrue(
                ZLinkSerialExecutionQueueTestAccess.nextSequence(timer) > timerNext,
                "timer boundary must be reserved");
        assertFalse(sealing.isDone());

        CompletableFuture<Void> spotFollowUp = new CompletableFuture<>();
        spot.enqueue(
                () -> {
                    spotFollowUp.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        CompletableFuture<Void> timerFollowUp = new CompletableFuture<>();
        timer.enqueue(
                () -> {
                    timerFollowUp.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        assertFalse(spotFollowUp.isDone());
        assertFalse(timerFollowUp.isDone());

        pending.cancelPending().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(pending.cancelledByDirectClose());
        assertTrue(sealing.get(3, TimeUnit.SECONDS).isEmpty());
        spotFollowUp.get(3, TimeUnit.SECONDS);

        releaseTimer.complete(null);
        timerTurn.toCompletableFuture().get(3, TimeUnit.SECONDS);
        timerFollowUp.get(3, TimeUnit.SECONDS);

        var nextBoundary =
                gate.reserveBoundary(java.util.List.of(spot, actor))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(2, nextBoundary.size());
        nextBoundary.values().forEach(ZLinkSerialExecutionQueue.RelocationBoundary::release);
    }

    @Test
    void compositeTurnBoundaryCancellationReleasesAllLanes() throws Exception {
        ZLinkSerialExecutionQueue laneA = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue laneB = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue.SharedSpotGate gate =
                new ZLinkSerialExecutionQueue.SharedSpotGate(spot);
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        actor.bindSharedSpotGate(gate);
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> heldStarted = new CompletableFuture<>();
        CompletableFuture<Void> releaseHeld = new CompletableFuture<>();
        CompletionStage<Void> heldTurn =
                laneA.enqueue(
                        () -> {
                            heldStarted.complete(null);
                            return releaseHeld;
                        },
                        null);
        heldStarted.get(3, TimeUnit.SECONDS);

        ZLinkPendingRelocationBoundaries.Attempt<ZLinkCompositeRelocationBarrier.Seal> attempt =
                pending.beginAttempt();
        ZLinkSerialExecutionQueue.RelocationBoundary boundaryA =
                laneA.reserveRelocationTurnBoundary().orElseThrow();
        attempt.addBoundary(boundaryA);

        pending.cancelPending().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertTrue(pending.cancelledByDirectClose());

        ZLinkSerialExecutionQueue.RelocationBoundary boundaryB =
                laneB.reserveRelocationTurnBoundary().orElseThrow();
        boundaryB.reached().toCompletableFuture().get(3, TimeUnit.SECONDS);
        ZLinkSpotCloseCallAccess.SharedBoundaryReservation sharedReservation =
                ZLinkSpotCloseCallAccess.reserveSharedSpotBoundary(
                        gate, java.util.List.of(spot, actor));
        var sharedMap = sharedReservation.reserved().toCompletableFuture().get(3, TimeUnit.SECONDS);
        for (var sharedBoundary : sharedMap.values()) {
            sharedBoundary.reached().toCompletableFuture().get(3, TimeUnit.SECONDS);
        }

        CompletableFuture<Void> laneBFollowUp = new CompletableFuture<>();
        laneB.enqueue(
                () -> {
                    laneBFollowUp.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        CompletableFuture<Void> spotFollowUp = new CompletableFuture<>();
        spot.enqueue(
                () -> {
                    spotFollowUp.complete(null);
                    return CompletableFuture.completedFuture(null);
                },
                null);
        assertFalse(laneBFollowUp.isDone());
        assertFalse(spotFollowUp.isDone());

        attempt.addBoundary(boundaryB);
        attempt.addSharedReservation(sharedReservation);

        laneBFollowUp.get(3, TimeUnit.SECONDS);
        spotFollowUp.get(3, TimeUnit.SECONDS);

        releaseHeld.complete(null);
        heldTurn.toCompletableFuture().get(3, TimeUnit.SECONDS);
        var nextBoundary =
                gate.reserveBoundary(java.util.List.of(spot, actor))
                        .toCompletableFuture()
                        .get(3, TimeUnit.SECONDS);
        assertEquals(2, nextBoundary.size());
        nextBoundary.values().forEach(ZLinkSerialExecutionQueue.RelocationBoundary::release);
    }

    @Test
    void reachedCompositeBoundaryKeepsSealWhenDirectCloseStarts() throws Exception {
        ZLinkSerialExecutionQueue spot = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue actor = new ZLinkSerialExecutionQueue();
        ZLinkSerialExecutionQueue timer = new ZLinkSerialExecutionQueue();
        ZLinkCompositeRelocationBarrier barrier = new ZLinkCompositeRelocationBarrier();
        ZLinkPendingRelocationBoundaries pending = new ZLinkPendingRelocationBoundaries();

        CompletableFuture<Void> started = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        CompletionStage<Void> turn =
                timer.enqueue(
                        () -> {
                            started.complete(null);
                            return release;
                        },
                        null);
        started.get(3, TimeUnit.SECONDS);

        CompletableFuture<Optional<ZLinkCompositeRelocationBarrier.Seal>> sealing =
                barrier.sealAtTurnBoundary(lanes(spot, actor, timer), () -> false, pending)
                        .toCompletableFuture();
        release.complete(null);
        turn.toCompletableFuture().get(3, TimeUnit.SECONDS);
        Optional<ZLinkCompositeRelocationBarrier.Seal> seal = sealing.get(3, TimeUnit.SECONDS);
        assertTrue(seal.isPresent());

        pending.cancelPending().toCompletableFuture().get(3, TimeUnit.SECONDS);
        assertFalse(pending.cancelledByDirectClose());
        assertTrue(
                barrier.abort(seal.orElseThrow()).toCompletableFuture().get(3, TimeUnit.SECONDS));
    }

    private static final class ManualExecutor implements Executor {
        private final LinkedBlockingQueue<Runnable> pending = new LinkedBlockingQueue<>();

        @Override
        public void execute(Runnable command) {
            pending.add(command);
        }

        private Runnable take() throws InterruptedException {
            Runnable task = pending.poll(3, TimeUnit.SECONDS);
            assertTrue(task != null, "the lane must submit its next drain task");
            return task;
        }
    }

    private static LinkedHashMap<String, ZLinkSerialExecutionQueue> lanes(
            ZLinkSerialExecutionQueue spot,
            ZLinkSerialExecutionQueue actor,
            ZLinkSerialExecutionQueue timer) {
        LinkedHashMap<String, ZLinkSerialExecutionQueue> lanes = new LinkedHashMap<>();
        lanes.put("spot", spot);
        lanes.put("actor:a", actor);
        lanes.put("timer:t", timer);
        return lanes;
    }
}
