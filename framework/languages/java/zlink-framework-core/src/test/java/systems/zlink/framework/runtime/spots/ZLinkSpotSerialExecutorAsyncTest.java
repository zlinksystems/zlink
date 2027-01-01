package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.runtime.spots.ZLinkCanonicalRelocationProtocolTest.opaqueJournal;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorSerialExecutor;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkSpotSerialExecutorAsyncTest {
    @Test
    @org.junit.jupiter.api.Timeout(5)
    void activationTerminalKeepsQueuedReadinessAheadOfHeldJob() throws Exception {
        var workers = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var queue =
                new ZLinkSerialExecutionQueue(
                        workers::add, ZLinkExecutionLanePolicy.spotReturningGate());
        var serials =
                new ZLinkSpotSerialExecutor(
                        queue,
                        Runnable::run,
                        workers::add,
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        var prepared = queue.prepareActivation(() -> CompletableFuture.completedFuture(null));
        workers.take().run();
        var finishing = queue.finishActivationPreparation();
        var events = new java.util.ArrayList<String>();
        var boundary =
                serials.enqueueSpotBarrierNext(
                        () -> {
                            events.add("continued");
                            return CompletableFuture.completedFuture(null);
                        });
        var held =
                serials.executeAcceptedSpot(
                        opaqueJournal(new byte[] {1}),
                        ignored -> {
                            events.add("held");
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {});
        var completed =
                CompletableFuture.allOf(
                        prepared.toCompletableFuture(),
                        finishing.toCompletableFuture(),
                        boundary.toCompletableFuture(),
                        held.toCompletableFuture());
        // A worker can hand pending turns back to the executor at its time budget.
        while (!completed.isDone()) {
            workers.take().run();
        }
        completed.join();
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(java.util.List.of("continued", "held"), events);
    }

    @Test
    @org.junit.jupiter.api.Timeout(5)
    void readinessBarrierHoldsApplicationJobsWhileSealPreparationYields() throws Exception {
        var workers = new java.util.concurrent.LinkedBlockingQueue<Runnable>();
        var serials =
                new ZLinkSpotSerialExecutor(
                        new ZLinkSerialExecutionQueue(
                                workers::add, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        workers::add,
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        var sealPrepared = new CompletableFuture<Void>();
        var events = new java.util.ArrayList<String>();
        var boundary =
                serials.enqueueSpotBarrierNext(
                        () -> {
                            events.add("boundary");
                            return ZLinkSerialExecutionQueue.yieldCurrent(sealPrepared)
                                    .thenRun(() -> events.add("continued"));
                        });
        workers.take().run();
        var held =
                serials.executeAcceptedSpot(
                        opaqueJournal(new byte[] {1}),
                        ignored -> {
                            events.add("held");
                            return CompletableFuture.completedFuture(null);
                        },
                        () -> {});
        // Run the scheduled gate turn while the seal is still being prepared.
        workers.take().run();
        boolean ranBeforeSeal = held.toCompletableFuture().isDone();
        sealPrepared.complete(null);
        workers.take().run();
        CompletableFuture.allOf(boundary.toCompletableFuture(), held.toCompletableFuture())
                .get(5, TimeUnit.SECONDS);
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(ranBeforeSeal);
        assertEquals(java.util.List.of("boundary", "continued", "held"), events);
    }

    @Test
    void namedSharedSpotSubmissionWithInlineOwnerYieldsOnce() throws Exception {
        sharedSpotSubmission(false, false);
    }

    @Test
    void namedSharedSpotSubmissionWithBusyOwnerYieldsBeforeClaimCompletes() throws Exception {
        sharedSpotSubmission(false, true);
    }

    @Test
    void claimedSharedSpotSubmissionWithInlineOwnerYieldsOnce() throws Exception {
        sharedSpotSubmission(true, false);
    }

    @Test
    void claimedSharedSpotSubmissionDoesNotWaitForBusyRegistryOwner() throws Exception {
        sharedSpotSubmission(true, true);
    }

    private static void sharedSpotSubmission(boolean claimed, boolean busyOwner) throws Exception {
        ZLinkStateLane owner = new ZLinkStateLane();
        var serials =
                new ZLinkSpotSerialExecutor(
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false,
                        owner);
        owner.runAsync(
                        () -> {
                            assertThrows(
                                    IllegalStateException.class,
                                    () -> serials.claimActorQueue("owner-reentry"));
                            return null;
                        })
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        var activation =
                serials.claimActorQueue("actor").toCompletableFuture().get(5, TimeUnit.SECONDS);
        CompletableFuture<Void> release = new CompletableFuture<>();
        if (busyOwner) {
            CompletableFuture<Void> entered = new CompletableFuture<>();
            assertTrue(
                    owner.tryPost(
                            () -> {
                                entered.complete(null);
                                return release;
                            }));
            entered.get(5, TimeUnit.SECONDS);
        }
        try {
            AtomicInteger calls = new AtomicInteger();
            java.util.function.Supplier<java.util.concurrent.CompletionStage<Void>> operation =
                    () -> {
                        calls.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    };
            CompletableFuture<Void> admission = new CompletableFuture<>();
            var terminal =
                    serials.executeSpot(
                            () ->
                                    claimed
                                            ? serials.executeActor(activation, operation, admission)
                                            : serials.executeActor("actor", operation, admission));
            if (busyOwner && !claimed) {
                assertFalse(terminal.toCompletableFuture().isDone());
                assertEquals(0, calls.get());
            }
            if (claimed) terminal.toCompletableFuture().get(5, TimeUnit.SECONDS);
            release.complete(null);
            terminal.toCompletableFuture().get(5, TimeUnit.SECONDS);
            admission.get(5, TimeUnit.SECONDS);
            assertEquals(1, calls.get());
        } finally {
            release.complete(null);
            serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void sharedSpotTurnYieldsToTheDisconnectItWaitsFor() throws Exception {
        var serials =
                new ZLinkSpotSerialExecutor(
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.SPOT_WIDE,
                        false);
        var activation =
                serials.claimActorQueue("actor").toCompletableFuture().get(5, TimeUnit.SECONDS);
        var calls = new AtomicInteger();
        serials.executeSpot(
                        () ->
                                serials.executeActorDisconnect(
                                        activation,
                                        () -> {
                                            calls.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        }))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertEquals(1, calls.get());
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void awaitAllLanesReturnsStageWithoutWaitingForBusyStateLane() throws Exception {
        ZLinkStateLane owner = new ZLinkStateLane();
        var serials =
                new ZLinkSpotSerialExecutor(
                        new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot()),
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false,
                        owner);
        ZLinkStateLane caller = new ZLinkStateLane();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        assertTrue(
                owner.tryPost(
                        () -> {
                            entered.complete(null);
                            return release;
                        }));
        entered.join();
        try {
            var waiting =
                    caller.runAsync(
                                    () ->
                                            serials.awaitAllLanes(
                                                    ZLinkSerialExecutionQueue.Quiescence.ALL))
                            .thenCompose(stage -> stage);
            assertFalse(waiting.toCompletableFuture().isDone());
            release.complete(null);
            waiting.toCompletableFuture().join();
        } finally {
            release.complete(null);
            caller.closeAsync();
            serials.close();
        }
    }

    @Test
    void closeAsyncCompletesAfterTheStateLaneReleasesItsQueues() throws Exception {
        ZLinkStateLane owner = new ZLinkStateLane();
        var serials =
                new ZLinkSpotSerialExecutor(
                        new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot()),
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false,
                        owner);
        ZLinkStateLane caller = new ZLinkStateLane();
        CompletableFuture<Void> entered = new CompletableFuture<>();
        CompletableFuture<Void> release = new CompletableFuture<>();
        assertTrue(
                owner.tryPost(
                        () -> {
                            entered.complete(null);
                            return release;
                        }));
        entered.join();
        try {
            var closing = caller.runAsync(serials::closeAsync).thenCompose(stage -> stage);
            assertFalse(closing.toCompletableFuture().isDone());
            release.complete(null);
            closing.toCompletableFuture().join();
        } finally {
            release.complete(null);
            caller.closeAsync();
        }
    }

    // R6 (serial-executor spec 07:80-83): clearing the child-queue map and completing its queues
    // must move together. The injected delay is a state-lane executor that, while the clearing
    // turn is being scheduled, admits one actor-queue lookup behind it: that turn runs after the
    // map was cleared and before the lane closes, so the queue it creates is never closed.
    @Test
    void closeCompletesActorQueueCreatedBetweenMapClearAndLaneClose() throws Exception {
        var holder = new AtomicReference<ZLinkSpotSerialExecutor>();
        var armed = new AtomicBoolean();
        var lookup = new AtomicReference<CompletionStage<ZLinkActorSerialExecutor>>();
        Executor laneExecutor =
                command -> {
                    if (armed.compareAndSet(true, false)) {
                        lookup.set(holder.get().claimActorQueue("late"));
                    }
                    ForkJoinPool.commonPool().execute(command);
                };
        var serials = externalActorSpot(new ZLinkStateLane(laneExecutor));
        holder.set(serials);
        armed.set(true);
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(armed.get(), "delay injection did not fire");
        assertTrue(
                serials.actorQueues.isEmpty(),
                "actor queue map is not empty after close: " + serials.actorQueues.keySet());
        // A lookup after the clearing turn is refused, as .NET refuses after completion.
        assertEquals(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                failureKind(lookup.get().toCompletableFuture()),
                "late lookup must fail with SHUTTING_DOWN");
    }

    // Same window for the timer-queue map: the clearing turn also clears timerQueues, so a timer
    // lookup admitted behind it must be refused (.NET completes _timerLanes with _actorLanes,
    // ZLinkSpotSerialExecutor.cs:1949-1957). The hook releases the clearing turn first and then
    // submits the lookup from the closing thread, so it is always queued behind that turn and
    // ahead of the lane close.
    @Test
    void closeRefusesTimerQueueLookupBetweenMapClearAndLaneClose() throws Exception {
        var holder = new AtomicReference<ZLinkSpotSerialExecutor>();
        var armed = new AtomicBoolean();
        var lookup = new AtomicReference<CompletionStage<Void>>();
        Executor laneExecutor =
                command -> {
                    ForkJoinPool.commonPool().execute(command);
                    if (armed.compareAndSet(true, false)) {
                        lookup.set(
                                holder.get()
                                        .executeTimer(
                                                "late",
                                                ignored ->
                                                        CompletableFuture.completedFuture(null)));
                    }
                };
        var serials = externalActorSpot(new ZLinkStateLane(laneExecutor));
        holder.set(serials);
        armed.set(true);
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertFalse(armed.get(), "delay injection did not fire");
        assertEquals(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                failureKind(lookup.get().toCompletableFuture()),
                "late timer lookup must fail with SHUTTING_DOWN");
    }

    // Control: a queue that existed before close leaves the map with the close.
    @Test
    void closeCompletesActorQueueCreatedBeforeClose() throws Exception {
        var serials = externalActorSpot(new ZLinkStateLane());
        ZLinkActorSerialExecutor early =
                serials.claimActorQueue("early").toCompletableFuture().get(5, TimeUnit.SECONDS);
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(serials.actorQueues.isEmpty());
        assertTrue(early != null);
    }

    // R24 (spec 07:284): close() takes no new submissions. The Spot queue uses an external
    // executor, as the production Spot does.
    @Test
    void closeRejectsSubmissionToExternalExecutorSpotQueue() throws Exception {
        var spotQueue =
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue,
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false,
                        new ZLinkStateLane());
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(
                rejected(operation -> spotQueue.enqueue(operation, null)),
                "Spot queue accepted work after close");
    }

    // Control: with an owned executor close() does reject (shutdown), so the check can fail.
    @Test
    void closeRejectsSubmissionToOwnedExecutorSpotQueue() throws Exception {
        var spotQueue = new ZLinkSerialExecutionQueue(ZLinkExecutionLanePolicy.spot());
        var serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue,
                        new ZLinkSerialExecutionQueue(
                                Runnable::run, ZLinkExecutionLanePolicy.spot()),
                        Runnable::run,
                        ZLinkUserSpotExecutionMode.PER_ACTOR,
                        false,
                        new ZLinkStateLane());
        serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertTrue(rejected(operation -> spotQueue.enqueue(operation, null)));
    }

    private static ZLinkSpotSerialExecutor externalActorSpot(ZLinkStateLane lane) {
        return new ZLinkSpotSerialExecutor(
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot()),
                new ZLinkSerialExecutionQueue(Runnable::run, ZLinkExecutionLanePolicy.spot()),
                Runnable::run,
                ZLinkUserSpotExecutionMode.PER_ACTOR,
                false,
                lane);
    }

    private static ZLinkFrameworkErrorKind failureKind(CompletableFuture<?> stage)
            throws Exception {
        try {
            stage.get(5, TimeUnit.SECONDS);
        } catch (java.util.concurrent.ExecutionException failure) {
            Throwable cause = failure.getCause();
            while (cause instanceof java.util.concurrent.CompletionException
                    && cause.getCause() != null) {
                cause = cause.getCause();
            }
            return ((ZLinkFrameworkException) cause).kind();
        }
        throw new AssertionError("expected a failure");
    }

    /** True only for the Framework rejection that a sealed queue produces, with no execution. */
    private static boolean rejected(
            java.util.function.Function<
                            java.util.function.Supplier<CompletionStage<Void>>,
                            CompletionStage<Void>>
                    submit)
            throws Exception {
        var ran = new AtomicBoolean();
        CompletionStage<Void> stage =
                submit.apply(
                        () -> {
                            ran.set(true);
                            return CompletableFuture.completedFuture(null);
                        });
        try {
            return failureKind(stage.toCompletableFuture()) == ZLinkFrameworkErrorKind.REJECTED
                    && !ran.get();
        } catch (AssertionError accepted) {
            return false;
        }
    }
}
