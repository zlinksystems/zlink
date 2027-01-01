/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkTimerAdmissionTestRuntime;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;

final class ZLinkPausedExecutionContractTest {

    private enum Mode {
        OPEN,
        PAUSED,
        DISCARDED,
        STOPPED
    }

    private static final class ControllableExecution
            implements ZLinkSpotCloseCallAccess.ExecutionPolicy, ZLinkExecutionAvailability {
        private volatile Mode mode = Mode.OPEN;
        private volatile Runnable resume;
        private volatile Runnable beforeCheck;
        private volatile Runnable afterStartRead;

        @Override
        public void check(boolean application) {
            evaluate(application, false, false);
        }

        @Override
        public void checkStarted(boolean application) {
            evaluate(application, true, false);
        }

        @Override
        public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
            return evaluate(application, false, true);
        }

        private ZLinkSpotCloseCallAccess.StartOutcome evaluate(
                boolean application, boolean allowPaused, boolean holdPaused) {
            if (!application) {
                return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }
            Runnable before = beforeCheck;
            if (before != null) {
                before.run();
            }
            Mode current = mode;
            Runnable after = afterStartRead;
            if (after != null) {
                after.run();
            }
            if (current == Mode.OPEN) {
                return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
            }
            if (current == Mode.PAUSED) {
                if (allowPaused) {
                    return ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
                }
                if (holdPaused) {
                    return ZLinkSpotCloseCallAccess.StartOutcome.PAUSED;
                }
            }
            if (current == Mode.DISCARDED) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        "The resolved owner no longer owns this incarnation.");
            }
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    current == Mode.STOPPED
                            ? "Location runtime is stopped."
                            : "The owner lease admission is closed.");
        }

        @Override
        public boolean paused() {
            return mode == Mode.PAUSED;
        }

        @Override
        public void onResume(Runnable action) {
            this.resume = action;
        }

        @Override
        public void lifecycleSettled() {}

        void setMode(Mode next) {
            this.mode = next;
        }

        void reopen() {
            this.mode = Mode.OPEN;
            Runnable action = resume;
            if (action != null) {
                action.run();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void yieldWorkerCompletionWhilePausedHoldsUntilReopen(boolean ioWorker) throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
        try (ZLinkWorkerPool pool = new ZLinkWorkerPool(1, 2, Duration.ofSeconds(30))) {
            CountDownLatch workerStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            CountDownLatch workerReturned = new CountDownLatch(1);
            AtomicReference<String> resumedValue = new AtomicReference<>();

            CompletableFuture<Void> turn =
                    queue.enqueue(
                                    () -> {
                                        try (var app =
                                                ZLinkSuspendInvocationContext
                                                        .enterApplicationExecution(
                                                                yieldableApplication())) {
                                            var stage =
                                                    ioWorker
                                                            ? new DefaultZLinkIoWorkerCall<String>(
                                                                            pool,
                                                                            cancellation -> {
                                                                                workerStarted
                                                                                        .countDown();
                                                                                return CompletableFuture
                                                                                        .supplyAsync(
                                                                                                () -> {
                                                                                                    awaitLatch(
                                                                                                            releaseWorker);
                                                                                                    workerReturned
                                                                                                            .countDown();
                                                                                                    return "ok";
                                                                                                });
                                                                            })
                                                                    .yield()
                                                            : new DefaultZLinkWorkerCall<String>(
                                                                            pool,
                                                                            cancellation -> {
                                                                                workerStarted
                                                                                        .countDown();
                                                                                awaitLatch(
                                                                                        releaseWorker);
                                                                                workerReturned
                                                                                        .countDown();
                                                                                return "ok";
                                                                            })
                                                                    .yield();
                                            return stage.thenAccept(resumedValue::set);
                                        }
                                    },
                                    null)
                            .toCompletableFuture();

            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            execution.setMode(Mode.PAUSED);
            releaseWorker.countDown();
            assertTrue(workerReturned.await(5, TimeUnit.SECONDS));

            // Allow any already-scheduled callbacks to settle while still paused.
            CompletableFuture.runAsync(() -> {}, executor).get(5, TimeUnit.SECONDS);
            assertFalse(turn.isDone(), "yield continuation must be held while execution is paused");

            execution.reopen();
            turn.get(5, TimeUnit.SECONDS);
            assertEquals("ok", resumedValue.get());
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void submitWorkerCompletionWhilePausedDeliversResultAndFailsOnDiscardOrStop() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
        try (ZLinkWorkerPool pool = new ZLinkWorkerPool(1, 2, Duration.ofSeconds(30))) {
            // 1. Paused: started ordinary submit completes normally.
            CountDownLatch pausedStarted = new CountDownLatch(1);
            CountDownLatch pausedRelease = new CountDownLatch(1);
            AtomicReference<String> pausedResult = new AtomicReference<>();
            CompletableFuture<Void> pausedTurn =
                    queue.enqueue(
                                    () ->
                                            new DefaultZLinkWorkerCall<String>(
                                                            pool,
                                                            cancellation -> {
                                                                pausedStarted.countDown();
                                                                awaitLatch(pausedRelease);
                                                                return "delivered";
                                                            })
                                                    .submit()
                                                    .thenAccept(pausedResult::set),
                                    null)
                            .toCompletableFuture();
            assertTrue(pausedStarted.await(5, TimeUnit.SECONDS));
            execution.setMode(Mode.PAUSED);
            pausedRelease.countDown();
            pausedTurn.get(5, TimeUnit.SECONDS);
            assertEquals("delivered", pausedResult.get());

            // 2. Discarded: fails with NOT_FOUND.
            execution.reopen();
            CountDownLatch discardStarted = new CountDownLatch(1);
            CountDownLatch discardRelease = new CountDownLatch(1);
            CompletableFuture<Void> discardTurn =
                    queue.enqueue(
                                    () ->
                                            new DefaultZLinkWorkerCall<String>(
                                                            pool,
                                                            cancellation -> {
                                                                discardStarted.countDown();
                                                                awaitLatch(discardRelease);
                                                                return "late";
                                                            })
                                                    .submit()
                                                    .thenAccept(ignored -> {}),
                                    null)
                            .toCompletableFuture();
            assertTrue(discardStarted.await(5, TimeUnit.SECONDS));
            execution.setMode(Mode.DISCARDED);
            discardRelease.countDown();
            ExecutionException discardError =
                    assertThrows(
                            ExecutionException.class, () -> discardTurn.get(5, TimeUnit.SECONDS));
            ZLinkFrameworkException discardCause =
                    assertInstanceOf(ZLinkFrameworkException.class, discardError.getCause());
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, discardCause.kind());

            // 3. Stopped: fails with SHUTTING_DOWN.
            execution.reopen();
            CountDownLatch stopStarted = new CountDownLatch(1);
            CountDownLatch stopRelease = new CountDownLatch(1);
            CompletableFuture<Void> stopTurn =
                    queue.enqueue(
                                    () ->
                                            new DefaultZLinkWorkerCall<String>(
                                                            pool,
                                                            cancellation -> {
                                                                stopStarted.countDown();
                                                                awaitLatch(stopRelease);
                                                                return "late";
                                                            })
                                                    .submit()
                                                    .thenAccept(ignored -> {}),
                                    null)
                            .toCompletableFuture();
            assertTrue(stopStarted.await(5, TimeUnit.SECONDS));
            execution.setMode(Mode.STOPPED);
            stopRelease.countDown();
            ExecutionException stopError =
                    assertThrows(ExecutionException.class, () -> stopTurn.get(5, TimeUnit.SECONDS));
            ZLinkFrameworkException stopCause =
                    assertInstanceOf(ZLinkFrameworkException.class, stopError.getCause());
            assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, stopCause.kind());
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void dequeuedEntryPausedBeforeInvokeRestoresOrderPermitsAndAdmission() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
        List<String> order = new ArrayList<>();
        AtomicInteger admissionCompletions = new AtomicInteger();
        try (ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(4),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(2, 2, 2, 2))) {
            CountDownLatch blockerEntered = new CountDownLatch(1);
            CompletableFuture<Void> blocker = new CompletableFuture<>();
            CompletableFuture<Void> blockerTurn =
                    queue.enqueue(
                                    () -> {
                                        blockerEntered.countDown();
                                        return blocker;
                                    },
                                    null)
                            .toCompletableFuture();
            assertTrue(blockerEntered.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> admissionA = new CompletableFuture<>();
            admissionA.whenComplete((ignored, error) -> admissionCompletions.incrementAndGet());
            CompletableFuture<Void> first;
            CompletableFuture<Void> second;
            try (var ignored =
                    ZLinkApplicationJobContext.enter(
                            jobs.acquireImmediate(ZLinkApplicationJobQueue.Origin.LOCAL))) {
                first =
                        queue.enqueue(
                                        () -> {
                                            order.add("A");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        admissionA)
                                .toCompletableFuture();
            }
            try (var ignored =
                    ZLinkApplicationJobContext.enter(
                            jobs.acquireImmediate(ZLinkApplicationJobQueue.Origin.LOCAL))) {
                second =
                        queue.enqueue(
                                        () -> {
                                            order.add("B");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        null)
                                .toCompletableFuture();
            }

            // Flip to PAUSED after A has been dequeued and right before invokeInline's execution
            // check runs, so A must be restored to the head of the queue instead of failing.
            CountDownLatch pausedAtInvoke = new CountDownLatch(1);
            AtomicInteger checkCalls = new AtomicInteger();
            execution.beforeCheck =
                    () -> {
                        if (checkCalls.incrementAndGet() == 1) {
                            execution.setMode(Mode.PAUSED);
                            pausedAtInvoke.countDown();
                        }
                    };
            blocker.complete(null);
            blockerTurn.get(5, TimeUnit.SECONDS);

            assertTrue(pausedAtInvoke.await(5, TimeUnit.SECONDS));
            // Wait for the drain turn to settle while paused.
            CompletableFuture.runAsync(() -> {}, executor).get(5, TimeUnit.SECONDS);
            assertFalse(first.isDone(), "dequeued entry paused before start must be held");
            assertFalse(second.isDone(), "queued entry behind held entry must stay held");
            assertTrue(order.isEmpty());

            execution.beforeCheck = null;
            execution.reopen();
            CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
            queue.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("A", "B"), order);
            assertEquals(1, admissionCompletions.get());
            assertEquals(0, jobs.snapshot().permitsInUse());
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void heldEntriesFailWithNotFoundWhenDiscardedWhilePaused() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
        try (ZLinkWorkerPool pool = new ZLinkWorkerPool(1, 2, Duration.ofSeconds(30))) {
            CountDownLatch workerStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            CountDownLatch workerReturned = new CountDownLatch(1);

            CompletableFuture<Void> yieldedTurn =
                    queue.enqueue(
                                    () -> {
                                        try (var app =
                                                ZLinkSuspendInvocationContext
                                                        .enterApplicationExecution(
                                                                yieldableApplication())) {
                                            return new DefaultZLinkWorkerCall<String>(
                                                            pool,
                                                            cancellation -> {
                                                                workerStarted.countDown();
                                                                awaitLatch(releaseWorker);
                                                                workerReturned.countDown();
                                                                return "ok";
                                                            })
                                                    .yield()
                                                    .thenAccept(ignored -> {});
                                        }
                                    },
                                    null)
                            .toCompletableFuture();
            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));

            execution.setMode(Mode.PAUSED);
            releaseWorker.countDown();
            assertTrue(workerReturned.await(5, TimeUnit.SECONDS));
            CompletableFuture.runAsync(() -> {}, executor).get(5, TimeUnit.SECONDS);
            assertFalse(yieldedTurn.isDone());

            execution.setMode(Mode.DISCARDED);
            queue.discardApplications().toCompletableFuture().get(5, TimeUnit.SECONDS);

            ExecutionException error =
                    assertThrows(
                            ExecutionException.class, () -> yieldedTurn.get(5, TimeUnit.SECONDS));
            ZLinkFrameworkException cause =
                    assertInstanceOf(ZLinkFrameworkException.class, error.getCause());
            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, cause.kind());
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void dequeuedEntryReopenedImmediatelyAfterPausedReadStillRuns() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(queue, execution);
        List<String> order = new ArrayList<>();
        try {
            CountDownLatch blockerEntered = new CountDownLatch(1);
            CompletableFuture<Void> blocker = new CompletableFuture<>();
            CompletableFuture<Void> blockerTurn =
                    queue.enqueue(
                                    () -> {
                                        blockerEntered.countDown();
                                        return blocker;
                                    },
                                    null)
                            .toCompletableFuture();
            assertTrue(blockerEntered.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> first =
                    queue.enqueue(
                                    () -> {
                                        order.add("A");
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();
            CompletableFuture<Void> second =
                    queue.enqueue(
                                    () -> {
                                        order.add("B");
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    null)
                            .toCompletableFuture();

            // First start read observes PAUSED, then execution immediately reopens before any
            // second read could run. A single-read start decision restores and reschedules A.
            AtomicInteger startChecks = new AtomicInteger();
            CountDownLatch reopenedAfterRead = new CountDownLatch(1);
            execution.beforeCheck =
                    () -> {
                        if (startChecks.incrementAndGet() == 1) {
                            execution.setMode(Mode.PAUSED);
                        }
                    };
            execution.afterStartRead =
                    () -> {
                        if (startChecks.get() == 1 && execution.mode == Mode.PAUSED) {
                            execution.setMode(Mode.OPEN);
                            reopenedAfterRead.countDown();
                        }
                    };

            blocker.complete(null);
            blockerTurn.get(5, TimeUnit.SECONDS);

            assertTrue(reopenedAfterRead.await(5, TimeUnit.SECONDS));
            CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
            assertEquals(List.of("A", "B"), order);
        } finally {
            queue.close();
            executor.shutdownNow();
        }
    }

    @Test
    void entryExecutionDeliversStartedCompletionWhenPausedBetweenReads() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        AtomicLong now = new AtomicLong(100);
        AtomicBoolean stallAfterFirstRead = new AtomicBoolean();
        LongSupplier clock =
                () -> {
                    long current = now.get();
                    if (stallAfterFirstRead.compareAndSet(true, false)) {
                        now.addAndGet(ZLinkTimerAdmissionTestRuntime.STALL.toNanos());
                    }
                    return current;
                };
        ZLinkLocationRuntime runtime =
                ZLinkTimerAdmissionTestRuntime.createWithClock("entry-paused-owner", clock);
        runtime.start(RoutingId.from("node")).toCompletableFuture().join();
        ZLinkSerialExecutionQueue queue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        try (ZLinkWorkerPool pool = new ZLinkWorkerPool(1, 2, Duration.ofSeconds(30))) {
            ZLinkLocationRuntime.Execution locationExecution =
                    runtime.execution(() -> false, () -> {});
            ZLinkSpotCloseCallAccess.executionPolicy(
                    queue, new DefaultEntrySpotContext.EntryExecution(locationExecution));
            locationExecution.ready().toCompletableFuture().get(5, TimeUnit.SECONDS);

            CountDownLatch workerStarted = new CountDownLatch(1);
            CountDownLatch releaseWorker = new CountDownLatch(1);
            AtomicReference<String> delivered = new AtomicReference<>();

            CompletableFuture<Void> turn =
                    queue.enqueue(
                                    () ->
                                            new DefaultZLinkWorkerCall<String>(
                                                            pool,
                                                            cancellation -> {
                                                                workerStarted.countDown();
                                                                awaitLatch(releaseWorker);
                                                                return "entry-ok";
                                                            })
                                                    .submit()
                                                    .thenAccept(delivered::set),
                                    null)
                            .toCompletableFuture();

            assertTrue(workerStarted.await(5, TimeUnit.SECONDS));
            stallAfterFirstRead.set(true);
            releaseWorker.countDown();

            turn.get(5, TimeUnit.SECONDS);
            assertEquals("entry-ok", delivered.get());
        } finally {
            queue.close();
            runtime.close();
            executor.shutdownNow();
        }
    }

    @Test
    void sharedGateActorQueueRestoresOrderPermitsAndAdmissionWhenPausedBeforeInvoke()
            throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        ZLinkSerialExecutionQueue spotQueue =
                new ZLinkSerialExecutionQueue(executor, ZLinkExecutionLanePolicy.spot());
        ZLinkSpotSerialExecutor serials =
                new ZLinkSpotSerialExecutor(
                        spotQueue, executor, executor, ZLinkUserSpotExecutionMode.SPOT_WIDE, false);
        ZLinkSerialExecutionQueue actorQueue = serials.actorRelocationLane("actor-1");
        ControllableExecution execution = new ControllableExecution();
        ZLinkSpotCloseCallAccess.executionPolicy(actorQueue, execution);
        List<String> order = new ArrayList<>();
        AtomicInteger admissionCompletions = new AtomicInteger();
        try (ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(4),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(2, 2, 2, 2))) {
            CountDownLatch blockerEntered = new CountDownLatch(1);
            CompletableFuture<Void> blocker = new CompletableFuture<>();
            CompletableFuture<Void> blockerTurn =
                    actorQueue
                            .enqueue(
                                    () -> {
                                        blockerEntered.countDown();
                                        return blocker;
                                    },
                                    null)
                            .toCompletableFuture();
            assertTrue(blockerEntered.await(5, TimeUnit.SECONDS));

            CompletableFuture<Void> admissionA = new CompletableFuture<>();
            admissionA.whenComplete((ignored, error) -> admissionCompletions.incrementAndGet());
            CompletableFuture<Void> first;
            CompletableFuture<Void> second;
            try (var ignored =
                    ZLinkApplicationJobContext.enter(
                            jobs.acquireImmediate(ZLinkApplicationJobQueue.Origin.LOCAL))) {
                first =
                        actorQueue
                                .enqueue(
                                        () -> {
                                            order.add("A");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        admissionA)
                                .toCompletableFuture();
            }
            try (var ignored =
                    ZLinkApplicationJobContext.enter(
                            jobs.acquireImmediate(ZLinkApplicationJobQueue.Origin.LOCAL))) {
                second =
                        actorQueue
                                .enqueue(
                                        () -> {
                                            order.add("B");
                                            return CompletableFuture.completedFuture(null);
                                        },
                                        null)
                                .toCompletableFuture();
            }

            CountDownLatch pausedAtInvoke = new CountDownLatch(1);
            AtomicInteger checkCalls = new AtomicInteger();
            execution.beforeCheck =
                    () -> {
                        if (checkCalls.incrementAndGet() == 1) {
                            execution.setMode(Mode.PAUSED);
                            pausedAtInvoke.countDown();
                        }
                    };
            blocker.complete(null);
            blockerTurn.get(5, TimeUnit.SECONDS);

            assertTrue(pausedAtInvoke.await(5, TimeUnit.SECONDS));
            CompletableFuture.runAsync(() -> {}, executor).get(5, TimeUnit.SECONDS);
            assertFalse(first.isDone(), "shared-gate dequeued entry paused before start must hold");
            assertFalse(second.isDone(), "queued entry behind held shared-gate entry must hold");
            assertTrue(order.isEmpty());

            execution.beforeCheck = null;
            execution.reopen();
            CompletableFuture.allOf(first, second).get(5, TimeUnit.SECONDS);
            actorQueue.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("A", "B"), order);
            assertEquals(1, admissionCompletions.get());
            assertEquals(0, jobs.snapshot().permitsInUse());
        } finally {
            serials.closeAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            spotQueue.close();
            executor.shutdownNow();
        }
    }

    private static ZLinkSuspendInvocationContext.ApplicationExecution yieldableApplication() {
        return new ZLinkSuspendInvocationContext.ApplicationExecution(
                "spot-1", null, false, true, ignored -> false);
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for test gate");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted waiting for test gate", interrupted);
        }
    }
}
