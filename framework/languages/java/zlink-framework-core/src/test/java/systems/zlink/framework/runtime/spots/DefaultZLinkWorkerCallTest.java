package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.errors.ZLinkWorkerFailedException;
import systems.zlink.framework.errors.ZLinkWorkerTimeoutException;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.execution.ZLinkWorkerShutdown;
import systems.zlink.framework.spots.ZLinkIoWorkerTask;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkWorkerCancellation;
import systems.zlink.framework.spots.ZLinkWorkerTask;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

class DefaultZLinkWorkerCallTest {
    private ZLinkWorkerPool pool;

    @Test
    void hostRelocationSection14SpotWorkers() throws Exception {
        for (boolean io : new boolean[] {false, true}) {
            try (var workers = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30))) {
                var first = new ZLinkWorkerShutdown.Owner("one");
                var second = new ZLinkWorkerShutdown.Owner("two");
                var entered = new CountDownLatch(1);
                var release = new CompletableFuture<Integer>();
                var a = new AtomicInteger();
                var b = new AtomicInteger();
                var handle =
                        io
                                ? new DefaultZLinkIoWorkerCall<Integer>(
                                                workers,
                                                token -> {
                                                    entered.countDown();
                                                    return release;
                                                },
                                                first)
                                        .submit()
                                : new DefaultZLinkWorkerCall<Integer>(
                                                workers,
                                                token -> {
                                                    entered.countDown();
                                                    return release.join();
                                                },
                                                first)
                                        .submit();
                try {
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    handle.toCompletableFuture().cancel(false);
                    assertTrue(handle.toCompletableFuture().isDone());
                    var closing =
                            first.beforeClosing(
                                    () -> {
                                        a.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    });
                    second.beforeClosing(
                                    () -> {
                                        b.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
                    assertEquals(0, a.get());
                    assertEquals(1, b.get());
                    release.complete(42);
                    closing.toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertEquals(1, a.get());
                } finally {
                    release.complete(42);
                }
            }
        }
    }

    @Test
    void closingCanUseWorkersBeforeDeadline() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        var owner = new ZLinkWorkerShutdown.Owner("one");
        var answer = new AtomicInteger();
        owner.beforeClosing(
                        () ->
                                new DefaultZLinkWorkerCall<Integer>(pool, token -> 42, owner)
                                        .submit()
                                        .thenCompose(
                                                n ->
                                                        new DefaultZLinkIoWorkerCall<Integer>(
                                                                        pool,
                                                                        token ->
                                                                                CompletableFuture
                                                                                        .completedFuture(
                                                                                                n
                                                                                                        + 1),
                                                                        owner)
                                                                .submit())
                                        .thenAccept(answer::set))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        assertEquals(43, answer.get());
    }

    @Test
    void closingFollowsQueuedWorker() throws Exception {
        for (String terminal : new String[] {"run", "timeout", "stop"}) {
            try (var workers = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30))) {
                var owner = new ZLinkWorkerShutdown.Owner("one");
                var entered = new CountDownLatch(1);
                var release = new CompletableFuture<Void>();
                var ran = new AtomicInteger();
                var closed = new AtomicInteger();
                workers.execute(
                        () -> {
                            entered.countDown();
                            release.join();
                        });
                try {
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    var call =
                            new DefaultZLinkWorkerCall<Integer>(
                                    workers, token -> ran.incrementAndGet(), owner);
                    if (terminal.equals("timeout")) call.timeout(Duration.ofMillis(100));
                    var queued = call.submit().toCompletableFuture();
                    var closing =
                            owner.beforeClosing(
                                            () -> {
                                                closed.incrementAndGet();
                                                return CompletableFuture.completedFuture(null);
                                            })
                                    .toCompletableFuture();
                    if (!terminal.equals("timeout")) assertFalse(closing.isDone());
                    if (terminal.equals("run")) {
                        release.complete(null);
                        assertEquals(1, queued.get(5, TimeUnit.SECONDS));
                    } else {
                        if (terminal.equals("stop")) Thread.startVirtualThread(workers::close);
                        var cause =
                                assertThrows(
                                                ExecutionException.class,
                                                () -> queued.get(5, TimeUnit.SECONDS))
                                        .getCause();
                        if (terminal.equals("timeout"))
                            assertInstanceOf(ZLinkWorkerTimeoutException.class, cause);
                        else
                            assertEquals(
                                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                    assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
                    }
                    closing.get(5, TimeUnit.SECONDS);
                    assertEquals(1, closed.get());
                    assertEquals(terminal.equals("run") ? 1 : 0, ran.get());
                } finally {
                    release.complete(null);
                }
            }
        }
    }

    @Test
    void shutdownAlsoWaitsForWorkersSubmittedWithoutAwaitingInClosing() throws Exception {
        for (boolean failed : new boolean[] {false, true}) {
            try (var workers = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30))) {
                var owner = new ZLinkWorkerShutdown.Owner("one");
                var other = new ZLinkWorkerShutdown.Owner("two");
                var release = new CompletableFuture<Integer>();
                var io = new CompletableFuture<Integer>();
                var error = new IllegalStateException("closing failed");
                try {
                    var first =
                            owner.beforeClosing(
                                    () -> {
                                        new DefaultZLinkWorkerCall<Integer>(
                                                        workers, token -> release.join(), owner)
                                                .submit();
                                        new DefaultZLinkIoWorkerCall<Integer>(
                                                        workers, token -> io, owner)
                                                .submit();
                                        return CompletableFuture.completedFuture(null);
                                    });
                    var second =
                            other.beforeClosing(
                                    () ->
                                            failed
                                                    ? CompletableFuture.failedFuture(error)
                                                    : CompletableFuture.completedFuture(null));
                    var returned =
                            ZLinkSpotRuntime.finishClosing(
                                            workers,
                                            List.of(
                                                    first.toCompletableFuture(),
                                                    second.toCompletableFuture()))
                                    .toCompletableFuture();
                    assertFalse(returned.isDone());
                    release.complete(1);
                    assertFalse(returned.isDone());
                    io.complete(2);
                    if (failed)
                        assertEquals(
                                error,
                                assertThrows(
                                                ExecutionException.class,
                                                () -> returned.get(5, TimeUnit.SECONDS))
                                        .getCause());
                    else returned.get(5, TimeUnit.SECONDS);
                } finally {
                    release.complete(0);
                    io.complete(0);
                }
            }
        }
    }

    @AfterEach
    void closePool() {
        if (pool != null) {
            pool.close();
        }
    }

    @Test
    void yieldRejectedBeforeWorkerSubmissionOutsideSharedSpotGate() {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        AtomicInteger executions = new AtomicInteger();
        var execution =
                new systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .ApplicationExecution("room-1", "actor-a", false, false, ignored -> false);

        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterApplicationExecution(execution)) {
            var failure =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () ->
                                    new DefaultZLinkWorkerCall<>(
                                                    pool,
                                                    cancellation -> {
                                                        executions.incrementAndGet();
                                                        return 1;
                                                    })
                                            .yield());
            assertEquals(ZLinkFrameworkErrorKind.INVALID_OPERATION, failure.kind());
        }
        assertEquals(0, executions.get());
    }

    @Test
    void submitCompletesWithWorkerResult() throws Exception {
        pool = new ZLinkWorkerPool(0, 2, Duration.ofSeconds(30));
        AtomicReference<String> workerThread = new AtomicReference<>();

        Integer result =
                new DefaultZLinkWorkerCall<>(
                                pool,
                                cancellation -> {
                                    workerThread.set(Thread.currentThread().getName());
                                    return 42;
                                })
                        .submit()
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);

        assertEquals(42, result);
        assertTrue(workerThread.get().startsWith("zlink-worker-"));
        assertNotEquals(Thread.currentThread().getName(), workerThread.get());
    }

    @Test
    void queuedWorkWaitsForTheBusyWorker() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        CountDownLatch release = new CountDownLatch(1);
        try {
            new DefaultZLinkWorkerCall<>(
                            pool,
                            cancellation -> {
                                release.await();
                                return 0;
                            })
                    .submit();
            awaitCondition(() -> pool.poolSize() == 1);
            new DefaultZLinkWorkerCall<>(pool, cancellation -> 0).submit();
            awaitCondition(() -> pool.queueLength() == 1);

            CompletableFuture<Integer> queued =
                    new DefaultZLinkWorkerCall<Integer>(pool, cancellation -> 0)
                            .submit()
                            .toCompletableFuture();
            assertTrue(!queued.isDone());
            release.countDown();
            assertEquals(0, queued.get(5, TimeUnit.SECONDS));
        } finally {
            release.countDown();
        }
    }

    @Test
    void timeoutFailsCallerAndDropsLateCompletion() throws Exception {
        pool = new ZLinkWorkerPool(0, 2, Duration.ofSeconds(30));
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<ZLinkWorkerCancellation> cancellation = new AtomicReference<>();
        DefaultZLinkWorkerCall<Integer> call =
                new DefaultZLinkWorkerCall<>(
                        pool,
                        signal -> {
                            cancellation.set(signal);
                            release.await();
                            return 7;
                        });
        call.timeout(Duration.ofMillis(100));
        CompletableFuture<Integer> result = call.submit().toCompletableFuture();
        ExecutionException failure =
                assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertInstanceOf(ZLinkWorkerTimeoutException.class, failure.getCause());
        assertTrue(cancellation.get().isCancellationRequested());

        release.countDown();
        Thread.sleep(200);
        assertTrue(result.isCompletedExceptionally());
    }

    @Test
    void workerExceptionMapsToWorkerFailure() {
        pool = new ZLinkWorkerPool(0, 2, Duration.ofSeconds(30));
        CompletableFuture<Integer> result =
                new DefaultZLinkWorkerCall<Integer>(
                                pool,
                                cancellation -> {
                                    throw new IllegalStateException("boom");
                                })
                        .submit()
                        .toCompletableFuture();

        CompletionException failure = assertThrows(CompletionException.class, result::join);
        assertInstanceOf(ZLinkWorkerFailedException.class, failure.getCause());
        assertInstanceOf(IllegalStateException.class, failure.getCause().getCause());
    }

    @Test
    void secondSubmitThrows() {
        pool = new ZLinkWorkerPool(0, 2, Duration.ofSeconds(30));
        DefaultZLinkWorkerCall<Integer> call =
                new DefaultZLinkWorkerCall<>(pool, cancellation -> 1);
        call.submit();
        assertThrows(IllegalStateException.class, call::submit);
    }

    @Test
    void workerSurfaceSeparatesCpuAndIoWithoutLegacyEntryPoint() throws Exception {
        assertEquals(
                1,
                ZLinkSpotContext.class.getMethods().length > 0
                        ? Arrays.stream(ZLinkSpotContext.class.getMethods())
                                .filter(method -> method.getName().equals("runCpuWorker"))
                                .count()
                        : 0);
        assertEquals(
                1,
                Arrays.stream(ZLinkSpotContext.class.getMethods())
                        .filter(method -> method.getName().equals("runIoWorker"))
                        .count());
        assertEquals(
                0,
                Arrays.stream(ZLinkSpotContext.class.getMethods())
                        .filter(method -> method.getName().equals("runWorker"))
                        .count());
        assertEquals(
                ZLinkWorkerCancellation.class,
                ZLinkWorkerTask.class.getMethod("run", ZLinkWorkerCancellation.class)
                        .getParameterTypes()[0]);
        assertEquals(
                ZLinkWorkerCancellation.class,
                ZLinkIoWorkerTask.class.getMethod("run", ZLinkWorkerCancellation.class)
                        .getParameterTypes()[0]);
    }

    @Test
    void outsideLaneWorkerResultResumesInDispatcherTurnNotOnTheOffloadWorker() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        AtomicReference<Thread> worker = new AtomicReference<>();
        CountDownLatch release = new CountDownLatch(1);

        var submitted =
                new DefaultZLinkWorkerCall<>(
                                pool,
                                cancellation -> {
                                    worker.set(Thread.currentThread());
                                    release.await();
                                    return 7;
                                })
                        .submit();
        AtomicReference<Thread> resumedOn = new AtomicReference<>();
        CountDownLatch observed = new CountDownLatch(1);
        var resumed =
                submitted.thenApply(
                        value -> {
                            resumedOn.set(Thread.currentThread());
                            observed.countDown();
                            return value;
                        });
        release.countDown();

        assertTrue(observed.await(5, TimeUnit.SECONDS));
        assertEquals(7, resumed.toCompletableFuture().join());
        assertNotEquals(worker.get(), resumedOn.get());
        assertTrue(resumedOn.get() instanceof java.util.concurrent.ForkJoinWorkerThread);
    }

    @Test
    void ioWorkerDoesNotOccupyCpuPool() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        CompletableFuture<Integer> pending = new CompletableFuture<>();

        CompletableFuture<Integer> result =
                new DefaultZLinkIoWorkerCall<>(pool, cancellation -> pending)
                        .submit()
                        .toCompletableFuture();

        assertEquals(0, pool.poolSize());
        assertEquals(0, pool.queueLength());
        pending.complete(42);
        assertEquals(42, result.get(5, TimeUnit.SECONDS));
    }

    @Test
    void ioWorkerTimeoutSignalsCancellationAndDropsLateCompletion() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        CompletableFuture<Integer> pending = new CompletableFuture<>();
        AtomicReference<ZLinkWorkerCancellation> cancellation = new AtomicReference<>();

        CompletableFuture<Integer> result =
                new DefaultZLinkIoWorkerCall<>(
                                pool,
                                signal -> {
                                    cancellation.set(signal);
                                    return pending;
                                })
                        .timeout(Duration.ofMillis(100))
                        .submit()
                        .toCompletableFuture();

        ExecutionException failure =
                assertThrows(ExecutionException.class, () -> result.get(5, TimeUnit.SECONDS));
        assertInstanceOf(ZLinkWorkerTimeoutException.class, failure.getCause());
        assertTrue(cancellation.get().isCancellationRequested());

        var stopping = new CompletableFuture<Void>();
        pool.registerShutdownListener(() -> stopping.complete(null));
        var closing =
                CompletableFuture.supplyAsync(
                        () -> {
                            pool.close();
                            return pending.isDone();
                        });
        try {
            stopping.get(5, TimeUnit.SECONDS);
            assertFalse(closing.isDone());
        } finally {
            pending.completeExceptionally(new IllegalStateException());
        }
        assertTrue(closing.get(5, TimeUnit.SECONDS));
        assertTrue(result.isCompletedExceptionally());
    }

    @Test
    void hostRelocationSection14WorkerOrder() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        var started = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var stopping = new CompletableFuture<Void>();
        var returned = new CompletableFuture<Void>();
        pool.registerShutdownListener(() -> stopping.complete(null));
        pool.execute(
                () -> {
                    started.complete(null);
                    release.join();
                    returned.complete(null);
                });
        started.get(5, TimeUnit.SECONDS);
        var closing = Thread.ofPlatform().daemon().start(pool::close);
        try {
            stopping.get(5, TimeUnit.SECONDS);
            // Wait for the close owner to join the worker or to exit.
            long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (closing.isAlive()
                    && closing.getState() != Thread.State.WAITING
                    && closing.getState() != Thread.State.TIMED_WAITING
                    && System.nanoTime() < limit) {
                Thread.onSpinWait();
            }
            assertTrue(closing.isAlive());
        } finally {
            release.complete(null);
        }
        assertTrue(closing.join(Duration.ofSeconds(5)));
        assertTrue(returned.isDone());
    }

    @Test
    void hostRelocationSection14IoOrder() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        var release = new CompletableFuture<Integer>();
        var signal = new AtomicReference<ZLinkWorkerCancellation>();
        var result =
                new DefaultZLinkIoWorkerCall<>(
                                pool,
                                cancellation -> {
                                    signal.set(cancellation);
                                    return release;
                                })
                        .submit()
                        .toCompletableFuture();
        var closing =
                CompletableFuture.supplyAsync(
                        () -> {
                            pool.close();
                            return release.isDone();
                        });
        try {
            assertThrows(
                    java.util.concurrent.CancellationException.class,
                    () -> result.get(5, TimeUnit.SECONDS));
            awaitCondition(() -> signal.get().isCancellationRequested());
            assertFalse(closing.isDone());
        } finally {
            release.complete(1);
        }
        assertTrue(closing.get(5, TimeUnit.SECONDS));
    }

    @Test
    void completedIoWorkerSurvivesPoolCloseAtFinishAndDoesNotBlockFinish() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        var owner = new ZLinkWorkerShutdown.Owner("spot-io-finish");
        var release = new CompletableFuture<Integer>();
        var result =
                new DefaultZLinkIoWorkerCall<>(pool, cancellation -> release, owner)
                        .submit()
                        .toCompletableFuture();
        var finishObserved = new CountDownLatch(1);
        var continuationCanReturn = new CountDownLatch(1);
        var drained = new AtomicBoolean();
        owner.beforeClosing(
                () -> {
                    drained.set(true);
                    pool.close();
                    finishObserved.countDown();
                    return CompletableFuture.completedFuture(null);
                });
        var continuationDone =
                result.thenRun(
                        () -> {
                            try {
                                assertTrue(finishObserved.await(5, TimeUnit.SECONDS));
                                assertTrue(continuationCanReturn.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(ex);
                            }
                        });
        var completer = CompletableFuture.runAsync(() -> release.complete(42));
        assertTrue(finishObserved.await(5, TimeUnit.SECONDS));
        assertTrue(drained.get());
        continuationCanReturn.countDown();
        completer.get(5, TimeUnit.SECONDS);
        continuationDone.get(5, TimeUnit.SECONDS);
        assertEquals(42, result.get(5, TimeUnit.SECONDS));
        pool = null;
    }

    @Test
    void completedCpuWorkerSurvivesPoolCloseAtFinishAndDoesNotBlockFinish() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        var owner = new ZLinkWorkerShutdown.Owner("spot-cpu-finish");
        var started = new CountDownLatch(1);
        var allowReturn = new CountDownLatch(1);
        var finishObserved = new CountDownLatch(1);
        var poolShutdownNotified = new CountDownLatch(1);
        var continuationCanReturn = new CountDownLatch(1);
        var poolCloseFuture = new AtomicReference<CompletableFuture<Void>>();
        pool.registerShutdownListener(poolShutdownNotified::countDown);
        var result =
                new DefaultZLinkWorkerCall<>(
                                pool,
                                cancellation -> {
                                    started.countDown();
                                    allowReturn.await(5, TimeUnit.SECONDS);
                                    return 77;
                                },
                                owner)
                        .submit()
                        .toCompletableFuture();
        owner.beforeClosing(
                () -> {
                    poolCloseFuture.set(CompletableFuture.runAsync(pool::close));
                    try {
                        assertTrue(poolShutdownNotified.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException ex) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(ex);
                    }
                    finishObserved.countDown();
                    return CompletableFuture.completedFuture(null);
                });
        var continuationDone =
                result.thenRun(
                        () -> {
                            try {
                                assertTrue(finishObserved.await(5, TimeUnit.SECONDS));
                                assertTrue(continuationCanReturn.await(5, TimeUnit.SECONDS));
                            } catch (InterruptedException ex) {
                                Thread.currentThread().interrupt();
                                throw new AssertionError(ex);
                            }
                        });
        assertTrue(started.await(5, TimeUnit.SECONDS));
        allowReturn.countDown();
        assertTrue(finishObserved.await(5, TimeUnit.SECONDS));
        continuationCanReturn.countDown();
        continuationDone.get(5, TimeUnit.SECONDS);
        poolCloseFuture.get().get(5, TimeUnit.SECONDS);
        assertEquals(77, result.get(5, TimeUnit.SECONDS));
        pool = null;
    }

    @Test
    void poolShutdownSignalsRunningWorker() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Boolean> observed = new CompletableFuture<>();

        CompletableFuture<Integer> result =
                new DefaultZLinkWorkerCall<>(
                                pool,
                                cancellation -> {
                                    started.countDown();
                                    while (!cancellation.isCancellationRequested()) {
                                        Thread.onSpinWait();
                                    }
                                    observed.complete(true);
                                    return 0;
                                })
                        .submit()
                        .toCompletableFuture();

        assertTrue(started.await(5, TimeUnit.SECONDS));
        pool.close();
        assertTrue(observed.get(5, TimeUnit.SECONDS));
        // Worker cancellation is immediate; caller cancellation is delivered in its own turn.
        assertThrows(java.util.concurrent.CancellationException.class, result::join);
        assertTrue(result.isCancelled());
        pool = null;
    }

    @Test
    void callerCancellationSignalsRunningWorkerAndDropsLateCompletion() throws Exception {
        pool = new ZLinkWorkerPool(0, 1, Duration.ofSeconds(30));
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<ZLinkWorkerCancellation> cancellation = new AtomicReference<>();
        CompletableFuture<Integer> result =
                new DefaultZLinkWorkerCall<>(
                                pool,
                                signal -> {
                                    cancellation.set(signal);
                                    started.countDown();
                                    while (!signal.isCancellationRequested()) {
                                        Thread.onSpinWait();
                                    }
                                    return 42;
                                })
                        .submit()
                        .toCompletableFuture();

        assertTrue(started.await(5, TimeUnit.SECONDS));
        assertTrue(result.cancel(false));
        awaitCondition(() -> cancellation.get().isCancellationRequested());
        assertTrue(result.isCancelled());
    }

    private static void awaitCondition(Supplier<Boolean> condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.get()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("condition was not reached in time");
            }
            Thread.sleep(10);
        }
    }
}
