package systems.zlink.framework.perf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.Test;

final class CompletionLoopTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void requestStreamBoundary(boolean waitForCompletion) throws Exception {
        CompletableFuture<Void> admission = new CompletableFuture<>();
        CompletableFuture<Void> firstReply = new CompletableFuture<>();
        CompletableFuture<Void> secondReply = new CompletableFuture<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        CompletionLoop.runRequests(done, 1, stream -> {
            if (issued.get() == 2) return Optional.empty();
            int number = issued.incrementAndGet();
            return Optional.of(new CompletionLoop.Iteration<>(
                    number == 1 ? firstReply : secondReply,
                    number == 1 ? admission : CompletableFuture.completedFuture(null),
                    (ignored, error) -> completed.incrementAndGet()));
        }, waitForCompletion);

        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (issued.get() == 0 && System.nanoTime() < deadline) Thread.sleep(1);
        Thread.sleep(30);
        assertEquals(1, issued.get());
        admission.complete(null);
        long replyCheck = waitForCompletion
                ? System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(80) : deadline;
        while (issued.get() < 2 && System.nanoTime() < replyCheck) Thread.sleep(1);
        int beforeReply = issued.get();
        assertEquals(0, completed.get());
        firstReply.complete(null);
        secondReply.complete(null);
        done.get(5, TimeUnit.SECONDS);
        assertEquals(2, completed.get());
        assertEquals(waitForCompletion ? 1 : 2, beforeReply, "outstanding requests before first reply");
    }

    @Test
    void comparisonSlotsSubmitOutsideTheCommonPool() throws Exception {
        // A Framework submit may block on its state lane; blocked common-pool workers starve the
        // reply path (ws1 z56m: the Java source stopped answering with 10,000 slots).
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicBoolean onCommonPool = new AtomicBoolean();
        CompletionLoop.runRequests(done, 3, stream -> {
            if (Thread.currentThread() instanceof java.util.concurrent.ForkJoinWorkerThread) {
                onCommonPool.set(true);
            }
            if (issued.incrementAndGet() > 6) return Optional.empty();
            return Optional.of(new CompletionLoop.Iteration<>(
                    CompletableFuture.completedFuture(null), (ignored, error) -> {}));
        }, true);
        done.get(5, TimeUnit.SECONDS);
        assertTrue(issued.get() > 6);
        assertEquals(false, onCommonPool.get(), "comparison slot submitted on the common pool");
    }

    @Test
    void immediatelyCompletedStagesContinueWithoutGrowingTheStack() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        CompletionLoop.run(done, Runnable::run, () -> {
            if (issued.get() == 10_000) {
                return Optional.empty();
            }
            issued.incrementAndGet();
            return Optional.of(new CompletionLoop.Iteration<>(CompletableFuture.completedFuture(null),
                    (ignored, error) -> completed.incrementAndGet()));
        });

        assertTrue(done.isDone());
        done.join();
        assertEquals(10_000, issued.get());
        assertEquals(10_000, completed.get());
    }

    @Test
    void incompleteStageResumesOnExecutorWithoutRecursion() throws Exception {
        CompletableFuture<Void> stage = new CompletableFuture<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        AtomicReference<Thread> resumedThread = new AtomicReference<>();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Thread callerThread = Thread.currentThread();
        try {
            CompletionLoop.run(done, executor, () -> {
                if (issued.getAndIncrement() == 0) {
                    return Optional.of(new CompletionLoop.Iteration<>(stage, (ignored, error) -> {
                        if (error == null) {
                            completed.incrementAndGet();
                        }
                    }));
                }
                resumedThread.set(Thread.currentThread());
                return Optional.empty();
            });
            assertEquals(1, issued.get());

            stage.complete(null);
            done.get(5, TimeUnit.SECONDS);

            assertEquals(1, completed.get());
            assertNotSame(callerThread, resumedThread.get());
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void completionRecordingFailureCompletesTheLoopExceptionally() {
        CompletableFuture<Void> done = new CompletableFuture<>();
        IllegalStateException expected = new IllegalStateException("completion recording failed");
        CompletionLoop.run(done, Runnable::run, () -> Optional.of(new CompletionLoop.Iteration<>(
                CompletableFuture.completedFuture(null), (ignored, error) -> { throw expected; })));

        CompletionException failure = assertThrows(CompletionException.class, done::join);
        assertSame(expected, failure.getCause());
    }

    @Test
    void recursiveCompletionCallbackOverflowsBeforeTenThousandStages() {
        AtomicInteger issued = new AtomicInteger();
        AtomicBoolean overflowed = new AtomicBoolean();
        recursivelyComplete(10_000, issued, overflowed);

        assertTrue(overflowed.get());
        assertTrue(issued.get() < 10_000);
    }

    private static void recursivelyComplete(int remaining, AtomicInteger issued, AtomicBoolean overflowed) {
        if (remaining == 0) {
            return;
        }
        issued.incrementAndGet();
        CompletableFuture.<Void>completedFuture(null).whenComplete((ignored, error) -> {
            try {
                recursivelyComplete(remaining - 1, issued, overflowed);
            } catch (StackOverflowError failure) {
                overflowed.set(true);
            }
        });
    }

}
