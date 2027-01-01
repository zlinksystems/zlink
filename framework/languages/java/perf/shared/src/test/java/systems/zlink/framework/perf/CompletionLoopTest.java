package systems.zlink.framework.perf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

final class CompletionLoopTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void requestStreamBoundary(boolean perStream) throws Exception {
        CompletableFuture<Void> admission = new CompletableFuture<>();
        CompletableFuture<Void> firstReply = new CompletableFuture<>();
        CompletableFuture<Void> secondReply = new CompletableFuture<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        CountDownLatch firstIssued = new CountDownLatch(1);
        CountDownLatch secondIssued = new CountDownLatch(1);
        AtomicInteger issued = new AtomicInteger();
        AtomicInteger completed = new AtomicInteger();
        if (perStream) {
            CompletionLoop.runComparison(
                    done,
                    1,
                    Long.MAX_VALUE,
                    PerfClock::now,
                    (slot, issuedTicks, sink) -> {
                        if (issued.get() == 2) return false;
                        int number = issued.incrementAndGet();
                        if (number == 1) firstIssued.countDown();
                        if (number == 2) secondIssued.countDown();
                        CompletableFuture<Void> reply = number == 1 ? firstReply : secondReply;
                        CompletableFuture<Void> admitted =
                                number == 1 ? admission : CompletableFuture.completedFuture(null);
                        reply.whenComplete(
                                (ignored, error) -> sink.enqueue(completed::incrementAndGet));
                        admitted.handle(
                                (ignored, error) -> {
                                    sink.releaseSlot(slot);
                                    return null;
                                });
                        return true;
                    });
        } else {
            CompletionLoop.runRequests(
                    done,
                    1,
                    stream -> {
                        if (issued.get() == 2) return Optional.empty();
                        int number = issued.incrementAndGet();
                        if (number == 1) firstIssued.countDown();
                        if (number == 2) secondIssued.countDown();
                        return Optional.of(
                                new CompletionLoop.Iteration<>(
                                        number == 1 ? firstReply : secondReply,
                                        number == 1
                                                ? admission
                                                : CompletableFuture.completedFuture(null),
                                        (ignored, error) -> completed.incrementAndGet()));
                    });
        }

        try {
            assertTrue(firstIssued.await(5, TimeUnit.SECONDS), "first request was not issued");
            assertFalse(
                    secondIssued.await(50, TimeUnit.MILLISECONDS),
                    "second request started before admission completed");
            assertEquals(1, issued.get());
            admission.complete(null);
            boolean advancedBeforeReply = secondIssued.await(200, TimeUnit.MILLISECONDS);
            assertEquals(0, completed.get());
            assertTrue(advancedBeforeReply, "outstanding requests before first reply");
        } finally {
            admission.complete(null);
            firstReply.complete(null);
            secondReply.complete(null);
            done.get(5, TimeUnit.SECONDS);
        }
        assertEquals(2, completed.get());
    }

    @Test
    void comparisonRequestCountsSingleFailureWhenAdmissionAndReplyFail() throws Exception {
        CompletableFuture<Void> admission = new CompletableFuture<>();
        CompletableFuture<Void> reply = new CompletableFuture<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        CopyOnWriteArrayList<Throwable> errors = new CopyOnWriteArrayList<>();
        IllegalStateException admissionFailure = new IllegalStateException("admission failed");
        IllegalStateException replyFailure = new IllegalStateException("reply failed");
        CompletionLoop.runComparison(
                done,
                1,
                Long.MAX_VALUE,
                PerfClock::now,
                (slot, issuedTicks, sink) -> {
                    if (issued.incrementAndGet() > 1) return false;
                    reply.whenComplete(
                            (ignored, error) ->
                                    sink.enqueue(
                                            () -> {
                                                if (error != null) errors.add(error);
                                            }));
                    admission.handle(
                            (ignored, error) -> {
                                sink.releaseSlot(slot);
                                return null;
                            });
                    return true;
                });

        admission.completeExceptionally(admissionFailure);
        reply.completeExceptionally(replyFailure);
        done.get(5, TimeUnit.SECONDS);
        assertEquals(1, errors.size());
        assertSame(replyFailure, errors.getFirst());
    }

    @Test
    void comparisonRequestLateSlotReturnDoesNotKeepIssuerAlive() throws Exception {
        CompletableFuture<Void> firstAdmission = new CompletableFuture<>();
        CompletableFuture<Void> secondAdmission = new CompletableFuture<>();
        CompletableFuture<Void> firstReply = new CompletableFuture<>();
        CompletableFuture<Void> secondReply = new CompletableFuture<>();
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicReference<Thread> issuerThread = new AtomicReference<>();
        CountDownLatch stopped = new CountDownLatch(1);
        CompletionLoop.runComparison(
                done,
                2,
                Long.MAX_VALUE,
                PerfClock::now,
                (slot, issuedTicks, sink) -> {
                    issuerThread.set(Thread.currentThread());
                    int number = issued.incrementAndGet();
                    if (number == 1) {
                        firstReply.whenComplete((ignored, error) -> sink.enqueue(() -> {}));
                        firstAdmission.handle(
                                (ignored, error) -> {
                                    sink.releaseSlot(slot);
                                    return null;
                                });
                        return true;
                    }
                    if (number == 2) {
                        secondReply.whenComplete((ignored, error) -> sink.enqueue(() -> {}));
                        secondAdmission.handle(
                                (ignored, error) -> {
                                    sink.releaseSlot(slot);
                                    return null;
                                });
                        return true;
                    }
                    stopped.countDown();
                    return false;
                });

        try {
            firstAdmission.complete(null);
            assertTrue(stopped.await(2, TimeUnit.SECONDS), "issuer did not reach empty iteration");
            // In runComparison (matching B JavaComparison.runWindow), the loop thread drains active
            // replies before exiting. Settle both replies while leaving secondAdmission pending to
            // prove the late slot return does not keep the issuer alive.
            firstReply.complete(null);
            secondReply.complete(null);
            Thread issuer = issuerThread.get();
            issuer.join(2_000);
            assertFalse(issuer.isAlive(), "issuer thread stayed alive waiting for late slot");
        } finally {
            firstAdmission.complete(null);
            secondAdmission.complete(null);
            firstReply.complete(null);
            secondReply.complete(null);
            done.get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void comparisonSlotsSubmitOutsideTheCommonPool() throws Exception {
        // A Framework submit may block on its state lane; blocked common-pool workers starve the
        // reply path under high slot counts.
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicBoolean onCommonPool = new AtomicBoolean();
        CompletionLoop.runComparison(
                done,
                3,
                Long.MAX_VALUE,
                PerfClock::now,
                (slot, issuedTicks, sink) -> {
                    if (Thread.currentThread() instanceof java.util.concurrent.ForkJoinWorkerThread) {
                        onCommonPool.set(true);
                    }
                    if (issued.incrementAndGet() > 6) return false;
                    sink.enqueueAndRelease(slot, () -> {});
                    return true;
                });
        done.get(5, TimeUnit.SECONDS);
        assertTrue(issued.get() > 6);
        assertEquals(false, onCommonPool.get(), "comparison slot submitted on the common pool");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void comparisonSlotsEveryStreamSubmitsWhenCompletedImmediately(boolean isRequest)
            throws Exception {
        int streams = 1_000;
        AtomicLongArray counts = new AtomicLongArray(streams);
        CompletableFuture<Void> done = new CompletableFuture<>();
        long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
        CompletionLoop.runComparison(
                done,
                streams,
                end,
                System::nanoTime,
                (slot, issuedTicks, sink) -> {
                    counts.incrementAndGet(slot);
                    if (isRequest) {
                        sink.enqueue(() -> {});
                        sink.releaseSlot(slot);
                    } else {
                        sink.enqueueAndRelease(slot, () -> {});
                    }
                    return true;
                });
        done.get(5, TimeUnit.SECONDS);
        int zeroStreams = 0;
        for (int stream = 0; stream < streams; stream++) {
            if (counts.get(stream) == 0) zeroStreams++;
        }
        assertEquals(0, zeroStreams, zeroStreams + " of " + streams + " streams never submitted");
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
    void runSubmitsOutsideTheCommonPool() throws Exception {
        CompletableFuture<Void> done = new CompletableFuture<>();
        CompletableFuture<Void> first = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicBoolean onForkJoinWorker = new AtomicBoolean();
        CompletionLoop.run(
                done,
                () -> {
                    int number = issued.incrementAndGet();
                    if (number == 1) {
                        return Optional.of(new CompletionLoop.Iteration<>(first, (v, e) -> {}));
                    }
                    if (Thread.currentThread() instanceof java.util.concurrent.ForkJoinWorkerThread) {
                        onForkJoinWorker.set(true);
                    }
                    return Optional.empty();
                });
        first.complete(null);
        done.get(5, TimeUnit.SECONDS);
        assertEquals(2, issued.get());
        assertFalse(onForkJoinWorker.get(), "CompletionLoop.run resumed on a ForkJoinPool worker");
    }

    @Test
    void runRequestsSubmitsOutsideTheCommonPool() throws Exception {
        CompletableFuture<Void> done = new CompletableFuture<>();
        AtomicInteger issued = new AtomicInteger();
        AtomicBoolean onForkJoinWorker = new AtomicBoolean();
        CompletionLoop.runRequests(
                done,
                2,
                stream -> {
                    if (Thread.currentThread() instanceof java.util.concurrent.ForkJoinWorkerThread) {
                        onForkJoinWorker.set(true);
                    }
                    if (issued.incrementAndGet() > 4) {
                        return Optional.empty();
                    }
                    return Optional.of(
                            new CompletionLoop.Iteration<>(
                                    CompletableFuture.completedFuture(null), (v, e) -> {}));
                });
        done.get(5, TimeUnit.SECONDS);
        assertFalse(
                onForkJoinWorker.get(), "CompletionLoop.runRequests ran on a ForkJoinPool worker");
    }
}
