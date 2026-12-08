package systems.zlink.framework.runtime.internal.calls;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceCompletionDispatcher;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

class ZLinkRequestStagesTest {
    @Test
    void cancellationForwardingDoesNotCreateAnAdmissionDependentStage() {
        var reply = new CompletableFuture<String>();
        var admission = ZLinkCompletionBridge.<Void>newCancellationFuture();

        ZLinkRequestStages.observe(reply, admission);

        assertEquals(
                0,
                admission.getNumberOfDependents(),
                "admission cancellation should use the existing terminal future");
        assertTrue(admission.cancel(false));
        assertTrue(reply.isCancelled());
    }

    @Test
    void cancellationExceptionCompletionStillForwardsCancellation() {
        var caller = ZLinkCompletionBridge.<String>newCancellationFuture();
        var waiter = new CompletableFuture<Void>();
        ZLinkCompletionBridge.forwardCancellation(caller, waiter);

        assertTrue(caller.completeExceptionally(new CancellationException()));
        assertTrue(waiter.isCancelled());
    }

    @Test
    void cancellationDoesNotCallCancelOnAnAlreadyCompletedWaiter() {
        class TrackingFuture extends CompletableFuture<Void> {
            private int cancellationCalls;

            @Override
            public boolean cancel(boolean mayInterruptIfRunning) {
                cancellationCalls++;
                return super.cancel(mayInterruptIfRunning);
            }
        }
        var caller = new CompletableFuture<Void>();
        var waiter = new TrackingFuture();
        waiter.complete(null);
        ZLinkCompletionBridge.forwardCancellation(caller, waiter);

        assertTrue(caller.cancel(false));
        assertEquals(0, waiter.cancellationCalls);
    }

    @Test
    void terminalObserverDoesNotAddACompletionStageAndRunsOnceOnCancellation() {
        var observations = new AtomicInteger();
        var cancellation = new AtomicReference<Throwable>();
        var result =
                ZLinkCompletionBridge.<String>newCancellationFuture(
                        (completed, failure) -> {
                            assertTrue(completed.isCancelled());
                            cancellation.set(failure);
                            observations.incrementAndGet();
                        });

        assertEquals(0, result.getNumberOfDependents());
        assertTrue(result.cancel(false));
        assertEquals(1, observations.get());
        assertInstanceOf(CancellationException.class, cancellation.get());
    }

    @Test
    void throwingTerminalObserverDoesNotBreakCompletionOrDependents() {
        var result =
                ZLinkCompletionBridge.<String>newCancellationFuture(
                        (completed, failure) -> {
                            throw new IllegalStateException("observer failure");
                        });
        var dependentCalls = new AtomicInteger();
        result.thenRun(dependentCalls::incrementAndGet);

        assertTrue(result.complete("reply"));
        assertEquals(1, dependentCalls.get());
    }

    @Test
    void timeoutMethodsFinishTheExistingTerminalFutureWithoutAddingAStage() throws Exception {
        var timeout = new CompletableFuture<Throwable>();
        var timedOut =
                ZLinkCompletionBridge.<String>newCancellationFuture(
                        (completed, failure) -> timeout.complete(failure));
        timedOut.orTimeout(0, TimeUnit.MILLISECONDS);

        assertThrows(CompletionException.class, timedOut::join);
        assertInstanceOf(TimeoutException.class, timeout.get(5, TimeUnit.SECONDS));
        assertEquals(0, timedOut.getNumberOfDependents());

        var completion = new CompletableFuture<Throwable>();
        var completed =
                ZLinkCompletionBridge.<String>newCancellationFuture(
                        (future, failure) -> completion.complete(failure));
        assertSame(completed, completed.completeOnTimeout("fallback", 0, TimeUnit.MILLISECONDS));
        assertEquals("fallback", completed.join());
        assertNull(completion.get(5, TimeUnit.SECONDS));
        assertEquals(0, completed.getNumberOfDependents());
    }

    @Test
    void successfulReplyCompletesMissingAdmissionObservation() {
        var reply = new CompletableFuture<String>();
        var admission = new CompletableFuture<Void>();
        var stage = ZLinkRequestStages.observe(reply, admission);
        assertFalse(stage.admitted().toCompletableFuture().isDone());
        reply.complete("reply");
        assertTrue(ZLinkRequestStages.ownerAdmission(stage).toCompletableFuture().isDone());
        assertNull(stage.admitted().toCompletableFuture().join());
        assertEquals("reply", stage.toCompletableFuture().join());
    }

    @Test
    void successfulReplyDoesNotReplaceEarlierAdmissionFailure() {
        var reply = new CompletableFuture<String>();
        var admission = new CompletableFuture<Void>();
        var stage = ZLinkRequestStages.observe(reply, admission);
        var failure = new IllegalStateException("admission failed");
        admission.completeExceptionally(failure);
        reply.complete("reply");
        var observed =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> stage.admitted().toCompletableFuture().join());
        assertSame(failure, observed.getCause());
    }

    @Test
    void outsideLaneAdmissionObservationResumesInDispatcherTurn() throws Exception {
        var reply = new CompletableFuture<String>();
        var admission = new CompletableFuture<Void>();
        var stage = ZLinkRequestStages.observe(reply, admission);
        var resumedOn = new AtomicReference<Thread>();
        var dispatcherTurn = new AtomicReference<Boolean>();
        var completedOnStack = new AtomicReference<Boolean>();
        var completed = new CountDownLatch(1);
        // Attach while pending, then wait on the latch so no observing thread can help completion.
        var observed =
                stage.admitted()
                        .thenRun(
                                () -> {
                                    resumedOn.set(Thread.currentThread());
                                    dispatcherTurn.set(
                                            ZLinkServiceCompletionDispatcher.isCurrentCompletion());
                                    completedOnStack.set(
                                            StackWalker.getInstance()
                                                    .walk(
                                                            frames ->
                                                                    frames.anyMatch(
                                                                            frame ->
                                                                                    frame.getClassName()
                                                                                                    .equals(
                                                                                                            CompletableFuture
                                                                                                                    .class
                                                                                                                    .getName())
                                                                                            && frame.getMethodName()
                                                                                                    .equals(
                                                                                                            "complete"))));
                                    completed.countDown();
                                });
        var completer = new Thread(() -> reply.complete("reply"), "binding-completion");
        completer.start();
        completer.join();

        assertTrue(completed.await(5, TimeUnit.SECONDS));
        observed.toCompletableFuture().join();
        assertNotSame(completer, resumedOn.get());
        assertTrue(dispatcherTurn.get());
        assertTrue(completedOnStack.get());
    }

    @Test
    void concurrentAdmissionObserversShareOneDeliveryRegistration() throws Exception {
        class Admission extends CompletableFuture<Void> {
            final CountDownLatch entered = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final AtomicInteger registrations = new AtomicInteger();
            boolean observingDelivery;

            @Override
            public CompletableFuture<Void> whenComplete(
                    BiConsumer<? super Void, ? super Throwable> callback) {
                if (observingDelivery && registrations.incrementAndGet() == 1) {
                    entered.countDown();
                    try {
                        release.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new java.util.concurrent.CompletionException(interrupted);
                    }
                }
                return super.whenComplete(callback);
            }
        }
        var reply = new CompletableFuture<String>();
        var admission = new Admission();
        var stage = ZLinkRequestStages.observe(reply, admission);
        admission.observingDelivery = true;
        var first = new FutureTask<CompletionStage<Void>>(stage::admitted);
        var second = new FutureTask<CompletionStage<Void>>(stage::admitted);
        var firstObserver = new Thread(first, "first-admission-observer");
        var secondObserver = new Thread(second, "second-admission-observer");
        firstObserver.start();
        try {
            assertTrue(admission.entered.await(5, TimeUnit.SECONDS));
            secondObserver.start();
            second.get(5, TimeUnit.SECONDS);
        } finally {
            admission.release.countDown();
            firstObserver.join();
            secondObserver.join();
            reply.complete("reply");
        }
        var firstView = first.get(5, TimeUnit.SECONDS);
        assertSame(firstView, second.get(5, TimeUnit.SECONDS));
        assertNull(firstView.toCompletableFuture().get(5, TimeUnit.SECONDS));
        assertEquals(1, admission.registrations.get());
    }
}
