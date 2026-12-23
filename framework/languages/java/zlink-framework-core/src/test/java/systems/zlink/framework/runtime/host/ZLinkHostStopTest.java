package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/** The order in which one host stop arms its deadline, drains, forces and settles. */
final class ZLinkHostStopTest {
    private static final Duration SHORT = Duration.ofMillis(200);
    private static final Duration LONG = Duration.ofSeconds(30);
    private static final long WAIT_SECONDS = 10;

    private final RecordedOperations operations = new RecordedOperations();
    private final ZLinkHostStop stop = new ZLinkHostStop(operations);

    @Test
    void deadlineForcesTheStopWhileADrainStepWaits() throws Exception {
        var release = new CountDownLatch(1);
        var laterStep = new CompletableFuture<Void>();
        var result = stop.result().toCompletableFuture();

        stop.start(SHORT, List.of(() -> await(release), () -> laterStep.complete(null)));

        assertTrue(stop.deadline().expired(), "the caller waits for the drain start until then");
        operations.closing.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of("expire", "release", "close"), operations.calls);
        operations.closed.complete(null);
        assertFalse(result.isDone(), "the result follows the step still running");

        release.countDown();
        var outcome = result.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, outcome.terminal().reason());
        assertFalse(laterStep.isDone(), "the forced stop ends the drain");
    }

    @Test
    void failedDrainStepForcesTheStopBeforeTheDeadline() throws Exception {
        var failure = new IllegalStateException("injected drain failure");
        operations.closed.complete(null);

        stop.start(
                LONG,
                List.of(
                        () -> {
                            throw failure;
                        }));

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationOutcome.FORCE_STOPPED, outcome.terminal().outcome());
        assertEquals(ZLinkTerminationReason.TEARDOWN_FAILED, outcome.terminal().reason());
        assertSame(failure, outcome.failure());
        assertSame(failure, stop.forced().join());
        assertEquals(List.of("release", "close"), operations.calls);
    }

    @Test
    void failedReleaseOfWaitsStillClosesTheHost() throws Exception {
        operations.releaseFailure = new IllegalStateException("injected release failure");
        operations.closed.complete(new IllegalStateException("later close failure"));

        stop.start(SHORT, List.of());

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of("expire", "release", "close"), operations.calls);
        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, outcome.terminal().reason());
        assertSame(operations.releaseFailure, outcome.failure());
    }

    @Test
    void failedStoreExpiryStillForcesTheStop() throws Exception {
        operations.expireFailure = new IllegalStateException("injected expiry failure");
        operations.releaseFailure = new IllegalStateException("injected release failure");
        operations.closed.complete(null);

        stop.start(SHORT, List.of());

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of("expire", "release", "close"), operations.calls);
        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, outcome.terminal().reason());
        assertSame(operations.expireFailure, outcome.failure());
        assertEquals(
                List.of(operations.releaseFailure), List.of(outcome.failure().getSuppressed()));
    }

    @Test
    void closeThatEndsExceptionallyStillGivesTheResult() throws Exception {
        var failure = new AssertionError("injected close failure");
        operations.closed.completeExceptionally(failure);

        stop.start(SHORT, List.of());

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, outcome.terminal().reason());
        assertSame(failure, outcome.failure());
    }

    @Test
    void closeThatThrowsAnErrorStillGivesTheResult() throws Exception {
        operations.closeError = new AssertionError("injected close error");

        stop.start(SHORT, List.of());

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, outcome.terminal().reason());
        assertSame(operations.closeError, outcome.failure());
    }

    @Test
    void errorInTheDrainedCloseReachesEveryWaiterOfTheCloseGate() throws Exception {
        var gate = new ZLinkCloseGate();
        var failure = new AssertionError("injected cleanup error");
        try {
            gate.close(
                    () -> {
                        throw failure;
                    });
        } catch (AssertionError thrown) {
            assertSame(failure, thrown);
        }
        operations.closeStage =
                gate.close(() -> CompletableFuture.completedFuture(null))
                        .handle((closed, closeFailure) -> closeFailure);

        stop.start(SHORT, List.of());

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertSame(failure, outcome.failure());
    }

    @Test
    void failedDrainStaysTheFirstFailureOfTheForcedStop() throws Exception {
        var failure = new IllegalStateException("injected drain failure");
        operations.releaseFailure = new IllegalStateException("injected release failure");
        operations.closed.complete(null);

        stop.start(LONG, List.of(() -> stop.requestForce(failure)));

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(List.of("release", "close"), operations.calls);
        assertSame(failure, outcome.failure());
        assertSame(failure, stop.forced().join());
    }

    @Test
    void storesStillExpireAtTheDeadlineAfterAnEarlierForcedStop() throws Exception {
        stop.start(SHORT, List.of(() -> stop.requestForce(new IllegalStateException("early"))));

        // Either thread may force the stop first, depending on when the stop thread runs.
        operations.closing.get(WAIT_SECONDS, TimeUnit.SECONDS);
        operations.expired.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(1, operations.calls.stream().filter("close"::equals).count());
        operations.closed.complete(null);
        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationOutcome.FORCE_STOPPED, outcome.terminal().outcome());
    }

    @Test
    void finishedDrainSettlesWithoutForcing() throws Exception {
        stop.start(LONG, List.of(() -> stop.settleDrain(CompletableFuture.completedFuture(null))));

        var outcome = stop.result().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(ZLinkTerminationOutcome.STOPPED, outcome.terminal().outcome());
        assertNull(outcome.failure());
        assertFalse(stop.forced().isDone());
        assertEquals(List.of(), operations.calls);
    }

    @Test
    void callerOnALaneDoesNotWaitForAStepThatNeedsThatLane() throws Exception {
        var lane = new ZLinkStateLane();
        var step = new CompletableFuture<Void>();

        lane.awaitTurn(
                () -> {
                    stop.start(LONG, List.of(() -> step.complete(lane.awaitTurn(() -> null))));
                    return null;
                });

        step.get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertTrue(stop.draining());
        stop.settleDrain(CompletableFuture.completedFuture(null));
    }

    @Test
    void interruptedCallerStillReturnsAfterTheDrainStarted() throws Exception {
        var started = new CompletableFuture<Void>();
        Thread.currentThread().interrupt();

        stop.start(
                LONG,
                List.of(
                        () -> {
                            await(new CountDownLatch(1), 100);
                            started.complete(null);
                        }));

        assertTrue(Thread.interrupted());
        assertTrue(started.isDone());
        stop.settleDrain(CompletableFuture.completedFuture(null));
    }

    @Test
    void directCloseOwnsTheDeadlineOnlyWhenNoStopHasOne() throws Exception {
        var closed = new CompletableFuture<Void>();
        var own = stop.startDirectClose(SHORT, closed);
        assertNotNull(own);
        assertNull(stop.startDirectClose(LONG, closed));

        operations.expired.get(WAIT_SECONDS, TimeUnit.SECONDS);
        var expired = stop.settleDirectClose(own, null);
        closed.complete(null);

        assertEquals(ZLinkTerminationReason.DEADLINE_EXCEEDED, expired.terminal().reason());
        assertTrue(stop.settled());
        assertEquals(List.of("expire"), operations.calls);
    }

    private static void await(CountDownLatch latch) {
        await(latch, TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
    }

    private static void await(CountDownLatch latch, long millis) {
        try {
            latch.await(millis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }

    private static final class RecordedOperations implements ZLinkHostStop.Operations {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final CompletableFuture<Void> expired = new CompletableFuture<>();
        final CompletableFuture<Void> closing = new CompletableFuture<>();
        final CompletableFuture<Throwable> closed = new CompletableFuture<>();
        volatile RuntimeException expireFailure;
        volatile RuntimeException releaseFailure;
        volatile Error closeError;
        volatile CompletionStage<Throwable> closeStage = closed;

        @Override
        public void expireStores() {
            calls.add("expire");
            expired.complete(null);
            if (expireFailure != null) throw expireFailure;
        }

        @Override
        public boolean handedOffStoreCalls() {
            return false;
        }

        @Override
        public void releaseWaits() {
            calls.add("release");
            if (releaseFailure != null) throw releaseFailure;
        }

        @Override
        public CompletionStage<Throwable> closeForced() {
            calls.add("close");
            closing.complete(null);
            if (closeError != null) throw closeError;
            return closeStage;
        }
    }
}
