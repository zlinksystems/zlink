package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkSpotCloseCoordinatorTest {
    @Test
    void successfulTerminalDetectsPendingCloseCommit() throws Exception {
        CompletableFuture<Boolean> commit = new CompletableFuture<>();
        var close = new ZLinkSpotCloseCoordinator(() -> commit, List.of(), ignored -> {});
        CompletableFuture<Boolean> result = close.close().toCompletableFuture();

        assertThrows(AssertionError.class, () -> close.end(result, true, null));

        commit.complete(true);
        assertTrue(result.get(3, TimeUnit.SECONDS));
    }

    @Test
    void successfulTerminalDetectsPendingCloseStep() throws Exception {
        CompletableFuture<Void> step = new CompletableFuture<>();
        var close =
                new ZLinkSpotCloseCoordinator(
                        () -> CompletableFuture.completedFuture(true),
                        List.of(ZLinkSpotCloseCoordinator.Step.operation(() -> step)),
                        ignored -> {});
        CompletableFuture<Boolean> result = close.close().toCompletableFuture();

        assertThrows(AssertionError.class, () -> close.end(result, true, null));

        step.complete(null);
        assertTrue(result.get(3, TimeUnit.SECONDS));
    }

    @Test
    void failedStepPreservesOriginalFailure() {
        IllegalStateException original = new IllegalStateException("close step failed");
        var close =
                new ZLinkSpotCloseCoordinator(
                        () -> CompletableFuture.completedFuture(true),
                        List.of(
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> CompletableFuture.failedFuture(original))),
                        ignored -> {});

        Throwable failure =
                assertThrows(
                                java.util.concurrent.CompletionException.class,
                                () -> close.close().toCompletableFuture().join())
                        .getCause();
        assertSame(original, failure);
    }

    @Test
    void retryAfterUncertainCommitCreatesFreshClosingDecision() throws Exception {
        var calls = new AtomicInteger();
        var secondCommit = new CompletableFuture<Boolean>();
        var uncertain =
                new ZLinkSpotCloseCoordinator.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        var close =
                new ZLinkSpotCloseCoordinator(
                        () ->
                                calls.incrementAndGet() == 1
                                        ? CompletableFuture.failedFuture(uncertain)
                                        : secondCommit,
                        List.of(),
                        ignored -> {});

        var firstFailure =
                assertThrows(
                        java.util.concurrent.CompletionException.class,
                        () -> close.close().toCompletableFuture().join());
        assertSame(uncertain, firstFailure.getCause());
        assertTrue(close.closingDecision().toCompletableFuture().isCompletedExceptionally());

        var secondClose = close.close().toCompletableFuture();
        var decision = close.resolveClosingDecision().toCompletableFuture();
        assertFalse(decision.isDone());

        secondCommit.complete(true);
        assertTrue(decision.get(3, TimeUnit.SECONDS));
        assertTrue(secondClose.get(3, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @EnumSource(ZLinkRelocationClosingRace.UncertainClosingOutcome.class)
    void aCloseThatStartsDuringTheReReadDecidesForItsWaiter(
            ZLinkRelocationClosingRace.UncertainClosingOutcome outcome) throws Exception {
        var calls = new AtomicInteger();
        var secondCommit = new CompletableFuture<Boolean>();
        var resolved = new CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>();
        var close =
                new ZLinkSpotCloseCoordinator(
                        () ->
                                calls.incrementAndGet() == 1
                                        ? CompletableFuture.failedFuture(
                                                new ZLinkSpotCloseCoordinator
                                                        .UncertainCommitFailure(
                                                        new IllegalStateException("write"),
                                                        new IllegalStateException("read")))
                                        : secondCommit,
                        List.of(),
                        ignored -> {});
        close.setUncertainResolver(ignored -> resolved);
        assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> close.close().toCompletableFuture().join());

        var decision = close.resolveClosingDecision().toCompletableFuture();
        var secondClose = close.close().toCompletableFuture();
        resolved.complete(outcome);
        assertFalse(decision.isDone());

        secondCommit.complete(true);
        assertTrue(decision.get(3, TimeUnit.SECONDS));
        assertTrue(secondClose.get(3, TimeUnit.SECONDS));
    }

    @ParameterizedTest
    @EnumSource(ZLinkRelocationClosingRace.UncertainClosingOutcome.class)
    void aCloseThatCommitsDuringTheReReadDecidesForItsWaiter(
            ZLinkRelocationClosingRace.UncertainClosingOutcome outcome) throws Exception {
        var calls = new AtomicInteger();
        var resolved = new CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>();
        var close =
                new ZLinkSpotCloseCoordinator(
                        () ->
                                calls.incrementAndGet() == 1
                                        ? CompletableFuture.failedFuture(
                                                new ZLinkSpotCloseCoordinator
                                                        .UncertainCommitFailure(
                                                        new IllegalStateException("write"),
                                                        new IllegalStateException("read")))
                                        : CompletableFuture.completedFuture(true),
                        List.of(),
                        ignored -> {});
        close.setUncertainResolver(ignored -> resolved);
        assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> close.close().toCompletableFuture().join());

        var decision = close.resolveClosingDecision().toCompletableFuture();
        assertTrue(close.close().toCompletableFuture().get(3, TimeUnit.SECONDS));
        resolved.complete(outcome);

        assertTrue(decision.get(3, TimeUnit.SECONDS));
    }

    @Test
    void idleUncertainCommitUsesResolverOnceForConcurrentWaiters() throws Exception {
        var resolutions = new AtomicInteger();
        var resolved = new CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>();
        var uncertain =
                new ZLinkSpotCloseCoordinator.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        var close =
                new ZLinkSpotCloseCoordinator(
                        () -> CompletableFuture.failedFuture(uncertain), List.of(), ignored -> {});
        close.setUncertainResolver(
                ignored -> {
                    resolutions.incrementAndGet();
                    return resolved;
                });

        assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> close.close().toCompletableFuture().join());

        var first = close.resolveClosingDecision().toCompletableFuture();
        var second = close.resolveClosingDecision().toCompletableFuture();
        assertFalse(first.isDone());
        assertFalse(second.isDone());
        assertSame(1, resolutions.get());

        resolved.complete(ZLinkRelocationClosingRace.UncertainClosingOutcome.READY);
        assertFalse(first.get(3, TimeUnit.SECONDS));
        assertFalse(second.get(3, TimeUnit.SECONDS));
    }

    @Test
    void discardEndsInFlightResolutionAndBlocksLateCommitOrClear() throws Exception {
        var resolved = new CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>();
        var committed = new AtomicInteger();
        var uncertain =
                new ZLinkSpotCloseCoordinator.UncertainCommitFailure(
                        new IllegalStateException("write"), new IllegalStateException("read"));
        var close =
                new ZLinkSpotCloseCoordinator(
                        () -> CompletableFuture.failedFuture(uncertain),
                        List.of(),
                        ignored -> {},
                        committed::incrementAndGet);
        close.setUncertainResolver(ignored -> resolved);

        assertThrows(
                java.util.concurrent.CompletionException.class,
                () -> close.close().toCompletableFuture().join());
        var failedDecision = close.closingDecision().toCompletableFuture();
        var waiter = close.resolveClosingDecision().toCompletableFuture();
        assertFalse(waiter.isDone());

        close.discard();
        assertTrue(close.isDiscarded());
        assertThrows(ExecutionException.class, () -> waiter.get(3, TimeUnit.SECONDS));
        assertSame(null, close.closingDecision());
        assertSame(null, close.resolveClosingDecision());
        assertFalse(close.markCommitted());
        assertFalse(close.clearUncertainDecision(failedDecision));
        assertSame(0, committed.get());

        resolved.complete(ZLinkRelocationClosingRace.UncertainClosingOutcome.CLOSING);
        assertFalse(close.committed());
        assertSame(0, committed.get());
    }

    @Test
    void closeWhoseWriteSucceedsAfterDiscardEndsWithoutClosing() throws Exception {
        var write = new CompletableFuture<Boolean>();
        var writes = new AtomicInteger();
        var steps = new AtomicInteger();
        var committed = new AtomicInteger();
        var close =
                new ZLinkSpotCloseCoordinator(
                        () -> {
                            // A repeated write would never end the Close.
                            if (writes.incrementAndGet() > 1) {
                                return CompletableFuture.failedFuture(
                                        new AssertionError("the Closing write was repeated"));
                            }
                            return write;
                        },
                        List.of(
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            steps.incrementAndGet();
                                            return CompletableFuture.completedFuture(null);
                                        })),
                        ignored -> {},
                        committed::incrementAndGet);
        var result = close.close().toCompletableFuture();
        var decision = close.closingDecision().toCompletableFuture();

        close.discard();
        write.complete(true);

        assertFalse(result.get(3, TimeUnit.SECONDS));
        assertFalse(decision.get(3, TimeUnit.SECONDS));
        assertEquals(1, writes.get());
        assertEquals(0, steps.get());
        assertEquals(0, committed.get());
    }
}
