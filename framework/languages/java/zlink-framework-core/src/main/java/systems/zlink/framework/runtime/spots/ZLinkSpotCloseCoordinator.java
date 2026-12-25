package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.drain.AsyncDrainProbe;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Runs one target owner's Close against one object generation. */
final class ZLinkSpotCloseCoordinator {
    static final class UncertainCommitFailure
            extends ZLinkRelocationClosingRace.UncertainCommitFailure {
        UncertainCommitFailure(Throwable writeFailure, Throwable readFailure) {
            super(writeFailure, readFailure);
        }
    }

    static boolean isUncertainCommit(Throwable failure) {
        return ZLinkRelocationClosingRace.isUncertainCommit(failure);
    }

    record Step(Supplier<CompletionStage<Void>> operation, boolean onClosing) {
        Step {
            Objects.requireNonNull(operation, "operation");
        }

        static Step operation(Supplier<CompletionStage<Void>> operation) {
            return new Step(operation, false);
        }

        static Step onClosing(Supplier<CompletionStage<Void>> operation) {
            return new Step(operation, true);
        }
    }

    private final Supplier<CompletionStage<Boolean>> commit;
    private final List<Step> steps;
    private final Consumer<Throwable> closingFailure;
    private final Runnable onCommitted;
    private volatile Function<
                    CompletableFuture<Boolean>,
                    CompletionStage<ZLinkRelocationClosingRace.UncertainClosingOutcome>>
            uncertainResolver =
                    ignored ->
                            CompletableFuture.completedFuture(
                                    ZLinkRelocationClosingRace.UncertainClosingOutcome
                                            .STILL_UNCERTAIN);
    // -1 until the Closing transition is committed; then the index of the next step to run.
    private int next = -1;
    // Replaced when each new Close attempt starts before commit; completed true on commit, false
    // on definite failure, or exceptionally when the commit outcome is genuinely unknown.
    private CompletableFuture<Boolean> closingDecision;
    private CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome>
            inFlightResolution;
    private boolean discarded;
    CompletableFuture<Boolean> attempt;
    private AsyncDrainProbe debugProbe;

    ZLinkSpotCloseCoordinator(
            Supplier<CompletionStage<Boolean>> commit,
            List<Step> steps,
            Consumer<Throwable> closingFailure) {
        this(commit, steps, closingFailure, () -> {});
    }

    ZLinkSpotCloseCoordinator(
            Supplier<CompletionStage<Boolean>> commit,
            List<Step> steps,
            Consumer<Throwable> closingFailure,
            Runnable onCommitted) {
        this.commit = Objects.requireNonNull(commit, "commit");
        this.steps = List.copyOf(steps);
        this.closingFailure = Objects.requireNonNull(closingFailure, "closingFailure");
        this.onCommitted = Objects.requireNonNull(onCommitted, "onCommitted");
    }

    void setUncertainResolver(
            Function<
                            CompletableFuture<Boolean>,
                            CompletionStage<ZLinkRelocationClosingRace.UncertainClosingOutcome>>
                    resolver) {
        this.uncertainResolver = Objects.requireNonNull(resolver, "resolver");
    }

    synchronized boolean committed() {
        return next >= 0;
    }

    synchronized boolean isAttemptActive() {
        return attempt != null;
    }

    synchronized boolean isDiscarded() {
        return discarded;
    }

    void discard() {
        CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome> inFlight;
        synchronized (this) {
            if (discarded) {
                return;
            }
            discarded = true;
            inFlight = inFlightResolution;
            inFlightResolution = null;
            if (attempt == null) {
                closingDecision = null;
            }
        }
        if (inFlight != null) {
            inFlight.complete(ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
        }
    }

    synchronized boolean clearUncertainDecision(CompletableFuture<Boolean> expected) {
        if (!discarded && next < 0 && attempt == null && closingDecision == expected) {
            closingDecision = null;
            inFlightResolution = null;
            return true;
        }
        return false;
    }

    boolean markCommitted() {
        synchronized (this) {
            if (discarded) {
                return false;
            }
            if (next < 0) {
                next = 0;
            }
            inFlightResolution = null;
            if (closingDecision == null || closingDecision.isCompletedExceptionally()) {
                closingDecision = CompletableFuture.completedFuture(true);
            } else {
                closingDecision.complete(true);
            }
        }
        onCommitted.run();
        return true;
    }

    /**
     * Returns the {@code Closing} CAS decision stage without starting Store I/O: {@code true} if
     * already committed, the current attempt's stage while running, the failed stage while an
     * earlier commit is uncertain and idle, or {@code null} when no {@code Closing} CAS is active.
     */
    synchronized CompletionStage<Boolean> closingDecision() {
        if (discarded) {
            return null;
        }
        if (next >= 0) {
            return CompletableFuture.completedFuture(true);
        }
        return closingDecision == null ? null : closingDecision.copy();
    }

    /**
     * Returns the {@code Closing} CAS decision stage, starting or joining an authority re-read when
     * no {@code Close} attempt is running and the previous {@code Closing} CAS outcome is unknown.
     */
    CompletionStage<Boolean> resolveClosingDecision() {
        CompletableFuture<Boolean> uncertainDecision;
        synchronized (this) {
            if (discarded) {
                return null;
            }
            if (next >= 0) {
                return CompletableFuture.completedFuture(true);
            }
            if (closingDecision == null) {
                return null;
            }
            if (attempt != null || !closingDecision.isCompletedExceptionally()) {
                return closingDecision.copy();
            }
            uncertainDecision = closingDecision;
        }
        return startOrJoinUncertainResolution(uncertainDecision)
                .thenCompose(
                        outcome -> {
                            synchronized (this) {
                                if (discarded) {
                                    return uncertainDecision.copy();
                                }
                                // A Close that ran meanwhile decides instead of the re-read.
                                if (next >= 0) {
                                    return CompletableFuture.completedFuture(true);
                                }
                                if (closingDecision != null
                                        && closingDecision != uncertainDecision) {
                                    return closingDecision.copy();
                                }
                            }
                            return switch (outcome) {
                                case CLOSING -> CompletableFuture.completedFuture(true);
                                case READY -> CompletableFuture.completedFuture(false);
                                case STILL_UNCERTAIN -> uncertainDecision.copy();
                            };
                        });
    }

    /** Re-reads Store authority if the previous {@code Closing} CAS is uncertain and idle. */
    CompletionStage<Void> reconcileUncertainIfNeeded() {
        CompletableFuture<Boolean> uncertainDecision;
        synchronized (this) {
            if (discarded
                    || next >= 0
                    || attempt != null
                    || closingDecision == null
                    || !closingDecision.isCompletedExceptionally()) {
                return CompletableFuture.completedFuture(null);
            }
            uncertainDecision = closingDecision;
        }
        return startOrJoinUncertainResolution(uncertainDecision).thenApply(ignored -> null);
    }

    private CompletionStage<ZLinkRelocationClosingRace.UncertainClosingOutcome>
            startOrJoinUncertainResolution(CompletableFuture<Boolean> failedDecision) {
        CompletableFuture<ZLinkRelocationClosingRace.UncertainClosingOutcome> resolution;
        boolean owner = false;
        synchronized (this) {
            if (discarded) {
                return CompletableFuture.completedFuture(
                        ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
            }
            if (next >= 0) {
                return CompletableFuture.completedFuture(
                        ZLinkRelocationClosingRace.UncertainClosingOutcome.CLOSING);
            }
            if (attempt != null) {
                return CompletableFuture.completedFuture(
                        ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
            }
            if (closingDecision != failedDecision) {
                return CompletableFuture.completedFuture(
                        closingDecision == null
                                ? ZLinkRelocationClosingRace.UncertainClosingOutcome.READY
                                : ZLinkRelocationClosingRace.UncertainClosingOutcome
                                        .STILL_UNCERTAIN);
            }
            if (inFlightResolution != null) {
                resolution = inFlightResolution;
            } else {
                resolution = new CompletableFuture<>();
                inFlightResolution = resolution;
                owner = true;
            }
        }
        if (!owner) {
            return resolution.copy();
        }
        CompletionStage<ZLinkRelocationClosingRace.UncertainClosingOutcome> work;
        try {
            work = uncertainResolver.apply(failedDecision);
        } catch (RuntimeException failure) {
            work =
                    CompletableFuture.completedFuture(
                            ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
        }
        work.handle(
                        (outcome, failure) ->
                                failure != null || outcome == null
                                        ? ZLinkRelocationClosingRace.UncertainClosingOutcome
                                                .STILL_UNCERTAIN
                                        : outcome)
                .whenComplete(
                        (outcome, ignored) -> {
                            synchronized (this) {
                                if (inFlightResolution == resolution) {
                                    inFlightResolution = null;
                                }
                            }
                            resolution.complete(outcome);
                        });
        return resolution.copy();
    }

    synchronized boolean finished() {
        return next == steps.size();
    }

    record CloseAttempt(
            ZLinkSpotCloseCoordinator coordinator,
            CompletableFuture<Boolean> result,
            boolean owner) {
        CompletableFuture<Boolean> execute(
                Function<Supplier<CompletionStage<Boolean>>, CompletionStage<Boolean>> run) {
            if (owner) coordinator.execute(result, run);
            return result;
        }
    }

    /** Starts this Close and shares its final result with callers of the same generation. */
    CompletionStage<Boolean> close() {
        return reserve().execute(Supplier::get);
    }

    synchronized CompletableFuture<Boolean> joinRunningClose() {
        return attempt == null ? null : attempt.copy();
    }

    synchronized CloseAttempt reserve() {
        if (attempt != null) return new CloseAttempt(this, attempt, false);
        if (finished())
            return new CloseAttempt(this, CompletableFuture.completedFuture(true), false);
        attempt = new CompletableFuture<>();
        if (next < 0) {
            closingDecision = new CompletableFuture<>();
            inFlightResolution = null;
        }
        assert (debugProbe = new AsyncDrainProbe()) != null;
        assert registerDebugObligations();
        return new CloseAttempt(this, attempt, true);
    }

    private void execute(
            CompletableFuture<Boolean> started,
            Function<Supplier<CompletionStage<Boolean>>, CompletionStage<Boolean>> execute) {
        CompletableFuture<Boolean> decision;
        synchronized (this) {
            decision = next < 0 ? closingDecision : null;
        }
        CompletionStage<Boolean> execution;
        try {
            execution =
                    execute.apply(
                            () -> {
                                var result = new CompletableFuture<Boolean>();
                                advance(result);
                                return result;
                            });
        } catch (RuntimeException failure) {
            execution = CompletableFuture.failedFuture(failure);
        }
        execution.whenComplete(
                (value, failure) -> {
                    synchronized (this) {
                        attempt = null;
                    }
                    if (decision != null && !decision.isDone()) {
                        finishClosingDecision(decision, false, failure);
                    }
                    if (failure != null) {
                        started.completeExceptionally(failure);
                    } else {
                        started.complete(value);
                    }
                });
    }

    private boolean registerDebugObligations() {
        if (next < 0) {
            debugProbe.expect("spot-close-commit", "Spot Close");
        }
        for (int index = Math.max(next, 0); index < steps.size(); index++) {
            debugProbe.expect("spot-close-step:" + index, "Spot Close");
        }
        return true;
    }

    private void advance(CompletableFuture<Boolean> result) {
        int position;
        synchronized (this) {
            position = next;
        }
        if (position < 0) {
            CompletableFuture<Boolean> decision;
            synchronized (this) {
                if (closingDecision == null || closingDecision.isDone()) {
                    closingDecision = new CompletableFuture<>();
                }
                decision = closingDecision;
            }
            CompletionStage<Boolean> committed;
            try {
                committed = commit.get();
            } catch (Throwable failure) {
                finishClosingDecision(decision, false, failure);
                end(result, null, failure);
                return;
            }
            ZLinkSerialExecutionQueue.yieldCurrent(committed)
                    .whenComplete(
                            (value, failure) -> {
                                assert debugProbe.complete("spot-close-commit");
                                if (failure != null) {
                                    finishClosingDecision(decision, false, failure);
                                    end(result, null, failure);
                                } else if (!Boolean.TRUE.equals(value)) {
                                    finishClosingDecision(decision, false, null);
                                    end(result, false, null);
                                } else if (!markCommitted()) {
                                    // The object was discarded during the write, so nothing is
                                    // left to close, as for a Close that starts after it.
                                    finishClosingDecision(decision, false, null);
                                    end(result, false, null);
                                } else {
                                    advance(result);
                                }
                            });
            return;
        }
        if (position == steps.size()) {
            end(result, true, null);
            return;
        }
        Step step = steps.get(position);
        CompletionStage<Void> operation;
        try {
            operation = step.operation().get();
        } catch (Throwable failure) {
            operation = CompletableFuture.failedFuture(failure);
        }
        (step.onClosing()
                        ? ZLinkSerialExecutionQueue.manageCurrent(operation)
                        : ZLinkSerialExecutionQueue.yieldCurrent(operation))
                .whenComplete(
                        (ignored, failure) -> {
                            assert debugProbe.complete("spot-close-step:" + position);
                            if (failure != null && !step.onClosing()) {
                                end(result, null, failure);
                                return;
                            }
                            if (failure != null) {
                                // OnClosing failure is diagnostics only; cleanup continues.
                                try {
                                    closingFailure.accept(failure);
                                } catch (Throwable diagnosticsFailure) {
                                    failure.addSuppressed(diagnosticsFailure);
                                }
                            }
                            synchronized (this) {
                                next = position + 1;
                            }
                            advance(result);
                        });
    }

    private void finishClosingDecision(
            CompletableFuture<Boolean> decision, boolean value, Throwable failure) {
        boolean committed;
        boolean uncertain = failure != null && isUncertainCommit(failure);
        synchronized (this) {
            committed = next >= 0;
            if (!committed && !uncertain && !discarded && closingDecision == decision) {
                closingDecision = null;
            }
        }
        if (committed) {
            decision.complete(true);
        } else if (uncertain) {
            decision.completeExceptionally(failure);
        } else {
            decision.complete(value);
        }
    }

    void end(CompletableFuture<Boolean> result, Boolean value, Throwable failure) {
        assert failure != null || !Boolean.TRUE.equals(value) || debugProbe.assertDrainedResult();
        if (failure == null) {
            result.complete(value);
        } else {
            result.completeExceptionally(failure);
        }
    }
}
