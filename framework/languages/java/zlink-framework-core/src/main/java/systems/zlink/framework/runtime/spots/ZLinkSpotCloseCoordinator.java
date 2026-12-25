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
    // -1 until the Closing transition is committed; then the index of the next step to run.
    private int next = -1;
    // Created when the Closing CAS starts; completed true on commit, false on definite failure,
    // or exceptionally when the commit outcome is genuinely unknown.
    private CompletableFuture<Boolean> closingDecision;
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

    synchronized boolean committed() {
        return next >= 0;
    }

    void markCommitted() {
        synchronized (this) {
            if (next < 0) {
                next = 0;
            }
            if (closingDecision == null) {
                closingDecision = CompletableFuture.completedFuture(true);
            } else {
                closingDecision.complete(true);
            }
        }
        onCommitted.run();
    }

    /**
     * Returns the {@code Closing} CAS decision stage when the CAS has started or already committed
     * ({@code true}), or {@code null} when no {@code Closing} CAS is active yet.
     */
    synchronized CompletionStage<Boolean> closingDecision() {
        if (next >= 0) {
            return CompletableFuture.completedFuture(true);
        }
        return closingDecision == null ? null : closingDecision.copy();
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
        assert (debugProbe = new AsyncDrainProbe()) != null;
        assert registerDebugObligations();
        return new CloseAttempt(this, attempt, true);
    }

    private void execute(
            CompletableFuture<Boolean> started,
            Function<Supplier<CompletionStage<Boolean>>, CompletionStage<Boolean>> execute) {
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
                if (closingDecision == null) {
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
                                } else {
                                    markCommitted();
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
            if (!committed && !uncertain && closingDecision == decision) {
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
