package systems.zlink.framework.runtime.spots;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Checks the relocation workload of a host and fixes its inventory (Host relocation §4, §7).
 *
 * <p>The check runs while the host accepts work, so units appear, disappear and change under it. A
 * unit that passed is skipped for the rest of the open rounds. Rounds continue while each leaves
 * fewer new units than the previous round. After placement closes and accepted work settles, every
 * remaining unit is checked against current targets (§5.1).
 *
 * @param <U> a unit; equality includes everything that its check depends on
 */
final class ZLinkRelocationPreflight<U> {
    /** The host's view of its workload. */
    interface Workload<U> {
        /**
         * Lists the units in the order of their check. A unit that cannot move fails the call.
         *
         * @param settledOnly leaves out a unit whose creation, move or removal still runs
         */
        List<U> read(boolean settledOnly);

        /** Refuses new placements until the relocation ends. */
        void closePlacement();

        /** Ends when the placements, membership changes and removals that run now have ended. */
        CompletionStage<Void> awaitAccepted();

        /**
         * True while a creation, Join, {@code LeaveActor} or move still runs. Removals ({@code
         * destroy} and {@code Close}) are excluded, and relocation policy is not checked here.
         */
        boolean hasInFlightPlacement();
    }

    private final Workload<U> workload;
    private final Supplier<CompletionStage<Void>> targetPreflight;
    private final Function<U, CompletionStage<Void>> check;
    private final CompletionStage<?> cancellationSignal;
    private final Executor executor;
    private final Set<U> passed = new HashSet<>();
    private boolean targetChecked;

    ZLinkRelocationPreflight(
            Workload<U> workload,
            Supplier<CompletionStage<Void>> targetPreflight,
            Function<U, CompletionStage<Void>> check,
            CompletionStage<?> cancellationSignal,
            Executor executor) {
        this.workload = Objects.requireNonNull(workload, "workload");
        this.targetPreflight = Objects.requireNonNull(targetPreflight, "targetPreflight");
        this.check = Objects.requireNonNull(check, "check");
        this.cancellationSignal = Objects.requireNonNull(cancellationSignal, "cancellationSignal");
        this.executor = Objects.requireNonNull(executor, "executor");
    }

    /** Returns the inventory. Placement is closed when the stage succeeds. */
    CompletionStage<List<U>> run() {
        return start(() -> openRound(Integer.MAX_VALUE));
    }

    private CompletionStage<List<U>> openRound(int previous) {
        List<U> pending = pending(workload.read(true));
        if (pending.isEmpty() || pending.size() >= previous) {
            boolean needTarget =
                    !targetChecked
                            && (!pending.isEmpty()
                                    || workload.hasInFlightPlacement()
                                    || !pending(workload.read(true)).isEmpty());
            CompletionStage<Void> target =
                    needTarget ? ensureTargetChecked() : CompletableFuture.completedFuture(null);
            return target.thenCompose(
                    ignored -> {
                        workload.closePlacement();
                        return closedRound();
                    });
        }
        return checkAll(pending, () -> CompletableFuture.completedFuture(workload.read(true)))
                .thenCompose(ignored -> start(() -> openRound(pending.size())));
    }

    // Placement is closed, so a repeated round follows only the removal of an object.
    private CompletionStage<List<U>> closedRound() {
        return settledWorkload()
                .thenCompose(
                        units -> {
                            if (units.isEmpty()) return CompletableFuture.completedFuture(units);
                            return start(targetPreflight)
                                    .thenRun(() -> targetChecked = true)
                                    .thenCompose(ignored -> checkAll(units, this::settledWorkload))
                                    .thenCompose(ignored -> settledWorkload())
                                    .thenCompose(
                                            current ->
                                                    pending(current).isEmpty()
                                                            ? CompletableFuture.completedFuture(
                                                                    current)
                                                            : start(this::closedRound));
                        });
    }

    private CompletionStage<List<U>> settledWorkload() {
        // The end of an accepted operation can run on the lane that the read waits for.
        return orCancelled(workload.awaitAccepted())
                .thenApplyAsync(ignored -> workload.read(false), executor);
    }

    private List<U> pending(List<U> units) {
        return units.stream().filter(unit -> !passed.contains(unit)).toList();
    }

    private CompletionStage<Void> ensureTargetChecked() {
        return targetChecked
                ? CompletableFuture.completedFuture(null)
                : start(targetPreflight).thenRun(() -> targetChecked = true);
    }

    private CompletionStage<Void> checkAll(
            List<U> pending, Supplier<CompletionStage<List<U>>> current) {
        CompletionStage<Void> checks =
                pending.isEmpty() ? CompletableFuture.completedFuture(null) : ensureTargetChecked();
        for (U unit : pending) {
            checks =
                    checks.thenCompose(
                            ignored ->
                                    start(() -> check.apply(unit))
                                            .thenRun(() -> passed.add(unit))
                                            .exceptionallyCompose(
                                                    failure ->
                                                            ignoreIfGone(unit, failure, current)));
        }
        return checks;
    }

    // A unit that ended or changed during its check says nothing about the current workload.
    private CompletionStage<Void> ignoreIfGone(
            U unit, Throwable failure, Supplier<CompletionStage<List<U>>> current) {
        return start(current)
                .thenCompose(
                        units ->
                                units.contains(unit)
                                        ? CompletableFuture.failedFuture(failure)
                                        : CompletableFuture.completedFuture(null));
    }

    // The deadline and Shutdown end this wait with their own reason.
    private CompletionStage<Void> orCancelled(CompletionStage<Void> accepted) {
        var result = new CompletableFuture<Void>();
        accepted.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) result.complete(null);
                    else result.completeExceptionally(failure);
                });
        cancellationSignal.whenComplete(
                (ignored, failure) ->
                        result.completeExceptionally(
                                failure != null
                                        ? failure
                                        : ZLinkUserSpotRetireRuntime.shutdownRequestedFailure()));
        return result;
    }

    private static <T> CompletionStage<T> start(Supplier<CompletionStage<T>> operation) {
        try {
            return Objects.requireNonNull(operation.get(), "preflight stage");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }
}
