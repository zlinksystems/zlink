package systems.zlink.framework.runtime.host;

import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Owns how the host stops: its absolute deadline, the threads that keep it, the decision to force
 * the stop, and the terminal result (05-host-relocation-flow §14).
 *
 * <p>Application code and native calls can hold every virtual-thread carrier. Neither the deadline
 * nor the start of the forced stop may need one, so both run on platform daemon threads that exist
 * only while the host stops. A close stage that needs a carrier still waits for it, and the result
 * follows the stages.
 */
final class ZLinkHostStop {
    private static final String DEADLINE_THREAD = "zlink-host-deadline";
    private static final String STOP_THREAD = "zlink-host-stop";

    /** What the runtime does when this owner decides it. */
    interface Operations {
        /** Hands off the Store calls still running at the deadline. */
        void expireStores();

        boolean handedOffStoreCalls();

        /** Ends the waits that hold accepted work, without waiting for that work. */
        void releaseWaits();

        /** Runs the close stages. Completes with the first failure, or with null. */
        CompletionStage<Throwable> closeForced();
    }

    /** The terminal result and the failure to report with it. */
    record Outcome(ZLinkTerminationResult terminal, Throwable failure) {}

    private static final Outcome STOPPED =
            new Outcome(
                    terminal(ZLinkTerminationOutcome.STOPPED, ZLinkTerminationReason.NONE), null);

    final AtomicReference<ZLinkDrainDeadline> deadline = new AtomicReference<>();

    /** Completes when the budget armed by {@link #startDirectClose} expires. */
    final CompletableFuture<Void> directDeadlineElapsed = new CompletableFuture<>();

    private final Operations operations;
    private final AtomicBoolean draining = new AtomicBoolean();
    private final CompletableFuture<Void> drainStart = new CompletableFuture<>();
    private final CompletableFuture<Throwable> forceRequest = new CompletableFuture<>();
    private final CompletableFuture<Throwable> forced = new CompletableFuture<>();
    private volatile boolean forcing;
    private final AtomicReference<Throwable> forceFailure = new AtomicReference<>();
    private final CompletableFuture<Outcome> outcome = new CompletableFuture<>();

    ZLinkHostStop(Operations operations) {
        this.operations = operations;
    }

    ZLinkDrainDeadline deadline() {
        return deadline.get();
    }

    boolean draining() {
        return draining.get();
    }

    /** Completes with the cause when the stop is forced. */
    CompletableFuture<Throwable> forced() {
        return forced;
    }

    /**
     * Whether the forced stop started, which is before it ends the waits and before {@link
     * #forced}.
     */
    boolean forcing() {
        return forcing;
    }

    boolean settled() {
        return outcome.isDone();
    }

    /**
     * The terminal result of Shutdown. It follows the start of the drain, so a drain step cannot
     * change the state of a stopped host.
     */
    CompletionStage<Outcome> result() {
        return drainStart.thenCombine(outcome, (started, settled) -> settled);
    }

    /**
     * Starts Shutdown. The deadline is armed before the first step that can wait. The caller
     * returns after the drain started, so admission is sealed by then, or at the deadline.
     */
    void start(Duration timeout, List<Runnable> drainSteps) {
        var stopDeadline = ZLinkDrainDeadline.after(timeout);
        deadline.set(stopDeadline);
        draining.set(true);
        watchDeadline(
                stopDeadline,
                outcome,
                () -> {
                    attempt(operations::expireStores);
                    force(null);
                });
        var flow = ZLinkFlowContext.current();
        startThread(
                STOP_THREAD,
                () -> {
                    ZLinkFlowContext.call(
                            flow,
                            () -> {
                                startDrain(drainSteps);
                                return null;
                            });
                    CompletableFuture.anyOf(forceRequest, forced, outcome).join();
                    if (forceRequest.isDone()) force(forceRequest.join());
                });
        // A step may need the lane whose turn this caller holds.
        if (ZLinkStateLane.current() == null) arrivesBefore(stopDeadline, drainStart);
    }

    /**
     * Arms the budget of a direct close and returns it. A stop that already has a deadline keeps
     * it, and this returns null.
     */
    ZLinkDrainDeadline startDirectClose(Duration budget, CompletableFuture<?> closed) {
        var closeDeadline = ZLinkDrainDeadline.after(budget);
        if (!deadline.compareAndSet(null, closeDeadline)) return null;
        watchDeadline(
                closeDeadline,
                closed,
                () -> {
                    directDeadlineElapsed.complete(null);
                    attempt(operations::expireStores);
                });
        return closeDeadline;
    }

    /** Settles a direct close. Returns its forced outcome if its budget expired, else null. */
    Outcome settleDirectClose(ZLinkDrainDeadline closeDeadline, Throwable failure) {
        if (closeDeadline != null && closeDeadline.expired()) {
            var expired = resolve(false, null, firstForceFailure(failure));
            outcome.complete(expired);
            return expired;
        }
        if (failure == null && !draining() && !forced.isDone()) outcome.complete(STOPPED);
        return null;
    }

    /** Asks for a forced stop after {@code failure}; the caller's thread does not run it. */
    void requestForce(Throwable failure) {
        forceRequest.complete(failure);
    }

    /** Settles a drain that finished; the close stages of the host follow it. */
    void settleDrain(CompletionStage<Void> closed) {
        closed.whenComplete((ignored, failure) -> outcome.complete(resolve(true, null, failure)));
    }

    private void startDrain(List<Runnable> steps) {
        try {
            for (Runnable step : steps) {
                step.run();
                // The forced stop closes the host. A step that was waiting when it started must
                // not continue the drain behind it.
                if (forced.isDone()) return;
            }
        } catch (RuntimeException | Error failure) {
            requestForce(failure);
        } finally {
            drainStart.complete(null);
        }
    }

    private void force(Throwable failure) {
        if (outcome.isDone() || forced.isDone()) return;
        if (failure != null) keepForceFailure(failure);
        forcing = true;
        attempt(operations::releaseWaits);
        Throwable started = forceFailure.get();
        var reason = resolve(false, null, null).terminal().reason();
        Throwable cause =
                reason == ZLinkTerminationReason.DEADLINE_EXCEEDED
                        ? new TimeoutException("host shutdown deadline expired")
                        : started != null
                                ? started
                                : new IllegalStateException("host teardown failed");
        if (!forced.complete(cause) || outcome.isDone()) return;
        closeForced()
                .whenComplete(
                        (closeFailure, broken) ->
                                outcome.complete(
                                        resolve(
                                                false,
                                                reason,
                                                firstForceFailure(
                                                        broken != null ? broken : closeFailure))));
    }

    /** A close that throws ends the forced stop like one that reports its failure. */
    private CompletionStage<Throwable> closeForced() {
        try {
            return operations.closeForced();
        } catch (RuntimeException | Error failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /**
     * Runs one step of the forced stop. Its failure is reported with the result; it does not keep
     * the next step from starting.
     */
    private void attempt(Runnable step) {
        try {
            step.run();
        } catch (RuntimeException | Error failure) {
            keepForceFailure(failure);
        }
    }

    private void keepForceFailure(Throwable failure) {
        if (forceFailure.compareAndSet(null, failure)) return;
        Throwable first = forceFailure.get();
        if (first != failure) first.addSuppressed(failure);
    }

    private Throwable firstForceFailure(Throwable closeFailure) {
        Throwable first = forceFailure.get();
        return first != null ? first : closeFailure;
    }

    private Outcome resolve(
            boolean stagesCompleted, ZLinkTerminationReason initialReason, Throwable failure) {
        boolean handedOff = operations.handedOffStoreCalls();
        var current = deadline.get();
        boolean expired = current != null && current.expired();
        if (stagesCompleted && failure == null && !handedOff && !expired) {
            return STOPPED;
        }
        ZLinkTerminationReason reason =
                handedOff
                        ? ZLinkTerminationReason.TEARDOWN_FAILED
                        : initialReason != null
                                ? initialReason
                                : expired
                                        ? ZLinkTerminationReason.DEADLINE_EXCEEDED
                                        : ZLinkTerminationReason.TEARDOWN_FAILED;
        return new Outcome(terminal(ZLinkTerminationOutcome.FORCE_STOPPED, reason), failure);
    }

    static ZLinkTerminationResult terminal(
            ZLinkTerminationOutcome outcome, ZLinkTerminationReason reason) {
        return new ZLinkTerminationResult(ZLinkTerminationIntent.SHUTDOWN, outcome, reason);
    }

    private static void watchDeadline(
            ZLinkDrainDeadline watched, CompletableFuture<?> ended, Runnable onDeadline) {
        startThread(
                DEADLINE_THREAD,
                () -> {
                    if (!arrivesBefore(watched, ended)) onDeadline.run();
                });
    }

    private static void startThread(String name, Runnable work) {
        Thread.ofPlatform().daemon().name(name).start(work);
    }

    /** Waits for the signal until the deadline. Returns whether the signal came first. */
    private static boolean arrivesBefore(ZLinkDrainDeadline limit, CompletableFuture<?> signal) {
        boolean interrupted = false;
        try {
            while (!signal.isDone()) {
                long remaining = limit.remainingNanos();
                if (remaining <= 0) return false;
                try {
                    signal.get(remaining, TimeUnit.NANOSECONDS);
                } catch (InterruptedException interruption) {
                    interrupted = true;
                } catch (TimeoutException | ExecutionException | CancellationException settled) {
                    // The loop reads the signal and the deadline again.
                }
            }
            return true;
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
