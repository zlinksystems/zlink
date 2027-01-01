package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.errors.ZLinkWorkerFailedException;
import systems.zlink.framework.errors.ZLinkWorkerTimeoutException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.execution.ZLinkWorkerShutdown;
import systems.zlink.framework.spots.ZLinkWorkerCall;
import systems.zlink.framework.spots.ZLinkWorkerTask;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Runtime {@code runWorker(...)} call. The work runs on the shared elastic worker pool. A late
 * result after a timeout is dropped without invoking user callbacks.
 */
final class DefaultZLinkWorkerCall<T> implements ZLinkWorkerCall<T> {
    private final ZLinkWorkerPool pool;
    private final ZLinkWorkerTask<T> work;
    private final AtomicBoolean terminated = new AtomicBoolean();
    private Duration timeout;

    private final ZLinkWorkerShutdown.Owner owner;

    DefaultZLinkWorkerCall(ZLinkWorkerPool pool, ZLinkWorkerTask<T> work) {
        this(pool, work, null);
    }

    DefaultZLinkWorkerCall(
            ZLinkWorkerPool pool, ZLinkWorkerTask<T> work, ZLinkWorkerShutdown.Owner owner) {
        this.owner = owner;
        this.pool = Objects.requireNonNull(pool, "pool");
        this.work = Objects.requireNonNull(work, "work");
    }

    @Override
    public ZLinkWorkerCall<T> timeout(Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new ZLinkConfigurationException("worker timeout must be positive");
        }
        this.timeout = timeout;
        return this;
    }

    @Override
    public CompletionStage<T> submit() {
        return ZLinkSerialExecutionQueue.manageCurrent(startSubmit());
    }

    @Override
    public CompletionStage<T> yield() {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .requireYieldAllowed("CPU worker");
        return ZLinkSerialExecutionQueue.yieldCurrent(startSubmit());
    }

    private CompletableFuture<T> startSubmit() {
        ensureSingleTerminator();
        CompletableFuture<T> result = new CompletableFuture<>();
        start(result);
        return result;
    }

    private void start(CompletableFuture<T> result) {
        AtomicBoolean settled = new AtomicBoolean();
        DefaultZLinkWorkerCancellation cancellation = new DefaultZLinkWorkerCancellation();
        ScheduledFuture<?> timeoutFuture =
                timeout == null
                        ? null
                        : pool.scheduleTimeout(
                                () -> {
                                    if (settled.compareAndSet(false, true)) {
                                        cancellation.cancel();
                                        result.completeExceptionally(
                                                new ZLinkWorkerTimeoutException(
                                                        "worker call timed out after " + timeout));
                                    }
                                },
                                timeout);
        var worker =
                new ZLinkWorkerShutdown(work, "cpu-worker", owner) {
                    @Override
                    public void run() {
                        if (cancelQueued()) {
                            if (settled.compareAndSet(false, true)) {
                                if (timeoutFuture != null) timeoutFuture.cancel(false);
                                result.completeExceptionally(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                "Worker pool stopped."));
                            }
                        } else if (settled.compareAndSet(false, true)) {
                            cancelTimeout(timeoutFuture);
                            result.cancel(false);
                        }
                        cancellation.cancel();
                    }
                };
        result.whenComplete(
                (ignored, error) -> {
                    worker.cancelQueued();
                    if (result.isCancelled() && settled.compareAndSet(false, true)) {
                        cancellation.cancel();
                        cancelTimeout(timeoutFuture);
                    }
                });
        Runnable unregister = pool.registerShutdownListener(worker);
        try {
            pool.execute(
                    () -> {
                        boolean won = false;
                        T value = null;
                        CancellationException cancelled = null;
                        Exception failure = null;
                        try {
                            if (!worker.start(settled)) return;
                            try {
                                value = work.run(cancellation);
                            } catch (CancellationException ex) {
                                cancelled = ex;
                            } catch (Exception ex) {
                                failure = ex;
                            }
                            // Late completion after a timeout: the settle flag is already
                            // taken, so the result is dropped without user callbacks.
                            won = settled.compareAndSet(false, true);
                            if (won) {
                                cancelTimeout(timeoutFuture);
                            }
                        } finally {
                            unregister.run();
                            worker.finish();
                        }
                        if (!won) {
                            return;
                        }
                        if (cancelled != null) {
                            result.cancel(false);
                        } else if (failure != null) {
                            result.completeExceptionally(
                                    new ZLinkWorkerFailedException("worker call failed", failure));
                        } else {
                            result.complete(value);
                        }
                    });
        } catch (RuntimeException | Error failure) {
            unregister.run();
            worker.finish();
            if (!result.isDone()) throw failure;
        }
    }

    private void ensureSingleTerminator() {
        if (!terminated.compareAndSet(false, true)) {
            throw new IllegalStateException(
                    "runWorker call already has a terminator; call submit once");
        }
    }

    private static void cancelTimeout(ScheduledFuture<?> timeoutFuture) {
        if (timeoutFuture != null) {
            timeoutFuture.cancel(false);
        }
    }
}
