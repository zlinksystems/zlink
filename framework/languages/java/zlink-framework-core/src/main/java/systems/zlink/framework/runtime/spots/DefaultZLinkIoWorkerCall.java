package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.errors.ZLinkWorkerFailedException;
import systems.zlink.framework.errors.ZLinkWorkerTimeoutException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.execution.ZLinkWorkerShutdown;
import systems.zlink.framework.spots.ZLinkIoWorkerTask;
import systems.zlink.framework.spots.ZLinkWorkerCall;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;

final class DefaultZLinkIoWorkerCall<T> implements ZLinkWorkerCall<T> {
    private final ZLinkWorkerPool pool;
    private final ZLinkIoWorkerTask<T> work;
    private final AtomicBoolean terminated = new AtomicBoolean();
    private Duration timeout;

    private final ZLinkWorkerShutdown.Owner owner;

    DefaultZLinkIoWorkerCall(ZLinkWorkerPool pool, ZLinkIoWorkerTask<T> work) {
        this(pool, work, null);
    }

    DefaultZLinkIoWorkerCall(
            ZLinkWorkerPool pool, ZLinkIoWorkerTask<T> work, ZLinkWorkerShutdown.Owner owner) {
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

    private CompletableFuture<T> startSubmit() {
        if (!terminated.compareAndSet(false, true)) {
            throw new IllegalStateException(
                    "runIoWorker call already has a terminator; call one terminator once");
        }
        CompletableFuture<T> result = new CompletableFuture<>();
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
                                                        "I/O worker call timed out after "
                                                                + timeout));
                                    }
                                },
                                timeout);

        var worker =
                new ZLinkWorkerShutdown(work, "io-worker", owner) {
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
                            if (timeoutFuture != null) timeoutFuture.cancel(false);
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
                        if (timeoutFuture != null) {
                            timeoutFuture.cancel(false);
                        }
                    }
                });
        Runnable unregister = pool.registerShutdownListener(worker);
        if (!worker.start(settled)) {
            unregister.run();
            worker.finish();
            return result;
        }
        try {
            CompletionStage<T> stage =
                    Objects.requireNonNull(work.run(cancellation), "I/O worker result");
            stage.whenComplete(
                    (value, error) -> {
                        boolean won = settled.compareAndSet(false, true);
                        unregister.run();
                        if (won && timeoutFuture != null) {
                            timeoutFuture.cancel(false);
                        }
                        worker.finish();
                        if (!won) {
                            return;
                        }
                        if (error instanceof CancellationException
                                && cancellation.isCancellationRequested()) {
                            result.cancel(false);
                        } else if (error != null) {
                            result.completeExceptionally(
                                    new ZLinkWorkerFailedException(
                                            "I/O worker call failed", error));
                        } else {
                            result.complete(value);
                        }
                    });
        } catch (CancellationException error) {
            boolean won = settled.compareAndSet(false, true);
            unregister.run();
            if (won && timeoutFuture != null) {
                timeoutFuture.cancel(false);
            }
            worker.finish();
            if (won) {
                result.cancel(false);
            }
        } catch (Error fatal) {
            unregister.run();
            worker.finish();
            throw fatal;
        } catch (Exception error) {
            boolean won = settled.compareAndSet(false, true);
            unregister.run();
            if (won && timeoutFuture != null) {
                timeoutFuture.cancel(false);
            }
            worker.finish();
            if (won) {
                result.completeExceptionally(
                        new ZLinkWorkerFailedException("I/O worker call failed", error));
            }
        }
        return result;
    }

    @Override
    public CompletionStage<T> yield() {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .requireYieldAllowed("I/O worker");
        return ZLinkSerialExecutionQueue.yieldCurrent(startSubmit());
    }
}
