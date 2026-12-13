package systems.zlink.framework.runtime.internal.execution;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;

/** Owns the resources for independent Framework submissions and deferred work. */
public final class ZLinkExecutionSubmission {
    private static final ExecutorService INFRASTRUCTURE_EXECUTOR =
            Executors.newVirtualThreadPerTaskExecutor();

    private static final ScheduledThreadPoolExecutor DEADLINES = createDeadlineScheduler();

    private ZLinkExecutionSubmission() {}

    private static ScheduledThreadPoolExecutor createDeadlineScheduler() {
        var scheduler =
                new ScheduledThreadPoolExecutor(
                        1, Thread.ofVirtual().name("zlink-jvm-service-deadline").factory());
        scheduler.setRemoveOnCancelPolicy(true);
        return scheduler;
    }

    public static ScheduledFuture<?> scheduleAfter(Runnable work, long delay, TimeUnit unit) {
        // Timer turns submit work. Completion may execute dependent continuations inline.
        return DEADLINES.schedule(() -> INFRASTRUCTURE_EXECUTOR.execute(work), delay, unit);
    }

    public static void scheduleAt(Instant deadline, Runnable work) {
        scheduleAt(
                deadline,
                InstantSource.system(),
                ZLinkExecutionSubmission::scheduleDeadlineTurn,
                work);
    }

    public static void scheduleAt(
            Instant deadline,
            InstantSource clock,
            BiConsumer<Duration, Runnable> scheduler,
            Runnable work) {
        Duration remaining = Duration.between(clock.instant(), deadline);
        scheduler.accept(
                remaining.isNegative() ? Duration.ZERO : remaining,
                () -> {
                    // A relative timer can wake before the wall-clock deadline.
                    if (clock.instant().isBefore(deadline)) {
                        scheduleAt(deadline, clock, scheduler, work);
                    } else {
                        work.run();
                    }
                });
    }

    public static void scheduleAt(Instant deadline, CompletableFuture<?> owner, Runnable work) {
        scheduleAt(
                deadline,
                InstantSource.system(),
                ZLinkExecutionSubmission::scheduleDeadlineTurn,
                owner,
                work);
    }

    public static void scheduleAt(
            Instant deadline,
            InstantSource clock,
            BiFunction<Duration, Runnable, ScheduledFuture<?>> scheduler,
            CompletableFuture<?> owner,
            Runnable work) {
        scheduleAt(
                deadline,
                clock,
                (remaining, wake) -> {
                    if (!owner.isDone()) {
                        var scheduled = scheduler.apply(remaining, wake);
                        owner.whenComplete((value, failure) -> scheduled.cancel(false));
                    }
                },
                work);
    }

    private static ScheduledFuture<?> scheduleDeadlineTurn(Duration delay, Runnable wake) {
        return scheduleAfter(wake, TimeUnit.NANOSECONDS.convert(delay), TimeUnit.NANOSECONDS);
    }

    public static Executor delayedExecutor(long delay, TimeUnit unit) {
        return work -> scheduleAfter(work, delay, unit);
    }

    public static <T> CompletableFuture<T> orTimeout(
            CompletableFuture<T> future, long delay, TimeUnit unit) {
        if (!future.isDone()) {
            var deadline =
                    scheduleAfter(
                            () -> {
                                if (!future.isDone()) {
                                    future.completeExceptionally(new TimeoutException());
                                }
                            },
                            delay,
                            unit);
            future.whenComplete((value, failure) -> deadline.cancel(false));
        }
        return future;
    }

    /** Starts internal work outside the submitting turn on a Framework-owned resource. */
    public static Executor infrastructureExecutor() {
        return INFRASTRUCTURE_EXECUTOR;
    }

    public static void submit(Executor executor, Runnable work, Consumer<RuntimeException> reject) {
        if (executor instanceof ExecutorService
                && !(executor instanceof ThreadPoolExecutor pool
                        && !(pool.getRejectedExecutionHandler()
                                instanceof ThreadPoolExecutor.AbortPolicy))) {
            execute(executor, work, reject);
        } else {
            try {
                INFRASTRUCTURE_EXECUTOR.execute(() -> execute(executor, work, reject));
            } catch (RuntimeException rejected) {
                reject.accept(rejected);
            }
        }
    }

    private static void execute(
            Executor executor, Runnable work, Consumer<RuntimeException> reject) {
        try {
            executor.execute(work);
        } catch (RuntimeException rejected) {
            reject.accept(rejected);
        }
    }
}
