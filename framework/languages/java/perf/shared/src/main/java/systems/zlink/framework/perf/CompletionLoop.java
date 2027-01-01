package systems.zlink.framework.perf;

import systems.zlink.framework.channels.ZLinkRequestStage;

import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiConsumer;
import java.util.function.IntFunction;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Runs sequential asynchronous operations; a stage that is already complete continues the loop
 * instead of re-entering it.
 */
public final class CompletionLoop {
    private static final AtomicInteger LOOP_WORKER_IDS = new AtomicInteger();
    private static final AtomicInteger REQUEST_LOOP_IDS = new AtomicInteger();
    private static final ExecutorService LOOP_EXECUTOR =
            Executors.newFixedThreadPool(
                    Math.max(2, Runtime.getRuntime().availableProcessors()),
                    runnable -> {
                        Thread thread =
                                new Thread(
                                        runnable,
                                        "perf-completion-loop-"
                                                + LOOP_WORKER_IDS.incrementAndGet());
                        thread.setDaemon(true);
                        return thread;
                    });

    private CompletionLoop() {}

    /** One operation and the recording its scenario does when the operation completes. */
    public record Iteration<T>(
            CompletionStage<T> stage,
            CompletionStage<?> admitted,
            BiConsumer<? super T, ? super Throwable> completed) {
        public Iteration(
                CompletionStage<T> stage, BiConsumer<? super T, ? super Throwable> completed) {
            this(
                    stage,
                    stage instanceof ZLinkRequestStage<?> request ? request.admitted() : stage,
                    completed);
        }

        public Iteration {
            Objects.requireNonNull(stage);
            Objects.requireNonNull(admitted);
            Objects.requireNonNull(completed);
        }
    }

    public static <T> void run(
            CompletableFuture<Void> done, Supplier<Optional<Iteration<T>>> next) {
        run(done, LOOP_EXECUTOR, next);
    }

    public static <T> void run(
            CompletableFuture<Void> done,
            Executor executor,
            Supplier<Optional<Iteration<T>>> next) {
        Objects.requireNonNull(done);
        Objects.requireNonNull(executor);
        Objects.requireNonNull(next);
        advance(done, executor, next);
    }

    /** Callback sink owned by the single comparison loop thread. */
    public interface ComparisonSink {
        void releaseSlot(int slot);

        void enqueue(Runnable completion);

        void enqueueAndRelease(int slot, Runnable completion);
    }

    /** Submits one comparison operation for {@code slot} using the loop's {@code issued} tick. */
    @FunctionalInterface
    public interface ComparisonLauncher {
        boolean submit(int slot, long issued, ComparisonSink sink);
    }

    /** Runs admission rotation (non-comparison scenarios) and drains the submitted replies. */
    public static <T> void runRequests(
            CompletableFuture<Void> done,
            int streams,
            IntFunction<Optional<Iteration<T>>> next) {
        Objects.requireNonNull(done);
        Objects.requireNonNull(next);
        if (streams <= 0) {
            throw new IllegalArgumentException(
                    "A request loop must have at least one logical stream.");
        }
        AtomicLong outstanding = new AtomicLong(1);
        try {
            Thread issuer =
                    new Thread(
                            () -> {
                                int stream = 0;
                                try {
                                    while (!done.isDone()) {
                                        Optional<Iteration<T>> iteration = next.apply(stream);
                                        if (iteration.isEmpty()) {
                                            break;
                                        }
                                        Iteration<T> current = iteration.get();
                                        outstanding.incrementAndGet();
                                        current.stage()
                                                .whenComplete(
                                                        (value, error) -> {
                                                            try {
                                                                current.completed()
                                                                        .accept(value, error);
                                                            } catch (Throwable failure) {
                                                                done.completeExceptionally(failure);
                                                            } finally {
                                                                if (outstanding.decrementAndGet()
                                                                        == 0) {
                                                                    done.complete(null);
                                                                }
                                                            }
                                                        });
                                        current.admitted()
                                                .handle((ignored, error) -> null)
                                                .toCompletableFuture()
                                                .join();
                                        if (++stream == streams) {
                                            stream = 0;
                                            Thread.yield();
                                        }
                                    }
                                } catch (Throwable failure) {
                                    done.completeExceptionally(failure);
                                } finally {
                                    if (outstanding.decrementAndGet() == 0) {
                                        done.complete(null);
                                    }
                                }
                            },
                            "perf-request-loop-" + REQUEST_LOOP_IDS.incrementAndGet());
            issuer.setDaemon(true);
            issuer.start();
        } catch (Throwable failure) {
            done.completeExceptionally(failure);
        }
    }

    /**
     * Single-thread comparison lane matching {@code JavaComparison.runWindow}: callbacks only push
     * into {@code admitted}/{@code replies} ({@link ConcurrentLinkedQueue}), while slot reuse,
     * validation, and {@code completeOperation} run on the loop thread after {@code poll()}.
     */
    public static void runComparison(
            CompletableFuture<Void> done,
            int streams,
            long endTicks,
            LongSupplier clock,
            ComparisonLauncher launcher) {
        Objects.requireNonNull(done);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(launcher);
        if (streams <= 0) {
            throw new IllegalArgumentException(
                    "A request loop must have at least one logical stream.");
        }
        var ready = new ArrayDeque<Integer>(streams);
        var admitted = new ConcurrentLinkedQueue<Integer>();
        var replies = new ConcurrentLinkedQueue<Runnable>();
        for (int stream = 0; stream < streams; stream++) {
            ready.add(stream);
        }
        final class LoopState implements ComparisonSink {
            volatile Thread thread;
            volatile boolean waiting;

            private void wake() {
                if (waiting) {
                    LockSupport.unpark(thread);
                }
            }

            @Override
            public void releaseSlot(int slot) {
                admitted.add(slot);
                wake();
            }

            @Override
            public void enqueue(Runnable completion) {
                replies.add(completion);
                wake();
            }

            @Override
            public void enqueueAndRelease(int slot, Runnable completion) {
                // Reply before slot: the loop drains admitted first, keeping B's ordering.
                replies.add(completion);
                admitted.add(slot);
                wake();
            }
        }
        var state = new LoopState();
        Thread issuer =
                new Thread(
                        () -> {
                            long deadline = endTicks;
                            int active = 0;
                            try {
                                while (!done.isDone() && (clock.getAsLong() < deadline || active > 0)) {
                                    Integer released;
                                    while ((released = admitted.poll()) != null) {
                                        ready.add(released);
                                    }
                                    Runnable completion;
                                    while ((completion = replies.poll()) != null) {
                                        active--;
                                        completion.run();
                                    }
                                    while (!ready.isEmpty()
                                            && !done.isDone()
                                            && clock.getAsLong() < deadline) {
                                        int slot = ready.remove();
                                        long issued = clock.getAsLong();
                                        if (!launcher.submit(slot, issued, state)) {
                                            ready.clear();
                                            deadline = Long.MIN_VALUE;
                                            break;
                                        }
                                        active++;
                                    }
                                    if (active > 0
                                            && replies.isEmpty()
                                            && admitted.isEmpty()
                                            && !done.isDone()) {
                                        state.waiting = true;
                                        try {
                                            if (replies.isEmpty()
                                                    && admitted.isEmpty()
                                                    && !done.isDone()) {
                                                LockSupport.park();
                                            }
                                        } finally {
                                            state.waiting = false;
                                        }
                                    }
                                }
                                done.complete(null);
                            } catch (Throwable failure) {
                                done.completeExceptionally(failure);
                            }
                        },
                        "perf-comparison-loop");
        state.thread = issuer;
        issuer.setDaemon(true);
        issuer.start();
    }

    private static <T> void advance(
            CompletableFuture<Void> done,
            Executor executor,
            Supplier<Optional<Iteration<T>>> next) {
        while (!done.isDone()) {
            Optional<Iteration<T>> iteration;
            try {
                iteration = next.get();
            } catch (Throwable error) {
                done.completeExceptionally(error);
                return;
            }
            if (iteration.isEmpty()) {
                done.complete(null);
                return;
            }

            Iteration<T> current = iteration.get();
            boolean alreadyCompleted = current.stage().toCompletableFuture().isDone();
            current.stage()
                    .whenComplete(
                            (value, error) -> {
                                try {
                                    current.completed().accept(value, error);
                                } catch (Throwable failure) {
                                    done.completeExceptionally(failure);
                                    return;
                                }
                                if (!alreadyCompleted && !done.isDone()) {
                                    try {
                                        executor.execute(() -> advance(done, executor, next));
                                    } catch (Throwable failure) {
                                        done.completeExceptionally(failure);
                                    }
                                }
                            });
            if (!alreadyCompleted) {
                return;
            }
        }
    }
}
