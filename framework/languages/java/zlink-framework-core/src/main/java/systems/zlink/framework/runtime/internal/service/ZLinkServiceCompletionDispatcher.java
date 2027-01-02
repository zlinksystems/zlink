package systems.zlink.framework.runtime.internal.service;

import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.ForkJoinWorkerThread;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Owns independent process-pool turns for Framework completion delivery. */
public final class ZLinkServiceCompletionDispatcher {
    /**
     * Marker for Framework-owned stages that publish their own completions on a completion
     * dispatcher turn, so outside-lane callers do not need an extra {@link
     * #deliver(CompletionStage)} wrapper.
     */
    public interface SelfDispatchedCompletion {}

    private static final Logger LOGGER =
            Logger.getLogger(ZLinkServiceCompletionDispatcher.class.getName());
    // Matches Core ZLINK_IO_THREADS_DFLT (4), same as C++ available_processor_count.hpp.
    static final int DEFAULT_CORE_IO_THREAD_COUNT = 4;
    static final ZLinkServiceCompletionDispatcher INSTANCE =
            new ZLinkServiceCompletionDispatcher(
                    defaultWorkerCount(Runtime.getRuntime().availableProcessors()), false);
    private static final ThreadLocal<Boolean> CURRENT_COMPLETION = new ThreadLocal<>();

    // Keep completion turns off the common pool and avoid per-turn ThreadLocal overhead on workers.
    private final ForkJoinPool pool;
    private final Logger logger;

    ZLinkServiceCompletionDispatcher(int workerCount, boolean asyncMode) {
        this(workerCount, asyncMode, null, LOGGER);
    }

    ZLinkServiceCompletionDispatcher(
            int workerCount,
            boolean asyncMode,
            Thread.UncaughtExceptionHandler uncaughtHandler,
            Logger logger) {
        this.logger = logger;
        this.pool =
                new ForkJoinPool(
                        Math.max(2, workerCount),
                        CompletionWorkerThread::new,
                        uncaughtHandler,
                        asyncMode);
    }

    // Spec 08 §4.5 S1 caps the combined completion + application worker pools at
    // max(2, availableProcessors - coreIoThreads). Allocate half of that budget (min 2)
    // to the completion pool, matching C++ available_processor_count.hpp.
    static int defaultWorkerCount(int availableProcessors) {
        int budget = Math.max(2, availableProcessors - DEFAULT_CORE_IO_THREAD_COUNT);
        return Math.max(2, budget / 2);
    }

    int workerCount() {
        return pool.getParallelism();
    }

    void executeRawForTest(Runnable probe) {
        pool.execute(probe);
    }

    void initiateShutdown() {
        pool.shutdown();
    }

    boolean isShutdown() {
        return pool.isShutdown();
    }

    boolean shutdownAndAwait(long timeout, TimeUnit unit) throws InterruptedException {
        pool.shutdown();
        return pool.awaitTermination(timeout, unit);
    }

    public static boolean isCurrentCompletion() {
        Thread current = Thread.currentThread();
        if (current instanceof CompletionWorkerThread worker) {
            return worker.inCompletion;
        }
        return Boolean.TRUE.equals(CURRENT_COMPLETION.get());
    }

    /**
     * Runs {@code task} in an independent completion pool turn with {@link #isCurrentCompletion()}
     * set (spec 01 §11), without requiring operation registry or WorkItem registration.
     */
    public static void execute(Runnable task) {
        INSTANCE.executeTask(task);
    }

    void executeTask(Runnable task) {
        pool.execute(new CompletionTask(task, logger));
    }

    private static void runInCompletion(WorkItem item, Runnable task, Logger logger) {
        Thread current = Thread.currentThread();
        if (current instanceof CompletionWorkerThread worker) {
            boolean previous = worker.inCompletion;
            worker.inCompletion = true;
            try {
                invokeCompletionAction(item, task, logger);
            } finally {
                worker.inCompletion = previous;
            }
            return;
        }
        Boolean previous = CURRENT_COMPLETION.get();
        CURRENT_COMPLETION.set(true);
        try {
            invokeCompletionAction(item, task, logger);
        } finally {
            if (previous == null) CURRENT_COMPLETION.remove();
            else CURRENT_COMPLETION.set(previous);
        }
    }

    private static void invokeCompletionAction(WorkItem item, Runnable task, Logger logger) {
        try {
            if (item != null) {
                item.dispatch();
            } else {
                task.run();
            }
        } catch (RuntimeException | Error failure) {
            ZLinkTelemetryOwner.log(
                    null,
                    logger,
                    Level.SEVERE,
                    () -> "service completion dispatch failed",
                    failure);
        } finally {
            if (item != null) {
                releaseRegistration(item);
            }
        }
    }

    private static void forwardUncaughtException(Throwable uncaught) {
        Thread current = Thread.currentThread();
        Thread.UncaughtExceptionHandler handler = null;
        if (current instanceof ForkJoinWorkerThread worker) {
            handler = worker.getPool().getUncaughtExceptionHandler();
        }
        if (handler == null) {
            handler = current.getUncaughtExceptionHandler();
        }
        if (handler != null) {
            handler.uncaughtException(current, uncaught);
        }
    }

    /** Reuses an existing completion turn; other sources start an independent pool turn. */
    public static <T> CompletionStage<T> deliver(CompletionStage<T> source) {
        if (source.toCompletableFuture().isDone()) return source;
        var caller = ZLinkCompletionBridge.<T>newCancellationFuture();
        deliver(source, caller);
        return caller;
    }

    /** Publishes every public lifecycle result in a new completion turn (spec 01 §11). */
    public static <T> CompletionStage<T> deliverLifecycle(CompletionStage<T> source) {
        var caller = ZLinkCompletionBridge.<T>newCancellationFuture();
        connect(source, caller, false);
        return caller;
    }

    /** Connects a caller view only after its owner has published that shared view. */
    public static <T> void deliver(CompletionStage<T> source, CompletableFuture<T> caller) {
        connect(source, caller, true);
    }

    private static <T> void connect(
            CompletionStage<T> source, CompletableFuture<T> caller, boolean reuseTurn) {
        Delivery<T> delivery = new Delivery<>(source, caller, reuseTurn);
        INSTANCE.register(delivery);
        source.whenComplete(delivery);
    }

    void register(WorkItem item) {
        if (item.registered) {
            throw new IllegalStateException("completion work item is already registered");
        }
        item.registered = true;
    }

    void releaseWithoutDispatch(WorkItem item) {
        releaseRegistration(item);
    }

    void post(WorkItem item) {
        requireRegistered(item);
        pool.execute(item);
    }

    void postChain(WorkItem first, WorkItem last) {
        if (first == null) return;
        WorkItem current = first;
        while (true) {
            requireRegistered(current);
            if (current == last) break;
            current = current.dispatchNext;
            if (current == null) {
                throw new IllegalStateException("completion work chain does not reach its tail");
            }
        }
        current = first;
        while (true) {
            // Posting can run, release and reuse this entry before post returns.
            WorkItem next = current.dispatchNext;
            current.dispatchNext = null;
            boolean end = current == last;
            post(current);
            if (end) break;
            current = next;
        }
    }

    private static void releaseRegistration(WorkItem item) {
        requireRegistered(item);
        item.registered = false;
        item.released();
    }

    private static void requireRegistered(WorkItem item) {
        if (!item.registered) {
            throw new IllegalStateException("completion work item has no dispatcher registration");
        }
    }

    private static final class CompletionWorkerThread extends ForkJoinWorkerThread {
        boolean inCompletion;

        private CompletionWorkerThread(ForkJoinPool pool) {
            super(null, pool, false);
        }
    }

    private static final class CompletionTask extends ForkJoinTask<Void> {
        private final Runnable task;
        private final Logger logger;

        private CompletionTask(Runnable task, Logger logger) {
            this.task = task;
            this.logger = logger;
        }

        @Override
        public Void getRawResult() {
            return null;
        }

        @Override
        protected void setRawResult(Void value) {}

        @Override
        protected boolean exec() {
            try {
                runInCompletion(null, task, logger);
            } catch (Throwable uncaught) {
                forwardUncaughtException(uncaught);
            }
            return true;
        }
    }

    abstract static class WorkItem implements Runnable {
        private WorkItem dispatchNext;
        private volatile boolean registered;

        final boolean registeredForTest() {
            return registered;
        }

        final void setDispatchNext(WorkItem value) {
            dispatchNext = value;
        }

        @Override
        public final void run() {
            runInCompletion(this, null, LOGGER);
        }

        abstract void dispatch();

        void released() {}
    }

    private static final class Delivery<T> extends WorkItem implements BiConsumer<T, Throwable> {
        private final CompletableFuture<T> caller;
        private final boolean reuseTurn;
        private T value;
        private Throwable failure;

        private Delivery(
                CompletionStage<T> source, CompletableFuture<T> caller, boolean reuseTurn) {
            this.caller = caller;
            this.reuseTurn = reuseTurn;
            ZLinkCompletionBridge.forwardCancellation(caller, source);
        }

        @Override
        public void accept(T value, Throwable failure) {
            this.value = value;
            this.failure = failure;
            if (reuseTurn && isCurrentCompletion()) run();
            else INSTANCE.post(this);
        }

        @Override
        void dispatch() {
            if (failure == null) caller.complete(value);
            else caller.completeExceptionally(failure);
        }
    }
}
