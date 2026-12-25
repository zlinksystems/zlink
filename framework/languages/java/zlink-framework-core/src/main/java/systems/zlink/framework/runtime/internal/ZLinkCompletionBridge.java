package systems.zlink.framework.runtime.internal;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Bridges caller cancellation to waiter stages and disposes results the caller cannot accept. */
public final class ZLinkCompletionBridge {
    private ZLinkCompletionBridge() {}

    /** Preserves direct failures at existing synchronous state-registration boundaries. */
    public static <T> T await(CompletionStage<T> completion) {
        try {
            return completion.toCompletableFuture().join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
            if (failure.getCause() instanceof Error error) throw error;
            throw failure;
        }
    }

    public static void forwardCancellation(CompletableFuture<?> caller, CompletionStage<?> waiter) {
        if (caller instanceof CancellationFuture<?> cancellable
                && waiter instanceof CompletableFuture<?> future
                && CancellationFuture.canCancelDirectly(future)
                && cancellable.forwardTo(future)) {
            return;
        }
        forwardCancellation(caller, waiter, null);
    }

    /**
     * Forwards only a cancellation of the caller. The waiter ends with its own result, so another
     * failure of the caller, which can be published first, must not turn that result into a
     * cancellation.
     */
    public static void forwardCancellationOnly(
            CompletableFuture<?> caller, CompletionStage<?> waiter) {
        if (caller instanceof CancellationFuture<?> cancellable)
            cancellable.cancellationOnly = true;
        forwardCancellation(caller, waiter);
    }

    public static void forwardCancellation(
            CompletableFuture<?> caller, CompletionStage<?> first, CompletionStage<?> second) {
        forwardCancellation(
                caller,
                first,
                second,
                (firstWaiter, secondWaiter) -> {
                    cancelIfIncomplete(firstWaiter.toCompletableFuture());
                    if (secondWaiter != null)
                        cancelIfIncomplete(secondWaiter.toCompletableFuture());
                });
    }

    /** Runs the forwarding action when cancellation must be scheduled on the waiter's owner. */
    public static void forwardCancellation(CompletableFuture<?> caller, Runnable forward) {
        forwardCancellation(caller, forward, null, (action, ignored) -> action.run());
    }

    private static <T, U> void forwardCancellation(
            CompletableFuture<?> caller, T first, U second, BiConsumer<T, U> action) {
        caller.whenComplete(
                (ignored, failure) -> {
                    if (failure instanceof CancellationException) action.accept(first, second);
                });
    }

    private static void cancelIfIncomplete(Object target) {
        if (target instanceof CompletableFuture<?> waiter && !waiter.isDone()) waiter.cancel(false);
    }

    public static <T> void completeOrDiscard(
            CompletableFuture<T> caller, T value, Consumer<? super T> discard) {
        if (!caller.complete(value)) discard.accept(value);
    }

    /** Creates a terminal future that can forward cancellation without a dependent stage. */
    public static <T> CompletableFuture<T> newCancellationFuture() {
        return new CancellationFuture<>(null);
    }

    /** Creates a terminal future whose observation runs before caller completion. */
    public static <T> CompletableFuture<T> newCancellationFuture(
            Consumer<Throwable> beforeCompletion) {
        Objects.requireNonNull(beforeCompletion, "beforeCompletion");
        return new CleanupFuture<>(beforeCompletion);
    }

    /** Creates a terminal future with a side effect that does not need its own dependent stage. */
    public static <T> CompletableFuture<T> newCancellationFuture(
            BiConsumer<CompletableFuture<T>, Throwable> terminalObserver) {
        return new CancellationFuture<>(
                Objects.requireNonNull(terminalObserver, "terminalObserver"));
    }

    private static final class CleanupFuture<T> extends CancellationFuture<T> {
        private Consumer<Throwable> cleanup;

        private CleanupFuture(Consumer<Throwable> cleanup) {
            super(null);
            this.cleanup = cleanup;
        }

        @Override
        protected void beforeCompletion(Throwable failure) {
            Consumer<Throwable> action = cleanup;
            cleanup = null;
            action.accept(failure);
        }
    }

    public static class CancellationFuture<T> extends CompletableFuture<T> {
        private static final Object FINISHED = new Object();
        private static final CancellationException CANCELLED = new CancellationException();
        private static final AtomicReferenceFieldUpdater<CancellationFuture, Object> FORWARDER =
                AtomicReferenceFieldUpdater.newUpdater(
                        CancellationFuture.class, Object.class, "forwarder");

        private volatile Object forwarder;
        // Written before the forwarder is published.
        private boolean cancellationOnly;
        private volatile BiConsumer<CompletableFuture<T>, Throwable> terminalObserver;

        protected CancellationFuture(BiConsumer<CompletableFuture<T>, Throwable> terminalObserver) {
            this.terminalObserver = terminalObserver;
        }

        static boolean canCancelDirectly(CompletableFuture<?> waiter) {
            return waiter.getClass() == CompletableFuture.class
                    || waiter instanceof CancellationFuture<?>;
        }

        boolean forwardTo(CompletableFuture<?> waiter) {
            return FORWARDER.compareAndSet(this, null, waiter);
        }

        /**
         * Attaches a framework- or binding-owned waiter future directly so failure or cancellation
         * settles it before public completion without allocating a dependent stage. Callers must
         * not pass user-supplied stages here.
         */
        protected final boolean forwardOwnedWaiter(CompletableFuture<?> waiter) {
            return forwardTo(waiter);
        }

        /** Settles the owned waiter before a separately dispatched terminal is published. */
        public final void cancelForwardedWaiter() {
            if (forwarder instanceof CompletableFuture<?> waiter
                    && FORWARDER.compareAndSet(this, waiter, null)) {
                cancelIfIncomplete(waiter);
            }
        }

        @Override
        public boolean complete(T value) {
            if (finish(null) == FINISHED) return false;
            boolean completed = super.complete(value);
            if (completed) observeTerminal(null);
            return completed;
        }

        @Override
        public boolean completeExceptionally(Throwable failure) {
            Objects.requireNonNull(failure, "failure");
            Object target = finish(failure);
            if (target == FINISHED) return false;
            cancelAfterFailure(target, failure);
            boolean completed = super.completeExceptionally(failure);
            if (completed) observeTerminal(failure);
            return completed;
        }

        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            Object target = finish(CANCELLED);
            if (target == FINISHED) return isCancelled();
            cancelIfIncomplete(target);
            boolean cancelled = super.cancel(mayInterruptIfRunning);
            if (cancelled) observeTerminal(CANCELLED);
            return cancelled;
        }

        @Override
        public void obtrudeValue(T value) {
            Object target = finish(null);
            super.obtrudeValue(value);
            if (target != FINISHED) observeTerminal(null);
        }

        @Override
        public void obtrudeException(Throwable failure) {
            Objects.requireNonNull(failure, "failure");
            Object target = finish(failure);
            cancelAfterFailure(target, failure);
            super.obtrudeException(failure);
            if (target != FINISHED) observeTerminal(failure);
        }

        @Override
        public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier) {
            return completeAsync(supplier, ForkJoinPool.commonPool());
        }

        @Override
        public CompletableFuture<T> completeAsync(
                Supplier<? extends T> supplier, Executor executor) {
            Objects.requireNonNull(supplier, "supplier");
            Objects.requireNonNull(executor, "executor");
            // JDK AsyncSupply completes internally and bypasses complete().
            executor.execute(
                    () -> {
                        if (isDone()) return;
                        try {
                            complete(supplier.get());
                        } catch (Throwable failure) {
                            completeExceptionally(failure);
                        }
                    });
            return this;
        }

        private void cancelAfterFailure(Object target, Throwable failure) {
            if (!cancellationOnly || failure instanceof CancellationException)
                cancelIfIncomplete(target);
        }

        private Object finish(Throwable failure) {
            Object target = FORWARDER.getAndSet(this, FINISHED);
            if (target != FINISHED) beforeCompletion(failure);
            return target;
        }

        /** Allows the resource owner to settle its terminal cleanup before public completion. */
        protected void beforeCompletion(Throwable failure) {}

        protected final void observeTerminal(Throwable failure) {
            BiConsumer<CompletableFuture<T>, Throwable> observer = terminalObserver;
            terminalObserver = null;
            if (observer != null) {
                try {
                    observer.accept(this, failure);
                } catch (Throwable ignored) {
                    // whenComplete previously captured observer failures in its dependent stage.
                }
            }
        }
    }
}
