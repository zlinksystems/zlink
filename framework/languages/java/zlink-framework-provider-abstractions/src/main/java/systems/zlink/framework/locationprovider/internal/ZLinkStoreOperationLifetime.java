package systems.zlink.framework.locationprovider.internal;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** Store lifetime for providers that complete operations on their transport threads. */
public final class ZLinkStoreOperationLifetime {
    private final Supplier<CompletionStage<Void>> release;
    private final ScopedValue<Boolean> completing = ScopedValue.newInstance();
    private CompletableFuture<Void> closed;
    private int active;

    public ZLinkStoreOperationLifetime(Supplier<CompletionStage<Void>> release) {
        this.release = release;
    }

    public <T> CompletionStage<T> run(
            Supplier<CompletionStage<T>> work, UnaryOperator<Throwable> unwrapFailure) {
        synchronized (this) {
            if (closed != null) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("Store is closed."));
            }
            active++;
        }
        CompletionStage<T> pending;
        try {
            pending = work.get();
        } catch (RuntimeException | Error failure) {
            finishOperation();
            throw failure;
        }
        var result = new CompletableFuture<T>();
        pending.whenComplete(
                (value, failure) -> {
                    try {
                        ScopedValue.where(completing, true)
                                .run(
                                        () -> {
                                            if (failure == null) {
                                                result.complete(value);
                                            } else {
                                                result.completeExceptionally(
                                                        unwrapFailure.apply(failure));
                                            }
                                        });
                    } finally {
                        finishOperation();
                    }
                });
        return result;
    }

    synchronized boolean isClosedForTest() {
        return closed != null;
    }

    public void close() {
        var completion = closeAsync();
        if (!completing.isBound()) completion.toCompletableFuture().join();
    }

    public CompletionStage<Void> closeAsync() {
        CompletableFuture<Void> completion;
        boolean drained;
        synchronized (this) {
            if (closed != null) return closed;
            completion = new CompletableFuture<>();
            closed = completion;
            drained = active == 0;
        }
        if (drained) release(completion);
        return completion;
    }

    private void finishOperation() {
        CompletableFuture<Void> completion;
        synchronized (this) {
            completion = --active == 0 ? closed : null;
        }
        if (completion != null) release(completion);
    }

    private void release(CompletableFuture<Void> completion) {
        try {
            release.get()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    completion.complete(null);
                                } else {
                                    completion.completeExceptionally(failure);
                                }
                            });
        } catch (RuntimeException | Error failure) {
            completion.completeExceptionally(failure);
        }
    }
}
