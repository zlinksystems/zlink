/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * The terminal owns the outcome, including cancellation and blocking reads.
 * The inherited CompletableFuture carries only dependent notifications. Even
 * allOf/anyOf, which bypass overridable stage methods, attach to that future.
 */
final class CompletionFuture<T> extends CompletableFuture<T> {
    private final CompletableFuture<T> terminal;

    CompletionFuture(CompletableFuture<T> terminal) {
        this.terminal = terminal;
    }

    void notifyDependents(T value, Throwable error) {
        if (error == null)
            super.complete(value);
        else
            super.completeExceptionally(error);
    }

    @Override
    public boolean isDone() {
        return terminal.isDone();
    }

    @Override
    public boolean isCancelled() {
        return terminal.isCancelled();
    }

    @Override
    public boolean isCompletedExceptionally() {
        return terminal.isCompletedExceptionally();
    }

    @Override
    public State state() {
        return terminal.state();
    }

    @Override
    public T get() throws InterruptedException, ExecutionException {
        return terminal.get();
    }

    @Override
    public T get(long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        return terminal.get(timeout, unit);
    }

    @Override
    public T join() {
        return terminal.join();
    }

    @Override
    public T getNow(T fallback) {
        return terminal.getNow(fallback);
    }

    @Override
    public T resultNow() {
        return terminal.resultNow();
    }

    @Override
    public Throwable exceptionNow() {
        return terminal.exceptionNow();
    }

    @Override
    public boolean cancel(boolean interrupt) {
        return terminal.cancel(interrupt);
    }

    @Override
    public boolean complete(T value) {
        return terminal.complete(value);
    }

    @Override
    public boolean completeExceptionally(Throwable error) {
        return terminal.completeExceptionally(error);
    }

    @Override
    public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier, Executor executor) {
        terminal.completeAsync(supplier, executor);
        return this;
    }

    @Override
    public CompletableFuture<T> completeAsync(Supplier<? extends T> supplier) {
        terminal.completeAsync(supplier);
        return this;
    }

    @Override
    public CompletableFuture<T> completeOnTimeout(T value, long timeout, TimeUnit unit) {
        terminal.completeOnTimeout(value, timeout, unit);
        return this;
    }

    @Override
    public CompletableFuture<T> orTimeout(long timeout, TimeUnit unit) {
        terminal.orTimeout(timeout, unit);
        return this;
    }

    @Override
    public void obtrudeValue(T value) {
        terminal.obtrudeValue(value);
        super.obtrudeValue(value);
    }

    @Override
    public void obtrudeException(Throwable error) {
        terminal.obtrudeException(error);
        super.obtrudeException(error);
    }
}
