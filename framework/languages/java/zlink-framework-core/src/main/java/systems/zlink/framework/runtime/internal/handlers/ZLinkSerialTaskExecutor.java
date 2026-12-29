package systems.zlink.framework.runtime.internal.handlers;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/** Carries the host deadline signal to its serial turns, including suspended continuations. */
public final class ZLinkSerialTaskExecutor extends AbstractExecutorService
        implements ZLinkSuspendInvocationContext.ShutdownSource {
    private final ExecutorService delegate;
    private final CompletableFuture<Void> expired = new CompletableFuture<>();

    public ZLinkSerialTaskExecutor(ExecutorService delegate) {
        this.delegate = delegate;
    }

    public void expire() {
        expired.complete(null);
    }

    @Override
    public boolean shutdownStarted() {
        return expired.isDone();
    }

    @Override
    public ZLinkSuspendInvocationContext.Scope onShutdown(Runnable cancel) {
        // Completing either input detaches anyOf from the other one. No completed coroutine
        // remains reachable from the host, even if it runs for the lifetime of the process.
        var detached = new CompletableFuture<Boolean>();
        CompletableFuture.anyOf(expired, detached)
                .thenAccept(
                        value -> {
                            if (value == null) Thread.startVirtualThread(cancel);
                        });
        return () -> detached.complete(true);
    }

    @Override
    public void execute(Runnable task) {
        delegate.execute(task);
    }

    @Override
    public void shutdown() {
        delegate.shutdown();
    }

    @Override
    public List<Runnable> shutdownNow() {
        return delegate.shutdownNow();
    }

    @Override
    public boolean isShutdown() {
        return delegate.isShutdown();
    }

    @Override
    public boolean isTerminated() {
        return delegate.isTerminated();
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
        return delegate.awaitTermination(timeout, unit);
    }
}
