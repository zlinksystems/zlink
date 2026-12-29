package systems.zlink.framework.runtime.internal.handlers;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/** Carries the host deadline signal to its serial turns, including suspended continuations. */
public final class ZLinkSerialTaskExecutor extends AbstractExecutorService
        implements ZLinkSuspendInvocationContext.ShutdownSource {
    private final ExecutorService delegate;
    private volatile ZLinkSuspendInvocationContext.ShutdownSignal signal;
    private volatile boolean expired;

    public ZLinkSerialTaskExecutor(ExecutorService delegate) {
        this.delegate = delegate;
    }

    public void expire() {
        ZLinkSuspendInvocationContext.ShutdownSignal current;
        synchronized (this) {
            if (expired) return;
            expired = true;
            current = signal;
        }
        if (current != null) current.expire();
    }

    @Override
    public boolean shutdownStarted() {
        return expired;
    }

    @Override
    public ZLinkSuspendInvocationContext.Scope onShutdown(
            Runnable cancel,
            java.util.function.Supplier<ZLinkSuspendInvocationContext.ShutdownSignal> factory) {
        var current = signal;
        if (current == null) {
            synchronized (this) {
                current = signal;
                if (current == null && !expired) signal = current = factory.get();
            }
            if (current == null) {
                Thread.startVirtualThread(cancel);
                return () -> {};
            }
        }
        return current.register(cancel);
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
