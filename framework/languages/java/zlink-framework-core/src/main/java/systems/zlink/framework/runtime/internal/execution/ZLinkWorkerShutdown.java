package systems.zlink.framework.runtime.internal.execution;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** The pool's shutdown listener stays attached through the physical worker terminal. */
public abstract class ZLinkWorkerShutdown implements Runnable {
    private final Object work;
    private final String kind;
    private volatile long started;
    private volatile boolean returned;
    private volatile CompletableFuture<Void> waiter;

    protected ZLinkWorkerShutdown(Object work, String kind) {
        this.work = work;
        this.kind = kind;
    }

    public final void start() {
        started = System.nanoTime();
    }

    public final void finish() {
        returned = true;
        var waiting = waiter;
        if (waiting != null) waiting.complete(null);
    }

    public final synchronized void awaitReturn() {
        if (returned) return;
        var waiting = new CompletableFuture<Void>();
        waiter = waiting;
        if (!returned) waiting.join();
    }

    public final void describe(List<String> items) {
        var start = started;
        if (start != 0 && !returned)
            items.add(
                    "host "
                            + kind
                            + " "
                            + work.getClass().getName()
                            + " "
                            + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
                            + "ms");
    }
}
