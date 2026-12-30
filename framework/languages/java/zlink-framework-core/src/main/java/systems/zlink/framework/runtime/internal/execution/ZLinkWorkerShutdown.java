package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** The pool's shutdown listener stays attached through the physical worker terminal. */
public abstract class ZLinkWorkerShutdown implements Runnable {
    /** Only an activation's own workers delay its closing turn. */
    public static final class Owner {
        private final String spotId;
        private int running;
        private CompletableFuture<Void> drained;
        private volatile Runnable onFinish;

        public Owner(String spotId) {
            this.spotId = spotId;
        }

        public void onFinish(Runnable callback) {
            this.onFinish = callback;
        }

        public synchronized boolean hasRunning() {
            return running != 0;
        }

        private synchronized void start() {
            running++;
        }

        private void finish() {
            CompletableFuture<Void> signal = null;
            synchronized (this) {
                Runnable callback = onFinish;
                if (callback != null) callback.run();
                if (--running == 0) {
                    signal = drained;
                    drained = null;
                }
            }
            if (signal != null) signal.complete(null);
        }

        public CompletionStage<Void> beforeClosing(Supplier<CompletionStage<Void>> callback) {
            return beforeClosing(ignored -> callback.get());
        }

        public CompletionStage<Void> beforeClosing(
                java.util.function.Function<Boolean, CompletionStage<Void>> callback) {
            return beforeClosing(callback, false);
        }

        private CompletionStage<Void> beforeClosing(
                java.util.function.Function<Boolean, CompletionStage<Void>> callback,
                boolean waited) {
            CompletableFuture<Void> waiting = null;
            synchronized (this) {
                if (running != 0) {
                    if (drained == null) {
                        drained = new CompletableFuture<>();
                    }
                    waiting = drained;
                }
            }
            if (waiting == null) {
                return callback.apply(waited);
            }
            return ZLinkSerialExecutionQueue.yieldCurrent(waiting.copy())
                    .thenCompose(ignored -> beforeClosing(callback, true));
        }
    }

    private final Owner owner;
    private final Object work;
    private final String kind;
    private volatile long started;
    private volatile boolean returned;
    private volatile CompletableFuture<Void> waiter;

    protected ZLinkWorkerShutdown(Object work, String kind, Owner owner) {
        this.owner = owner;
        this.work = work;
        this.kind = kind;
        if (owner != null) owner.start();
    }

    public final synchronized boolean start(AtomicBoolean settled) {
        if (returned || settled.get()) return false;
        started = System.nanoTime();
        return true;
    }

    public final boolean cancelQueued() {
        synchronized (this) {
            if (returned || started != 0) return false;
            returned = true;
        }
        release();
        return true;
    }

    public final void finish() {
        synchronized (this) {
            if (returned) return;
            returned = true;
        }
        release();
    }

    private void release() {
        if (owner != null) owner.finish();
        var waiting = waiter;
        if (waiting != null) waiting.complete(null);
    }

    public final synchronized CompletableFuture<Void> terminal() {
        if (returned) return CompletableFuture.completedFuture(null);
        if (waiter == null) waiter = new CompletableFuture<>();
        return waiter;
    }

    public final void describe(List<String> items) {
        var start = started;
        if (start != 0 && !returned)
            items.add(
                    (owner == null ? "host " : "spot=" + owner.spotId + " ")
                            + kind
                            + " "
                            + work.getClass().getName()
                            + " "
                            + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)
                            + "ms");
    }
}
