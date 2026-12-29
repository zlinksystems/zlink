package systems.zlink.framework.runtime.internal.execution;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** The pool's shutdown listener stays attached through the physical worker terminal. */
public abstract class ZLinkWorkerShutdown implements Runnable {
    /** Only an activation's own workers delay its closing turn. */
    public static final class Owner {
        private final String spotId;
        private int running;
        private CompletableFuture<Void> drained;

        public Owner(String spotId) {
            this.spotId = spotId;
        }

        private synchronized void start() {
            if (drained != null) throw new CancellationException("Spot is closing");
            running++;
        }

        private void finish() {
            CompletableFuture<Void> signal;
            synchronized (this) {
                signal = --running == 0 ? drained : null;
            }
            if (signal != null) signal.complete(null);
        }

        public CompletionStage<Void> beforeClosing(Supplier<CompletionStage<Void>> callback) {
            CompletableFuture<Void> waiting;
            synchronized (this) {
                if (drained == null)
                    drained =
                            running == 0
                                    ? CompletableFuture.completedFuture(null)
                                    : new CompletableFuture<>();
                waiting = drained;
            }
            return waiting.isDone()
                    ? callback.get()
                    : ZLinkSerialExecutionQueue.manageCurrentInTurn(waiting.copy())
                            .thenCompose(ignored -> callback.get());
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
    }

    public final void start() {
        if (owner != null) owner.start();
        started = System.nanoTime();
    }

    public final void finish() {
        synchronized (this) {
            if (returned) return;
            returned = true;
        }
        if (started != 0 && owner != null) owner.finish();
        var waiting = waiter;
        if (waiting != null) waiting.complete(null);
    }

    public final void awaitReturn() {
        CompletableFuture<Void> waiting;
        synchronized (this) {
            if (returned) return;
            if (waiter == null) waiter = new CompletableFuture<>();
            waiting = waiter;
        }
        waiting.join();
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
