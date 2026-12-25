package systems.zlink.framework.runtime.mesh;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The activation admission record of one MeshNode (MeshNode §5.1 "Pending activation").
 *
 * <p>Actor creation, User Spot creation, Instance Spot cold activation and a relocation target's
 * Restore each hold one admission while preparing the local activation and until the operation
 * reaches Ready or its target commit, or ends by rejection, failure or cleanup. Entry Spots and
 * Actor Join never take one. The limit is enforced here, and runtime monitoring reads the current
 * value and the headroom from this record only.
 *
 * <p>Host relocation closes the record before it reads its inventory (Host relocation §7). One lock
 * orders that with every admission, so an activation is either refused or part of the inventory.
 */
public final class ZLinkActivationAdmission {
    private final int limit;
    private int active;
    private boolean relocating;
    // Present while relocation waits for the admissions that are still held.
    private CompletableFuture<Void> released;

    public ZLinkActivationAdmission(int limit) {
        if (limit <= 0) {
            throw new IllegalArgumentException("activation concurrency limit must be positive");
        }
        this.limit = limit;
    }

    /**
     * Takes one admission. This is the only place that decides what a full record answers: the
     * operation fails with {@code UNAVAILABLE}. The spec does not define that answer yet (MeshNode
     * §5.1); this follows the current .NET behavior until it does. A record that is closed for
     * relocation gives the same answer.
     */
    public synchronized Permit acquire(String operation) {
        if (relocating) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Activation is refused while the host relocates: " + operation);
        }
        if (active >= limit) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Activation concurrency limit was reached for " + operation);
        }
        active++;
        return new Permit();
    }

    /** Refuses new admissions. The stage completes when the held ones are returned. */
    public synchronized CompletionStage<Void> beginRelocation() {
        relocating = true;
        if (active == 0) return CompletableFuture.completedFuture(null);
        if (released == null) released = new CompletableFuture<>();
        return released.copy();
    }

    public synchronized void cancelRelocation() {
        relocating = false;
    }

    private void release() {
        CompletableFuture<Void> last = null;
        synchronized (this) {
            if (--active == 0) {
                last = released;
                released = null;
            }
        }
        if (last != null) last.complete(null);
    }

    /** Holds one admission while work runs and releases it when the stage completes. */
    public <T> CompletionStage<T> admit(
            String operation, Supplier<? extends CompletionStage<T>> work) {
        return admit(operation, work, CompletableFuture::failedFuture);
    }

    /** Holds admission while creating locally, or gives the target the rejection to settle. */
    public <T> CompletionStage<T> admit(
            String operation,
            Supplier<? extends CompletionStage<T>> work,
            Function<ZLinkFrameworkException, CompletionStage<T>> rejected) {
        Permit permit;
        try {
            permit = acquire(operation);
        } catch (ZLinkFrameworkException full) {
            return rejected.apply(full);
        }
        CompletionStage<T> stage;
        try {
            stage = work.get();
        } catch (RuntimeException failure) {
            permit.close();
            return CompletableFuture.failedFuture(failure);
        }
        return releaseWhenDone(permit, stage);
    }

    /**
     * Releases {@code permit} when {@code stage} finishes and returns a separate stage, so
     * cancelling the returned stage neither drops the release nor releases early.
     */
    public static <T> CompletionStage<T> releaseWhenDone(Permit permit, CompletionStage<T> stage) {
        var result = new CompletableFuture<T>();
        stage.whenComplete(
                (value, failure) -> {
                    try {
                        permit.close();
                    } finally {
                        if (failure == null) {
                            result.complete(value);
                        } else {
                            result.completeExceptionally(failure);
                        }
                    }
                });
        return result;
    }

    /** The current value and the limit, as runtime monitoring reports them. */
    public synchronized ZLinkActivationConcurrency snapshot() {
        return new ZLinkActivationConcurrency(active, limit);
    }

    /** One held admission. Closing it returns the admission exactly once. */
    public final class Permit implements AutoCloseable {
        private final AtomicBoolean held = new AtomicBoolean(true);

        private Permit() {}

        @Override
        public void close() {
            if (held.compareAndSet(true, false)) {
                release();
            }
        }
    }
}
