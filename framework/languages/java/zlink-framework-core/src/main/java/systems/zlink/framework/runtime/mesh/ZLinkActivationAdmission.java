package systems.zlink.framework.runtime.mesh;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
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
    private boolean shuttingDown;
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
        requireOpen(operation);
        return acquireSlot(operation);
    }

    /**
     * Maps shutdown and relocation admission closure flags to the public error kind. Shutdown takes
     * precedence over relocation (Host relocation §7, §15; error model §2, §5).
     */
    public static ZLinkFrameworkErrorKind closedKind(boolean shuttingDown, boolean relocating) {
        if (shuttingDown) {
            return ZLinkFrameworkErrorKind.SHUTTING_DOWN;
        }
        if (relocating) {
            return ZLinkFrameworkErrorKind.UNAVAILABLE;
        }
        return null;
    }

    /** Returns the refusal exception for the given closure flags, or {@code null} when open. */
    public static ZLinkFrameworkException closedException(
            boolean shuttingDown, boolean relocating, String operation) {
        ZLinkFrameworkErrorKind kind = closedKind(shuttingDown, relocating);
        if (kind == null) {
            return null;
        }
        return new ZLinkFrameworkException(
                kind,
                kind == ZLinkFrameworkErrorKind.SHUTTING_DOWN
                        ? "Activation is refused while the host is shutting down: " + operation
                        : "Activation is refused while the host relocates: " + operation);
    }

    /**
     * Checks the given closure flags using the same kind mapping as {@link #requireOpen(String)}.
     */
    public static void requireOpen(boolean shuttingDown, boolean relocating, String operation) {
        ZLinkFrameworkException refusal = closedException(shuttingDown, relocating, operation);
        if (refusal != null) {
            throw refusal;
        }
    }

    /**
     * Checks that neither shutdown nor relocation has closed admission, under the same lock that
     * orders {@link #acquire}, {@link #beginRelocation} and {@link #beginShutdown}.
     */
    public synchronized void requireOpen(String operation) {
        requireOpen(shuttingDown, relocating, operation);
    }

    /**
     * Takes one admission for work that already passed admission before relocation closed it, such
     * as an accepted inbound Actor Join entering prepare and Restore. Still enforces the limit.
     */
    public synchronized Permit acquireAdmitted(String operation) {
        return acquireSlot(operation);
    }

    private Permit acquireSlot(String operation) {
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

    public synchronized void beginShutdown() {
        shuttingDown = true;
    }

    public synchronized boolean isShuttingDown() {
        return shuttingDown;
    }

    public synchronized void cancelRelocation() {
        if (shuttingDown) return;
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
        private enum State {
            HELD,
            TRANSFERRED,
            CLOSED
        }

        private final AtomicReference<State> state = new AtomicReference<>(State.HELD);

        private Permit() {}

        public boolean isHeld() {
            return state.get() != State.CLOSED;
        }

        /** Transfers close ownership from the caller to the owner that holds the attempt. */
        public void transfer() {
            if (!state.compareAndSet(State.HELD, State.TRANSFERRED)) {
                throw new IllegalStateException(
                        "activation admission permit is not held by the caller");
            }
        }

        /** Closes this permit only if ownership was never transferred away from the caller. */
        public void closeIfUntransferred() {
            if (state.compareAndSet(State.HELD, State.CLOSED)) {
                release();
            }
        }

        @Override
        public void close() {
            if (state.getAndSet(State.CLOSED) != State.CLOSED) {
                release();
            }
        }
    }
}
