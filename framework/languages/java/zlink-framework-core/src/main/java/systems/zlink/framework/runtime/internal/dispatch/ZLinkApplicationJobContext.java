package systems.zlink.framework.runtime.internal.dispatch;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * Carries one host queue reservation across Framework-owned serial and executor boundaries. The
 * context is an ownership carrier only; all admission and accounting policy remains in {@link
 * ZLinkApplicationJobQueue}.
 */
public final class ZLinkApplicationJobContext {
    private static final ThreadLocal<Object> CURRENT = new ThreadLocal<>();
    // Restores an empty context; shared because it captures nothing. It stores null instead of
    // removing the entry: a later get() on this thread then finds the slot and allocates nothing.
    private static final Scope CLEAR = () -> CURRENT.set(null);
    private static final Scope NOOP = () -> {};
    private static final Runnable NO_RELEASE = () -> {};
    private static final Object NO_SWAP = new Object();

    private ZLinkApplicationJobContext() {}

    /** Enters the receive/claim reservation scope. */
    public static Scope enter(ZLinkApplicationJobQueue.Permit permit) {
        return enter(
                new State(Objects.requireNonNull(permit, "permit"), new QueuedOwnership(permit)));
    }

    /**
     * Enters a pre-owned permit carried directly by a record without allocating State/ownership.
     */
    public static Scope enterDirectPermit(DirectPermit directPermit) {
        Objects.requireNonNull(directPermit, "directPermit");
        if (directPermit.currentPermit() == null) {
            return NOOP;
        }
        return enter((Object) directPermit);
    }

    /**
     * Installs a pre-owned direct permit without allocating a {@link Scope} or {@code State}.
     * Restore the returned token with {@link #restore(Object)} in a {@code finally} block.
     */
    public static Object swapDirectPermit(DirectPermit directPermit) {
        Objects.requireNonNull(directPermit, "directPermit");
        if (directPermit.currentPermit() == null) {
            return NO_SWAP;
        }
        Object previous = CURRENT.get();
        CURRENT.set(directPermit);
        return previous;
    }

    /** Restores the token returned by {@link #swapDirectPermit(DirectPermit)}. */
    public static void restore(Object previous) {
        if (previous != NO_SWAP) {
            CURRENT.set(previous);
        }
    }

    /** Returns the reservation currently carried by this Framework turn. */
    public static Optional<ZLinkApplicationJobQueue.Permit> current() {
        Object current = CURRENT.get();
        if (current instanceof State state) {
            return Optional.ofNullable(state.permit);
        }
        if (current instanceof DirectPermit direct) {
            return Optional.ofNullable(direct.currentPermit());
        }
        return Optional.empty();
    }

    /**
     * Returns whether the current turn carries an unpausable source permit (STREAM, PUB/SUB, or
     * Classic fanout) so relayed or fanout child jobs inherit that source category.
     */
    public static boolean isCurrentUnpausable() {
        Object current = CURRENT.get();
        if (current instanceof State state) {
            return state.permit != null && state.permit.isUnpausable();
        }
        if (current instanceof DirectPermit direct) {
            ZLinkApplicationJobQueue.Permit permit = direct.currentPermit();
            return permit != null && permit.isUnpausable();
        }
        return false;
    }

    /** Returns the root origin carried by this turn, defaulting to {@code REMOTE}. */
    public static ZLinkApplicationJobQueue.Origin currentOrigin() {
        return isCurrentUnpausable()
                ? ZLinkApplicationJobQueue.Origin.UNPAUSABLE
                : ZLinkApplicationJobQueue.Origin.REMOTE;
    }

    /**
     * Returns whether the current ingress reservation has not yet crossed a Framework queue
     * boundary. A queued handler keeps its permit in this context after handler entry, but cannot
     * transfer it to a second job.
     */
    public static boolean hasTransferableQueuedOwnership() {
        Object current = CURRENT.get();
        return current instanceof State state
                && state.ownership != null
                && state.ownership.canHandoff();
    }

    /**
     * Transfers the current receive reservation to exactly one queued job. Repeated queue captures
     * in the same ingress scope cannot duplicate a permit; fan-out must acquire one distinct permit
     * for each job.
     */
    public static QueuedOwnership transferToQueuedJob() {
        QueuedOwnership ownership = transferQueuedOwnership();
        if (ownership != null) ownership.markQueued();
        return ownership;
    }

    /** Transfers queued ownership without entering the host permit owner. */
    public static QueuedOwnership transferQueuedOwnership() {
        Object current = CURRENT.get();
        if (!(current instanceof State state) || state.ownership == null) return null;
        return state.ownership.handoff();
    }

    /** Re-enters a permit already owned by a queued Framework job. */
    public static Scope enterQueued(QueuedOwnership ownership) {
        return ownership == null ? NOOP : enter(new State(ownership.currentPermit(), ownership));
    }

    /** Test/direct-invocation bridge for a permit already marked queued. */
    public static Scope enterQueued(ZLinkApplicationJobQueue.Permit permit) {
        return permit == null ? NOOP : enter(new State(permit, new QueuedOwnership(permit)));
    }

    /**
     * Returns capacity immediately before the first application instruction. The returned permit
     * stays in this context but no longer moves to another job.
     */
    public static void beforeFirstApplicationInstruction() {
        Object current = CURRENT.get();
        if (current instanceof State state) {
            QueuedOwnership ownership = state.ownership;
            state.ownership = null;
            if (ownership != null) ownership.close();
        } else if (current instanceof DirectPermit direct) {
            direct.releasePermit();
        }
    }

    /** Captures the current permit release across an asynchronous callback boundary. */
    public static Runnable captureRelease() {
        Object current = CURRENT.get();
        if (current instanceof State state) {
            QueuedOwnership ownership = state.ownership;
            return ownership == null ? NO_RELEASE : ownership::close;
        }
        if (current instanceof DirectPermit direct) {
            return direct::releasePermit;
        }
        return NO_RELEASE;
    }

    private static Scope enter(Object next) {
        Object previous = CURRENT.get();
        CURRENT.set(next);
        return previous == null ? CLEAR : () -> CURRENT.set(previous);
    }

    /** Direct permit carrier embedded in a queued record to avoid State/QueuedOwnership objects. */
    public interface DirectPermit {
        ZLinkApplicationJobQueue.Permit currentPermit();

        void releasePermit();
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    /** One queue/executor boundary's exact ownership of a queued permit. */
    public static final class QueuedOwnership implements AutoCloseable {
        private static final VarHandle HANDED_OFF;
        private static final VarHandle RESERVATION;

        static {
            try {
                HANDED_OFF =
                        MethodHandles.lookup()
                                .findVarHandle(QueuedOwnership.class, "handedOff", boolean.class);
                RESERVATION =
                        MethodHandles.lookup()
                                .findVarHandle(QueuedOwnership.class, "reservation", Object.class);
            } catch (ReflectiveOperationException failure) {
                throw new ExceptionInInitializerError(failure);
            }
        }

        private final ZLinkApplicationJobQueue owner;
        private final boolean unpausable;
        private final long payloadBytes;
        private volatile boolean handedOff;
        // Null is durable payload ownership without a runnable reservation. A pending
        // future is the host's cancellable waiter, not an execution-gate claim.
        private volatile Object reservation;

        private QueuedOwnership(ZLinkApplicationJobQueue.Permit permit) {
            this(permit.owner(), permit, permit.isUnpausable(), permit.payloadBytes());
        }

        private QueuedOwnership(
                ZLinkApplicationJobQueue owner,
                Object reservation,
                boolean unpausable,
                long payloadBytes) {
            this.owner = owner;
            this.reservation = reservation;
            this.unpausable = unpausable;
            this.payloadBytes = payloadBytes;
        }

        private QueuedOwnership handoff() {
            return HANDED_OFF.compareAndSet(this, false, true)
                    ? new QueuedOwnership(owner, reservation, unpausable, payloadBytes)
                    : null;
        }

        private boolean canHandoff() {
            return !handedOff;
        }

        private ZLinkApplicationJobQueue.Permit currentPermit() {
            var current = reservation;
            if (current instanceof ZLinkApplicationJobQueue.Permit permit) return permit;
            if (current instanceof CompletableFuture<?> future
                    && future.isDone()
                    && !future.isCompletedExceptionally())
                return (ZLinkApplicationJobQueue.Permit) future.getNow(null);
            return null;
        }

        /** Accounts an accepted queued job on its host permit owner. */
        public void markQueued() {
            var permit = currentPermit();
            if (permit != null) permit.queued();
        }

        /** Returns the initial reservation when the owner FIFO takes durable payload ownership. */
        public boolean takeDurable() {
            Object current = reservation;
            return current instanceof ZLinkApplicationJobQueue.Permit
                    && RESERVATION.compareAndSet(this, current, Optional.of(current));
        }

        boolean hasReservation() {
            return reservation != null;
        }

        public boolean isDurable() {
            return !(reservation instanceof ZLinkApplicationJobQueue.Permit);
        }

        /** Host bookkeeping runs after the owner committed the position, outside its monitor. */
        public Object settleAdmission() {
            Object current = reservation;
            if (current instanceof Optional<?> detached) {
                if (RESERVATION.compareAndSet(this, current, null)) {
                    release(detached.orElseThrow());
                    return detached.orElseThrow();
                }
            } else markQueued();
            return null;
        }

        public boolean isRunnable() {
            Object current = reservation;
            return current instanceof ZLinkApplicationJobQueue.Permit
                    || current instanceof CompletableFuture<?> waiting && waiting.isDone();
        }

        /**
         * Registers capacity outside the serial monitor and without claiming its execution gate.
         */
        public void prepareRunnable(Runnable ready) {
            if (handedOff || reservation != null) return;
            var claim = new CompletableFuture<ZLinkApplicationJobQueue.Permit>();
            if (!RESERVATION.compareAndSet(this, null, claim)) return;
            if (handedOff) {
                releaseReservation();
                return;
            }
            ZLinkApplicationJobQueue.Origin origin =
                    unpausable
                            ? ZLinkApplicationJobQueue.Origin.UNPAUSABLE
                            : ZLinkApplicationJobQueue.Origin.LOCAL;
            ZLinkApplicationJobQueue.Permit permit;
            try {
                permit = owner.acquireImmediate(origin);
                if (payloadBytes > 0L) {
                    permit.setPayloadBytes(payloadBytes);
                }
            } catch (java.util.concurrent.CancellationException closed) {
                claim.completeExceptionally(closed);
                ready.run();
                return;
            }
            if (!claim.complete(permit)) {
                permit.close();
            }
            ready.run();
        }

        /** Observes only an already completed head acquisition outside the serial monitor. */
        public void requireRunnable() {
            if (reservation instanceof CompletableFuture<?> future) future.join();
            markQueued();
        }

        /** Detaches a head claim atomically; the caller settles it outside its serial monitor. */
        public void suspendRunnable() {
            while (true) {
                Object current = reservation;
                if (current == null || current instanceof Optional<?>) return;
                if (RESERVATION.compareAndSet(this, current, Optional.of(current))) return;
            }
        }

        private void releaseReservation() {
            release(RESERVATION.getAndSet(this, null));
        }

        private static void release(Object current) {
            if (current instanceof ZLinkApplicationJobQueue.Permit permit) permit.close();
            else if (current instanceof Optional<?> detached) release(detached.orElseThrow());
            else if (current instanceof CompletableFuture<?> waiting && !waiting.cancel(false))
                waiting.thenAccept(permit -> ((ZLinkApplicationJobQueue.Permit) permit).close());
        }

        @Override
        public void close() {
            if (HANDED_OFF.compareAndSet(this, false, true)) {
                releaseReservation();
            }
        }
    }

    /** Carries already durable payloads into their existing FIFO without an ingress reservation. */
    public static Scope enterDurable(ZLinkApplicationJobQueue owner) {
        return enterDurable(owner, false, 0L);
    }

    /**
     * Carries already durable payloads into their existing FIFO without an ingress reservation,
     * preserving root source category and payload byte size.
     */
    public static Scope enterDurable(
            ZLinkApplicationJobQueue owner, boolean unpausable, long payloadBytes) {
        return enter(
                new State(
                        null,
                        new QueuedOwnership(
                                Objects.requireNonNull(owner),
                                null,
                                unpausable,
                                Math.max(0L, payloadBytes))));
    }

    private static final class State {
        private final ZLinkApplicationJobQueue.Permit permit;
        private QueuedOwnership ownership;

        private State(ZLinkApplicationJobQueue.Permit permit, QueuedOwnership ownership) {
            this.permit = permit;
            this.ownership = ownership;
        }
    }
}
