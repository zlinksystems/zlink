package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Tracks received records and independent periodic probes on a monotonic clock. */
public final class ZLinkServiceLivenessRegistry {
    public static final Duration DEFAULT_PROBE_INTERVAL = Duration.ofSeconds(5);
    public static final Duration DEFAULT_PEER_TIMEOUT = Duration.ofSeconds(15);
    public static final long NO_DEADLINE = Long.MAX_VALUE;
    private final long probeIntervalNanos;
    private final long peerTimeoutNanos;
    private final ZLinkStateLane stateLane;
    private final Map<RoutingId, PeerState> peers = new HashMap<>();
    private long nextProbeId = 1;
    // No peer is due before this instant (monotonic nanos). Written on the lane; a later receive
    // only moves a peer's deadline later, so the value stays an early bound.
    private volatile long nextDueNanos = NO_DEADLINE;
    private volatile boolean nextDueKnown = true;
    private volatile boolean receivePaused;
    private volatile Long admissionActivityNanos;

    public ZLinkServiceLivenessRegistry() {
        this(DEFAULT_PROBE_INTERVAL, DEFAULT_PEER_TIMEOUT);
    }

    public ZLinkServiceLivenessRegistry(Duration probeInterval, Duration peerTimeout) {
        this(probeInterval, peerTimeout, new ZLinkStateLane());
    }

    public ZLinkServiceLivenessRegistry(
            Duration probeInterval, Duration peerTimeout, ZLinkStateLane stateLane) {
        this.stateLane = java.util.Objects.requireNonNull(stateLane, "stateLane");
        Objects.requireNonNull(probeInterval, "probeInterval");
        Objects.requireNonNull(peerTimeout, "peerTimeout");
        if (probeInterval.isZero()
                || probeInterval.isNegative()
                || peerTimeout.compareTo(probeInterval) <= 0) {
            throw new IllegalArgumentException(
                    "peer timeout must be larger than a positive probe interval");
        }
        probeIntervalNanos = probeInterval.toNanos();
        peerTimeoutNanos = peerTimeout.toNanos();
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.isOnLane() ? work.get() : stateLane.awaitTurn(work);
    }

    public PeerState admit(RoutingId nodeRoutingId, String connectionId, long nowNanos) {
        return inStateLane(() -> admitCore(nodeRoutingId, connectionId, nowNanos));
    }

    private PeerState admitCore(RoutingId nodeRoutingId, String connectionId, long nowNanos) {
        requireConnection(nodeRoutingId, connectionId);
        PeerState current = peers.get(nodeRoutingId);
        if (current != null && current.connectionId.equals(connectionId)) {
            return current;
        }
        PeerState admitted =
                new PeerState(connectionId, nowNanos, probeIntervalNanos, peerTimeoutNanos);
        if (receivePaused) {
            // Nothing of this peer can be read yet either.
            admitted.pause(nowNanos);
        }
        peers.put(nodeRoutingId, admitted);
        // A new peer is due for its first probe at once.
        nextDueKnown = false;
        return admitted;
    }

    public PeerState connection(RoutingId nodeRoutingId) {
        return inStateLane(() -> connectionOnLane(nodeRoutingId));
    }

    public PeerState connectionFromOwner(RoutingId nodeRoutingId) {
        return stateLane.isOnLane() ? connectionOnLane(nodeRoutingId) : connection(nodeRoutingId);
    }

    private PeerState connectionOnLane(RoutingId nodeRoutingId) {
        return peers.get(nodeRoutingId);
    }

    public boolean disconnect(RoutingId nodeRoutingId, String connectionId) {
        return inStateLane(() -> disconnectCore(nodeRoutingId, connectionId));
    }

    private boolean disconnectCore(RoutingId nodeRoutingId, String connectionId) {
        PeerState current = peers.get(nodeRoutingId);
        if (current == null || !current.connectionId.equals(connectionId)) {
            return false;
        }
        peers.remove(nodeRoutingId);
        if (peers.isEmpty()) {
            nextDueNanos = NO_DEADLINE;
            nextDueKnown = true;
        } else {
            nextDueKnown = false;
        }
        return true;
    }

    public Optional<Probe> acknowledgeProbe(
            RoutingId nodeRoutingId, String connectionId, long probeId) {
        return inStateLane(() -> acknowledgeProbeCore(nodeRoutingId, connectionId, probeId));
    }

    private Optional<Probe> acknowledgeProbeCore(
            RoutingId nodeRoutingId, String connectionId, long probeId) {
        PeerState state = peers.get(nodeRoutingId);
        if (state == null || !state.connectionId.equals(connectionId) || probeId == 0) {
            return Optional.empty();
        }
        return Optional.of(new Probe(nodeRoutingId, connectionId, probeId));
    }

    /**
     * Replaces the outstanding probe with one that answers {@code confirmation} (Location runtime
     * §5.1 rule 4). An ACK of the previous probe then no longer counts.
     */
    public Optional<Probe> renewProbe(
            RoutingId nodeRoutingId, String connectionId, long confirmation, long nowNanos) {
        return inStateLane(
                () -> {
                    PeerState state = peers.get(nodeRoutingId);
                    if (state == null || !state.connectionId.equals(connectionId))
                        return Optional.<Probe>empty();
                    long probeId = allocateProbeId();
                    state.renewProbe(probeId, confirmation, nowNanos);
                    return Optional.of(new Probe(nodeRoutingId, connectionId, probeId));
                });
    }

    /** The confirmation that the outstanding probe {@code probeId} answers, or 0. */
    public long confirmationOf(RoutingId nodeRoutingId, String connectionId, long probeId) {
        return inStateLane(
                () -> {
                    PeerState state = peers.get(nodeRoutingId);
                    return state == null
                                    || !state.connectionId.equals(connectionId)
                                    || probeId == 0
                                    || state.outstandingProbe != probeId
                            ? 0L
                            : state.confirmation;
                });
    }

    public boolean acknowledge(
            RoutingId nodeRoutingId, String connectionId, long probeId, long nowNanos) {
        return inStateLane(() -> acknowledgeCore(nodeRoutingId, connectionId, probeId, nowNanos));
    }

    private boolean acknowledgeCore(
            RoutingId nodeRoutingId, String connectionId, long probeId, long nowNanos) {
        PeerState state = peers.get(nodeRoutingId);
        if (state == null || !state.connectionId.equals(connectionId)) return false;
        return state.acknowledge(probeId, nowNanos);
    }

    /**
     * Probes and timeouts due at {@code nowNanos}. Spec 08 §4.2: a rotation with nothing due does
     * no liveness work; only a due rotation enters the lane and visits the peers.
     */
    public Tick tick(long nowNanos) {
        if (nextDueKnown && (nextDueNanos == NO_DEADLINE || nowNanos - nextDueNanos < 0)) {
            return Tick.NONE;
        }
        return inStateLane(() -> tickCore(nowNanos));
    }

    private Tick tickCore(long nowNanos) {
        List<Probe> probes = null;
        List<RoutingId> timedOut = null;
        long nextDue = NO_DEADLINE;
        for (Map.Entry<RoutingId, PeerState> entry : peers.entrySet()) {
            PeerState state = entry.getValue();
            if (state.isExpired(nowNanos)) {
                if (timedOut == null) timedOut = new ArrayList<>();
                timedOut.add(entry.getKey());
                continue;
            }
            long probeId = state.tryGetProbe(nowNanos, this::allocateProbeId);
            if (probeId != 0) {
                if (probes == null) probes = new ArrayList<>();
                probes.add(new Probe(entry.getKey(), state.connectionId, probeId));
            }
            nextDue = earlier(nextDue, state.nextDueNanos());
        }
        if (timedOut != null) timedOut.forEach(peers::remove);
        nextDueNanos = nextDue;
        nextDueKnown = true;
        return probes == null && timedOut == null
                ? Tick.NONE
                : new Tick(
                        probes == null ? List.of() : List.copyOf(probes),
                        timedOut == null ? List.of() : List.copyOf(timedOut));
    }

    public boolean isReceivePaused() {
        return receivePaused;
    }

    /**
     * Spec 05 §3: every peer shares the ROUTER this host stopped reading for a permit, so every
     * receive deadline pauses. A peer that is already paused keeps its remaining time.
     */
    public void pauseAll(long nowNanos) {
        inStateLane(() -> pauseAllCore(nowNanos));
    }

    private Void pauseAllCore(long nowNanos) {
        receivePaused = true;
        long nextDue = NO_DEADLINE;
        for (PeerState state : peers.values()) {
            state.pause(nowNanos);
            nextDue = earlier(nextDue, state.nextDueNanos());
        }
        nextDueNanos = nextDue;
        nextDueKnown = true;
        return null;
    }

    /**
     * Spec 05 §3: the ROUTER was read until empty, so every peer has had its turn. A peer that is
     * still paused had no record there and continues with its remaining time.
     */
    public void resumeAllEmpty(long nowNanos) {
        if (!receivePaused) {
            return;
        }
        inStateLane(() -> resumeAllEmptyCore(nowNanos));
    }

    private Void resumeAllEmptyCore(long nowNanos) {
        receivePaused = false;
        long nextDue = NO_DEADLINE;
        for (PeerState state : peers.values()) {
            state.resumeEmpty(nowNanos);
            nextDue = earlier(nextDue, state.nextDueNanos());
        }
        nextDueNanos = nextDue;
        nextDueKnown = true;
        return null;
    }

    /** MeshNode §7.1: admission reuses the liveness management deadline. */
    public void setAdmissionPending(boolean pending, long nowNanos) {
        if (pending == (admissionActivityNanos != null)) return;
        inStateLane(
                () -> {
                    if (!pending) admissionActivityNanos = null;
                    else if (admissionActivityNanos == null) admissionActivityNanos = nowNanos;
                    return null;
                });
    }

    /** Makes the next management turn due at once: a newly selected route waits for its HELLO. */
    public void routesChanged() {
        inStateLane(
                () -> {
                    nextDueKnown = false;
                    return null;
                });
    }

    public boolean tickAdmission(long nowNanos) {
        Long activity = admissionActivityNanos;
        if (activity == null || nowNanos - activity < probeIntervalNanos) return false;
        return inStateLane(
                () -> {
                    Long current = admissionActivityNanos;
                    if (current == null || nowNanos - current < probeIntervalNanos) return false;
                    admissionActivityNanos = nowNanos;
                    return true;
                });
    }

    public long nextDeadlineNanos(long nowNanos) {
        long due = nextDueKnown ? nextDueNanos : nowNanos;
        Long activity = admissionActivityNanos;
        return activity == null ? due : earlier(due, addExact(activity, probeIntervalNanos));
    }

    private static long earlier(long first, long second) {
        if (first == NO_DEADLINE) return second;
        if (second == NO_DEADLINE) return first;
        return second - first < 0 ? second : first;
    }

    public int size() {
        return inStateLane(this::sizeCore);
    }

    private int sizeCore() {
        return peers.size();
    }

    private long allocateProbeId() {
        if (nextProbeId <= 0) {
            throw new IllegalStateException("liveness probe id is exhausted");
        }
        return nextProbeId++;
    }

    private static void requireConnection(RoutingId nodeRoutingId, String connectionId) {
        Objects.requireNonNull(nodeRoutingId, "nodeRoutingId");
        if (connectionId == null || connectionId.isBlank()) {
            throw new IllegalArgumentException("connectionId is required");
        }
    }

    private static long addExact(long left, long right) {
        return Math.addExact(left, right);
    }

    public record Probe(RoutingId nodeRoutingId, String connectionId, long probeId) {}

    public record Tick(List<Probe> probes, List<RoutingId> timedOutNodes) {
        static final Tick NONE = new Tick(List.of(), List.of());
    }

    public static final class PeerState implements Runnable {
        private static final long NOT_PAUSED = Long.MIN_VALUE;
        private final String connectionId;
        private final AtomicLong deadlineNanos;
        private final long probeIntervalNanos;
        private final long peerTimeoutNanos;
        // The receive deadline's remaining time while this host does not read the
        // peer's Application lane. The receive owner pauses and resumes; a reply thread only
        // extends a live pause.
        private final AtomicLong pausedRemainingNanos = new AtomicLong(NOT_PAUSED);
        private long nextProbeNanos;
        private long outstandingProbe;
        // The confirmation the outstanding probe answers; 0 for a periodic probe.
        private long confirmation;

        public PeerState(String connectionId, long admittedNanos) {
            this(
                    connectionId,
                    admittedNanos,
                    DEFAULT_PROBE_INTERVAL.toNanos(),
                    DEFAULT_PEER_TIMEOUT.toNanos());
        }

        private PeerState(
                String connectionId,
                long admittedNanos,
                long probeIntervalNanos,
                long peerTimeoutNanos) {
            this.connectionId = connectionId;
            this.probeIntervalNanos = probeIntervalNanos;
            this.peerTimeoutNanos = peerTimeoutNanos;
            this.deadlineNanos = new AtomicLong(addExact(admittedNanos, peerTimeoutNanos));
            this.nextProbeNanos = admittedNanos;
        }

        /** A record from the Application lane. It is this peer's read turn, so it ends a pause. */
        public void recordReceived(long nowNanos) {
            extendDeadline(nowNanos, peerTimeoutNanos);
            if (isReceivePaused()) {
                pausedRemainingNanos.set(NOT_PAUSED);
            }
        }

        /**
         * A reply from the Completion lane, which is read without a permit. It renews the deadline,
         * but the Application lane is still unread, so a pause goes on with the full time left.
         */
        void recordReply(long nowNanos) {
            extendDeadline(nowNanos, peerTimeoutNanos);
            long remaining = pausedRemainingNanos.get();
            if (remaining != NOT_PAUSED) {
                // A lost exchange means the pause ended; the deadline above already counts.
                pausedRemainingNanos.compareAndSet(remaining, peerTimeoutNanos);
            }
        }

        private void extendDeadline(long nowNanos, long durationNanos) {
            deadlineNanos.accumulateAndGet(addExact(nowNanos, durationNanos), Math::max);
        }

        private void pause(long nowNanos) {
            if (isReceivePaused()) {
                return;
            }
            long remaining = deadlineNanos.get() - nowNanos;
            while (remaining > 0) {
                pausedRemainingNanos.set(remaining);
                // A reply that did not see the pause yet has moved the deadline by now.
                long latest = deadlineNanos.get() - nowNanos;
                if (latest == remaining) return;
                remaining = latest;
            }
        }

        private void resumeEmpty(long nowNanos) {
            long remaining = pausedRemainingNanos.getAndSet(NOT_PAUSED);
            if (remaining != NOT_PAUSED) {
                extendDeadline(nowNanos, remaining);
            }
        }

        boolean isReceivePaused() {
            return pausedRemainingNanos.get() != NOT_PAUSED;
        }

        @Override
        public void run() {
            recordReply(System.nanoTime());
        }

        public boolean isExpired(long nowNanos) {
            return !isReceivePaused() && nowNanos >= deadlineNanos.get();
        }

        long nextDueNanos() {
            if (isReceivePaused()) {
                return nextProbeNanos;
            }
            long deadline = deadlineNanos.get();
            return nextProbeNanos - deadline < 0 ? nextProbeNanos : deadline;
        }

        public long tryGetProbe(long nowNanos, LongSupplier allocateProbeId) {
            if (nowNanos < nextProbeNanos) return 0;
            if (outstandingProbe == 0) outstandingProbe = allocateProbeId.getAsLong();
            nextProbeNanos = addExact(nowNanos, probeIntervalNanos);
            return outstandingProbe;
        }

        private void renewProbe(long probeId, long confirmation, long nowNanos) {
            outstandingProbe = probeId;
            this.confirmation = confirmation;
            nextProbeNanos = addExact(nowNanos, probeIntervalNanos);
        }

        public boolean acknowledge(long probeId, long nowNanos) {
            recordReceived(nowNanos);
            if (probeId == 0 || outstandingProbe != probeId) return false;
            outstandingProbe = 0;
            confirmation = 0;
            return true;
        }
    }
}
