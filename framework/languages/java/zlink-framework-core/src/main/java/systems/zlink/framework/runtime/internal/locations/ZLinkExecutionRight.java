/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.ZLinkElapsedTime.Point;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Decides whether this host may run its objects (Location runtime §5.1). No other class decides it.
 *
 * <p>The class knows no Store, socket, thread or timer. It takes events as method calls and returns
 * the decision as a value. One lock guards all state, and only calculations run inside it.
 *
 * <p>Discarding is not a state but an increase of {@link Decision#term()}. An object keeps the term
 * it was created in; a different current term means the object is discarded. One write therefore
 * discards every object, and opening again never revives an old one.
 */
public final class ZLinkExecutionRight {
    /** Rule 2: a renewal started later than this does not postpone the known expiry. */
    static final Duration UNRESOLVED_RENEWAL_WINDOW = Duration.ofSeconds(10);

    /** Rule 3: how long a host that closed alone waits before it discards. */
    static final Duration ALONE_DISCARD_DELAY = Duration.ofSeconds(15);

    /** Rule 4: how long the confirmation after a stall may keep the host closed. */
    static final Duration STALL_CONFIRMATION_LIMIT = Duration.ofSeconds(15);

    public enum State {
        OPEN,
        CLOSED
    }

    public enum Admission {
        ALLOWED,
        PAUSED,
        DISCARDED
    }

    public enum WaitResult {
        OPEN,
        DISCARDED,
        STOPPED
    }

    /**
     * @param validUntil the earliest time at which the clock alone can change the decision, or
     *     {@code null} if it cannot
     */
    public record Decision(State state, long term, Point validUntil) {}

    /** One claim or renewal request. */
    public record Attempt(long number, Point startedAt) {}

    /** A Store time together with the Store it came from. */
    public record StoreNews(ZLinkStoreId storeId, Instant storeNow) {
        public StoreNews {
            Objects.requireNonNull(storeId, "storeId");
            Objects.requireNonNull(storeNow, "storeNow");
        }

        private StoreNews latest(StoreNews other) {
            return other != null
                            && other.storeId.equals(storeId)
                            && other.storeNow.isAfter(storeNow)
                    ? other
                    : this;
        }
    }

    /** One RouteMesh connection. A reconnected peer has another connection ID. */
    public record PeerConnection(RoutingId node, String connectionId) {
        public PeerConnection {
            Objects.requireNonNull(node, "node");
            Objects.requireNonNull(connectionId, "connectionId");
        }
    }

    /**
     * What rule 4 still needs from the caller.
     *
     * @param number goes out with each probe and comes back with its acknowledgment, so an
     *     acknowledgment of a probe sent before the stall does not count
     * @param renewalNeeded no renewal has started since the stall
     * @param unanswered the connections that need a probe with a new ID
     */
    public record Confirmation(
            long number, boolean renewalNeeded, List<PeerConnection> unanswered) {}

    /** The confirmation number of a probe that no stall asked for. */
    public static final long NO_CONFIRMATION = 0;

    private final ZLinkElapsedTime clock;
    private final Duration stallLimit;
    private final Duration renewTimeout;
    private final Duration isolationTimeout;
    private final boolean hostsObjects;
    private final Runnable listener;

    private final Object lock = new Object();
    private final Set<Waiter> waiters = new LinkedHashSet<>();
    private boolean waitersStopped;
    private volatile Decision decision = new Decision(State.CLOSED, 0, null);
    // Only a closed -> open transition settles held requests. Lease renewals do not.
    private volatile Instant lastReopenedAt = Instant.MIN;
    private volatile Long lastReopenedNanos;

    public Long lastReopenedNanos() {
        return lastReopenedNanos;
    }

    public Instant lastReopenedAt() {
        return lastReopenedAt;
    }

    private volatile Instant confirmedStoreTime;
    private volatile StoreNews directNews;

    // Everything below is guarded by the lock.
    private long term;
    private ZLinkStoreId storeId;
    private Lease lease;
    private long attempts;
    private long lastAnsweredAttempt;
    private Point lastAttemptAt;
    private boolean otherObjectHosts = true;
    // The largest time that each ready connection has given for each Store. A peer that moved on to
    // another Store stays a companion here until its connection closes (§5.1).
    private final Map<PeerConnection, Map<ZLinkStoreId, Instant>> readyPeers =
            new LinkedHashMap<>();
    private Point aloneSince;
    private boolean aloneDiscarded;
    private long confirmations = NO_CONFIRMATION;
    private Stall stall;

    /**
     * @param hostsObjects whether this host can create objects; rule 3 applies to no other host
     * @param listener runs outside the lock after the decision or the confirmation changed. It
     *     carries no value: read the current one. It runs on the thread of the event or the check.
     */
    public ZLinkExecutionRight(
            ZLinkElapsedTime clock,
            Duration renewInterval,
            Duration renewTimeout,
            Duration isolationTimeout,
            boolean hostsObjects,
            Runnable listener) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.renewTimeout = Objects.requireNonNull(renewTimeout, "renewTimeout");
        this.stallLimit = renewInterval.plus(renewTimeout);
        this.isolationTimeout = Objects.requireNonNull(isolationTimeout, "isolationTimeout");
        this.hostsObjects = hostsObjects;
        this.listener = Objects.requireNonNull(listener, "listener");
    }

    int pendingAdmissions() {
        synchronized (lock) {
            return waiters.size();
        }
    }

    void underLock(Runnable work) {
        synchronized (lock) {
            work.run();
        }
    }

    /** Asked before each new turn of an object that was created in {@code createdIn}. */
    public Admission check(long createdIn) {
        Decision current = decision;
        if (current.term == createdIn
                && current.validUntil != null
                && clock.hasReached(current.validUntil)) current = decision();
        if (current.term != createdIn) return Admission.DISCARDED;
        return current.state == State.OPEN ? Admission.ALLOWED : Admission.PAUSED;
    }

    /** Waits for the same owner term to open, or for its creation deadline or host stop. */
    public CompletableFuture<WaitResult> waitForOpen(long createdIn, long deadlineUnixMs) {
        // Refresh outside the monitor: the listener can enter the host's state lane.
        decision();
        Waiter waiter;
        synchronized (lock) {
            if (waitersStopped) return CompletableFuture.completedFuture(WaitResult.STOPPED);
            if (decision.term != createdIn)
                return CompletableFuture.completedFuture(WaitResult.DISCARDED);
            if (decision.state == State.OPEN)
                return CompletableFuture.completedFuture(WaitResult.OPEN);
            waiter = new Waiter(createdIn, new CompletableFuture<>());
            waiters.add(waiter);
        }
        var result = waiter.result();
        result.whenComplete((ignored, failure) -> removeWaiter(waiter));
        if (check(createdIn) == Admission.PAUSED) {
            armDeadline(waiter, deadlineUnixMs);
        } else {
            ZLinkExecutionSubmission.infrastructureExecutor()
                    .execute(() -> advanceWaiter(waiter, deadlineUnixMs));
        }
        return result;
    }

    public void startWaiters() {
        synchronized (lock) {
            waitersStopped = false;
        }
    }

    public void stopWaiters() {
        Waiter[] stopped;
        synchronized (lock) {
            waitersStopped = true;
            stopped = waiters.toArray(Waiter[]::new);
            waiters.clear();
        }
        for (var waiter : stopped) {
            ZLinkExecutionSubmission.infrastructureExecutor()
                    .execute(() -> waiter.result().complete(WaitResult.STOPPED));
        }
    }

    private void signalWaiters() {
        Waiter[] signaled;
        synchronized (lock) {
            signaled = waiters.toArray(Waiter[]::new);
        }
        for (var waiter : signaled) {
            ZLinkExecutionSubmission.infrastructureExecutor()
                    .execute(() -> advanceWaiter(waiter, Long.MAX_VALUE));
        }
    }

    /** A signal borrows the waiter. Only the side that removes it owns completion. */
    private void advanceWaiter(Waiter waiter, long deadlineUnixMs) {
        if (waiter.result().isDone()) return;
        decision();
        WaitResult result;
        synchronized (lock) {
            if (waitersStopped || !waiters.contains(waiter)) return;
            if (decision.term != waiter.term()) result = WaitResult.DISCARDED;
            else if (decision.state == State.OPEN) result = WaitResult.OPEN;
            else result = null;
            if (result != null) waiters.remove(waiter);
        }
        if (result == null) armDeadline(waiter, deadlineUnixMs);
        else waiter.result().complete(result);
    }

    /** Only the initial check arms the deadline, including when a queued open pauses again. */
    private void armDeadline(Waiter waiter, long deadlineUnixMs) {
        if (deadlineUnixMs == Long.MAX_VALUE || waiter.result().isDone()) return;
        Runnable expire =
                () -> {
                    if (removeWaiter(waiter)) {
                        waiter.result()
                                .completeExceptionally(ZLinkObjectCreationDeadline.exceeded(null));
                    }
                };
        if (deadlineUnixMs <= System.currentTimeMillis()) expire.run();
        else
            ZLinkExecutionSubmission.scheduleAt(
                    Instant.ofEpochMilli(deadlineUnixMs), waiter.result(), expire);
    }

    private boolean removeWaiter(Waiter waiter) {
        synchronized (lock) {
            return waiters.remove(waiter);
        }
    }

    /** The decision now, judged again if its {@link Decision#validUntil} has passed. */
    public Decision decision() {
        Decision current = decision;
        if (current.validUntil == null || !clock.hasReached(current.validUntil)) return current;
        apply(now -> {});
        return decision;
    }

    /** True while {@code token} is this host's lease and is not known to have expired. */
    public boolean holdsLease(ZLinkLocationOwnerToken token) {
        decision();
        synchronized (lock) {
            return hasLiveLease() && holds(token);
        }
    }

    /** True once the Store holds the descriptor that records this live lease. */
    public boolean isDescriptorPublished(ZLinkLocationOwnerToken token) {
        decision();
        synchronized (lock) {
            return hasLiveLease() && holds(token) && lease.published;
        }
    }

    /**
     * The rest of the lease as counted from the start of its last successful renewal, for callers
     * that must finish within it. It decides nothing here: only a Store time ends a lease.
     */
    public Optional<Duration> leaseTimeLeft(ZLinkLocationOwnerToken token) {
        decision();
        synchronized (lock) {
            if (!hasLiveLease() || !holds(token)) return Optional.empty();
            Duration left = lease.length.minus(lease.renewedFrom.until(clock.now()));
            return Optional.of(left.isNegative() ? Duration.ZERO : left);
        }
    }

    /** Present while rule 4 keeps the host closed. */
    public Optional<Confirmation> confirmation() {
        decision();
        synchronized (lock) {
            return stall == null
                    ? Optional.empty()
                    : Optional.of(
                            new Confirmation(
                                    stall.number,
                                    !stall.renewalStarted(),
                                    List.copyOf(stall.unanswered)));
        }
    }

    /** The largest time this host received from the Store itself: the content of its ACKs. */
    public Optional<StoreNews> directNews() {
        return Optional.ofNullable(directNews);
    }

    /** True once the confirmed Store time has reached {@code storeTime}. */
    public boolean hasStoreTimeReached(Instant storeTime) {
        Instant confirmed = confirmedStoreTime;
        return confirmed != null && !confirmed.isBefore(storeTime);
    }

    /** This host read or created the Store ID it now remembers. */
    public void storeIdentified(ZLinkStoreId identified) {
        Objects.requireNonNull(identified, "identified");
        apply(
                now -> {
                    if (storeId != null && !storeId.equals(identified)) forgetStore();
                    storeId = identified;
                    for (var heard : readyPeers.values())
                        if (heard.get(identified) instanceof Instant storeNow)
                            confirmStoreTime(new StoreNews(identified, storeNow));
                });
    }

    /** The Store was replaced or went back. Every value read from it is dropped. */
    public void storeReplaced() {
        apply(now -> forgetStore());
    }

    /**
     * The Store with {@code expectedStoreId} was replaced or went back. Ignores a late report once
     * this host has already identified a newer Store.
     */
    public void storeReplaced(ZLinkStoreId expectedStoreId) {
        Objects.requireNonNull(expectedStoreId, "expectedStoreId");
        apply(
                now -> {
                    if (expectedStoreId.equals(storeId)) forgetStore();
                });
    }

    /** A response of the Store itself, other than the results below. */
    public void storeAnswered(StoreNews answer) {
        Objects.requireNonNull(answer, "answer");
        apply(now -> receiveDirect(answer));
    }

    /**
     * Starts a claim or a renewal. The stall check of rule 4 comes first, because the new start
     * time replaces the one that shows the stall.
     */
    public Attempt startAttempt() {
        var started = new Attempt[1];
        apply(
                now -> {
                    lastAttemptAt = now;
                    started[0] = new Attempt(++attempts, now);
                    if (stall != null && !stall.renewalStarted()) stall.renewal = attempts;
                    if (lease != null) lease.postponeExpiry(now);
                });
        return started[0];
    }

    /** The Store granted the lease. It stays closed until its descriptor is published. */
    public void leaseClaimed(
            Attempt attempt, ZLinkLocationOwnerToken token, Instant expiresAt, Instant storeNow) {
        leaseClaimed(attempt, token, expiresAt, storeNow, Duration.ZERO);
    }

    /**
     * @param age how long before {@code storeNow} the Store wrote this lease. An exact read can
     *     find the lease of an earlier claim (Location runtime §10), and rule 3 counts from the
     *     time that lease was written.
     */
    public void leaseClaimed(
            Attempt attempt,
            ZLinkLocationOwnerToken token,
            Instant expiresAt,
            Instant storeNow,
            Duration age) {
        Objects.requireNonNull(age, "age");
        apply(
                now -> {
                    endAttempt(attempt);
                    if (isOutdated(attempt)) return;
                    if (lease == null || !lease.token.equals(token)) {
                        loseLease();
                        lease = new Lease(token);
                    }
                    renewLease(attempt, expiresAt, storeNow, age);
                });
    }

    /** The Store renewed this lease. */
    public void leaseRenewed(
            Attempt attempt, ZLinkLocationOwnerToken token, Instant expiresAt, Instant storeNow) {
        apply(
                now -> {
                    endAttempt(attempt);
                    if (!isOutdated(attempt) && holds(token))
                        renewLease(attempt, expiresAt, storeNow, Duration.ZERO);
                });
    }

    /** The attempt ended without an answer that settles the lease. */
    public void attemptUnresolved(Attempt attempt) {
        apply(now -> endAttempt(attempt));
    }

    /** The Store refused the renewal: this host no longer holds the lease. */
    public void renewalRefused(Attempt attempt, ZLinkLocationOwnerToken token) {
        apply(
                now -> {
                    endAttempt(attempt);
                    lastAnsweredAttempt = Math.max(lastAnsweredAttempt, attempt.number);
                    if (holds(token)) loseLease();
                });
    }

    /** An exact read showed that the lease is missing or has another token. */
    public void leaseLost(ZLinkLocationOwnerToken token) {
        apply(
                now -> {
                    if (holds(token)) loseLease();
                });
    }

    /** The Store holds the descriptor that records this lease. */
    public void descriptorPublished(ZLinkLocationOwnerToken token) {
        apply(
                now -> {
                    if (holds(token)) lease.published = true;
                });
    }

    /**
     * A complete MeshNode descriptor list was read.
     *
     * @param present whether it names another host that can create objects
     */
    public void otherObjectHostsListed(boolean present) {
        apply(now -> otherObjectHosts = present);
    }

    public void peerReady(PeerConnection connection) {
        apply(now -> readyPeers.putIfAbsent(connection, new HashMap<>()));
    }

    public void peerClosed(PeerConnection connection) {
        apply(
                now -> {
                    readyPeers.remove(connection);
                    if (stall != null) stall.unanswered.remove(connection);
                });
    }

    /**
     * A peer acknowledged a probe. Its news and the acknowledgment are one event, so the host
     * cannot open between them.
     *
     * @param confirmation the number stored with the acknowledged probe, or {@link
     *     #NO_CONFIRMATION}
     * @param news what the ACK carried, or {@code null} if it carried nothing
     */
    public void probeAcknowledged(PeerConnection connection, long confirmation, StoreNews news) {
        apply(
                now -> {
                    if (news != null) {
                        // A time that has passed stays passed, even if the connection has closed.
                        confirmStoreTime(news);
                        var heard = readyPeers.get(connection);
                        if (heard != null)
                            heard.merge(
                                    news.storeId,
                                    news.storeNow,
                                    (known, told) -> told.isAfter(known) ? told : known);
                    }
                    if (stall != null && stall.number == confirmation)
                        stall.unanswered.remove(connection);
                });
    }

    /**
     * Judges the time that has already passed, applies the event, and judges again. An event thus
     * cannot hide a deadline that passed before it.
     */
    private void apply(Consumer<Point> event) {
        boolean changed;
        synchronized (lock) {
            long confirmationBefore = confirmationNumber();
            Point now = clock.now();
            judge(now);
            event.accept(now);
            judge(now);
            Decision before = decision;
            var after = new Decision(isClosed() ? State.CLOSED : State.OPEN, term, nextDeadline());
            if (before.state == State.CLOSED && after.state == State.OPEN) {
                lastReopenedAt = Instant.ofEpochMilli(now.wallMillis());
                lastReopenedNanos = now.monotonicNanos();
            }
            decision = after;
            changed =
                    after.state != before.state
                            || after.term != before.term
                            || confirmationNumber() != confirmationBefore
                            || (after.validUntil != null
                                    && after.validUntil.isBefore(before.validUntil));
        }
        if (changed) {
            signalWaiters();
            listener.run();
        }
    }

    private record Waiter(long term, CompletableFuture<WaitResult> result) {}

    /** Rule 1 acts on its events. The rules here depend on the Store time and the clock. */
    private void judge(Point now) {
        judgeExpiry();
        judgeAlone(now);
        judgeStall(now);
    }

    private void judgeExpiry() {
        if (lease == null || lease.expired || !hasStoreTimeReached(lease.knownExpiry(renewTimeout)))
            return;
        lease.expired = true;
        term++;
    }

    private void judgeAlone(Point now) {
        if (!isAlone()) {
            aloneSince = null;
        } else if (aloneSince == null) {
            if (lease.renewedFrom.until(now).compareTo(isolationTimeout) < 0) return;
            aloneSince = now;
            aloneDiscarded = false;
        } else if (!aloneDiscarded && aloneSince.until(now).compareTo(ALONE_DISCARD_DELAY) >= 0) {
            aloneDiscarded = true;
            term++;
        }
    }

    private void judgeStall(Point now) {
        if (stall != null
                && (stall.isConfirmed()
                        || stall.closedAt.until(now).compareTo(STALL_CONFIRMATION_LIMIT) >= 0))
            stall = null;
        if (lastAttemptAt == null || stallReference().until(now).compareTo(stallLimit) <= 0) return;
        // A second stall during the confirmation needs new answers but keeps the first close time.
        stall = new Stall(++confirmations, stall == null ? now : stall.closedAt, now, companions());
    }

    /** A stall that is already being confirmed counts again only from the time it was noticed. */
    private Point stallReference() {
        return stall == null || stall.renewalStarted() ? lastAttemptAt : stall.noticedAt;
    }

    private boolean isAlone() {
        return hostsObjects
                && otherObjectHosts
                && hasLiveLease()
                && readyPeers.values().stream().noneMatch(heard -> heard.containsKey(storeId));
    }

    /** Ready peers whose current connection has given news of the Store this host uses. */
    private Set<PeerConnection> companions() {
        var companions = new LinkedHashSet<PeerConnection>();
        readyPeers.forEach(
                (connection, heard) -> {
                    if (heard.containsKey(storeId)) companions.add(connection);
                });
        return companions;
    }

    private boolean isFromThisStore(StoreNews news) {
        return news.storeId.equals(storeId);
    }

    private boolean isClosed() {
        return stall != null || aloneSince != null || !hasLiveLease() || !lease.published;
    }

    private Point nextDeadline() {
        Point next = null;
        if (stall != null) next = stall.closedAt.plus(STALL_CONFIRMATION_LIMIT);
        if (lastAttemptAt != null)
            next = Point.earliest(next, stallReference().plus(stallLimit.plusNanos(1)));
        if (isAlone() && (aloneSince == null || !aloneDiscarded))
            next =
                    Point.earliest(
                            next,
                            aloneSince == null
                                    ? lease.renewedFrom.plus(isolationTimeout)
                                    : aloneSince.plus(ALONE_DISCARD_DELAY));
        return next;
    }

    private long confirmationNumber() {
        return stall == null ? NO_CONFIRMATION : stall.number;
    }

    private boolean hasLiveLease() {
        return lease != null && !lease.expired;
    }

    private boolean holds(ZLinkLocationOwnerToken token) {
        return lease != null && lease.token.equals(token);
    }

    /** A newer attempt was answered, or the Store was replaced after this one started. */
    private boolean isOutdated(Attempt attempt) {
        return attempt.number <= lastAnsweredAttempt;
    }

    /** True while no newer attempt has started and the Store has not been replaced since. */
    public boolean isCurrentAttempt(Attempt attempt) {
        synchronized (lock) {
            return attempt.number == attempts && !isOutdated(attempt);
        }
    }

    /** The number of the latest claim or renewal attempt that started (0 before the first). */
    public long startedAttempt() {
        synchronized (lock) {
            return attempts;
        }
    }

    private void renewLease(Attempt attempt, Instant expiresAt, Instant storeNow, Duration age) {
        if (storeId != null) receiveDirect(new StoreNews(storeId, storeNow));
        lastAnsweredAttempt = attempt.number;
        lease.renewedFrom = attempt.startedAt.plus(age.negated());
        lease.expiresAt = expiresAt;
        lease.length = Duration.between(storeNow, expiresAt).plus(age);
        lease.expired = false;
        lease.unresolvedFrom = null;
        if (attempt.number < attempts) lease.postponeExpiry(lastAttemptAt);
        aloneSince = null;
    }

    private void endAttempt(Attempt attempt) {
        if (stall != null && stall.renewalStarted() && attempt.number >= stall.renewal)
            stall.renewalEnded = true;
    }

    /** An expired lease has already discarded its objects. */
    private void loseLease() {
        if (hasLiveLease()) term++;
        lease = null;
    }

    private void forgetStore() {
        term++;
        lease = null;
        // A Store that went back keeps its ID, so its old times must not count again.
        for (var heard : readyPeers.values()) heard.remove(storeId);
        storeId = null;
        directNews = null;
        confirmedStoreTime = null;
        otherObjectHosts = true;
        lastAnsweredAttempt = attempts;
    }

    private void receiveDirect(StoreNews answer) {
        if (!isFromThisStore(answer)) return;
        directNews = answer.latest(directNews);
        confirmStoreTime(answer);
    }

    private void confirmStoreTime(StoreNews news) {
        if (isFromThisStore(news) && !hasStoreTimeReached(news.storeNow))
            confirmedStoreTime = news.storeNow;
    }

    private static final class Lease {
        private final ZLinkLocationOwnerToken token;
        private Point renewedFrom;
        private Instant expiresAt;
        private Duration length;
        private Point unresolvedFrom;
        private boolean expired;
        private boolean published;

        private Lease(ZLinkLocationOwnerToken token) {
            this.token = Objects.requireNonNull(token, "token");
        }

        private void postponeExpiry(Point attemptAt) {
            if (renewedFrom.until(attemptAt).compareTo(UNRESOLVED_RENEWAL_WINDOW) <= 0)
                unresolvedFrom = attemptAt;
        }

        private Instant knownExpiry(Duration renewTimeout) {
            return unresolvedFrom == null
                    ? expiresAt
                    : expiresAt.plus(renewedFrom.until(unresolvedFrom)).plus(renewTimeout);
        }
    }

    private static final class Stall {
        private final long number;
        private final Point closedAt;
        private final Point noticedAt;
        private final Set<PeerConnection> unanswered;
        private long renewal;
        private boolean renewalEnded;

        private Stall(
                long number, Point closedAt, Point noticedAt, Set<PeerConnection> unanswered) {
            this.number = number;
            this.closedAt = closedAt;
            this.noticedAt = noticedAt;
            this.unanswered = unanswered;
        }

        private boolean renewalStarted() {
            return renewal != 0;
        }

        private boolean isConfirmed() {
            return renewalEnded && unanswered.isEmpty();
        }
    }
}
