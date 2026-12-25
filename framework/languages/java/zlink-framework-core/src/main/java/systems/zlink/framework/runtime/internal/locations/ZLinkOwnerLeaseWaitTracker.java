package systems.zlink.framework.runtime.internal.locations;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * The release wait of Location runtime §6.1. An owner that is still running learns that its lease
 * ended from Store time or, alone, from its own clock. So the wait ends only after both the Store
 * time and the monotonic clock of this process advanced by it.
 */
public final class ZLinkOwnerLeaseWaitTracker {
    private final LongSupplier monotonicNanos;
    private final Duration releaseWait;
    private final Map<ZLinkLocationOwnerToken, Observation> invalidSince = new HashMap<>();

    public ZLinkOwnerLeaseWaitTracker(LongSupplier monotonicNanos, Duration releaseWait) {
        this.monotonicNanos = Objects.requireNonNull(monotonicNanos, "monotonicNanos");
        this.releaseWait = Objects.requireNonNull(releaseWait, "releaseWait");
        if (releaseWait.isNegative())
            throw new IllegalArgumentException("releaseWait must be nonnegative");
    }

    /**
     * The caller read at {@code storeNow} that this owner token is invalid. An invalid token never
     * becomes valid again, so every record that names it shares its first observation.
     */
    public synchronized boolean shouldWait(ZLinkLocationOwnerToken owner, Instant storeNow) {
        Objects.requireNonNull(owner, "owner");
        var first = invalidSince.computeIfAbsent(owner, ignored -> observe(storeNow));
        return !passed(first, Duration.ZERO, storeNow);
    }

    /** Observations of one Store say nothing about the leases of another. */
    public synchronized void storeChanged() {
        invalidSince.clear();
    }

    /** Pairs the Store time of a response with the time this process received it. */
    Observation observe(Instant storeNow) {
        return new Observation(
                monotonicNanos.getAsLong(), Objects.requireNonNull(storeNow, "storeNow"));
    }

    /** Whether both clocks advanced by {@code before} and then the release wait. */
    boolean passed(Observation since, Duration before, Instant storeNow) {
        var wait = releaseWait.plus(before);
        return !storeNow.isBefore(since.storeNow().plus(wait))
                && Duration.ofNanos(monotonicNanos.getAsLong() - since.monotonicNanos())
                                .compareTo(wait)
                        >= 0;
    }

    record Observation(long monotonicNanos, Instant storeNow) {}
}
