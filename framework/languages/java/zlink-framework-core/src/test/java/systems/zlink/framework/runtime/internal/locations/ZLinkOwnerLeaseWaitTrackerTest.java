/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locations.ZLinkLocationOptions;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/** Location runtime §6.1: the release wait counts on two clocks, once for each owner token. */
final class ZLinkOwnerLeaseWaitTrackerTest {
    private static final Duration WAIT =
            ZLinkLocationTimeRules.releaseWait(new ZLinkLocationOptions());
    private static final Instant SEEN = Instant.parse("2026-12-25T00:00:00Z");
    private static final ZLinkLocationOwnerToken OWNER = new ZLinkLocationOwnerToken("owner", 1);

    private final AtomicLong monotonicNanos = new AtomicLong(-7);
    private final ZLinkOwnerLeaseWaitTracker tracker =
            new ZLinkOwnerLeaseWaitTracker(monotonicNanos::get, WAIT);

    @Test
    void theDefaultWaitIsIsolationPlusMarginMinusTtl() {
        assertEquals(Duration.ofSeconds(35), WAIT);
    }

    @Test
    void bothClocksMustAdvanceByTheWholeWait() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));

        advance(WAIT.minusNanos(1));
        assertTrue(tracker.shouldWait(OWNER, SEEN.plus(WAIT)), "own clock");
        advance(Duration.ofNanos(1));
        assertTrue(tracker.shouldWait(OWNER, SEEN.plus(WAIT).minusNanos(1)), "Store time");
        assertFalse(tracker.shouldWait(OWNER, SEEN.plus(WAIT)));
    }

    @Test
    void aStoppedStoreDoesNotCountAsWaiting() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));
        advance(Duration.ofDays(1));
        assertTrue(tracker.shouldWait(OWNER, SEEN));
    }

    @Test
    void aFastStoreDoesNotShortenTheWait() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));
        assertTrue(tracker.shouldWait(OWNER, SEEN.plus(Duration.ofDays(1))));
    }

    @Test
    void anotherRecordOfTheSameTokenSharesTheFirstObservation() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));
        advance(WAIT.dividedBy(2));
        assertTrue(tracker.shouldWait(OWNER, SEEN.plus(WAIT.dividedBy(2))));
        advance(WAIT.dividedBy(2));
        assertFalse(tracker.shouldWait(OWNER, SEEN.plus(WAIT)));
    }

    @Test
    void anotherTokenOfTheSameOwnerCountsFromItsOwnObservation() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));
        advance(WAIT);
        var next = new ZLinkLocationOwnerToken(OWNER.ownerId(), 2);
        assertTrue(tracker.shouldWait(next, SEEN.plus(WAIT)));
        assertFalse(tracker.shouldWait(OWNER, SEEN.plus(WAIT)));
    }

    @Test
    void aChangedStoreDropsEveryObservation() {
        assertTrue(tracker.shouldWait(OWNER, SEEN));
        advance(WAIT);
        tracker.storeChanged();
        assertTrue(tracker.shouldWait(OWNER, SEEN.plus(WAIT)));
        advance(WAIT);
        assertFalse(tracker.shouldWait(OWNER, SEEN.plus(WAIT.multipliedBy(2))));
    }

    private void advance(Duration elapsed) {
        monotonicNanos.addAndGet(elapsed.toNanos());
    }
}
