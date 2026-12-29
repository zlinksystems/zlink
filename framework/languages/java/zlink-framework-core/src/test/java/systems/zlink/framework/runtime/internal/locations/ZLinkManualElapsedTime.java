/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/** Two clocks a test moves together or apart. */
public final class ZLinkManualElapsedTime implements ZLinkElapsedTime {
    private final AtomicLong monotonicNanos;
    private final AtomicLong wallNanos = new AtomicLong(1_800_000_000_000_000_000L);

    public ZLinkManualElapsedTime() {
        this(Long.MAX_VALUE - 1_000);
    }

    public ZLinkManualElapsedTime(long initialMonotonicNanos) {
        monotonicNanos = new AtomicLong(initialMonotonicNanos);
    }

    @Override
    public long monotonicNanos() {
        return monotonicNanos.get();
    }

    @Override
    public long wallMillis() {
        return wallNanos.get() / 1_000_000L;
    }

    public void advance(Duration elapsed) {
        monotonicNanos.addAndGet(elapsed.toNanos());
        wallNanos.addAndGet(elapsed.toNanos());
    }

    /** The monotonic clock of Linux and macOS stops while the host is suspended. */
    public void suspend(Duration elapsed) {
        moveWallClock(elapsed);
    }

    public void moveWallClock(Duration change) {
        wallNanos.addAndGet(change.toNanos());
    }
}
