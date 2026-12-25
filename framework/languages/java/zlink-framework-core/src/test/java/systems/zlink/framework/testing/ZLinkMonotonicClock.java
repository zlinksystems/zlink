/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.testing;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.function.LongSupplier;

/** A Store clock that advances together with the monotonic clock a test controls. */
public final class ZLinkMonotonicClock extends Clock {
    private final Instant origin;
    private final LongSupplier monotonicNanos;

    public ZLinkMonotonicClock(Instant origin, LongSupplier monotonicNanos) {
        this.origin = origin;
        this.monotonicNanos = monotonicNanos;
    }

    @Override
    public Instant instant() {
        return origin.plusNanos(monotonicNanos.getAsLong());
    }

    @Override
    public ZoneId getZone() {
        return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
        return this;
    }
}
