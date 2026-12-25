/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import java.time.Duration;
import java.util.Objects;
import java.util.function.LongSupplier;

/**
 * Reads the two local clocks that measure elapsed time across a host suspend.
 *
 * <p>{@link System#nanoTime()} does not advance on Linux and macOS while the host is suspended.
 * Location runtime §5.1 therefore uses the larger of the monotonic and the wall-clock elapsed time.
 */
public interface ZLinkElapsedTime {
    ZLinkElapsedTime SYSTEM =
            new ZLinkElapsedTime() {
                @Override
                public long monotonicNanos() {
                    return System.nanoTime();
                }

                @Override
                public long wallMillis() {
                    return System.currentTimeMillis();
                }
            };

    long monotonicNanos();

    long wallMillis();

    /** Both clocks follow one source, so no suspend shows. */
    static ZLinkElapsedTime of(LongSupplier monotonicNanos) {
        Objects.requireNonNull(monotonicNanos, "monotonicNanos");
        return new ZLinkElapsedTime() {
            @Override
            public long monotonicNanos() {
                return monotonicNanos.getAsLong();
            }

            @Override
            public long wallMillis() {
                return Math.floorDiv(monotonicNanos.getAsLong(), Point.NANOS_PER_MILLI);
            }
        };
    }

    default Point now() {
        return new Point(monotonicNanos(), wallMillis());
    }

    /** True once either clock has reached the point. Allocates nothing. */
    default boolean hasReached(Point point) {
        return monotonicNanos() - point.monotonicNanos >= 0 || wallMillis() >= point.wallMillis;
    }

    /** How long to sleep until either clock reaches the point; zero once one has. */
    default Duration timeUntil(Point point) {
        var monotonic = Duration.ofNanos(Math.max(0L, point.monotonicNanos - monotonicNanos()));
        var wall = Duration.ofMillis(Math.max(0L, point.wallMillis - wallMillis()));
        return monotonic.compareTo(wall) <= 0 ? monotonic : wall;
    }

    /** One reading of both clocks. Points of different processes cannot be compared. */
    record Point(long monotonicNanos, long wallMillis) {
        private static final long NANOS_PER_MILLI = 1_000_000L;

        /** The larger elapsed time of the two clocks, never negative. */
        public Duration until(Point later) {
            var monotonic = Duration.ofNanos(Math.max(0L, later.monotonicNanos - monotonicNanos));
            var wall = Duration.ofMillis(Math.max(0L, later.wallMillis - wallMillis));
            return monotonic.compareTo(wall) >= 0 ? monotonic : wall;
        }

        /** {@link #hasReached} turns true here once {@link #until} is at least {@code elapsed}. */
        public Point plus(Duration elapsed) {
            long nanos = elapsed.toNanos();
            return new Point(
                    monotonicNanos + nanos, wallMillis + Math.ceilDiv(nanos, NANOS_PER_MILLI));
        }

        /** The earlier time of each clock. {@code null} stands for no deadline. */
        static Point earliest(Point left, Point right) {
            if (left == null) return right;
            return new Point(
                    left.monotonicNanos - right.monotonicNanos <= 0
                            ? left.monotonicNanos
                            : right.monotonicNanos,
                    Math.min(left.wallMillis, right.wallMillis));
        }

        /** True if a caller that sleeps until {@code other} would sleep past this point. */
        boolean isBefore(Point other) {
            return other == null
                    || monotonicNanos - other.monotonicNanos < 0
                    || wallMillis < other.wallMillis;
        }
    }
}
