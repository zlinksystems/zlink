package systems.zlink.framework.runtime.internal.execution;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

/** A fixed runtime deadline and its public wall-clock representation. */
public record ZLinkDrainDeadline(Instant wallTime, long monotonicTime, LongSupplier monotonicNow) {
    public static ZLinkDrainDeadline after(Duration timeout) {
        long now = System.nanoTime();
        return new ZLinkDrainDeadline(
                Instant.now().plus(timeout),
                now + TimeUnit.NANOSECONDS.convert(timeout),
                System::nanoTime);
    }

    public long remainingNanos() {
        return monotonicTime - monotonicNow.getAsLong();
    }

    public static Duration lingerMillis(long remainingNanos) {
        if (remainingNanos <= 0L) {
            return Duration.ZERO;
        }
        long millis =
                Math.max(
                        1L,
                        Math.min(
                                (long) Integer.MAX_VALUE,
                                (remainingNanos + 999_999L) / 1_000_000L));
        return Duration.ofMillis(millis);
    }

    public boolean expired() {
        return remainingNanos() <= 0;
    }
}
