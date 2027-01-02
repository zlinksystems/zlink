package systems.zlink.framework.locations;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Test-only factory for {@link ZLinkInMemoryLocationStore} with custom clocks and empty seeding.
 */
public final class ZLinkInMemoryLocationStoreTestAccess {
    private ZLinkInMemoryLocationStoreTestAccess() {}

    public static ZLinkInMemoryLocationStore create(Clock clock) {
        Objects.requireNonNull(clock, "clock");
        Instant base = clock.instant();
        return new ZLinkInMemoryLocationStore(
                () -> base, () -> Duration.between(base, clock.instant()).toNanos(), true);
    }

    public static ZLinkInMemoryLocationStore create(
            Supplier<Instant> wallClock, LongSupplier monotonicNanos) {
        return new ZLinkInMemoryLocationStore(wallClock, monotonicNanos, true);
    }

    public static ZLinkInMemoryLocationStore createEmpty() {
        return new ZLinkInMemoryLocationStore(Instant::now, System::nanoTime, false);
    }

    public static ZLinkInMemoryLocationStore createEmpty(Clock clock) {
        Objects.requireNonNull(clock, "clock");
        Instant base = clock.instant();
        return new ZLinkInMemoryLocationStore(
                () -> base, () -> Duration.between(base, clock.instant()).toNanos(), false);
    }

    public static CompletionStage<Integer> expiryIndexSize(ZLinkInMemoryLocationStore store) {
        return store.expiryIndexSizeForTesting();
    }

    public static CompletionStage<Integer> entryCount(ZLinkInMemoryLocationStore store) {
        return store.entryCountForTesting();
    }

    public static CompletionStage<Integer> activeSnapshotCount(ZLinkInMemoryLocationStore store) {
        return store.activeSnapshotCountForTesting();
    }
}
