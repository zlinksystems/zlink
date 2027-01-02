package systems.zlink.framework.locations;

import systems.zlink.framework.runtime.internal.locations.ZLinkInMemoryLocationStoreCore;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.CompletionStage;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Test-only factory for {@link ZLinkInMemoryLocationStore} with custom clocks and empty seeding.
 */
public final class ZLinkInMemoryLocationStoreTestAccess {
    private ZLinkInMemoryLocationStoreTestAccess() {}

    public static ZLinkInMemoryLocationStore create(Clock clock) {
        return new ZLinkInMemoryLocationStore(new ZLinkInMemoryLocationStoreCore(clock, true));
    }

    public static ZLinkInMemoryLocationStore create(
            Supplier<Instant> wallClock, LongSupplier monotonicNanos) {
        return new ZLinkInMemoryLocationStore(
                new ZLinkInMemoryLocationStoreCore(wallClock, monotonicNanos, true));
    }

    public static ZLinkInMemoryLocationStore createEmpty() {
        return new ZLinkInMemoryLocationStore(
                new ZLinkInMemoryLocationStoreCore(Instant::now, System::nanoTime, false));
    }

    public static ZLinkInMemoryLocationStore createEmpty(Clock clock) {
        return new ZLinkInMemoryLocationStore(new ZLinkInMemoryLocationStoreCore(clock, false));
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
