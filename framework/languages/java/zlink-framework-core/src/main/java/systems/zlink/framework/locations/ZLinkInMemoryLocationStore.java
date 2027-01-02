package systems.zlink.framework.locations;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkInMemoryLocationStoreCore;

import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletionStage;

/** Official single-process in-memory Location Store provider (Location Store spec §7.1). */
public final class ZLinkInMemoryLocationStore implements ZLinkLocationStore {
    private final ZLinkInMemoryLocationStoreCore delegate;

    public ZLinkInMemoryLocationStore() {
        this(new ZLinkInMemoryLocationStoreCore(Instant::now, System::nanoTime, true));
    }

    ZLinkInMemoryLocationStore(ZLinkInMemoryLocationStoreCore delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    CompletionStage<Integer> expiryIndexSizeForTesting() {
        return delegate.expiryIndexSizeForTesting();
    }

    CompletionStage<Integer> entryCountForTesting() {
        return delegate.entryCountForTesting();
    }

    CompletionStage<Integer> activeSnapshotCountForTesting() {
        return delegate.activeSnapshotCountForTesting();
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        return delegate.read(key, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        return delegate.write(request, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return delegate.scan(request, cancellation);
    }
}
