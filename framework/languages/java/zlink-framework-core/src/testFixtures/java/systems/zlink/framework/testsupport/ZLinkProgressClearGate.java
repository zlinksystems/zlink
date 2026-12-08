package systems.zlink.framework.testsupport;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

/** Pauses the first write to the representative after its Aborted fence is stored. */
public final class ZLinkProgressClearGate implements ZLinkLocationStore {
    private final ZLinkLocationStore delegate;
    private final ZLinkProviderLocationRepository authority;
    private final String authorityKey;
    private final ZLinkStoreKey storeKey;
    private final CompletableFuture<Void> entered = new CompletableFuture<>();
    private final CompletableFuture<Void> release = new CompletableFuture<>();

    public ZLinkProgressClearGate(ZLinkLocationStore delegate, String authorityKey) {
        this.delegate = delegate;
        this.authority = new ZLinkProviderLocationRepository(delegate);
        this.authorityKey = authorityKey;
        this.storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
    }

    public CompletionStage<Void> entered() {
        return entered;
    }

    public void release() {
        release.complete(null);
    }

    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        return delegate.read(key, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        return delegate.scan(request, cancellation);
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        if (release.isDone()
                || request.mutations().stream()
                        .noneMatch(
                                mutation ->
                                        mutation instanceof ZLinkStorePut put
                                                && put.key().equals(storeKey))) {
            return delegate.write(request, cancellation);
        }
        return authority
                .read(authorityKey, () -> false)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthoritySnapshot snapshot
                                    && snapshot.relocation() != null
                                    && snapshot.relocation().aborted()
                                    && entered.complete(null)) {
                                return release.thenCompose(
                                        ignored -> delegate.write(request, cancellation));
                            }
                            return delegate.write(request, cancellation);
                        });
    }
}
