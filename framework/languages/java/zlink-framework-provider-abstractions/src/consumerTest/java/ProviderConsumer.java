import systems.zlink.framework.locationprovider.*;

import java.util.concurrent.CompletionStage;

final class ProviderConsumer implements ZLinkLocationStore {
    @Override
    public CompletionStage<ZLinkStoreReadResult> read(
            ZLinkStoreKey key, ZLinkStoreCancellation cancellation) {
        throw new UnsupportedOperationException();
    }

    @Override
    public CompletionStage<ZLinkStoreWriteResult> write(
            ZLinkStoreWriteRequest request, ZLinkStoreCancellation cancellation) {
        throw new UnsupportedOperationException();
    }

    @Override
    public CompletionStage<ZLinkStoreScanResult> scan(
            ZLinkStoreScanRequest request, ZLinkStoreCancellation cancellation) {
        throw new UnsupportedOperationException();
    }
}
