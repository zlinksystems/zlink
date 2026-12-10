package systems.zlink.framework.locationprovider.internal;

public final class StoreLifetimeTestAccess {
    private StoreLifetimeTestAccess() {}

    public static boolean isClosed(ZLinkStoreOperationLifetime lifetime) {
        return lifetime.isClosedForTest();
    }
}
