package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreLifetime;

public final class ZLinkLocationRegistration {
    private final ZLinkLocationOptions options = new ZLinkLocationOptions();
    private ZLinkLocationStore storeInstance;
    private final java.util.IdentityHashMap<Object, ZLinkStoreLifetime> lifetimes =
            new java.util.IdentityHashMap<>();

    public ZLinkStoreLifetime lifetime(Object provider) {
        return lifetimes.computeIfAbsent(provider, ZLinkStoreLifetime::new);
    }

    public void expireStores() {
        lifetimes.values().forEach(ZLinkStoreLifetime::expire);
    }

    public boolean handedOffStoreCalls() {
        return lifetimes.values().stream().anyMatch(ZLinkStoreLifetime::handedOff);
    }

    public java.util.concurrent.CompletionStage<Void> closeStores() {
        return java.util.concurrent.CompletableFuture.allOf(
                lifetimes.values().stream()
                        .map(lifetime -> lifetime.close().toCompletableFuture())
                        .toArray(java.util.concurrent.CompletableFuture[]::new));
    }

    public ZLinkLocationOptions options() {
        return options;
    }

    public ZLinkLocationStore storeInstance() {
        return storeInstance;
    }

    public void setStoreInstance(ZLinkLocationStore storeInstance) {
        this.storeInstance = storeInstance;
        if (storeInstance != null) lifetime(storeInstance);
    }

    public boolean enabled() {
        return storeInstance != null;
    }
}
