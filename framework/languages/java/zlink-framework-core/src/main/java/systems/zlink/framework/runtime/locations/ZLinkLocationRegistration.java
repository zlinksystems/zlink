package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreLifetime;

public final class ZLinkLocationRegistration {
    private final ZLinkLocationOptions options = new ZLinkLocationOptions();
    private ZLinkLocationStore storeInstance;
    private ZLinkStoreLifetime storeLifetime = new ZLinkStoreLifetime(null);

    public ZLinkStoreLifetime storeLifetime() {
        return storeLifetime;
    }

    public ZLinkLocationOptions options() {
        return options;
    }

    public ZLinkLocationStore storeInstance() {
        return storeInstance;
    }

    public void setStoreInstance(ZLinkLocationStore storeInstance) {
        this.storeInstance = storeInstance;
        storeLifetime = new ZLinkStoreLifetime(storeInstance);
    }

    public boolean enabled() {
        return storeInstance != null;
    }
}
