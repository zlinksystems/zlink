package systems.zlink.framework.runtime.internal.locations;

import java.time.Instant;

public record ZLinkOwnerLeaseMissing(Instant storeNow) implements ZLinkOwnerLeaseReadResult {
    public ZLinkOwnerLeaseMissing() {
        this(null);
    }
}
