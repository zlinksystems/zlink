package systems.zlink.framework.runtime.internal.locations;

import java.util.Objects;

public final class ZLinkAuthorityExpectFound implements ZLinkAuthorityExpectation {
    private final String storeVersion;
    private final ZLinkAuthoritySnapshot known;

    public ZLinkAuthorityExpectFound(String storeVersion) {
        this(storeVersion, null);
    }

    private ZLinkAuthorityExpectFound(String storeVersion, ZLinkAuthoritySnapshot known) {
        this.storeVersion = Objects.requireNonNull(storeVersion, "storeVersion");
        this.known = known;
    }

    static ZLinkAuthorityExpectFound of(ZLinkAuthoritySnapshot known) {
        Objects.requireNonNull(known, "known");
        return new ZLinkAuthorityExpectFound(known.storeVersion(), known);
    }

    public String storeVersion() {
        return storeVersion;
    }

    ZLinkAuthoritySnapshot known() {
        return known;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ZLinkAuthorityExpectFound that
                && storeVersion.equals(that.storeVersion);
    }

    @Override
    public int hashCode() {
        return storeVersion.hashCode();
    }

    @Override
    public String toString() {
        return "ZLinkAuthorityExpectFound[storeVersion=" + storeVersion + "]";
    }
}
