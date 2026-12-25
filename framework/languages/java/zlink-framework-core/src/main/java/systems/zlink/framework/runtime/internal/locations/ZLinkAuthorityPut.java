package systems.zlink.framework.runtime.internal.locations;

import java.util.Objects;

public record ZLinkAuthorityPut(
        byte[] payload, ZLinkAuthorityRelocation relocation, boolean replaceRelocation)
        implements ZLinkAuthorityMutation {
    public ZLinkAuthorityPut {
        payload = Objects.requireNonNull(payload, "payload").clone();
    }

    public ZLinkAuthorityPut(byte[] payload) {
        this(payload, null, false);
    }

    public static ZLinkAuthorityPut relocation(
            byte[] payload, ZLinkAuthorityRelocation relocation) {
        return new ZLinkAuthorityPut(payload, relocation, true);
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
