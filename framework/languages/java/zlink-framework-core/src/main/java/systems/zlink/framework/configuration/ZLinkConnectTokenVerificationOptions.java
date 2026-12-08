package systems.zlink.framework.configuration;

import java.util.OptionalLong;

public record ZLinkConnectTokenVerificationOptions(
        boolean enabled,
        byte[] key,
        byte[] previousKey,
        OptionalLong protocolId,
        String spotAddress) {
    public ZLinkConnectTokenVerificationOptions {
        key = key == null ? null : key.clone();
        previousKey = previousKey == null ? null : previousKey.clone();
    }

    @Override
    public byte[] key() {
        return key == null ? null : key.clone();
    }

    @Override
    public byte[] previousKey() {
        return previousKey == null ? null : previousKey.clone();
    }

    @Override
    public String toString() {
        return "ZLinkConnectTokenVerificationOptions";
    }
}
