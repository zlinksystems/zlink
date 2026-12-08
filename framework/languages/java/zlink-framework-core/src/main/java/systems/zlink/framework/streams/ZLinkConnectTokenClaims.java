package systems.zlink.framework.streams;

import java.time.Instant;

public record ZLinkConnectTokenClaims(
        long clientId, String spotAddress, Instant issuedAt, byte[] applicationData) {
    public ZLinkConnectTokenClaims {
        applicationData = applicationData.clone();
    }

    @Override
    public byte[] applicationData() {
        return applicationData.clone();
    }
}
