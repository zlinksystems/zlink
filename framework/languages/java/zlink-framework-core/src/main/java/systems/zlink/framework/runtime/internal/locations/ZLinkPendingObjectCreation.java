package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.util.Objects;

public record ZLinkPendingObjectCreation(
        String reservationId,
        String requestContentReference,
        byte[] requestSha256,
        int requestEncodedSize) {
    static ZLinkPendingObjectCreation instance(String reservationId) {
        return new ZLinkPendingObjectCreation(reservationId, null, new byte[0], 0);
    }

    public ZLinkPendingObjectCreation {
        if (reservationId == null || reservationId.isBlank()) {
            throw new IllegalArgumentException("reservationId must not be blank");
        }
        if (requestContentReference != null && requestContentReference.isBlank()) {
            throw new IllegalArgumentException("requestContentReference must not be blank");
        }
        requestSha256 = Objects.requireNonNull(requestSha256, "requestSha256").clone();
        if (requestSha256.length != (requestContentReference == null ? 0 : 32)) {
            throw new IllegalArgumentException("requestSha256 must contain exactly 32 bytes");
        }
        if (requestEncodedSize < 0
                || requestEncodedSize > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    "requestEncodedSize must be in 0.."
                            + ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES);
        }
    }

    @Override
    public byte[] requestSha256() {
        return requestSha256.clone();
    }
}
