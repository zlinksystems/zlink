package systems.zlink.framework.runtime.internal.locations;

public record ZLinkPendingObjectCreation(String reservationId) {
    public ZLinkPendingObjectCreation {
        if (reservationId == null || reservationId.isBlank()) {
            throw new IllegalArgumentException("reservationId must not be blank");
        }
    }
}
