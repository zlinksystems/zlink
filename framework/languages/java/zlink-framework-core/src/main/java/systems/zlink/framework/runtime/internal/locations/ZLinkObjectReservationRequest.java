package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locations.ZLinkPlacementObjectKind;

import java.util.Objects;

public record ZLinkObjectReservationRequest(
        ZLinkPlacementObjectKind objectKind,
        String authorityKey,
        String stableType,
        ZLinkCreationOperationIdentity creationOperation,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        long targetDescriptorLifecycleGeneration,
        ZLinkLocationOwnerToken targetOwner,
        byte[] creatingPayload,
        ZLinkPlacementCapacityBundle capacityBundle) {
    public ZLinkObjectReservationRequest {
        Objects.requireNonNull(objectKind, "objectKind");
        Objects.requireNonNull(authorityKey, "authorityKey");
        Objects.requireNonNull(stableType, "stableType");
        if (authorityKey.isBlank()) {
            throw new IllegalArgumentException("authorityKey must not be blank");
        }
        if (stableType.isBlank()) {
            throw new IllegalArgumentException("stableType must not be blank");
        }
        if (objectKind == ZLinkPlacementObjectKind.INSTANCE_SPOT) {
            if (creationOperation != null) {
                throw new IllegalArgumentException(
                        "Instance Spot reservation must not carry a creation operation");
            }
        } else if (creationOperation == null) {
            throw new IllegalArgumentException(
                    "Actor and User Spot reservations require a creation operation");
        }
        Objects.requireNonNull(targetDescriptor, "targetDescriptor");
        if (targetDescriptorLifecycleGeneration == 0) {
            throw new IllegalArgumentException(
                    "targetDescriptorLifecycleGeneration must be positive");
        }
        Objects.requireNonNull(targetOwner, "targetOwner");
        creatingPayload = Objects.requireNonNull(creatingPayload, "creatingPayload").clone();
        Objects.requireNonNull(capacityBundle, "capacityBundle");
        if (capacityBundle.actorSlots() == 0 && capacityBundle.spotSlots() == 0) {
            throw new IllegalArgumentException("object reservation must reserve at least one slot");
        }
    }

    public ZLinkPendingObjectCreation describeCreation(String reservationId) {
        return new ZLinkPendingObjectCreation(reservationId);
    }

    @Override
    public byte[] creatingPayload() {
        return creatingPayload.clone();
    }
}
