package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;

import java.util.Objects;

public record ZLinkObjectReservationRequest(
        ZLinkPlacementObjectKind objectKind,
        String authorityKey,
        String stableType,
        byte[] creationRequest,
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
        creationRequest = Objects.requireNonNull(creationRequest, "creationRequest").clone();
        if (creationRequest.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES
                || (objectKind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                        && creationRequest.length != 0)) {
            throw new IllegalArgumentException("invalid creation request size");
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
        if (objectKind == ZLinkPlacementObjectKind.INSTANCE_SPOT) {
            return ZLinkPendingObjectCreation.instance(reservationId);
        }
        return new ZLinkPendingObjectCreation(
                reservationId,
                ZLinkCreationRequest.RECORD_REFERENCE,
                ZLinkCreationRequest.sha256(creationRequest),
                creationRequest.length);
    }

    @Override
    public byte[] creationRequest() {
        return creationRequest.clone();
    }

    @Override
    public byte[] creatingPayload() {
        return creatingPayload.clone();
    }
}
