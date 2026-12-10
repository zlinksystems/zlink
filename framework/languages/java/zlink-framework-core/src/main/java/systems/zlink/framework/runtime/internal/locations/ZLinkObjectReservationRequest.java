package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;

import java.util.Objects;

public record ZLinkObjectReservationRequest(
        ZLinkPlacementObjectKind objectKind,
        String authorityKey,
        String stableType,
        byte[] creationRequest,
        InstanceActivationContent instanceActivation,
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
        if ((objectKind == ZLinkPlacementObjectKind.INSTANCE_SPOT)
                != (instanceActivation != null)) {
            throw new IllegalArgumentException(
                    "Instance Spot requires activation content metadata");
        }
        creationRequest = Objects.requireNonNull(creationRequest, "creationRequest").clone();
        if (creationRequest.length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES
                || (instanceActivation != null && creationRequest.length != 0)) {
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

    public ZLinkObjectReservationRequest(
            ZLinkPlacementObjectKind objectKind,
            String authorityKey,
            String stableType,
            byte[] creationRequest,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetDescriptorLifecycleGeneration,
            ZLinkLocationOwnerToken targetOwner,
            byte[] creatingPayload,
            ZLinkPlacementCapacityBundle capacityBundle) {
        this(
                objectKind,
                authorityKey,
                stableType,
                creationRequest,
                null,
                targetDescriptor,
                targetDescriptorLifecycleGeneration,
                targetOwner,
                creatingPayload,
                capacityBundle);
    }

    public ZLinkObjectReservationRequest(
            ZLinkPlacementObjectKind objectKind,
            String authorityKey,
            String stableType,
            String activationReference,
            byte[] activationSha256,
            int activationEncodedSize,
            ZLinkMeshNodeDescriptorKey targetDescriptor,
            long targetDescriptorLifecycleGeneration,
            ZLinkLocationOwnerToken targetOwner,
            byte[] creatingPayload,
            ZLinkPlacementCapacityBundle capacityBundle) {
        this(
                objectKind,
                authorityKey,
                stableType,
                new byte[0],
                new InstanceActivationContent(
                        activationReference, activationSha256, activationEncodedSize),
                targetDescriptor,
                targetDescriptorLifecycleGeneration,
                targetOwner,
                creatingPayload,
                capacityBundle);
    }

    public ZLinkPendingObjectCreation describeCreation(String reservationId) {
        return instanceActivation == null
                ? new ZLinkPendingObjectCreation(
                        reservationId,
                        ZLinkCreationRequest.RECORD_REFERENCE,
                        ZLinkCreationRequest.sha256(creationRequest),
                        creationRequest.length)
                : new ZLinkPendingObjectCreation(
                        reservationId,
                        instanceActivation.reference(),
                        instanceActivation.sha256(),
                        instanceActivation.encodedSize());
    }

    public record InstanceActivationContent(String reference, byte[] sha256, int encodedSize) {
        public InstanceActivationContent {
            Objects.requireNonNull(reference, "reference");
            sha256 = Objects.requireNonNull(sha256, "sha256").clone();
        }

        @Override
        public byte[] sha256() {
            return sha256.clone();
        }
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
