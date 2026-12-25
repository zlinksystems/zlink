package systems.zlink.framework.runtime.internal.locations;

import java.util.Objects;

public record ZLinkObjectReservation(
        String authorityKey,
        String storeVersion,
        long objectGeneration,
        long authorityOwnerGeneration,
        String reservationVersion,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        long targetDescriptorLifecycleGeneration,
        ZLinkLocationOwnerToken targetOwner) {
    public ZLinkObjectReservation {
        Objects.requireNonNull(authorityKey, "authorityKey");
        Objects.requireNonNull(storeVersion, "storeVersion");
        Objects.requireNonNull(reservationVersion, "reservationVersion");
        Objects.requireNonNull(targetDescriptor, "targetDescriptor");
        if (targetDescriptorLifecycleGeneration == 0) {
            throw new IllegalArgumentException(
                    "targetDescriptorLifecycleGeneration must be non-zero");
        }
        Objects.requireNonNull(targetOwner, "targetOwner");
    }

    public static ZLinkObjectReservation fromSnapshot(
            String authorityKey, ZLinkAuthoritySnapshot snapshot, String reservationId) {
        var allocation = snapshot.allocation();
        return new ZLinkObjectReservation(
                authorityKey,
                snapshot.storeVersion(),
                snapshot.objectGeneration(),
                snapshot.authorityOwnerGeneration(),
                reservationId,
                allocation.descriptor(),
                allocation.descriptorLifecycleGeneration(),
                new ZLinkLocationOwnerToken(snapshot.ownerId(), snapshot.ownerLeaseGeneration()));
    }
}
