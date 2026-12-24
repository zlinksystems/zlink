package systems.zlink.framework.runtime.internal.locations;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

public record ZLinkAuthorityStored(
        String storeVersion,
        byte[] payload,
        long objectGeneration,
        long authorityOwnerGeneration,
        String ownerId,
        long ownerLeaseGeneration,
        ZLinkPlacementAllocation allocation,
        Instant storeNow)
        implements ZLinkAuthorityWriteResult {
    public ZLinkAuthorityStored {
        Objects.requireNonNull(storeVersion, "storeVersion");
        payload = Objects.requireNonNull(payload, "payload").clone();
        Objects.requireNonNull(ownerId, "ownerId");
        Objects.requireNonNull(allocation, "allocation");
        Objects.requireNonNull(storeNow, "storeNow");
    }

    /**
     * The authority that a confirmed creation commit left in the Store. That commit reports no
     * StoreVersion, so this still carries the one of the reservation.
     */
    public static ZLinkAuthorityStored created(ZLinkAuthoritySnapshot reserved, byte[] ready) {
        return new ZLinkAuthorityStored(
                reserved.storeVersion(),
                ready,
                reserved.objectGeneration(),
                reserved.authorityOwnerGeneration(),
                reserved.ownerId(),
                reserved.ownerLeaseGeneration(),
                reserved.allocation().withState(ZLinkPlacementAllocationState.ACTIVE),
                reserved.storeNow());
    }

    /** The authority that this confirmed write left in the Store under {@code key}. */
    public ZLinkAuthoritySnapshot snapshot(String key) {
        return new ZLinkAuthoritySnapshot(
                storeVersion,
                payload,
                objectGeneration,
                authorityOwnerGeneration,
                ownerId,
                ownerLeaseGeneration,
                allocation,
                Optional.empty(),
                storeNow,
                null,
                0,
                ZLinkAuthoritySnapshot.DecodedAuthority.read(
                        payload, allocation.objectKind(), key));
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
