package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.time.Instant;
import java.util.Optional;

public final class ZLinkAuthoritySnapshotFixture {
    private ZLinkAuthoritySnapshotFixture() {}

    public static ZLinkAuthoritySnapshot authoritySnapshot(
            String version,
            byte[] payload,
            long generation,
            long ownerGeneration,
            String owner,
            long leaseGeneration,
            ZLinkPlacementAllocation allocation,
            Instant now) {
        return authoritySnapshot(
                version,
                payload,
                generation,
                ownerGeneration,
                owner,
                leaseGeneration,
                allocation,
                Optional.empty(),
                now);
    }

    public static ZLinkAuthoritySnapshot authoritySnapshot(
            String version,
            byte[] payload,
            long generation,
            long ownerGeneration,
            String owner,
            long leaseGeneration,
            ZLinkPlacementAllocation allocation,
            Optional<ZLinkPendingObjectCreation> pending,
            Instant now) {
        return authoritySnapshot(
                version,
                payload,
                generation,
                ownerGeneration,
                owner,
                leaseGeneration,
                allocation,
                pending,
                now,
                null,
                0);
    }

    public static ZLinkAuthoritySnapshot authoritySnapshot(
            String version,
            byte[] payload,
            long generation,
            long ownerGeneration,
            String owner,
            long leaseGeneration,
            ZLinkPlacementAllocation allocation,
            Optional<ZLinkPendingObjectCreation> pending,
            Instant now,
            ZLinkAuthorityRelocation relocation,
            long aggregateGeneration) {
        var decoded =
                allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR
                        ? new ZLinkAuthoritySnapshot.DecodedAuthority(
                                new ZLinkActorAuthorityPayloadCodec().decode(payload).orElse(null),
                                null)
                        : new ZLinkAuthoritySnapshot.DecodedAuthority(
                                null,
                                new ZLinkServiceAuthorityPayloadCodec()
                                        .decode(payload)
                                        .orElse(null));
        return new ZLinkAuthoritySnapshot(
                version,
                payload,
                generation,
                ownerGeneration,
                owner,
                leaseGeneration,
                allocation,
                pending,
                now,
                relocation,
                aggregateGeneration,
                decoded);
    }
}
