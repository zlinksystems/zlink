package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

public record ZLinkAuthoritySnapshot(
        String storeVersion,
        byte[] payload,
        long objectGeneration,
        long authorityOwnerGeneration,
        String ownerId,
        long ownerLeaseGeneration,
        ZLinkPlacementAllocation allocation,
        Optional<ZLinkPendingObjectCreation> pendingCreation,
        Instant storeNow,
        ZLinkAuthorityRelocation relocation,
        long aggregateGeneration,
        DecodedAuthority decodedAuthority)
        implements ZLinkAuthorityReadResult {
    public ZLinkAuthoritySnapshot {
        Objects.requireNonNull(storeVersion, "storeVersion");
        payload = Objects.requireNonNull(payload, "payload").clone();
        Objects.requireNonNull(ownerId, "ownerId");
        Objects.requireNonNull(allocation, "allocation");
        pendingCreation = Objects.requireNonNull(pendingCreation, "pendingCreation");
        Objects.requireNonNull(storeNow, "storeNow");
    }

    public ZLinkAuthoritySnapshot(
            String storeVersion,
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkPlacementAllocation allocation,
            Optional<ZLinkPendingObjectCreation> pendingCreation,
            Instant storeNow,
            ZLinkAuthorityRelocation relocation,
            long aggregateGeneration) {
        this(storeVersion, payload, objectGeneration, authorityOwnerGeneration, ownerId,
                ownerLeaseGeneration, allocation, pendingCreation, storeNow, relocation,
                aggregateGeneration, null);
    }

    public ZLinkAuthoritySnapshot(
            String storeVersion,
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkPlacementAllocation allocation,
            Optional<ZLinkPendingObjectCreation> pendingCreation,
            Instant storeNow) {
        this(
                storeVersion,
                payload,
                objectGeneration,
                authorityOwnerGeneration,
                ownerId,
                ownerLeaseGeneration,
                allocation,
                pendingCreation,
                storeNow,
                null,
                0);
    }

    public ZLinkAuthoritySnapshot(
            String storeVersion,
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            ZLinkPlacementAllocation allocation,
            Instant storeNow) {
        this(
                storeVersion,
                payload,
                objectGeneration,
                authorityOwnerGeneration,
                ownerId,
                ownerLeaseGeneration,
                allocation,
                Optional.empty(),
                storeNow);
    }

    /** Identity of an incarnation; a later lease token and StoreVersion do not replace it. */
    public boolean sameIncarnation(ZLinkAuthoritySnapshot other) {
        return ownerId.equals(other.ownerId)
                && objectGeneration == other.objectGeneration
                && authorityOwnerGeneration == other.authorityOwnerGeneration
                && allocation.descriptor().equals(other.allocation.descriptor())
                && allocation.descriptorLifecycleGeneration()
                        == other.allocation.descriptorLifecycleGeneration();
    }

    public boolean isMarkerlessActor() {
        return aggregateGeneration == 0
                && allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR;
    }

    public boolean relocationInProgress() {
        return relocation != null
                || aggregateGeneration != 0
                || ZLinkCanonicalRelocationAuthorityStateCodec.decode(payload) != null;
    }

    public boolean steadyReady() {
        return pendingCreation.isEmpty() && relocation == null
                && steadyReady(payload, allocation, decodedAuthority);
    }

    public static boolean actorClosing(byte[] payload, ZLinkPlacementAllocation allocation) {
        return allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR
                && allocation.state() == ZLinkPlacementAllocationState.ACTIVE
                && new ZLinkActorAuthorityPayloadCodec()
                        .decode(payload)
                        .filter(
                                actor ->
                                        actor.state()
                                                == ZLinkActorAuthorityPayloadCodec.State.CLOSING)
                        .isPresent();
    }

    public static boolean steadyReady(byte[] payload, ZLinkPlacementAllocation allocation) {
        return steadyReady(payload, allocation, null);
    }

    private static boolean steadyReady(
            byte[] payload, ZLinkPlacementAllocation allocation, DecodedAuthority decoded) {
        if (allocation.state() != ZLinkPlacementAllocationState.ACTIVE
                || ZLinkCanonicalRelocationAuthorityStateCodec.decode(payload) != null)
            return false;
        if (allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR) {
            var actor = decoded == null
                    ? new ZLinkActorAuthorityPayloadCodec().decode(payload).orElse(null)
                    : decoded.actor();
            return actor != null && actor.state() == ZLinkActorAuthorityPayloadCodec.State.READY;
        }
        var spot = decoded == null
                ? new ZLinkServiceAuthorityPayloadCodec().decode(payload).orElse(null)
                : decoded.spot();
        return spot != null
                && spot.state() == ZLinkServiceAuthorityPayloadCodec.State.READY
                && spot.activationRecoveryState().isEmpty();
    }

    public ZLinkActorAuthorityPayloadCodec.ActorAuthority requireActor(String actorId) {
        var actor = decodedAuthority == null
                ? DecodedAuthority.read(payload, ZLinkPlacementObjectKind.ACTOR,
                        ZLinkAuthorityKeyCodec.actor(actorId)).actor()
                : decodedAuthority.actor();
        if (actor == null) throw unreadable(ZLinkAuthorityKeyCodec.actor(actorId), null);
        return actor;
    }

    public ZLinkServiceAuthorityPayloadCodec.SpotAuthority requireSpot(String spotId) {
        var spot = decodedAuthority == null
                ? DecodedAuthority.read(payload, ZLinkPlacementObjectKind.USER_SPOT,
                        ZLinkAuthorityKeyCodec.spot(spotId)).spot()
                : decodedAuthority.spot();
        if (spot == null) throw unreadable(ZLinkAuthorityKeyCodec.spot(spotId), null);
        return spot;
    }

    public record DecodedAuthority(
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor,
            ZLinkServiceAuthorityPayloadCodec.SpotAuthority spot) {
        public static DecodedAuthority read(
                byte[] payload, ZLinkPlacementObjectKind kind, String key) {
            if (kind == ZLinkPlacementObjectKind.ACTOR) {
                var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload)
                        .orElseThrow(() -> unreadable(key, null));
                return new DecodedAuthority(actor, null);
            }
            var spot = new ZLinkServiceAuthorityPayloadCodec().decode(payload)
                    .orElseThrow(() -> unreadable(key, null));
            return new DecodedAuthority(null, spot);
        }
    }

    static ZLinkFrameworkException unreadable(String authorityKey, Throwable cause) {
        var identity = ZLinkAuthorityKeyCodec.decode(authorityKey);
        ZLinkStoreKey storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        String message = "Unreadable authority record kind=" + identity.kind()
                + " id=" + identity.id() + " storeKey=" + storeKey.value().replace("\0", "\\0");
        System.getLogger(ZLinkAuthoritySnapshot.class.getName())
                .log(System.Logger.Level.ERROR, message, cause);
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DATA_LOST, message, cause);
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
