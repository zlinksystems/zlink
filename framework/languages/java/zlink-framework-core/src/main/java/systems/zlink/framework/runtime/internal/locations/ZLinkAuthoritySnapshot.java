package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;

import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;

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
        Objects.requireNonNull(decodedAuthority, "decodedAuthority");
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

    /**
     * Location runtime §5.1: the same authority content. The StoreVersion is not compared because
     * the Store also changes it without changing the content (§3.4 visibleStoreVersion).
     */
    public boolean sameContent(ZLinkAuthoritySnapshot other) {
        return sameIncarnation(other)
                && ownerLeaseGeneration == other.ownerLeaseGeneration
                && allocation.equals(other.allocation)
                && Arrays.equals(payload, other.payload);
    }

    public boolean isMarkerlessActor() {
        return aggregateGeneration == 0
                && allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR;
    }

    /**
     * A relocation that is still running (§8.2). A read reports an aggregate generation only while
     * that aggregate is preparing or prepared. Members of an aborted aggregate keep {@code
     * prepared}, so without an open aggregate that phase counts only while {@code ownRelocation}
     * reports that this host still relocates the object.
     */
    public boolean relocationUndecided(BooleanSupplier ownRelocation) {
        if (aggregateGeneration != 0) return true;
        if (relocation == null) return false;
        return relocation.prepared()
                ? ownRelocation.getAsBoolean()
                : relocation.phase().equals("preparing") || relocation.captured();
    }

    /** Whether the owner lease that this record names is valid now (Location runtime §6.1). */
    public CompletionStage<Boolean> hasLiveOwner(ZLinkLocationRepository locations) {
        return locations
                .readOwnerLease(ownerId)
                .thenApply(
                        owner ->
                                owner instanceof ZLinkOwnerLeaseFound found
                                        && found.isLiveFor(ownerId, ownerLeaseGeneration));
    }

    public boolean relocationInProgress() {
        return relocation != null
                || aggregateGeneration != 0
                || ZLinkCanonicalRelocationAuthorityStateCodec.decode(payload) != null;
    }

    public boolean steadyReady() {
        if (pendingCreation.isPresent()
                || relocation != null
                || allocation.state() != ZLinkPlacementAllocationState.ACTIVE
                || ZLinkCanonicalRelocationAuthorityStateCodec.decode(payload) != null)
            return false;
        var actor = decodedAuthority.actor();
        if (allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR)
            return actor != null && actor.state() == ZLinkActorAuthorityPayloadCodec.State.READY;
        var spot = decodedAuthority.spot();
        return spot != null
                && spot.state() == ZLinkServiceAuthorityPayloadCodec.State.READY
                && spot.activationRecoveryState().isEmpty();
    }

    public boolean actorClosing() {
        var actor = decodedAuthority.actor();
        return allocation.state() == ZLinkPlacementAllocationState.ACTIVE
                && actor != null
                && actor.state() == ZLinkActorAuthorityPayloadCodec.State.CLOSING;
    }

    public ZLinkActorAuthorityPayloadCodec.ActorAuthority requireActor(String actorId) {
        var actor = decodedAuthority.actor();
        if (actor == null) throw unreadable(ZLinkAuthorityKeyCodec.actor(actorId), null);
        return actor;
    }

    public ZLinkServiceAuthorityPayloadCodec.SpotAuthority requireSpot(String spotId) {
        var spot = decodedAuthority.spot();
        if (spot == null) throw unreadable(ZLinkAuthorityKeyCodec.spot(spotId), null);
        return spot;
    }

    public record DecodedAuthority(
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor,
            ZLinkServiceAuthorityPayloadCodec.SpotAuthority spot) {
        public static DecodedAuthority read(
                byte[] payload, ZLinkPlacementObjectKind kind, String key) {
            var decoded = decode(payload, kind);
            if (decoded == null) throw unreadable(key, null);
            return decoded;
        }

        static DecodedAuthority decode(byte[] payload, ZLinkPlacementObjectKind kind) {
            if (kind == ZLinkPlacementObjectKind.ACTOR) {
                var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload).orElse(null);
                return actor == null ? null : new DecodedAuthority(actor, null);
            }
            var spot = new ZLinkServiceAuthorityPayloadCodec().decode(payload).orElse(null);
            return spot == null ? null : new DecodedAuthority(null, spot);
        }
    }

    static ZLinkFrameworkException unreadable(String authorityKey, Throwable cause) {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DATA_LOST, reportUnreadable(authorityKey, cause), cause);
    }

    static String reportUnreadable(String authorityKey, Throwable cause) {
        var identity = ZLinkAuthorityKeyCodec.decode(authorityKey);
        ZLinkStoreKey storeKey = ZLinkAuthorityKeyCodec.storeKey(authorityKey);
        String message =
                "Unreadable authority record kind="
                        + identity.kind()
                        + " id="
                        + identity.id()
                        + " storeKey="
                        + storeKey.value().replace("\0", "\\0");
        ZLinkTelemetryOwner.log(
                null,
                Logger.getLogger(ZLinkAuthoritySnapshot.class.getName()),
                Level.SEVERE,
                () -> message,
                cause);
        return message;
    }

    @Override
    public byte[] payload() {
        return payload.clone();
    }
}
