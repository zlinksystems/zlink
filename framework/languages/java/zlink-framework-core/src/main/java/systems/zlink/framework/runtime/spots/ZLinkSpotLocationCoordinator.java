package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

final class ZLinkSpotLocationCoordinator {
    private final Map<String, NodeLocation> nodes = new HashMap<>();
    private ZLinkLocationLifecycle lifecycle;

    void registerNode(
            String meshName,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            String routeEndpoint,
            boolean publisherEnabled) {
        nodes.put(
                meshName,
                new NodeLocation(
                        meshName,
                        nodeRid,
                        entrySpotId,
                        entrySpotGeneration,
                        routeEndpoint,
                        publisherEnabled));
    }

    void setLifecycle(ZLinkLocationLifecycle lifecycle) {
        this.lifecycle = lifecycle;
    }

    ZLinkUnconfirmedReservationTracker unconfirmedReservationTracker() {
        return lifecycle == null
                ? ZLinkUnconfirmedReservationTracker.NOOP
                : lifecycle.unconfirmedReservationTracker();
    }

    CompletionStage<Void> settleEndedCreation(String authorityKey) {
        return lifecycle == null
                ? CompletableFuture.completedFuture(null)
                : lifecycle.settleEndedCreation(authorityKey);
    }

    boolean isOwnerLeaseValid(ZLinkLocationOwnerToken owner) {
        return lifecycle != null && lifecycle.isOwnerLeaseValid(owner);
    }

    /** Null on a host without a Location Store: no lease can end its creations. */
    ZLinkLocationRuntime.Creation startCreation() {
        return lifecycle == null ? null : lifecycle.startCreation();
    }

    Optional<Instant> ownerAdmissionDeadline(ZLinkLocationOwnerToken owner) {
        var current = lifecycle;
        return current == null ? Optional.empty() : current.ownerAdmissionDeadline(owner);
    }

    String publisherChannelName(String meshName) {
        NodeLocation node = nodes.get(meshName);
        return node != null && node.publisherEnabled() ? node.meshName() : null;
    }

    CompletionStage<Void> claimEntrySpotsAsync() {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (NodeLocation node : nodes.values()) {
            chain =
                    chain.thenCompose(
                            ignored -> claimEntrySpotAsync(node).thenApply(status -> null));
        }
        return chain;
    }

    CompletionStage<Void> releaseUserSpotAsync(String meshName, String spotId) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        NodeLocation node = nodes.get(meshName);
        if (node == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.releaseSpot(meshName, spotId);
    }

    CompletionStage<Void> releaseEntrySpotAsync(String meshName) {
        NodeLocation node = nodes.get(meshName);
        if (lifecycle == null || node == null || !node.hasRouteEndpoint()) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.releaseSpot(meshName, node.entrySpotId());
    }

    private CompletionStage<ZLinkLocationWriteStatus> claimEntrySpotAsync(NodeLocation node) {
        if (!node.hasRouteEndpoint() || lifecycle == null) {
            return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
        }
        return lifecycle.claimSpot(
                node.meshName(),
                node.entrySpotId(),
                node.entrySpotGeneration(),
                null,
                node.nodeRid(),
                ZLinkSpotKind.ENTRY,
                node.routeEndpoint(),
                null);
    }

    private record NodeLocation(
            String meshName,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            String routeEndpoint,
            boolean publisherEnabled) {

        boolean hasRouteEndpoint() {
            return routeEndpoint != null && !routeEndpoint.isBlank();
        }
    }
}
