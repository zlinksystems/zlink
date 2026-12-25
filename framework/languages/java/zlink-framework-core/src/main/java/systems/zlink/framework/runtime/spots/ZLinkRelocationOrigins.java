package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode.PeerAuthorityFence;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Remembers which node moved each object here. During Message Follow that node, and no other, may
 * still send messages with the owner generation it had before the move. The object's next move does
 * not end this, so a chain of moves passes a message on one node at a time.
 */
final class ZLinkRelocationOrigins {
    private final ConcurrentHashMap<Moved, Origin> origins = new ConcurrentHashMap<>();

    /** Call before the queue that holds early messages closes, so that no message falls between. */
    void remember(ZLinkSpotRetireControl.StageRequest request, Map<String, Long> generations) {
        for (var participant : request.participants()) {
            origins.put(
                    new Moved(
                            participant.objectKind() == ZLinkPlacementObjectKind.ACTOR.value(),
                            participant.objectId(),
                            participant.objectGeneration(),
                            participant.sourceAuthorityOwnerGeneration()),
                    new Origin(
                            request.fence().aggregateId(),
                            request.sourceNodeRid(),
                            request.sourceNodeGeneration(),
                            generations.get(participant.authorityKey())));
        }
    }

    /**
     * The generation this node received with the move when the message comes from the origin of
     * that move, otherwise the message's own generation.
     */
    long ownerGeneration(
            PeerAuthorityFence sender,
            boolean actor,
            String objectId,
            long objectGeneration,
            long ownerGeneration) {
        // Every message asks, and most nodes hold no object that moved here.
        if (origins.isEmpty()) return ownerGeneration;
        var origin = origins.get(new Moved(actor, objectId, objectGeneration, ownerGeneration));
        return origin != null
                        && origin.nodeRid().equals(sender.sourceNodeRid())
                        && origin.nodeGeneration() == sender.sourceNodeGeneration()
                ? origin.ownerGeneration()
                : ownerGeneration;
    }

    void forgetRelocation(UUID relocationId) {
        origins.values().removeIf(origin -> origin.relocationId().equals(relocationId));
    }

    void forgetObject(boolean actor, String objectId, long objectGeneration) {
        origins.keySet()
                .removeIf(
                        moved ->
                                moved.actor() == actor
                                        && moved.objectId().equals(objectId)
                                        && moved.objectGeneration() == objectGeneration);
    }

    private record Moved(
            boolean actor, String objectId, long objectGeneration, long sourceOwnerGeneration) {}

    private record Origin(
            UUID relocationId, RoutingId nodeRid, long nodeGeneration, long ownerGeneration) {}
}
