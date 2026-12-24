package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Internal descriptor projection consumed by the automatic-connect reconciler. */
public record ZLinkAutoConnectPeer(
        ZLinkAutoConnectType autoConnectType,
        String meshName,
        RoutingId nodeRid,
        ZLinkLocationRole role,
        String endpoint,
        long weight,
        ZLinkFrameworkRuntimeState hostState,
        long generation,
        Map<String, String> metadata,
        List<String> capabilities,
        String ownerId,
        long ownerLeaseGeneration,
        Instant updatedAt,
        ZLinkMeshNodeObjectRole objectRole,
        boolean hasRouteMeshServerChannel) {

    public ZLinkAutoConnectPeer {
        Objects.requireNonNull(hostState, "hostState");
    }

    public ZLinkAutoConnectPeer(
            ZLinkAutoConnectType autoConnectType,
            String meshName,
            RoutingId nodeRid,
            ZLinkLocationRole role,
            String endpoint,
            long weight,
            ZLinkFrameworkRuntimeState hostState,
            long generation,
            Map<String, String> metadata,
            List<String> capabilities,
            String ownerId,
            long ownerLeaseGeneration,
            Instant updatedAt) {
        this(
                autoConnectType,
                meshName,
                nodeRid,
                role,
                endpoint,
                weight,
                hostState,
                generation,
                metadata,
                capabilities,
                ownerId,
                ownerLeaseGeneration,
                updatedAt,
                ZLinkMeshNodeObjectRole.NONE,
                false);
    }

    public boolean draining() {
        return hostState != ZLinkFrameworkRuntimeState.SERVING;
    }
}
