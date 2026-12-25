package systems.zlink.framework.runtime.internal.service;

import systems.zlink.contracts.core.RoutingId;

/** Placement inputs for a cold Instance Spot. The received message owns the payload. */
public record ZLinkInstanceActivationRequest(
        String targetSpotId,
        String stableType,
        String targetMeshName,
        RoutingId targetNodeRid,
        long targetNodeGeneration,
        boolean request,
        long deadlineUnixMs) {}
