/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.testing;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseReleaseResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** A MeshNode lifecycle that ended without removing its descriptor. */
public final class ZLinkEndedLifecycleFixture {
    private ZLinkEndedLifecycleFixture() {}

    /**
     * Leaves the descriptor of a node whose owner lease is gone, so the next host with this RID has
     * to wait for the previous owner (MeshNode §3.3).
     */
    public static void leaveDescriptor(ZLinkLocationStore store, String meshName, RoutingId rid) {
        var repository = new ZLinkProviderLocationRepository(store);
        var owner =
                ((ZLinkOwnerLeaseClaimed)
                                repository
                                        .claimOwnerLease("ended-owner", Duration.ofMinutes(1))
                                        .toCompletableFuture()
                                        .join())
                        .token();
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        meshName,
                        rid,
                        1,
                        1,
                        "tcp://127.0.0.1:7000",
                        Map.of(),
                        1,
                        List.of(),
                        ZLinkMeshNodeObjectRole.NONE,
                        Optional.empty(),
                        0,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 100),
                                new ZLinkCapacityUsage(0, 0, 100),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 64),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "ended-security",
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        Instant.EPOCH);
        var status =
                repository
                        .updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .join()
                        .status();
        var released = repository.releaseOwnerLease(owner).toCompletableFuture().join();
        if (status != ZLinkLocationWriteStatus.STORED
                || released != ZLinkOwnerLeaseReleaseResult.RELEASED)
            throw new IllegalStateException("descriptor " + status + ", lease " + released);
    }
}
