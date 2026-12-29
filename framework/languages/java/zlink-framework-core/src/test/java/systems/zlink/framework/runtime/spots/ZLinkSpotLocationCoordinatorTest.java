package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

final class ZLinkSpotLocationCoordinatorTest {
    @Test
    void sameFixedNodeRidKeepsBothMeshLocations() {
        var coordinator = new ZLinkSpotLocationCoordinator();
        RoutingId sharedRid = RoutingId.from("shared-node");

        coordinator.registerNode("Red", sharedRid, "entry", 1, "red-endpoint", true);
        coordinator.registerNode("Green", sharedRid, "entry", 1, "green-endpoint", true);

        assertEquals("Red", coordinator.publisherChannelName("Red"));
        assertEquals("Green", coordinator.publisherChannelName("Green"));
    }
}
