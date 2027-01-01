package systems.zlink.framework.runtime.mesh;

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

final class MeshNodeRoutingIdTest {
    @Test
    void prefixChangeInvalidatesGeneratedIdBeforeStartup() {
        MeshNodeRegistration node = new MeshNodeRegistration("mesh");
        node.listen();
        node.validate();
        RoutingId initial = node.routingId();
        node.setRoutingIdPrefix("updated");
        assertNotSame(initial, node.routingId());
        assertTrue(node.routingId().toString().startsWith("updated-"));
    }

    @Test
    void startupRejectsBothWaysOfReplacingTheId() {
        MeshNodeRegistration node = new MeshNodeRegistration("mesh");
        node.freezeRoutingId();
        RoutingId expected = node.routingId();
        assertThrows(ZLinkConfigurationException.class, () -> node.setRoutingIdPrefix("late"));
        assertThrows(
                ZLinkConfigurationException.class, () -> node.setRoutingId(RoutingId.from("late")));
        assertSame(expected, node.routingId());
    }

    @Test
    void validatedIdCanBeReadWhileItsLaneIsOccupied() throws Exception {
        MeshNodeRegistration node = new MeshNodeRegistration("mesh");
        node.listen();
        node.validate();
        node.freezeRoutingId();
        RoutingId expected = node.routingId();
        var field = MeshNodeRegistration.class.getDeclaredField("routingIdStateLane");
        field.setAccessible(true);
        ZLinkStateLane lane = (ZLinkStateLane) field.get(node);
        lane.awaitResult(
                () -> {
                    assertSame(expected, node.routingId());
                    return null;
                });
    }
}
