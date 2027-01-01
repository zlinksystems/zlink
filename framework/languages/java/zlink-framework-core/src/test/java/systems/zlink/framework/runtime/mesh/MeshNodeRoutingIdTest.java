package systems.zlink.framework.runtime.mesh;

import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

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
    void validatedIdCanBeReadWhileItsLaneIsOccupied() throws Exception {
        MeshNodeRegistration node = new MeshNodeRegistration("mesh");
        node.listen();
        node.validate();
        RoutingId expected = node.routingId();
        node.inRoutingIdStateLane(
                () -> {
                    assertSame(expected, node.routingId());
                    return null;
                });
    }
}
