/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.contracts.core.RoutingId;

import java.util.Objects;

/**
 * Identifies one MeshNode host execution generation for placement exclusion (Location runtime §7).
 */
public record ZLinkPlacementTarget(String meshName, RoutingId rid, long lifecycleGeneration) {
    public ZLinkPlacementTarget {
        Objects.requireNonNull(meshName, "meshName");
        Objects.requireNonNull(rid, "rid");
        if (lifecycleGeneration == 0) {
            throw new IllegalArgumentException("lifecycleGeneration must be nonzero");
        }
    }

    public static ZLinkPlacementTarget of(ZLinkMeshNodeDescriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");
        return new ZLinkPlacementTarget(
                descriptor.meshName(), descriptor.rid(), descriptor.lifecycleGeneration());
    }
}
