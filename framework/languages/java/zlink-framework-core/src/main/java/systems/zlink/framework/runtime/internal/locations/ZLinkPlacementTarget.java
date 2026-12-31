/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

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

    /** Discovery completed, but no run survived this call's exclusions. */
    public static final class CandidatesExhausted extends ZLinkFrameworkException {
        public CandidatesExhausted() {
            super(ZLinkFrameworkErrorKind.UNAVAILABLE, "No remaining Instance Spot candidate");
        }
    }

    public enum Refusal {
        EXCLUDE_RUN,
        READ_AUTHORITY,
        TERMINAL
    }

    /** Location runtime §7. Classify only an explicit placement reply. */
    public static Refusal refusal(int code) {
        return switch (code) {
            case FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE -> Refusal.EXCLUDE_RUN;
            case FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                    FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                    FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE ->
                    Refusal.READ_AUTHORITY;
            default -> Refusal.TERMINAL;
        };
    }
}
