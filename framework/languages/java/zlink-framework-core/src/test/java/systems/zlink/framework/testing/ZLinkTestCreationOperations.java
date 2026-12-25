/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.testing;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;

import java.util.concurrent.atomic.AtomicLong;

/** Generates distinct operation identities for reservation unit tests. */
public final class ZLinkTestCreationOperations {
    private static final RoutingId SOURCE = RoutingId.from("test-src");
    private static final AtomicLong SEQUENCE = new AtomicLong(1);

    private ZLinkTestCreationOperations() {}

    public static ZLinkCreationOperationIdentity next() {
        return new ZLinkCreationOperationIdentity(SOURCE, 1, 1, SEQUENCE.getAndIncrement());
    }

    public static ZLinkCreationOperationIdentity forKind(ZLinkPlacementObjectKind kind) {
        return kind == ZLinkPlacementObjectKind.INSTANCE_SPOT ? null : next();
    }
}
