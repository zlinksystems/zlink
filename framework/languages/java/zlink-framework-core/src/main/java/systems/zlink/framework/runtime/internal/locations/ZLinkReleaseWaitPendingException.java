package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

/**
 * MeshNode §3.3: a fixed RID claim is inside the release wait of the previous owner lease. The
 * claim is retried at a later renewal; until the wait ends this is an expected state, not a Store
 * failure.
 */
public final class ZLinkReleaseWaitPendingException extends ZLinkFrameworkException {
    public ZLinkReleaseWaitPendingException() {
        super(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                "MeshNode fixed RID claim is within its release wait");
    }
}
