/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

public final class ZLinkExecutionRightTestAccess {
    private ZLinkExecutionRightTestAccess() {}

    public static int pendingAdmissions(ZLinkExecutionRight right) {
        return right.pendingAdmissions();
    }

    public static void underLock(ZLinkExecutionRight right, Runnable work) {
        right.underLock(work);
    }
}
