/* SPDX-License-Identifier: Elastic-2.0 */

package systems.zlink.framework.runtime.internal.backend;

/** Marks a bound Actor request rejected before its handler turn, so Core owns its terminal. */
public final class ZLinkPreTurnRequestException extends RuntimeException {
    public ZLinkPreTurnRequestException(Throwable cause) {
        super(cause);
    }
}
