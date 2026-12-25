/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.util.Optional;

/**
 * The owner lease of the host that writes through one repository (Location runtime §6.1). A batch
 * that creates a record without the version of a record it read holds this lease, so a host that
 * does not know yet that the Store was emptied cannot write its old generations again.
 */
final class ZLinkWriterLease {
    private volatile ZLinkLocationOwnerToken token;

    /** Called when the Store confirmed that this host holds {@code claimed}. */
    void hold(ZLinkLocationOwnerToken claimed) {
        token = claimed;
    }

    Optional<ZLinkLocationOwnerToken> token() {
        return Optional.ofNullable(token);
    }

    static ZLinkFrameworkException ended() {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                "This host does not hold the owner lease it writes with");
    }
}
