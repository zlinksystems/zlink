/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import java.time.Instant;

/** Hears what the answers of the Location Store say about the Store itself. */
public interface ZLinkStoreObserver {
    /** A Store with this ID answered at {@code storeNow}. */
    void storeAnswered(ZLinkStoreId storeId, Instant storeNow);

    /** A read of this host showed that the Store does not hold this lease of it any more. */
    void ownerLeaseEnded(ZLinkLocationOwnerToken token);

    /** An issuing counter became smaller: the Store lost writes (Location Store §1). */
    void storeWentBack(ZLinkStoreId storeId);
}
