/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.locations;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Single read identity and start-order rule shared by {@link ZLinkOwnerLeaseTracker}, {@link
 * ZLinkStoreLocationResolvers}, and {@link ZLinkMeshPeerAuthorityResolver}: a read answer is
 * applied only when it belongs to the current Store epoch and started after the last applied answer
 * of the same kind.
 */
public final class ZLinkOwnerLeaseReadOrder {
    /** Identity captured before a Store read begins. */
    public record ReadIdentity(long storeEpoch, long sequence) {}

    private static final AtomicLong NEXT_SEQUENCE = new AtomicLong();

    private ZLinkOwnerLeaseReadOrder() {}

    static long nextSequence() {
        return NEXT_SEQUENCE.incrementAndGet();
    }

    public static ReadIdentity begin(long storeEpoch) {
        return new ReadIdentity(storeEpoch, nextSequence());
    }

    static boolean shouldApply(long appliedSequence, long candidateSequence) {
        return candidateSequence > appliedSequence;
    }
}
