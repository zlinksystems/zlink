/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

/**
 * Tracks reservation IDs whose {@code Reserve} outcome is unknown so the owning target removes late
 * writes on its existing owner lease renewals (Location Runtime §7, §7.1).
 */
public interface ZLinkUnconfirmedReservationTracker {
    ZLinkUnconfirmedReservationTracker NOOP =
            (authorityKey, reservationId, owner) ->
                    new Handle() {
                        @Override
                        public void writeSubmitted() {}

                        @Override
                        public void writeReturned() {}

                        @Override
                        public void settled() {}
                    };

    Handle track(String authorityKey, String reservationId, ZLinkLocationOwnerToken owner);

    interface Handle {
        void writeSubmitted();

        void writeReturned();

        /** Marks the reservation ID settled (applied and finished/aborted, or definitely lost). */
        void settled();
    }
}
