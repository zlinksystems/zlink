/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

/**
 * Tracks reservations whose submitted {@code Reserve} writes have not all been confirmed so the
 * owning target removes late writes on its existing owner lease renewals (Location Runtime §7,
 * §7.1).
 */
public interface ZLinkUnconfirmedReservationTracker {
    Write NOOP_WRITE =
            new Write() {
                @Override
                public void answered() {}

                @Override
                public void unanswered() {}
            };

    Handle NOOP_HANDLE =
            new Handle() {
                @Override
                public Write writeSubmitted() {
                    return NOOP_WRITE;
                }

                @Override
                public boolean tryContinue() {
                    return true;
                }

                @Override
                public void markCreationFinished() {}

                @Override
                public void finishProcessing() {}

                @Override
                public void finishUnconfirmedCleanup() {}
            };

    ZLinkUnconfirmedReservationTracker NOOP = (authorityKey, reservationId, owner) -> NOOP_HANDLE;

    Handle track(String authorityKey, String reservationId, ZLinkLocationOwnerToken owner);

    /** Ends tracking when the creation of a previously unconfirmed reservation finishes. */
    default void finishReservation(String reservationId) {}

    /** Releases a continued reservation after its creation ended without a confirmed outcome. */
    default void releaseUnconfirmedReservation(String reservationId) {}

    interface Write {
        /** Marks this submitted write as having received a definitive Store answer. */
        void answered();

        /** Marks this submitted write as having received no answer (outcome unknown). */
        void unanswered();
    }

    interface Handle {
        /**
         * Records a single {@code Reserve} write submitted to the Store. Returns {@code null} if
         * renewal cleanup has already started or finished for this reservation.
         */
        Write writeSubmitted();

        /**
         * Claims the reservation so creation may continue with it. Returns {@code false} once
         * renewal cleanup has started or finished for this reservation.
         */
        boolean tryContinue();

        /**
         * Marks that the reservation applied and its creation finished (or its deletion was
         * confirmed), ending tracking.
         */
        void markCreationFinished();

        /**
         * Marks that creation processing ended without confirming completion. Resolves tracking
         * only when every submitted write received an answer; otherwise keeps the reservation
         * tracked for renewal cleanup.
         */
        void finishProcessing();

        /**
         * Marks that a reservation was confirmed in the Store but its local abort did not confirm
         * deletion, so renewal cleanup must still remove it.
         */
        default void finishUnconfirmedCleanup() {
            finishProcessing();
        }
    }
}
