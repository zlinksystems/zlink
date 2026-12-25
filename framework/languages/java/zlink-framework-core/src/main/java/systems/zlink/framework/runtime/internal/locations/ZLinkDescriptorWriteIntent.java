package systems.zlink.framework.runtime.internal.locations;

/** Internal descriptor write intent shared by the location repositories. */
public interface ZLinkDescriptorWriteIntent {
    boolean isNewClaim();

    boolean isFixedRidNewClaim();

    /** Whether a new claim may replace the descriptor of another node whose lease has ended. */
    default boolean replacesEndedOwner() {
        return true;
    }

    /**
     * A running host with an automatic RID publishes under a new OwnerId (Location runtime §5.1).
     * Only its own descriptor may be replaced: any other one means that the RID is taken.
     */
    enum AutomaticRidRejoin implements ZLinkDescriptorWriteIntent {
        AUTOMATIC_RID_REJOIN;

        @Override
        public boolean isNewClaim() {
            return true;
        }

        @Override
        public boolean isFixedRidNewClaim() {
            return false;
        }

        @Override
        public boolean replacesEndedOwner() {
            return false;
        }
    }

    enum FixedRidNewClaim implements ZLinkDescriptorWriteIntent {
        FIXED_RID_NEW_CLAIM;

        @Override
        public boolean isNewClaim() {
            return true;
        }

        @Override
        public boolean isFixedRidNewClaim() {
            return true;
        }
    }
}
