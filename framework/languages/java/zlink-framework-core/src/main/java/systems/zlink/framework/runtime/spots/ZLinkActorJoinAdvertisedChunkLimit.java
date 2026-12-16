package systems.zlink.framework.runtime.spots;

/** Stable receive floor for the Actor Join Accepted reply. */
public final class ZLinkActorJoinAdvertisedChunkLimit {
    // 05-spot-actor-membership.ko.md:475 and 04-relocation-flow.ko.md:159.
    private static final int CONSERVATIVE_RECEIVE_CHUNK_LIMIT_BYTES = 32 * 1024;

    private ZLinkActorJoinAdvertisedChunkLimit() {}

    public static int conservativeReceiveChunkLimitBytes() {
        return CONSERVATIVE_RECEIVE_CHUNK_LIMIT_BYTES;
    }
}
