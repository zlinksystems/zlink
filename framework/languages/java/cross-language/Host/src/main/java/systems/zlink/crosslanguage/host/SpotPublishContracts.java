package systems.zlink.crosslanguage.host;

/** Packets of the spot-publish stage; names match the C++/.NET/Node peer hosts. */
public final class SpotPublishContracts {
    /** The subscription annotation takes constants; the stage passes the same names. */
    public static final String CHANNEL_NAME = "cross.spot-publish";
    public static final String TOPIC = "projection.updated";

    private SpotPublishContracts() {
    }

    public record TestHostPublishedEvent(String value) {
    }

    public record TestHostProfileSend(String value) {
    }
}
