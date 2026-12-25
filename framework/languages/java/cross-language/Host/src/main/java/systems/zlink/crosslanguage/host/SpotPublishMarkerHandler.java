package systems.zlink.crosslanguage.host;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import systems.zlink.crosslanguage.host.SpotPublishContracts.TestHostProfileSend;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;

public final class SpotPublishMarkerHandler
    implements ZLinkSpotPacketHandler<RelocationUserSpot, TestHostProfileSend> {
    private final EventSink sink;

    public SpotPublishMarkerHandler(EventSink sink) {
        this.sink = sink;
    }

    @Override
    public CompletionStage<Void> handle(RelocationUserSpot spot, TestHostProfileSend message) {
        sink.append("spot-publish-marker|" + message.value());
        return CompletableFuture.completedFuture(null);
    }
}
