package systems.zlink.crosslanguage.host;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import systems.zlink.crosslanguage.host.SpotPublishContracts.TestHostPublishedEvent;
import systems.zlink.framework.handlers.ZLinkSpotSubscription;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;

@ZLinkSpotSubscription(
    channelName = SpotPublishContracts.CHANNEL_NAME, topic = SpotPublishContracts.TOPIC)
public final class SpotPublishHandler
    implements ZLinkSpotSubscriptionHandler<RelocationUserSpot, TestHostPublishedEvent> {
    private final EventSink sink;

    public SpotPublishHandler(EventSink sink) {
        this.sink = sink;
    }

    @Override
    public CompletionStage<Void> handle(RelocationUserSpot spot, TestHostPublishedEvent event) {
        sink.append("spot-publish-received|" + event.value());
        return CompletableFuture.completedFuture(null);
    }
}
