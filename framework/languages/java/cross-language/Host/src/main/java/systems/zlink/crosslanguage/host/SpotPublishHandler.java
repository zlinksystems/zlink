package systems.zlink.crosslanguage.host;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import systems.zlink.crosslanguage.host.SpotPublishContracts.TestHostPublishedEvent;
import systems.zlink.framework.handlers.ZLinkSpotSubscription;
import systems.zlink.framework.spots.ZLinkSpotSubscriptionHandler;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;

@ZLinkSpotSubscription(
    channelName = SpotPublishContracts.CHANNEL_NAME, topic = SpotPublishContracts.TOPIC)
public final class SpotPublishHandler
    implements ZLinkSpotSubscriptionHandler<RelocationUserSpot, TestHostPublishedEvent> {
    private final EventSink sink;

    public SpotPublishHandler(EventSink sink) {
        this.sink = sink;
    }

    // The runtime calls the overload with the context.
    @Override
    public CompletionStage<Void> handle(RelocationUserSpot spot, TestHostPublishedEvent event) {
        return CompletableFuture.failedFuture(
                new IllegalStateException("a publish must carry its context"));
    }

    @Override
    public CompletionStage<Void> handle(
            RelocationUserSpot spot, TestHostPublishedEvent event, ZLinkPublishMessageContext context) {
        sink.append("spot-publish-received|" + event.value() + "|metadata="
                + context.metadata().getOrDefault("spot-publish-key", "missing"));
        return CompletableFuture.completedFuture(null);
    }
}
