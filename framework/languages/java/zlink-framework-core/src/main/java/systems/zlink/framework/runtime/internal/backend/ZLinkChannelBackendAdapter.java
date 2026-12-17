package systems.zlink.framework.runtime.internal.backend;

import java.time.Duration;
import java.util.function.Consumer;

public interface ZLinkChannelBackendAdapter {
    ZLinkBackendContext createContext();

    ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context);

    ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context);

    ZLinkBackendPublisherSocket createPublisherSocket(
            ZLinkBackendContext context, Duration sendTimeout);

    ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context);

    default void bindListener(String channelName, String endpoint, Consumer<String> bind) {
        bind.accept(endpoint);
    }
}
