package systems.zlink.framework.runtime.binding;

import java.time.Duration;
import java.util.function.Consumer;

import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;

/** Test-only access to the concrete binding socket owned by a DEALER adapter. */
public final class ZLinkJavaDealerTestAccess {
    private ZLinkJavaDealerTestAccess() {}

    public static DealerSocket nativeSocket(ZLinkBackendDealerSocket dealer) {
        return (DealerSocket) ((ZLinkJavaSocketBacked) dealer).nativeSocket();
    }

    public static ZLinkBackendAdapterProvider backendFactory(Consumer<DealerSocket> onDealerCreated) {
        var innerFactory = new ZLinkJavaBackendAdapterFactory();
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                var inner = innerFactory.createChannelAdapter(options);
                return new ZLinkChannelBackendAdapter() {
                    @Override
                    public ZLinkBackendContext createContext() {
                        return inner.createContext();
                    }

                    @Override
                    public ZLinkBackendDealerSocket createDealerSocket(
                            ZLinkBackendContext context) {
                        var dealer = inner.createDealerSocket(context);
                        onDealerCreated.accept(nativeSocket(dealer));
                        return dealer;
                    }

                    @Override
                    public ZLinkBackendRouterSocket createRouterSocket(
                            ZLinkBackendContext context) {
                        return inner.createRouterSocket(context);
                    }

                    @Override
                    public ZLinkBackendPublisherSocket createPublisherSocket(
                            ZLinkBackendContext context, Duration sendTimeout) {
                        return inner.createPublisherSocket(context, sendTimeout);
                    }

                    @Override
                    public ZLinkBackendSubscriberSocket createSubscriberSocket(
                            ZLinkBackendContext context) {
                        return inner.createSubscriberSocket(context);
                    }

                    @Override
                    public void bindListener(
                            String channelName, String endpoint, Consumer<String> bind) {
                        inner.bindListener(channelName, endpoint, bind);
                    }
                };
            }

            @Override
            public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
                return innerFactory.createSpotAdapter(options);
            }

            @Override
            public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
                return innerFactory.createMeshAdapter(options);
            }

            @Override
            public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
                return innerFactory.createStreamAdapter(options);
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return innerFactory.createMonitoringAdapter(options);
            }
        };
    }
}
