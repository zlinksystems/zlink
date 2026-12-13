package systems.zlink.framework.runtime.binding;

import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;

import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Test-only constructor access for the Java mesh backend lane. */
public final class ZLinkJavaBackendAdapterFactoryTestAccess {
    private ZLinkJavaBackendAdapterFactoryTestAccess() {}

    public static ZLinkBackendAdapterProvider withRawSpotStateLaneFactory(
            Supplier<ZLinkStateLane> factory) {
        return new ZLinkJavaBackendAdapterFactory(factory);
    }

    public static ZLinkBackendAdapterProvider withMeshRequestClock(LongSupplier nanoTime) {
        var delegate = new ZLinkJavaBackendAdapterFactory();
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createChannelAdapter(options);
            }

            @Override
            public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
                return delegate.createSpotAdapter(options);
            }

            @Override
            public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
                return (context, meshName) ->
                        new ZLinkJavaRawMeshNode(
                                ((ZLinkJavaContext) context).nativeContext(),
                                meshName,
                                System::currentTimeMillis,
                                nanoTime,
                                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT);
            }

            @Override
            public ZLinkStreamBackendAdapter createStreamAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createStreamAdapter(options);
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createMonitoringAdapter(options);
            }
        };
    }
}
