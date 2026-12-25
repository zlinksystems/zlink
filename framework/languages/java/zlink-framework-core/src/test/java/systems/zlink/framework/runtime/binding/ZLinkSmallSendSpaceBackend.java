/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;

/** The real backend, whose Server sockets keep little unsent data for each Client. */
public final class ZLinkSmallSendSpaceBackend implements ZLinkBackendAdapterProvider {
    private static final int SEND_SPACE_BYTES = 64 * 1024;

    private final ZLinkJavaBackendAdapterFactory real = new ZLinkJavaBackendAdapterFactory();

    @Override
    public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
        ZLinkChannelBackendAdapter channels = real.createChannelAdapter(options);
        return (ZLinkChannelBackendAdapter)
                Proxy.newProxyInstance(
                        ZLinkChannelBackendAdapter.class.getClassLoader(),
                        new Class<?>[] {ZLinkChannelBackendAdapter.class},
                        (proxy, method, arguments) -> {
                            Object result;
                            try {
                                result = method.invoke(channels, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                            if (result instanceof ZLinkBackendRouterSocket router) {
                                var socket = ((ZLinkJavaSocketBacked) router).nativeSocket();
                                socket.options().sendHwm(SEND_SPACE_BYTES);
                                socket.options().sendBuffer(SEND_SPACE_BYTES);
                            }
                            return result;
                        });
    }

    @Override
    public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
        return real.createSpotAdapter(options);
    }

    @Override
    public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
        return real.createMeshAdapter(options);
    }

    @Override
    public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
        return real.createStreamAdapter(options);
    }

    @Override
    public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
            ZLinkBackendAdapterOptions options) {
        return real.createMonitoringAdapter(options);
    }
}
