package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkChannelReceiveFlowStateTest {
    @Test
    void serverAndRouteRoutersReceiveAbsoluteStateBeforeExposureAndDeregisterOnClose() {
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry(queue);
        List<ReceiveFlowState> serverStates = new ArrayList<>();
        List<ReceiveFlowState> routeStates = new ArrayList<>();
        ZLinkBackendRouterSocket server = socket(ZLinkBackendRouterSocket.class, serverStates);
        ZLinkBackendRouterSocket route = socket(ZLinkBackendRouterSocket.class, routeStates);

        sockets.registerServer("server", RoutingId.from("server"), server);
        sockets.registerRouteRouter("route", route);
        assertEquals(List.of(ReceiveFlowState.RUNNING), serverStates);
        assertEquals(List.of(ReceiveFlowState.RUNNING), routeStates);

        ZLinkApplicationJobQueue.Permit permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
        permit.queued();
        assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), serverStates);
        assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), routeStates);

        sockets.closeAll();
        permit.close();
        assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), serverStates);
        assertEquals(List.of(ReceiveFlowState.RUNNING, ReceiveFlowState.PAUSED), routeStates);
    }

    @Test
    void initialReceiveFlowFailurePreventsServerSocketPublication() {
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry(queue);
        AtomicInteger flowCalls = new AtomicInteger();
        AtomicInteger closes = new AtomicInteger();
        ZLinkBackendRouterSocket server =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendRouterSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (ignored, method, arguments) -> {
                                    if (method.isDefault() && method.getName().equals("requestTo"))
                                        return java.lang.reflect.InvocationHandler.invokeDefault(
                                                ignored, method, arguments);
                                    if (method.getName().equals("setReceiveFlowState")) {
                                        flowCalls.incrementAndGet();
                                        throw new ZlinkConfigException(ConfigResult.INVALID_STATE);
                                    }
                                    if (method.getName().equals("close")) {
                                        closes.incrementAndGet();
                                        return null;
                                    }
                                    return defaultValue(method.getReturnType());
                                });

        assertThrows(
                ZlinkConfigException.class,
                () -> sockets.registerServer("server", RoutingId.from("server"), server));
        sockets.closeAll();
        assertEquals(1, flowCalls.get());
        assertEquals(0, closes.get());
    }

    @Test
    void alternateRouterBackendCannotSilentlyIgnoreInitialReceiveFlowState() {
        ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0);
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry(queue);
        ZLinkBackendRouterSocket server =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendRouterSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (proxy, method, arguments) ->
                                        method.isDefault()
                                                ? InvocationHandler.invokeDefault(
                                                        proxy, method, arguments)
                                                : defaultValue(method.getReturnType()));

        assertThrows(
                UnsupportedOperationException.class,
                () -> sockets.registerServer("server", RoutingId.from("server"), server));
        assertEquals(1L, queue.pressureMetrics().flowStateConfigFailureCount());
    }

    @SuppressWarnings("unchecked")
    private static <T> T socket(Class<T> type, List<ReceiveFlowState> states) {
        return (T)
                Proxy.newProxyInstance(
                        type.getClassLoader(),
                        new Class<?>[] {type},
                        (ignored, method, arguments) -> {
                            if (method.getName().equals("setReceiveFlowState")) {
                                states.add((ReceiveFlowState) arguments[0]);
                                return null;
                            }
                            return defaultValue(method.getReturnType());
                        });
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == int.class) {
            return 0;
        }
        if (type == double.class) {
            return 0.0d;
        }
        if (type == float.class) {
            return 0.0f;
        }
        if (type == byte.class) {
            return (byte) 0;
        }
        if (type == short.class) {
            return (short) 0;
        }
        if (type == char.class) {
            return '\0';
        }
        return null;
    }
}
