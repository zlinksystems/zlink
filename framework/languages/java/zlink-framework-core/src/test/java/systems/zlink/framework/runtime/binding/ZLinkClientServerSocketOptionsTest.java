package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;

class ZLinkClientServerSocketOptionsTest {

    @Test
    void routerAppliesClientServerTcpLivenessOptionsAndWeight() {
        ZLinkJavaChannelBackendAdapter adapter = new ZLinkJavaChannelBackendAdapter();
        try (ZLinkBackendContext ctx = adapter.createContext();
                ZLinkJavaRouterSocket router =
                        (ZLinkJavaRouterSocket) adapter.createRouterSocket(ctx)) {
            router.configureClientServerTcpLiveness();
            router.setPeerWeight(250);

            RouterSocket nativeRouter = (RouterSocket) router.nativeSocket();
            assertEquals(1, nativeRouter.options().tcpKeepalive());
            assertEquals(5, nativeRouter.options().tcpKeepaliveIdle());
            assertEquals(5, nativeRouter.options().tcpKeepaliveInterval());
            assertEquals(2, nativeRouter.options().tcpKeepaliveCount());
            assertEquals(15_000, nativeRouter.options().tcpMaxRt());
            assertEquals(250, nativeRouter.options().peerWeight());
        }
    }
}
