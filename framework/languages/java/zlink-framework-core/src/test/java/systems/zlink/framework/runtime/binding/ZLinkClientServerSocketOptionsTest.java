package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;

import java.time.Duration;

class ZLinkClientServerSocketOptionsTest {

    @Test
    void streamStartsWithOneSecondLingerAndTakesTheCloseLinger() {
        var adapter = new ZLinkJavaStreamBackendAdapter(null);
        try (var context = new ZLinkJavaChannelBackendAdapter().createContext();
                var stream = (ZLinkJavaStreamSocket) adapter.createStreamSocket(context, null)) {
            assertEquals(Duration.ofSeconds(1), stream.nativeSocket().options().linger());

            stream.setLinger(Duration.ofMillis(250));
            assertEquals(Duration.ofMillis(250), stream.nativeSocket().options().linger());

            stream.setLinger(Duration.ZERO);
            assertEquals(Duration.ZERO, stream.nativeSocket().options().linger());
        }
    }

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

    @Test
    void routerAppliesConfiguredCloseLinger() {
        ZLinkJavaChannelBackendAdapter adapter = new ZLinkJavaChannelBackendAdapter();
        try (ZLinkBackendContext ctx = adapter.createContext();
                ZLinkJavaRouterSocket router =
                        (ZLinkJavaRouterSocket) adapter.createRouterSocket(ctx)) {
            RouterSocket nativeRouter = (RouterSocket) router.nativeSocket();
            router.setLinger(Duration.ofMillis(1250));
            assertEquals(Duration.ofMillis(1250), nativeRouter.options().linger());

            router.setLinger(Duration.ZERO);
            assertEquals(Duration.ZERO, nativeRouter.options().linger());
        }
    }
}
