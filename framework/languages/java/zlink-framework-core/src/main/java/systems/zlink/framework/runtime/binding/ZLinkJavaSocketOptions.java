package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration.RouterSocketConfig;

import java.time.Duration;

final class ZLinkJavaSocketOptions {
    /**
     * The default shutdown deadline is 30 seconds. Keep transport output alive for that bounded
     * window so a reply accepted by a draining Framework socket is not discarded by a zero-linger
     * close.
     */
    private static final Duration FRAMEWORK_LINGER = Duration.ofSeconds(30);

    private static final int CLIENT_SERVER_TCP_KEEPALIVE = 1;
    private static final int CLIENT_SERVER_TCP_KEEPALIVE_IDLE_SECONDS = 5;
    private static final int CLIENT_SERVER_TCP_KEEPALIVE_INTERVAL_SECONDS = 5;
    private static final int CLIENT_SERVER_TCP_KEEPALIVE_COUNT = 2;
    private static final int CLIENT_SERVER_TCP_MAXRT_MILLIS = 15_000;

    private ZLinkJavaSocketOptions() {}

    static <T extends Socket> T configureFrameworkSocket(T socket) {
        socket.options().linger(FRAMEWORK_LINGER);
        return socket;
    }

    static <T extends Socket> T configureClientServerTcpLiveness(T socket) {
        var options = socket.options();
        options.tcpKeepalive(CLIENT_SERVER_TCP_KEEPALIVE);
        options.tcpKeepaliveIdle(CLIENT_SERVER_TCP_KEEPALIVE_IDLE_SECONDS);
        options.tcpKeepaliveInterval(CLIENT_SERVER_TCP_KEEPALIVE_INTERVAL_SECONDS);
        options.tcpKeepaliveCount(CLIENT_SERVER_TCP_KEEPALIVE_COUNT);
        options.tcpMaxRt(CLIENT_SERVER_TCP_MAXRT_MILLIS);
        return socket;
    }

    static RouterSocket configureFrameworkRouterSocket(RouterSocket socket) {
        configureFrameworkSocket(socket);
        socket.options().handover(true);
        return socket;
    }

    static void applyRouterHighWaterMarks(RouterSocket socket, RouterSocketConfig config) {
        if (config.configuredSendHighWaterMark() != null) {
            socket.options().sendHwm(config.configuredSendHighWaterMark());
        }
        if (config.configuredReceiveHighWaterMark() != null) {
            socket.options().recvHwm(config.configuredReceiveHighWaterMark());
        }
    }
}
