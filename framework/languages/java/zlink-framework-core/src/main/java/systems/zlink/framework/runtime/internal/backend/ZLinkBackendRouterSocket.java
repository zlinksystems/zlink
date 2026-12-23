package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

public interface ZLinkBackendRouterSocket
        extends ZLinkBackendConnectableSocket, ZLinkBackendReceiveSocket {
    void setChannelName(String channelName);

    default void configureClientServerTcpLiveness() {}

    void setRoutingId(RoutingId routingId);

    void setConnectRoutingId(RoutingId routingId);

    void setProbe(boolean enabled);

    long maxMessageSize();

    void setMaxMessageSize(long value);

    int peerWeight();

    void setPeerWeight(int weight);

    default void setLinger(Duration linger) {}

    default void enableClientServerMonitor() {}

    default ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
        return null;
    }

    default Duration sendTimeout() {
        return Duration.ofSeconds(1);
    }

    default void setSendTimeout(Duration timeout) {}

    default String lastEndpoint() {
        return "";
    }

    /** Ends the receive owner's current or next wait without closing the socket. */
    default void wakeReceive() {}

    boolean recv(Received target, ZLinkBackendRecvMode mode);

    CompletionStage<Void> send(RoutingId routingId, List<Message> parts);

    void reply(RoutingId routingId, long requestSeq, List<Message> parts);

    default void disconnectPeer(RoutingId routingId) {
        throw new UnsupportedOperationException("router peer disconnect is not available");
    }

    /** Applies the host's absolute paired-socket receive-flow state. */
    default void setReceiveFlowState(ReceiveFlowState state) {
        throw new UnsupportedOperationException(
                "paired router receive-flow control is not available");
    }

    CompletionStage<ZLinkBackendReceived> request(
            RoutingId routingId,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission);

    /** Reports to an existing logical request entry without registering another one. */
    default CompletionStage<?> requestTo(
            RoutingId routingId,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            BiConsumer<ZLinkBackendReceived, Throwable> terminal) {
        var reply = request(routingId, parts, timeout, requestAdmission);
        reply.whenComplete(terminal);
        return reply;
    }
}
