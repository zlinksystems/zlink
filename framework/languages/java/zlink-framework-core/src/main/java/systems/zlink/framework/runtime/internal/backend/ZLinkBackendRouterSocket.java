package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.contracts.sockets.RouterRoute;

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

    boolean recv(Received target, ZLinkBackendRecvMode mode);

    /**
     * Whether the last {@link #waitForReadable} reported that a refused submit is worth another
     * try. The receive owner reads it.
     */
    default boolean sendReady() {
        return false;
    }

    /**
     * Whether the last {@link #waitForReadable} reported a pending monitor event. Defaults to
     * {@code true} so test fakes that do not track monitor readiness still drain monitor events.
     */
    default boolean monitorReady() {
        return true;
    }

    /** Ends the current or the next {@link #waitForReadable} of the receive owner. */
    default void wakeReceiveOwner() {}

    /** Sets whether {@link #waitForReadable} waits for records. The receive owner calls it. */
    default void setReadableEnabled(boolean enabled) {}

    /** Sets whether {@link #waitForReadable} waits for send space. The receive owner calls it. */
    default void setSendReadyEnabled(boolean enabled) {}

    /** The route that Core selects now for each peer. Only the receive owner may read it. */
    default List<RouterRoute> routes() {
        return List.of();
    }

    CompletionStage<Void> send(RoutingId routingId, List<Message> parts);

    void reply(RoutingId routingId, long requestSeq, List<Message> parts);

    /**
     * Submits a reply to the connection that carried the request of {@code token}. The message is
     * consumed on success only.
     */
    default void reply(RoutingId routingId, ReplyToken token, Message reply) {
        throw new UnsupportedOperationException("router token reply is not available");
    }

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
