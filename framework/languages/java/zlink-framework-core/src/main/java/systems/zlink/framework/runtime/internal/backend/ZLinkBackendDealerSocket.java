package systems.zlink.framework.runtime.internal.backend;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.ConnectionAttempt;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

public interface ZLinkBackendDealerSocket
        extends ZLinkBackendConnectableSocket, ZLinkBackendReceiveSocket {
    int EVENT_READABLE = 1;
    int EVENT_OWNER_WAKE = 4;
    int EVENT_CONNECTION_CHANGED = 8;
    int EVENT_MONITOR_READY = 16;

    void setChannelName(String channelName);

    default void configureClientServerOptions(RoutingId routingId) {}

    default boolean supportsClientServerPoller() {
        return false;
    }

    default void enableClientServerPoller() {}

    default int waitForClientServerEvents(Duration timeout) {
        return waitForReadable(timeout) ? EVENT_READABLE : 0;
    }

    default void signalClientServerPoller() {}

    default List<ConnectionAttempt> connectionAttemptsSnapshot() {
        return List.of();
    }

    default ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
        return null;
    }

    default boolean recvDontWait(Received target) {
        ZLinkBackendReceived received = recv(ZLinkBackendRecvMode.DONT_WAIT);
        if (received == null) {
            return false;
        }
        received.close();
        return true;
    }

    CompletionStage<Void> send(List<Message> parts);

    /** Submits a single-part ClientServer record without wrapping in a list or locking. */
    default CompletionStage<Void> sendDirect(Message record) {
        return send(List.of(record));
    }

    /**
     * Submits a single-part ClientServer request directly to Core, returning the binding {@link
     * RequestSubmission} when available, or {@code null} for fake/non-native dealers.
     */
    default RequestSubmission submitRequestDirect(Message record, Duration timeout) {
        return null;
    }

    ZLinkBackendReceived recv(ZLinkBackendRecvMode mode);

    CompletionStage<ZLinkBackendReceived> request(
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission);

    /** Reports to an existing logical request entry without registering another one. */
    default CompletionStage<?> requestTo(
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            BiConsumer<ZLinkBackendReceived, Throwable> terminal) {
        var reply = request(parts, timeout, requestAdmission);
        reply.whenComplete(terminal);
        return reply;
    }
}
