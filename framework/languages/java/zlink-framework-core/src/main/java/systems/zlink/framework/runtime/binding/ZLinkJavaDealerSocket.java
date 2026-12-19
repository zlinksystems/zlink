package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEvent;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

final class ZLinkJavaDealerSocket implements ZLinkBackendDealerSocket, ZLinkJavaSocketBacked {
    private final DealerSocket socket;
    private final Object controlLock = new Object();
    private volatile ZLinkJavaSocketReceivePoller receivePoller;
    private volatile SocketMonitor monitor;

    ZLinkJavaDealerSocket(DealerSocket socket) {
        this.socket = socket;
        this.receivePoller = new ZLinkJavaSocketReceivePoller(socket);
    }

    @Override
    public Socket nativeSocket() {
        return socket;
    }

    @Override
    public String name() {
        return "dealer";
    }

    @Override
    public void configureClientServerOptions(RoutingId routingId) {
        synchronized (controlLock) {
            if (routingId != null) {
                socket.setRoutingId(routingId);
            }
            socket.options().immediate(true);
            socket.options().linger(Duration.ZERO);
            socket.options().probe(false);
            ZLinkJavaSocketOptions.configureClientServerTcpLiveness(socket);
        }
    }

    @Override
    public void enableClientServerPoller(ZLinkMonitoringBackendAdapter monitoringBackend) {
        synchronized (controlLock) {
            if (monitor != null) {
                return;
            }
            ZLinkJavaSocketReceivePoller previous = receivePoller;
            ZLinkJavaSocketReceivePoller csPoller =
                    ZLinkJavaSocketReceivePoller.wakeableWithConnections(socket);
            SocketMonitor opened =
                    socket.monitorOpen(
                            MonitorEventType.CONNECTION_READY,
                            MonitorEventType.DISCONNECTED,
                            MonitorEventType.PEER_WEIGHT_CHANGED,
                            MonitorEventType.HANDSHAKE_FAILED_NO_DETAIL,
                            MonitorEventType.HANDSHAKE_FAILED_PROTOCOL,
                            MonitorEventType.HANDSHAKE_FAILED_AUTH,
                            MonitorEventType.CLOSED);
            previous.close();
            csPoller.attachMonitor(opened);
            csPoller.ensureRegistered();
            receivePoller = csPoller;
            monitor = opened;
        }
    }

    @Override
    public int waitForClientServerEvents(Duration timeout) {
        return receivePoller.waitForReady(timeout);
    }

    @Override
    public void signalClientServerPoller() {
        receivePoller.signal();
    }

    @Override
    public List<ConnectionAttempt> connectionAttemptsSnapshot() {
        return socket.connectionAttemptsSnapshot();
    }

    @Override
    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
        SocketMonitor current = monitor;
        if (current == null) {
            return null;
        }
        MonitorEvent event = current.recv(RecvFlags.DONT_WAIT);
        return event == null ? null : ZLinkJavaSocketMonitor.fromMonitorEvent(event);
    }

    @Override
    public boolean recvDontWait(Received target) {
        return ZLinkJavaSocketSupport.recvOrNoData(() -> socket.recv(target, RecvFlags.DONT_WAIT));
    }

    @Override
    public void bind(String endpoint) {
        synchronized (controlLock) {
            socket.bind(endpoint);
            receivePoller.ensureRegistered();
        }
    }

    @Override
    public void connect(String endpoint) {
        synchronized (controlLock) {
            socket.connect(endpoint);
            receivePoller.ensureRegistered();
        }
    }

    @Override
    public void disconnect(String endpoint) {
        synchronized (controlLock) {
            socket.disconnect(endpoint);
        }
    }

    @Override
    public void setChannelName(String channelName) {
        ZLinkJavaSocketSupport.validateChannelName(channelName);
    }

    @Override
    public boolean waitForReadable(Duration timeout) {
        return receivePoller.waitForReadable(timeout);
    }

    @Override
    public CompletionStage<Void> send(List<Message> parts) {
        var operation = socket.send().message(parts.get(0));
        for (int i = 1; i < parts.size(); i++) {
            operation.message(parts.get(i));
        }
        SendSubmission submission = operation.submit();
        if (submission.result() == SubmitResult.OK) {
            return ZLinkOneWayCalls.immediateAdmission();
        }
        if (submission.result() == SubmitResult.BACKPRESSURED) {
            return submission.admitted();
        }
        return ZLinkOneWayCalls.adaptOneWay(
                CompletableFuture.failedFuture(
                        new systems.zlink.contracts.errors.ZlinkSubmitException(
                                submission.result())),
                true);
    }

    @Override
    public CompletionStage<Void> sendDirect(Message record) {
        SendSubmission submission = socket.send().message(record).submit();
        if (submission.result() == SubmitResult.OK) {
            return ZLinkOneWayCalls.immediateAdmission();
        }
        if (submission.result() == SubmitResult.BACKPRESSURED) {
            return submission.admitted();
        }
        return ZLinkOneWayCalls.adaptOneWay(
                CompletableFuture.failedFuture(
                        new systems.zlink.contracts.errors.ZlinkSubmitException(
                                submission.result())),
                true);
    }

    @Override
    public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
        return socket.request().message(record).timeout(timeout).submit();
    }

    @Override
    public CompletionStage<ZLinkBackendReceived> request(
            List<Message> parts, Duration timeout, CompletableFuture<Void> requestAdmission) {
        CompletableFuture<ZLinkBackendReceived> result = new CompletableFuture<>();
        requestTo(
                parts,
                timeout,
                requestAdmission,
                (received, failure) -> {
                    if (failure != null) {
                        result.completeExceptionally(failure);
                    } else {
                        result.complete(received);
                    }
                });
        return result;
    }

    @Override
    public CompletionStage<?> requestTo(
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            BiConsumer<ZLinkBackendReceived, Throwable> terminal) {
        return ZLinkJavaSocketSupport.submitRequestTo(
                socket.request(), parts, timeout, null, requestAdmission, terminal);
    }

    @Override
    public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
        Received result = new Received();
        boolean transferred = false;
        try {
            if (!ZLinkJavaSocketSupport.recvOrNoData(
                    () -> socket.recv(result, ZLinkJavaSocketSupport.map(mode)))) {
                return null;
            }
            ZLinkBackendReceived received = ZLinkJavaSocketSupport.fromReceived(result);
            transferred = true;
            return received;
        } finally {
            if (!transferred) {
                result.close();
            }
        }
    }

    @Override
    public void close() {
        synchronized (controlLock) {
            receivePoller.close();
            SocketMonitor currentMonitor = monitor;
            monitor = null;
            if (currentMonitor != null) {
                currentMonitor.close();
            }
            socket.close();
        }
    }
}
