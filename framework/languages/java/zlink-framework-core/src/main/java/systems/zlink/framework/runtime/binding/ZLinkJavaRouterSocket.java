package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEvent;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.Socket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;

final class ZLinkJavaRouterSocket implements ZLinkBackendRouterSocket, ZLinkJavaSocketBacked {
    private final RouterSocket socket;
    private final ZLinkJavaSocketReceivePoller receivePoller;
    private volatile SocketMonitor monitor;
    final ZLinkServiceOperationRegistry operations =
            new ZLinkServiceOperationRegistry(
                    ZLinkOneWayCalls.failureForStatus(ZLinkOneWayCalls.SHUTDOWN),
                    ZLinkJavaSocketSupport::requestTimeout);

    ZLinkJavaRouterSocket(RouterSocket socket) {
        this.socket = socket;
        this.receivePoller = new ZLinkJavaSocketReceivePoller(socket);
    }

    @Override
    public Socket nativeSocket() {
        return socket;
    }

    @Override
    public String name() {
        return "router";
    }

    @Override
    public synchronized void bind(String endpoint) {
        socket.bind(endpoint);
        receivePoller.ensureRegistered();
    }

    @Override
    public synchronized void connect(String endpoint) {
        socket.connect(endpoint);
        receivePoller.ensureRegistered();
    }

    @Override
    public synchronized void disconnect(String endpoint) {
        socket.disconnect(endpoint);
    }

    @Override
    public void setChannelName(String channelName) {
        ZLinkJavaSocketSupport.validateChannelName(channelName);
    }

    @Override
    public synchronized void configureClientServerTcpLiveness() {
        ZLinkJavaSocketOptions.configureClientServerTcpLiveness(socket);
    }

    @Override
    public void setReceiveFlowState(ReceiveFlowState state) {
        socket.options().receiveFlowState(state);
    }

    @Override
    public void setRoutingId(RoutingId routingId) {
        socket.setRoutingId(routingId);
    }

    @Override
    public synchronized void setConnectRoutingId(RoutingId routingId) {
        socket.options().setConnectRoutingId(routingId);
    }

    @Override
    public synchronized void setProbe(boolean enabled) {
        socket.options().probe(enabled);
    }

    @Override
    public synchronized long maxMessageSize() {
        return Math.max(0, socket.options().maxMessageSize());
    }

    @Override
    public synchronized void setMaxMessageSize(long value) {
        socket.options().maxMessageSize(value == 0 ? -1 : value);
    }

    @Override
    public synchronized int peerWeight() {
        return socket.options().peerWeight();
    }

    @Override
    public synchronized void setPeerWeight(int weight) {
        socket.options().peerWeight(weight);
    }

    @Override
    public synchronized void setLinger(Duration linger) {
        socket.options().linger(linger);
    }

    @Override
    public synchronized void enableClientServerMonitor() {
        if (monitor != null) {
            return;
        }
        SocketMonitor opened =
                socket.monitorOpen(
                        MonitorEventType.ACCEPTED,
                        MonitorEventType.CONNECTION_READY,
                        MonitorEventType.DISCONNECTED);
        monitor = opened;
        receivePoller.attachMonitor(opened);
        receivePoller.enableOwnerWake();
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
    public Duration sendTimeout() {
        return socket.options().sendTimeout();
    }

    @Override
    public void setSendTimeout(Duration timeout) {
        socket.options().sendTimeout(timeout);
    }

    @Override
    public synchronized String lastEndpoint() {
        return socket.options().lastEndpoint();
    }

    @Override
    public boolean waitForReadable(Duration timeout) {
        return receivePoller.waitForReadable(timeout);
    }

    @Override
    public boolean sendReady() {
        return receivePoller.sendReady();
    }

    @Override
    public boolean monitorReady() {
        return receivePoller.monitorReady();
    }

    @Override
    public void wakeReceiveOwner() {
        receivePoller.signal();
    }

    @Override
    public void setReadableEnabled(boolean enabled) {
        receivePoller.setReadableEnabled(enabled);
    }

    @Override
    public void setSendReadyEnabled(boolean enabled) {
        receivePoller.setSendReadyEnabled(enabled);
    }

    @Override
    public List<RouterRoute> routes() {
        return socket.routesSnapshot();
    }

    @Override
    public boolean recv(Received target, ZLinkBackendRecvMode mode) {
        return ZLinkJavaSocketSupport.recvOrNoData(
                () -> socket.recv(target, ZLinkJavaSocketSupport.map(mode)));
    }

    @Override
    public synchronized CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
        return ZLinkJavaSocketSupport.submit(socket.send(routingId), parts, operations);
    }

    @Override
    public synchronized CompletionStage<ZLinkBackendReceived> request(
            RoutingId routingId,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        return ZLinkJavaSocketSupport.submitRequest(
                socket.request(routingId), parts, timeout, null, requestAdmission, operations);
    }

    @Override
    public synchronized CompletionStage<?> requestTo(
            RoutingId routingId,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission,
            BiConsumer<ZLinkBackendReceived, Throwable> terminal) {
        return ZLinkJavaSocketSupport.submitRequestTo(
                socket.request(routingId), parts, timeout, null, requestAdmission, terminal);
    }

    @Override
    public synchronized void reply(RoutingId routingId, long requestSeq, List<Message> parts) {
        throw new UnsupportedOperationException(
                "native ROUTER replies require the opaque ReplyToken retained by the receive"
                        + " record");
    }

    @Override
    public void reply(RoutingId routingId, ReplyToken token, Message reply) {
        socket.reply(routingId, token).message(reply).submit();
    }

    @Override
    public synchronized void disconnectPeer(RoutingId routingId) {
        ZLinkJavaSocketSupport.disconnectRidIfPresent(socket, routingId);
    }

    @Override
    public synchronized void close() {
        operations.close();
        receivePoller.close();
        SocketMonitor currentMonitor = monitor;
        monitor = null;
        if (currentMonitor != null) {
            currentMonitor.close();
        }
        socket.close();
    }
}
