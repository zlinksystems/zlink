package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.MonitorEventFlags;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

class ZLinkClientServerProtocolTest {

    public record Ping(String value) {}

    public record Pong(String value) {}

    public record Notice(String value) {}

    @Test
    void serverMonitorPopulatesPeerAddressTableAndFencesDisconnectByConnectionId()
            throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(EchoHandler.class, Ping.class, Pong.class)
                .addSendHandler(NoOpNoticeHandler.class, Notice.class)
                .listen();

        var backendFactory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
        try (ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backendFactory.createChannelAdapter(adapterOptions),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> {
                                    if (type == EchoHandler.class) {
                                        return new EchoHandler();
                                    }
                                    if (type == NoOpNoticeHandler.class) {
                                        return new NoOpNoticeHandler();
                                    }
                                    return null;
                                });
                Context rawCtx = Zlink.createContext();
                DealerSocket dealer = rawCtx.createDealerSocket();
                SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY);
                AutoCloseable dealerPoller = startDealerPoller(dealer)) {
            ZLinkClientServerServerState serverState = runtime.clientServerServerState("orders");
            assertNotNull(serverState);

            // Unit verification of connectionId fencing across handover.
            RoutingId syntheticRid = RoutingId.from("handover-peer");
            assertEquals("unknown", serverState.senderAddress(syntheticRid));
            serverState.onMonitorEvent(
                    new ZLinkBackendSocketMonitorEvent(
                            "CONNECTION_READY",
                            Optional.of(syntheticRid),
                            "tcp://127.0.0.1:9000",
                            "tcp://127.0.0.1:50001",
                            MonitorEventFlags.CONNECTION_READY_EDGE.mask(),
                            0L,
                            10L));
            assertEquals("tcp://127.0.0.1:50001", serverState.senderAddress(syntheticRid));
            serverState.onMonitorEvent(
                    new ZLinkBackendSocketMonitorEvent(
                            "CONNECTION_READY",
                            Optional.of(syntheticRid),
                            "tcp://127.0.0.1:9000",
                            "tcp://127.0.0.1:50002",
                            MonitorEventFlags.CONNECTION_READY_EDGE.mask(),
                            0L,
                            11L));
            assertEquals("tcp://127.0.0.1:50002", serverState.senderAddress(syntheticRid));
            // Stale DISCONNECTED for old connectionId=10 must NOT erase connectionId=11.
            serverState.onMonitorEvent(
                    new ZLinkBackendSocketMonitorEvent(
                            "DISCONNECTED",
                            Optional.of(syntheticRid),
                            "tcp://127.0.0.1:9000",
                            "tcp://127.0.0.1:50001",
                            0,
                            0L,
                            10L));
            assertEquals("tcp://127.0.0.1:50002", serverState.senderAddress(syntheticRid));
            // Matching DISCONNECTED for connectionId=11 removes the entry.
            serverState.onMonitorEvent(
                    new ZLinkBackendSocketMonitorEvent(
                            "DISCONNECTED",
                            Optional.of(syntheticRid),
                            "tcp://127.0.0.1:9000",
                            "tcp://127.0.0.1:50002",
                            0,
                            0L,
                            11L));
            assertEquals("unknown", serverState.senderAddress(syntheticRid));

            // Live native verification: real DEALER connects -> Server monitor-first poller records
            // peer address.
            RoutingId liveRid = RoutingId.from(UUID.randomUUID());
            String endpoint = runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            dealer.options().linger(Duration.ZERO);
            dealer.setRoutingId(liveRid);
            dealer.connect(endpoint);
            awaitReady(monitor);

            // Send one request to ensure at least one receive turn has run.
            sendRequest(
                    dealer,
                    "orders",
                    ZLinkChannelEnvelope.KIND_REQUEST,
                    Ping.class.getSimpleName());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            String address = serverState.senderAddress(liveRid);
            while ("unknown".equals(address) && System.nanoTime() < deadline) {
                Thread.sleep(10);
                address = serverState.senderAddress(liveRid);
            }
            assertTrue(
                    address.startsWith("tcp://127.0.0.1:"),
                    "expected real peer tcp address, got " + address);
        }
    }

    @Test
    void wrongChannelLogsPerMessageWithExactFieldsRepliesProtocolErrorOnRequestAndKeepsConnection()
            throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(EchoHandler.class, Ping.class, Pong.class)
                .addSendHandler(NoOpNoticeHandler.class, Notice.class)
                .listen();

        ZLinkRuntimeEventDispatcher events = new ZLinkRuntimeEventDispatcher();
        CopyOnWriteArrayList<ZLinkRuntimeEventDispatcher.WrongChannelEvent> wrongLogs =
                new CopyOnWriteArrayList<>();
        events.addWrongChannelListener(wrongLogs::add);

        var backendFactory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
        var channelBackend = backendFactory.createChannelAdapter(adapterOptions);
        try (var backendContext = channelBackend.createContext();
                ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                channelBackend,
                                backendContext,
                                backendFactory,
                                adapterOptions,
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> {
                                    if (type == EchoHandler.class) {
                                        return new EchoHandler();
                                    }
                                    if (type == NoOpNoticeHandler.class) {
                                        return new NoOpNoticeHandler();
                                    }
                                    return null;
                                },
                                events);
                Context rawCtx = Zlink.createContext();
                DealerSocket dealer = rawCtx.createDealerSocket();
                SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY);
                AutoCloseable dealerPoller = startDealerPoller(dealer)) {
            RoutingId liveRid = RoutingId.from(UUID.randomUUID());
            String endpoint = runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            dealer.options().linger(Duration.ZERO);
            dealer.setRoutingId(liveRid);
            dealer.connect(endpoint);
            awaitReady(monitor);

            // First wrong-channel request -> PROTOCOL_ERROR reply + log #1.
            ZLinkChannelEnvelope.Header reply1 =
                    sendRequest(
                            dealer,
                            "billing",
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            Ping.class.getSimpleName());
            ZLinkFrameworkException err1 = ZLinkFrameworkErrorReply.failure(reply1);
            assertNotNull(err1);
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, err1.kind());

            // Second wrong-channel request from SAME peer -> must ALSO log (log #2, no
            // suppression).
            ZLinkChannelEnvelope.Header reply2 =
                    sendRequest(
                            dealer,
                            "billing",
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            Ping.class.getSimpleName());
            ZLinkFrameworkException err2 = ZLinkFrameworkErrorReply.failure(reply2);
            assertNotNull(err2);
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, err2.kind());

            // Wrong-channel one-way send -> dropped + log #3.
            sendOneWay(
                    dealer,
                    "billing",
                    ZLinkChannelEnvelope.KIND_COMMAND,
                    Notice.class.getSimpleName());

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (wrongLogs.size() < 3 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertEquals(3, wrongLogs.size());
            for (var entry : wrongLogs) {
                assertEquals("zlink.runtime.client_server.wrong_channel", entry.event());
                assertEquals("orders", entry.serverChannel());
                assertEquals("billing", entry.messageChannel());
                assertEquals(liveRid.toString(), entry.senderRid());
                assertTrue(
                        entry.senderAddress().startsWith("tcp://127.0.0.1:"),
                        "expected real sender_address, got " + entry.senderAddress());
            }

            // Connection MUST remain alive: a valid "orders" request succeeds on the same socket.
            ZLinkChannelEnvelope.Header okReply =
                    sendRequest(
                            dealer,
                            "orders",
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            Ping.class.getSimpleName());
            assertEquals(ZLinkChannelEnvelope.KIND_RESPONSE, okReply.kind());
        }
    }

    @Test
    void invalidHeaderKindAndReplyTokenMismatchFollowReplyRouteRemains() throws Exception {
        AtomicInteger sendHits = new AtomicInteger();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(EchoHandler.class, Ping.class, Pong.class)
                .addSendHandler(CountingNoticeHandler.class, Notice.class)
                .listen();

        var backendFactory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
        try (ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backendFactory.createChannelAdapter(adapterOptions),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type -> {
                                    if (type == EchoHandler.class) {
                                        return new EchoHandler();
                                    }
                                    if (type == CountingNoticeHandler.class) {
                                        return new CountingNoticeHandler(sendHits);
                                    }
                                    return null;
                                });
                Context rawCtx = Zlink.createContext();
                DealerSocket dealer = rawCtx.createDealerSocket();
                SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY);
                AutoCloseable dealerPoller = startDealerPoller(dealer)) {
            String endpoint = runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            dealer.options().linger(Duration.ZERO);
            dealer.setRoutingId(RoutingId.from(UUID.randomUUID()));
            dealer.connect(endpoint);
            awaitReady(monitor);

            // Request (with ReplyToken) carrying KIND_COMMAND -> PROTOCOL_ERROR reply.
            ZLinkChannelEnvelope.Header cmdAsReq =
                    sendRequest(
                            dealer,
                            "orders",
                            ZLinkChannelEnvelope.KIND_COMMAND,
                            Ping.class.getSimpleName());
            ZLinkFrameworkException cmdErr = ZLinkFrameworkErrorReply.failure(cmdAsReq);
            assertNotNull(cmdErr);
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, cmdErr.kind());

            // Request (with ReplyToken) carrying KIND_RESPONSE -> PROTOCOL_ERROR reply.
            ZLinkChannelEnvelope.Header respAsReq =
                    sendRequest(
                            dealer,
                            "orders",
                            ZLinkChannelEnvelope.KIND_RESPONSE,
                            Ping.class.getSimpleName());
            ZLinkFrameworkException respErr = ZLinkFrameworkErrorReply.failure(respAsReq);
            assertNotNull(respErr);
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, respErr.kind());

            awaitReportedErrors(runtime, 2);

            // One-way send (without ReplyToken) carrying KIND_REQUEST -> drop + 1 report, no
            // handler.
            sendOneWay(
                    dealer,
                    "orders",
                    ZLinkChannelEnvelope.KIND_REQUEST,
                    Notice.class.getSimpleName());
            awaitReportedErrors(runtime, 3);
            assertEquals(0, sendHits.get());
        }
    }

    @Test
    void oversizedServerReplySendsRejectedErrorReplyToClient() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(LargeReplyHandler.class, Ping.class, Pong.class)
                .listen();

        var backendFactory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(5));
        try (ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                backendFactory.createChannelAdapter(adapterOptions),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type ->
                                        type == LargeReplyHandler.class
                                                ? new LargeReplyHandler()
                                                : null);
                Context rawCtx = Zlink.createContext();
                DealerSocket dealer = rawCtx.createDealerSocket();
                SocketMonitor monitor = dealer.monitorOpen(MonitorEventType.CONNECTION_READY);
                AutoCloseable dealerPoller = startDealerPoller(dealer)) {
            String endpoint = runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            dealer.options().linger(Duration.ZERO);
            // Small client maxMessageSize forces Core to reject the 4096-byte reply with EMSGSIZE.
            dealer.options().maxMessageSize(256);
            dealer.setRoutingId(RoutingId.from(UUID.randomUUID()));
            dealer.connect(endpoint);
            awaitReady(monitor);

            ZLinkChannelEnvelope.Header reply =
                    sendRequest(
                            dealer,
                            "orders",
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            Ping.class.getSimpleName());
            ZLinkFrameworkException err = ZLinkFrameworkErrorReply.failure(reply);
            assertNotNull(err, "expected REJECTED error reply instead of normal response");
            assertEquals(ZLinkFrameworkErrorKind.REJECTED, err.kind());
        }
    }

    /** Waits for the count: an error is counted only after its reply was sent. */
    static void awaitReportedErrors(ZLinkChannelRuntime runtime, long count)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (runtime.reportedDispatchErrorCount() < count && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(count, runtime.reportedDispatchErrorCount());
    }

    static void sendOneWay(DealerSocket dealer, String channelName, int kind, String messageName) {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        kind,
                        channelName,
                        messageName,
                        "application/json",
                        kind == ZLinkChannelEnvelope.KIND_REQUEST
                                ? UUID.randomUUID().toString()
                                : null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"n\"}".getBytes(StandardCharsets.UTF_8));
        List<Message> record =
                ZLinkRecordCodec.channelMessage(ZLinkChannelEnvelope.encode(header, body));
        try {
            dealer.send().message(record.get(0)).submit().admitted().toCompletableFuture().join();
        } finally {
            record.forEach(Message::close);
        }
    }

    static AutoCloseable startDealerPoller(DealerSocket dealer) {
        Poller poller = Zlink.createPoller();
        poller.add(
                dealer,
                1L,
                PollEventFlags.POLLIN,
                PollEventFlags.POLLOUT,
                PollEventFlags.POLLCOMPLETION);
        AtomicBoolean stop = new AtomicBoolean(false);
        Thread thread =
                new Thread(
                        () -> {
                            PollEvents events = new PollEvents(1);
                            while (!stop.get()) {
                                try {
                                    poller.wait(events, Duration.ofMillis(20));
                                } catch (RuntimeException ignored) {
                                    if (stop.get()) {
                                        break;
                                    }
                                }
                            }
                        },
                        "test-dealer-poller");
        thread.setDaemon(true);
        thread.start();
        return () -> {
            stop.set(true);
            thread.join(2000);
            poller.close();
        };
    }

    static void awaitReady(SocketMonitor monitor) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            var ev = monitor.recv(RecvFlags.DONT_WAIT);
            if (ev != null && ev.event() == MonitorEventType.CONNECTION_READY) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("dealer did not reach CONNECTION_READY");
    }

    static ZLinkChannelEnvelope.Header sendRequest(
            DealerSocket dealer, String channelName, int kind, String messageName)
            throws Exception {
        ZLinkChannelEnvelope.Header header =
                new ZLinkChannelEnvelope.Header(
                        kind,
                        channelName,
                        messageName,
                        "application/json",
                        UUID.randomUUID().toString(),
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        Message body = Message.from("{\"value\":\"hi\"}".getBytes(StandardCharsets.UTF_8));
        List<Message> record =
                ZLinkRecordCodec.channelMessage(ZLinkChannelEnvelope.encode(header, body));
        try {
            List<Message> replyParts =
                    dealer.request()
                            .message(record.get(0))
                            .timeout(Duration.ofSeconds(5))
                            .submit()
                            .reply()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            try {
                return ZLinkChannelEnvelope.decodeRecord(replyParts, false).header();
            } finally {
                replyParts.forEach(Message::close);
            }
        } finally {
            record.forEach(Message::close);
        }
    }

    public static final class EchoHandler implements ZLinkRequestHandler<Ping, Pong> {
        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new Pong("ok:" + request.value()));
        }
    }

    public static final class LargeReplyHandler implements ZLinkRequestHandler<Ping, Pong> {
        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new Pong("x".repeat(4096)));
        }
    }

    public static final class NoOpNoticeHandler implements ZLinkSendHandler<Notice> {
        @Override
        public CompletionStage<Void> handle(Notice message, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class CountingNoticeHandler implements ZLinkSendHandler<Notice> {
        private final AtomicInteger count;

        CountingNoticeHandler(AtomicInteger count) {
            this.count = count;
        }

        @Override
        public CompletionStage<Void> handle(Notice message, ZLinkMessageContext context) {
            count.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }
}
