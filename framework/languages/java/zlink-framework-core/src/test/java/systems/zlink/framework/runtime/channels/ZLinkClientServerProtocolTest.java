package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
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
                            0,
                            0L,
                            10L));
            assertEquals("tcp://127.0.0.1:50001", serverState.senderAddress(syntheticRid));
            serverState.onMonitorEvent(
                    new ZLinkBackendSocketMonitorEvent(
                            "CONNECTION_READY",
                            Optional.of(syntheticRid),
                            "tcp://127.0.0.1:9000",
                            "tcp://127.0.0.1:50002",
                            0,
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
            String endpoint =
                    runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            dealer.options().linger(Duration.ZERO);
            dealer.setRoutingId(liveRid);
            dealer.connect(endpoint);
            awaitReady(monitor);

            // Send one request to ensure at least one receive turn has run.
            sendRequest(dealer, "orders", ZLinkChannelEnvelope.KIND_REQUEST, Ping.class.getSimpleName());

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


    public static final class NoOpNoticeHandler implements ZLinkSendHandler<Notice> {
        @Override
        public CompletionStage<Void> handle(Notice message, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

}
