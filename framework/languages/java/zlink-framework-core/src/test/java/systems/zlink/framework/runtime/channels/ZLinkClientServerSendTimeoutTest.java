package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

final class ZLinkClientServerSendTimeoutTest {
    @Test
    void beginDrainAppliesMinTimeoutAndDisableAndBeginCloseSetZero() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen(0);
        RecordingChannelBackend backend = new RecordingChannelBackend();

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.services())) {
            assertEquals(1, backend.routers.size());
            RecordingRouterSocket router = backend.routers.getFirst();
            assertEquals(Duration.ofSeconds(1), router.sendTimeout());

            runtime.beginDrain(Duration.ofMillis(200));
            assertEquals(Duration.ofMillis(200), router.sendTimeout());

            // Must not raise sendTimeout above the current lower value.
            runtime.beginDrain(Duration.ofMillis(500));
            assertEquals(Duration.ofMillis(200), router.sendTimeout());

            // Infinite (-1ms) must be lowered to the remaining deadline.
            router.resetSendTimeout(Duration.ofMillis(-1));
            runtime.beginDrain(Duration.ofMillis(200));
            assertEquals(Duration.ofMillis(200), router.sendTimeout());

            runtime.disableClientServerReplyWait();
            assertEquals(Duration.ZERO, router.sendTimeout());

            // beginClose() also forces sendTimeout to ZERO.
            router.resetSendTimeout(Duration.ofSeconds(1));
            runtime.beginClose();
            assertEquals(Duration.ZERO, router.sendTimeout());

            // Null / negative remaining deadlines normalize to ZERO.
            router.resetSendTimeout(Duration.ofSeconds(1));
            runtime.beginDrain(Duration.ofMillis(-5));
            assertEquals(Duration.ZERO, router.sendTimeout());

            router.resetSendTimeout(Duration.ofSeconds(1));
            runtime.beginDrain(null);
            assertEquals(Duration.ZERO, router.sendTimeout());
        }
    }

    @Test
    void liveClientReplyStillCompletesWhileDrainingWithPositiveSendTimeout() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen(0);
        RecordingChannelBackend backend = new RecordingChannelBackend();

        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.services())) {
            RecordingRouterSocket router = backend.routers.getFirst();
            ZLinkChannelDispatchRegistry registry = runtime.dispatchRegistry;
            registry.registerClientServer("orders", Map.of(), Map.of());

            CompletableFuture<Void> entered = new CompletableFuture<>();
            CompletableFuture<String> release = new CompletableFuture<>();
            CompletableFuture<String> replied = new CompletableFuture<>();
            AtomicInteger replies = new AtomicInteger();

            registry.enqueueChannel(
                    registry.clientServerQueue("orders"),
                    () -> {
                        entered.complete(null);
                        return release.thenAccept(
                                value -> {
                                    assertTrue(
                                            router.sendTimeout().compareTo(Duration.ZERO) > 0,
                                            "ROUTER sendTimeout must remain positive while"
                                                    + " draining");
                                    router.reply(RoutingId.from("live-client"), 1L, List.of());
                                    replies.incrementAndGet();
                                    replied.complete(value);
                                });
                    },
                    null);

            entered.get(2, TimeUnit.SECONDS);
            runtime.beginDrain(Duration.ofMillis(200));
            assertEquals(Duration.ofMillis(200), router.sendTimeout());

            release.complete("live-ok");
            assertEquals("live-ok", replied.get(2, TimeUnit.SECONDS));
            assertEquals(1, replies.get());
            assertEquals(1, router.replyCount.get());
            registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);

            runtime.disableClientServerReplyWait();
            assertEquals(Duration.ZERO, router.sendTimeout());
        }
    }

    private static final class RecordingChannelBackend implements ZLinkChannelBackendAdapter {
        final List<RecordingRouterSocket> routers = new CopyOnWriteArrayList<>();

        @Override
        public ZLinkBackendContext createContext() {
            return new ZLinkBackendContext() {
                @Override
                public String name() {
                    return "context";
                }

                @Override
                public void shutdown() {}

                @Override
                public void close() {}
            };
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            RecordingRouterSocket router = new RecordingRouterSocket();
            routers.add(router);
            return router;
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }
    }

    private static final class RecordingRouterSocket implements ZLinkBackendRouterSocket {
        private final AtomicReference<Duration> sendTimeout =
                new AtomicReference<>(Duration.ofSeconds(1));
        private volatile String lastEndpoint = "";
        final AtomicInteger replyCount = new AtomicInteger();

        void resetSendTimeout(Duration value) {
            sendTimeout.set(value);
        }

        @Override
        public String name() {
            return "router";
        }

        @Override
        public void bind(String endpoint) {
            this.lastEndpoint = endpoint;
        }

        @Override
        public String lastEndpoint() {
            return lastEndpoint;
        }

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public void setReceiveFlowState(ReceiveFlowState state) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {}

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return 0;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int weight) {}

        @Override
        public Duration sendTimeout() {
            return sendTimeout.get();
        }

        @Override
        public void setSendTimeout(Duration timeout) {
            sendTimeout.set(timeout);
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {
            replyCount.incrementAndGet();
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public CompletionStage<?> requestTo(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission,
                BiConsumer<ZLinkBackendReceived, Throwable> terminal) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public void close() {}
    }
}
