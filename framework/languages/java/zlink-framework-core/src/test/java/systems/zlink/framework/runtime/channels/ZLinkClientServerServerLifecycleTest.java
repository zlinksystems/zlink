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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;

class ZLinkClientServerServerLifecycleTest {

    @Test
    void serverSocketAppliesTcpLivenessOptionsAndConfiguredWeightOnStartupAndUpdate() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(320)
                .listen();
        RecordingChannelBackend backend = new RecordingChannelBackend();
        try (ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        type -> null)) {
            RecordingRouterSocket router = backend.router;
            assertTrue(router.tcpLivenessConfigured.get());
            assertEquals(320, router.peerWeight());

            runtime.clientServerChannel("orders").configureServerSocket().weight(0);
            assertEquals(0, router.peerWeight());

            runtime.clientServerChannel("orders").configureServerSocket().weight(10_000);
            assertEquals(10_000, router.peerWeight());
        }
    }

    static final class RecordingChannelBackend implements ZLinkChannelBackendAdapter {
        RecordingRouterSocket router;

        @Override
        public ZLinkBackendContext createContext() {
            return new ZLinkBackendContext() {
                @Override
                public String name() {
                    return "recording-ctx";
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
            router = new RecordingRouterSocket();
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

    static final class RecordingRouterSocket implements ZLinkBackendRouterSocket {
        final AtomicBoolean tcpLivenessConfigured = new AtomicBoolean(false);
        final List<Integer> weightHistory = Collections.synchronizedList(new ArrayList<>());
        final List<Duration> lingerHistory = Collections.synchronizedList(new ArrayList<>());
        final AtomicBoolean closed = new AtomicBoolean(false);
        volatile int peerWeight = 100;
        volatile long maxMessageSize;
        volatile String boundEndpoint = "tcp://127.0.0.1:41234";

        @Override
        public String name() {
            return "recording-router";
        }

        @Override
        public void configureClientServerTcpLiveness() {
            tcpLivenessConfigured.set(true);
        }

        @Override
        public void bind(String endpoint) {
            if (endpoint != null && !endpoint.endsWith(":0")) {
                boundEndpoint = endpoint;
            }
        }

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setReceiveFlowState(ReceiveFlowState state) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {}

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return maxMessageSize;
        }

        @Override
        public void setMaxMessageSize(long value) {
            maxMessageSize = value;
        }

        @Override
        public int peerWeight() {
            return peerWeight;
        }

        @Override
        public void setPeerWeight(int weight) {
            peerWeight = weight;
            weightHistory.add(weight);
        }

        @Override
        public String lastEndpoint() {
            return boundEndpoint;
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            try {
                Thread.sleep(Math.min(10, Math.max(1, timeout.toMillis())));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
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
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return new CompletableFuture<>();
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }
}
