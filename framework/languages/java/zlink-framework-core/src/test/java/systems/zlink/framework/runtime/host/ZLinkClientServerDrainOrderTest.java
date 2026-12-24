package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

class ZLinkClientServerDrainOrderTest {

    public record Ping(String value) {}

    public record Pong(String value) {}

    @Test
    void manualServerShutdownSetsRouterWeightZeroBeforeClose() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("manual-drain")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(320)
                .addRequestHandler(SlowPingHandler.class, Ping.class, Pong.class)
                .listen();
        SpyBackendProvider spy = new SpyBackendProvider();
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntime.startHost(
                        options,
                        spy,
                        type ->
                                type == SlowPingHandler.class
                                        ? new SlowPingHandler(
                                                (req, ctx) ->
                                                        CompletableFuture.completedFuture(
                                                                new Pong(req.value())))
                                        : null,
                        null)) {
            SpyRouterSocket router = spy.lastRouter.get();
            assertNotNull(router);
            assertEquals(320, router.peerWeight());

            runtime.shutdown(Duration.ofSeconds(5)).toCompletableFuture().join();

            assertTrue(
                    router.weightEventsBeforeClose.contains(0),
                    "manual server must set Core peerWeight(0) before router close, observed="
                            + router.weightEventsBeforeClose);
        }
    }

    @Test
    void serverShutdownAppliesRemainingDeadlineLingerAndZeroWhenExpired() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("linger-positive")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(SlowPingHandler.class, Ping.class, Pong.class)
                .listen();
        SpyBackendProvider spy = new SpyBackendProvider();
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntime.startHost(
                        options,
                        spy,
                        type ->
                                type == SlowPingHandler.class
                                        ? new SlowPingHandler(
                                                (req, ctx) ->
                                                        CompletableFuture.completedFuture(
                                                                new Pong(req.value())))
                                        : null,
                        null)) {
            SpyRouterSocket router = spy.lastRouter.get();
            assertNotNull(router);
            runtime.shutdown(Duration.ofSeconds(4)).toCompletableFuture().join();

            assertFalse(
                    router.lingerEventsBeforeClose.isEmpty(),
                    "router close must set remaining shutdown deadline linger");
            Duration applied =
                    router.lingerEventsBeforeClose.get(router.lingerEventsBeforeClose.size() - 1);
            assertTrue(
                    applied.compareTo(Duration.ZERO) > 0
                            && applied.compareTo(Duration.ofSeconds(4)) <= 0,
                    "expected 0 < linger <= 4s, got " + applied);
        }

        DefaultZLinkFrameworkOptions expiredOptions = new DefaultZLinkFrameworkOptions();
        expiredOptions
                .addClientServerChannel("linger-expired")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(SlowPingHandler.class, Ping.class, Pong.class)
                .listen();
        SpyBackendProvider expiredSpy = new SpyBackendProvider();
        try (ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntime.startHost(
                        expiredOptions,
                        expiredSpy,
                        type ->
                                type == SlowPingHandler.class
                                        ? new SlowPingHandler(
                                                (req, ctx) ->
                                                        CompletableFuture.completedFuture(
                                                                new Pong(req.value())))
                                        : null,
                        null)) {
            SpyRouterSocket router = expiredSpy.lastRouter.get();
            assertNotNull(router);
            runtime.channels()
                    .closeAsync(System.nanoTime() - Duration.ofSeconds(1).toNanos())
                    .toCompletableFuture()
                    .handle((ignored, failure) -> null)
                    .join();

            assertFalse(
                    router.lingerEventsBeforeClose.isEmpty(),
                    "expired close must still set zero linger");
            Duration applied =
                    router.lingerEventsBeforeClose.get(router.lingerEventsBeforeClose.size() - 1);
            assertEquals(Duration.ZERO, applied);
            assertDoesNotThrow(
                    () -> runtime.channels().disableClientServerReplyWait(),
                    "a closed server socket has no reply wait to change");
        }
    }

    @Test
    void storeServerShutdownKeepsDrainingDescriptorUntilAcceptedHandlerCompletes()
            throws Exception {
        ZLinkInMemoryLocationStore store = new ZLinkInMemoryLocationStore();
        ZLinkProviderLocationRepository storeReader = new ZLinkProviderLocationRepository(store);
        CountDownLatch handlerEntered = new CountDownLatch(1);
        CompletableFuture<Pong> releaseReply = new CompletableFuture<>();
        ZLinkRequestHandler<Ping, Pong> slowHandler =
                (Ping request, ZLinkMessageContext context) -> {
                    handlerEntered.countDown();
                    return releaseReply;
                };

        DefaultZLinkFrameworkOptions serverOptions = new DefaultZLinkFrameworkOptions();
        serverOptions.addLocationStore(store);
        serverOptions
                .addClientServerChannel("store-drain")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(150)
                .addRequestHandler(SlowPingHandler.class, Ping.class, Pong.class)
                .listen();
        SpyBackendProvider serverSpy = new SpyBackendProvider();

        DefaultZLinkFrameworkOptions clientOptions = new DefaultZLinkFrameworkOptions();
        try (ZLinkFrameworkRuntime serverHost =
                ZLinkFrameworkRuntime.startHost(
                        serverOptions,
                        serverSpy,
                        type ->
                                type == SlowPingHandler.class
                                        ? new SlowPingHandler(slowHandler)
                                        : null,
                        null)) {
            SpyRouterSocket serverRouter = serverSpy.lastRouter.get();
            assertNotNull(serverRouter);
            String serverEndpoint =
                    serverHost
                            .listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "store-drain")
                            .endpoint();
            clientOptions.addClientServerChannel("store-drain").client().connect(serverEndpoint);

            try (ZLinkFrameworkRuntime clientHost =
                    ZLinkFrameworkRuntime.startHost(
                            clientOptions,
                            new ZLinkJavaBackendAdapterFactory(),
                            type -> null,
                            null)) {
                CompletionStage<Pong> inFlight =
                        clientHost
                                .client()
                                .requestToChannel("store-drain", new Ping("hold"))
                                .timeout(Duration.ofSeconds(10))
                                .submit(Pong.class);
                assertTrue(handlerEntered.await(5, TimeUnit.SECONDS));

                var shutdown = serverHost.shutdown(Duration.ofSeconds(10));

                // Wait until DRAINING is published in Store and router weight becomes 0.
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                boolean sawDraining = false;
                while (System.nanoTime() < deadline) {
                    List<ZLinkClientServerServerDescriptor> descriptors =
                            storeReader
                                    .listClientServers("store-drain", ZLinkPageRequest.firstPage())
                                    .toCompletableFuture()
                                    .join()
                                    .items();
                    if (!descriptors.isEmpty()
                            && descriptors.get(0).state() == ZLinkFrameworkRuntimeState.DRAINING
                            && serverRouter.weightEventsBeforeClose.contains(0)) {
                        sawDraining = true;
                        break;
                    }
                    Thread.sleep(10);
                }
                assertTrue(
                        sawDraining,
                        "expected DRAINING descriptor in Store and router weight 0 while handler"
                                + " is active");

                // Descriptor must remain in Store while accepted handler is still executing.
                Thread.sleep(150);
                List<ZLinkClientServerServerDescriptor> duringHandler =
                        storeReader
                                .listClientServers("store-drain", ZLinkPageRequest.firstPage())
                                .toCompletableFuture()
                                .join()
                                .items();
                assertEquals(
                        1,
                        duringHandler.size(),
                        "Store descriptor must not be removed before accepted handler completes");
                assertEquals(ZLinkFrameworkRuntimeState.DRAINING, duringHandler.get(0).state());
                assertFalse(shutdown.toCompletableFuture().isDone());

                // Complete the accepted handler and verify reply delivery + descriptor removal.
                releaseReply.complete(new Pong("completed-in-drain"));
                Pong reply = inFlight.toCompletableFuture().get(5, TimeUnit.SECONDS);
                assertEquals("completed-in-drain", reply.value());

                shutdown.toCompletableFuture().get(5, TimeUnit.SECONDS);
                List<ZLinkClientServerServerDescriptor> afterShutdown =
                        storeReader
                                .listClientServers("store-drain", ZLinkPageRequest.firstPage())
                                .toCompletableFuture()
                                .join()
                                .items();
                assertTrue(
                        afterShutdown.isEmpty(),
                        "Store descriptor must be removed after accepted handler finishes");
            }
        }
    }

    @Test
    void queuedRequestsReceivedBeforeDrainCompleteAndOnlyPostDrainRequestsAreRejected()
            throws Exception {
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger handledCount = new AtomicInteger();
        ZLinkRequestHandler<Ping, Pong> gatedHandler =
                (Ping request, ZLinkMessageContext context) -> {
                    if ("1".equals(request.value())) {
                        firstEntered.countDown();
                        try {
                            assertTrue(releaseFirst.await(10, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                    }
                    if (!"post-drain".equals(request.value())
                            && !"warmup".equals(request.value())) {
                        handledCount.incrementAndGet();
                    }
                    return CompletableFuture.completedFuture(new Pong("reply-" + request.value()));
                };

        DefaultZLinkFrameworkOptions serverOptions = new DefaultZLinkFrameworkOptions();
        serverOptions.configureWorkers().maxThreads(1);
        serverOptions
                .addClientServerChannel("queued-drain")
                .server()
                .setBindHost("127.0.0.1")
                .setWeight(200)
                .addRequestHandler(SlowPingHandler.class, Ping.class, Pong.class)
                .listen();
        SpyBackendProvider serverSpy = new SpyBackendProvider();

        try (ZLinkFrameworkRuntime serverHost =
                ZLinkFrameworkRuntime.startHost(
                        serverOptions,
                        serverSpy,
                        type ->
                                type == SlowPingHandler.class
                                        ? new SlowPingHandler(gatedHandler)
                                        : null,
                        null)) {
            SpyRouterSocket serverRouter = serverSpy.lastRouter.get();
            assertNotNull(serverRouter);
            // Simulate a post-drain request arriving on the wire right before peerWeight(0)
            // reaches the client DEALER (spec 03 §6:485-488).
            serverRouter.suppressZeroWeightOnWire = true;
            String serverEndpoint =
                    serverHost
                            .listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "queued-drain")
                            .endpoint();

            DefaultZLinkFrameworkOptions clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions.addClientServerChannel("queued-drain").client().connect(serverEndpoint);

            try (ZLinkFrameworkRuntime clientHost =
                    ZLinkFrameworkRuntime.startHost(
                            clientOptions,
                            new ZLinkJavaBackendAdapterFactory(),
                            type -> null,
                            null)) {
                try {
                    CompletionStage<Pong> req1 =
                            clientHost
                                    .client()
                                    .requestToChannel("queued-drain", new Ping("1"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(Pong.class);
                    assertTrue(firstEntered.await(5, TimeUnit.SECONDS));

                    // Queue 3 additional requests while the single worker is blocked on req1.
                    CompletionStage<Pong> req2 =
                            clientHost
                                    .client()
                                    .requestToChannel("queued-drain", new Ping("2"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(Pong.class);
                    CompletionStage<Pong> req3 =
                            clientHost
                                    .client()
                                    .requestToChannel("queued-drain", new Ping("3"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(Pong.class);
                    CompletionStage<Pong> req4 =
                            clientHost
                                    .client()
                                    .requestToChannel("queued-drain", new Ping("4"))
                                    .timeout(Duration.ofSeconds(10))
                                    .submit(Pong.class);

                    // Wait until the server receive loop has received and enqueued all 4 requests.
                    long recvDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (serverRouter.receivedCount.get() < 4
                            && System.nanoTime() < recvDeadline) {
                        Thread.sleep(5);
                    }
                    assertTrue(
                            serverRouter.receivedCount.get() >= 4,
                            "expected all 4 pre-drain requests received, got "
                                    + serverRouter.receivedCount.get());
                    Thread.sleep(50);

                    // Begin drain while req1 is blocked and req2..req4 are queued.
                    var drain = serverHost.shutdown(Duration.ofSeconds(10));
                    long drainDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                    while (!serverRouter.weightEventsBeforeClose.contains(0)
                            && System.nanoTime() < drainDeadline) {
                        Thread.sleep(5);
                    }
                    assertTrue(serverRouter.weightEventsBeforeClose.contains(0));
                    assertFalse(
                            drain.toCompletableFuture().isDone(),
                            "drain must wait for in-flight and pre-drain queued requests");

                    // Request #5 arrives AFTER drain started and must be REJECTED immediately.
                    ExecutionException postDrainError =
                            org.junit.jupiter.api.Assertions.assertThrows(
                                    ExecutionException.class,
                                    () ->
                                            clientHost
                                                    .client()
                                                    .requestToChannel(
                                                            "queued-drain", new Ping("post-drain"))
                                                    .timeout(Duration.ofSeconds(5))
                                                    .submit(Pong.class)
                                                    .toCompletableFuture()
                                                    .get(5, TimeUnit.SECONDS));
                    assertTrue(
                            postDrainError.getCause() instanceof ZLinkFrameworkException,
                            "expected ZLinkFrameworkException, got " + postDrainError.getCause());
                    assertEquals(
                            ZLinkFrameworkErrorKind.REJECTED,
                            ((ZLinkFrameworkException) postDrainError.getCause()).kind());

                    assertFalse(
                            drain.toCompletableFuture().isDone(),
                            "drain must not complete before pre-drain queued requests finish");

                    releaseFirst.countDown();

                    assertEquals(
                            "reply-1", req1.toCompletableFuture().get(5, TimeUnit.SECONDS).value());
                    assertEquals(
                            "reply-2", req2.toCompletableFuture().get(5, TimeUnit.SECONDS).value());
                    assertEquals(
                            "reply-3", req3.toCompletableFuture().get(5, TimeUnit.SECONDS).value());
                    assertEquals(
                            "reply-4", req4.toCompletableFuture().get(5, TimeUnit.SECONDS).value());

                    drain.toCompletableFuture().get(5, TimeUnit.SECONDS);
                    assertEquals(4, handledCount.get());
                } finally {
                    releaseFirst.countDown();
                }
            }
        }
    }

    public static final class SlowPingHandler implements ZLinkRequestHandler<Ping, Pong> {
        private final ZLinkRequestHandler<Ping, Pong> delegate;

        SlowPingHandler(ZLinkRequestHandler<Ping, Pong> delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletionStage<Pong> handle(Ping request, ZLinkMessageContext context) {
            return delegate.handle(request, context);
        }
    }

    static final class SpyBackendProvider implements ZLinkBackendAdapterProvider {
        private final ZLinkJavaBackendAdapterFactory delegate =
                new ZLinkJavaBackendAdapterFactory();
        final AtomicReference<SpyRouterSocket> lastRouter = new AtomicReference<>();

        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            ZLinkChannelBackendAdapter inner = delegate.createChannelAdapter(options);
            return new ZLinkChannelBackendAdapter() {
                @Override
                public ZLinkBackendContext createContext() {
                    return inner.createContext();
                }

                @Override
                public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
                    return inner.createDealerSocket(context);
                }

                @Override
                public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
                    SpyRouterSocket wrapped =
                            new SpyRouterSocket(inner.createRouterSocket(context));
                    lastRouter.set(wrapped);
                    return wrapped;
                }

                @Override
                public ZLinkBackendPublisherSocket createPublisherSocket(
                        ZLinkBackendContext context, Duration sendTimeout) {
                    return inner.createPublisherSocket(context, sendTimeout);
                }

                @Override
                public ZLinkBackendSubscriberSocket createSubscriberSocket(
                        ZLinkBackendContext context) {
                    return inner.createSubscriberSocket(context);
                }
            };
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createSpotAdapter(options);
        }

        @Override
        public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createMeshAdapter(options);
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createStreamAdapter(options);
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            return delegate.createMonitoringAdapter(options);
        }
    }

    static final class SpyRouterSocket implements ZLinkBackendRouterSocket {
        private final ZLinkBackendRouterSocket inner;
        final List<Integer> weightEventsBeforeClose =
                Collections.synchronizedList(new ArrayList<>());
        final List<Duration> lingerEventsBeforeClose =
                Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger receivedCount = new AtomicInteger();
        volatile boolean suppressZeroWeightOnWire;
        volatile Duration replyWait = Duration.ofSeconds(1);
        private volatile boolean closed;

        SpyRouterSocket(ZLinkBackendRouterSocket inner) {
            this.inner = inner;
        }

        @Override
        public String name() {
            return inner.name();
        }

        @Override
        public void configureClientServerTcpLiveness() {
            inner.configureClientServerTcpLiveness();
        }

        @Override
        public Duration sendTimeout() {
            return inner.sendTimeout();
        }

        @Override
        public void setSendTimeout(Duration timeout) {
            inner.setSendTimeout(timeout);
            replyWait = timeout;
        }

        @Override
        public void bind(String endpoint) {
            inner.bind(endpoint);
        }

        @Override
        public void connect(String endpoint) {
            inner.connect(endpoint);
        }

        @Override
        public void disconnect(String endpoint) {
            inner.disconnect(endpoint);
        }

        @Override
        public void setChannelName(String channelName) {
            inner.setChannelName(channelName);
        }

        @Override
        public void setRoutingId(RoutingId routingId) {
            inner.setRoutingId(routingId);
        }

        @Override
        public void setConnectRoutingId(RoutingId routingId) {
            inner.setConnectRoutingId(routingId);
        }

        @Override
        public void setProbe(boolean enabled) {
            inner.setProbe(enabled);
        }

        @Override
        public long maxMessageSize() {
            return inner.maxMessageSize();
        }

        @Override
        public void setMaxMessageSize(long value) {
            inner.setMaxMessageSize(value);
        }

        @Override
        public int peerWeight() {
            return inner.peerWeight();
        }

        @Override
        public void setPeerWeight(int weight) {
            if (!closed) {
                weightEventsBeforeClose.add(weight);
            }
            if (weight == 0 && suppressZeroWeightOnWire) {
                return;
            }
            inner.setPeerWeight(weight);
        }

        @Override
        public void setLinger(Duration linger) {
            if (!closed) {
                lingerEventsBeforeClose.add(linger);
            }
            inner.setLinger(linger);
        }

        @Override
        public void enableClientServerMonitor() {
            inner.enableClientServerMonitor();
        }

        @Override
        public systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent
                recvMonitorDontWait() {
            return inner.recvMonitorDontWait();
        }

        @Override
        public String lastEndpoint() {
            return inner.lastEndpoint();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return inner.waitForReadable(timeout);
        }

        @Override
        public void wakeReceive() {
            inner.wakeReceive();
        }

        @Override
        public boolean recv(Received target, ZLinkBackendRecvMode mode) {
            boolean got = inner.recv(target, mode);
            if (got) {
                receivedCount.incrementAndGet();
            }
            return got;
        }

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return inner.send(routingId, parts);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {
            inner.reply(routingId, requestSeq, parts);
        }

        @Override
        public void disconnectPeer(RoutingId routingId) {
            inner.disconnectPeer(routingId);
        }

        @Override
        public void setReceiveFlowState(ReceiveFlowState state) {
            inner.setReceiveFlowState(state);
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return inner.request(routingId, parts, timeout, requestAdmission);
        }

        @Override
        public void close() {
            closed = true;
            inner.close();
        }
    }
}
