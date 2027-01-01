package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.sockets.ConnectionAttempt;
import systems.zlink.contracts.sockets.ConnectionAttemptState;
import systems.zlink.contracts.sockets.ConnectionFailure;
import systems.zlink.contracts.sockets.ConnectionFailureKind;
import systems.zlink.contracts.sockets.ConnectionFailureStage;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Tests for ZL-344: skip monitor recv when the poller did not report monitor readiness, while never
 * missing monitor events across startup, concurrent arrival, bursts, and close.
 */
final class ZLinkClientServerMonitorPollReadinessTest {
    public record PingReq(String text) {}

    public record PingRes(String text) {}

    public static final class PingHandler implements ZLinkRequestHandler<PingReq, PingRes> {
        @Override
        public CompletionStage<PingRes> handle(PingReq request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(new PingRes("pong:" + request.text()));
        }
    }

    @Test
    void clientPollerSkipsMonitorRecvWhenMonitorReadyBitIsAbsent() throws Exception {
        BlockingQueue<Integer> turns = new LinkedBlockingQueue<>();
        AtomicInteger monitorRecvCalls = new AtomicInteger();
        AtomicInteger attemptsSnapshotCalls = new AtomicInteger();
        CountDownLatch fourTurnsDone = new CountDownLatch(4);
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(List.of(connectedAttempt("tcp://127.0.0.1:46101")));

        AtomicInteger turnsConsumed = new AtomicInteger();
        CountingDealerSocket trackedDealer =
                new CountingDealerSocket(turns, attemptsRef) {
                    @Override
                    public int waitForClientServerEvents(Duration timeout) {
                        int consumed = turnsConsumed.get();
                        if (consumed > 0 && consumed <= 4) {
                            fourTurnsDone.countDown();
                        }
                        int ready = super.waitForClientServerEvents(timeout);
                        turnsConsumed.incrementAndGet();
                        return ready;
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        monitorRecvCalls.incrementAndGet();
                        return null;
                    }

                    @Override
                    public List<ConnectionAttempt> connectionAttemptsSnapshot() {
                        attemptsSnapshotCalls.incrementAndGet();
                        return super.connectionAttemptsSnapshot();
                    }
                };

        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "no-monitor-wakeups",
                        trackedDealer,
                        null,
                        (ch, err) -> {},
                        System::nanoTime)) {
            client.addManualEndpoint("tcp://127.0.0.1:46101");
            // Wakeups without EVENT_MONITOR_READY must never call recvMonitorDontWait().
            turns.add(0);
            turns.add(ZLinkBackendDealerSocket.EVENT_READABLE);
            turns.add(ZLinkBackendDealerSocket.EVENT_OWNER_WAKE);
            turns.add(ZLinkBackendDealerSocket.EVENT_CONNECTION_CHANGED);
            // Fifth wakeup lets the 4th turn finish and count down.
            turns.add(0);

            assertTrue(fourTurnsDone.await(30, TimeUnit.SECONDS), "poller turns did not complete");
            assertEquals(
                    0,
                    monitorRecvCalls.get(),
                    "recvMonitorDontWait must not be called when EVENT_MONITOR_READY is absent");
            assertTrue(
                    attemptsSnapshotCalls.get() >= 1,
                    "EVENT_CONNECTION_CHANGED must still refresh connectionAttemptsSnapshot");
        }
    }

    @Test
    void serverReceiveLoopSkipsMonitorRecvWhenMonitorReadyIsFalse() throws Exception {
        ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        AtomicInteger monitorRecvCalls = new AtomicInteger();
        AtomicBoolean monitorReadyFlag = new AtomicBoolean(false);
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> monitorQueue =
                new ConcurrentLinkedQueue<>();
        ConcurrentLinkedQueue<ZLinkBackendReceived> inbound = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < 6; i++) {
            inbound.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("peer-" + i)),
                            Optional.empty(),
                            Optional.of((long) (i + 1)),
                            List.of(Message.from("req-" + i))));
        }
        CountDownLatch allDispatched = new CountDownLatch(6);
        CountDownLatch idleWaitsObserved = new CountDownLatch(5);
        CountDownLatch monitorDelivered = new CountDownLatch(2);
        List<ZLinkBackendSocketMonitorEvent> observed = new CopyOnWriteArrayList<>();

        ZLinkBackendRouterSocket router =
                new StubRouterSocket() {
                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        if (!inbound.isEmpty()) {
                            return true;
                        }
                        if (monitorReadyFlag.get()) {
                            return true;
                        }
                        if (allDispatched.getCount() == 0) {
                            idleWaitsObserved.countDown();
                        }
                        try {
                            Thread.sleep(5);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return false;
                    }

                    @Override
                    public boolean monitorReady() {
                        return monitorReadyFlag.get();
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        monitorRecvCalls.incrementAndGet();
                        ZLinkBackendSocketMonitorEvent ev = monitorQueue.poll();
                        if (ev == null) {
                            monitorReadyFlag.set(false);
                        }
                        return ev;
                    }

                    @Override
                    public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                        ZLinkBackendReceived next = inbound.poll();
                        if (next == null) {
                            return false;
                        }
                        return ZLinkTestReceived.populate(target, next);
                    }
                };

        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(jobs);
        try {
            loops.startRequest(
                    router,
                    event -> {
                        observed.add(event);
                        monitorDelivered.countDown();
                    },
                    (received, permit) -> {
                        allDispatched.countDown();
                        return false;
                    },
                    error -> {});
            assertTrue(allDispatched.await(30, TimeUnit.SECONDS), "requests were not dispatched");
            assertTrue(
                    idleWaitsObserved.await(30, TimeUnit.SECONDS),
                    "idle waitForReadable turns were not observed");
            assertEquals(
                    0,
                    monitorRecvCalls.get(),
                    "recvMonitorDontWait must not be called while monitorReady() is false");

            // Now enqueue two monitor events and mark monitorReady == true.
            monitorQueue.add(
                    monitorEvent(
                            MonitorEventType.CONNECTION_READY,
                            "peer-a",
                            "tcp://127.0.0.1:46102",
                            1L));
            monitorQueue.add(
                    monitorEvent(
                            MonitorEventType.DISCONNECTED, "peer-a", "tcp://127.0.0.1:46102", 2L));
            monitorReadyFlag.set(true);

            assertTrue(
                    monitorDelivered.await(30, TimeUnit.SECONDS), "monitor events not delivered");
            assertEquals(2, observed.size());
            assertEquals(MonitorEventType.CONNECTION_READY, observed.get(0).eventType());
            assertEquals(MonitorEventType.DISCONNECTED, observed.get(1).eventType());
        } finally {
            loops.close();
            loops.awaitTermination();
            jobs.close();
        }
    }

    @Test
    void clientDrainsEventsArrivingDuringReadMultipleAtOnceAndOnNextPoll() throws Exception {
        BlockingQueue<Integer> turns = new LinkedBlockingQueue<>();
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> monitorQueue =
                new ConcurrentLinkedQueue<>();
        String ep1 = "tcp://127.0.0.1:46201";
        String ep2 = "tcp://127.0.0.1:46202";
        AtomicReference<List<ConnectionAttempt>> attemptsRef =
                new AtomicReference<>(List.of(connectedAttempt(ep1), connectedAttempt(ep2)));
        AtomicInteger readCount = new AtomicInteger();
        AtomicBoolean injectedMidDrain = new AtomicBoolean(false);
        AtomicBoolean injectedPostDrain = new AtomicBoolean(false);
        CountDownLatch topologyUpdated = new CountDownLatch(1);
        List<MonitorEventType> drainedTypes = new CopyOnWriteArrayList<>();

        CountingDealerSocket dealer =
                new CountingDealerSocket(turns, attemptsRef) {
                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        ZLinkBackendSocketMonitorEvent ev = monitorQueue.poll();
                        if (ev != null) {
                            drainedTypes.add(ev.eventType());
                            int n = readCount.incrementAndGet();
                            if (n == 1 && injectedMidDrain.compareAndSet(false, true)) {
                                // Arrives after ready bit was seen and while reading.
                                monitorQueue.add(
                                        monitorEvent(
                                                MonitorEventType.DISCONNECTED, "srv-1", ep1, 103L));
                            }
                            return ev;
                        }
                        if (readCount.get() == 3 && injectedPostDrain.compareAndSet(false, true)) {
                            // Arrives right after drain sees null; next poll reports MONITOR_READY.
                            monitorQueue.add(
                                    monitorEvent(
                                            MonitorEventType.CONNECTION_READY, "srv-1", ep1, 104L));
                            turns.add(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);
                        }
                        return null;
                    }
                };

        // Enqueue 2 events before the first poller turn (startup + burst).
        monitorQueue.add(monitorEvent(MonitorEventType.CONNECTION_READY, "srv-1", ep1, 101L));
        monitorQueue.add(monitorEvent(MonitorEventType.CONNECTION_READY, "srv-2", ep2, 102L));

        try (ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "burst-and-race",
                        dealer,
                        () -> {
                            if (drainedTypes.size() >= 4) {
                                topologyUpdated.countDown();
                            }
                        },
                        (ch, err) -> {},
                        System::nanoTime)) {
            client.addManualEndpoint(ep1);
            client.addManualEndpoint(ep2);
            turns.add(ZLinkBackendDealerSocket.EVENT_MONITOR_READY);

            assertTrue(
                    topologyUpdated.await(30, TimeUnit.SECONDS),
                    "expected all 4 monitor events to be drained; got " + drainedTypes);
            assertEquals(
                    List.of(
                            MonitorEventType.CONNECTION_READY,
                            MonitorEventType.CONNECTION_READY,
                            MonitorEventType.DISCONNECTED,
                            MonitorEventType.CONNECTION_READY),
                    drainedTypes);
            assertEquals(2, client.targetSnapshots().size());
            assertTrue(
                    client.targetSnapshots().stream().allMatch(s -> s.ready()),
                    "both endpoints should end ready after final CONNECTION_READY");
        }
    }

    @Test
    void serverDrainsEventsArrivingDuringReadMultipleAtOnceAndOnNextPoll() throws Exception {
        ZLinkApplicationJobQueue jobs =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        ConcurrentLinkedQueue<ZLinkBackendSocketMonitorEvent> monitorQueue =
                new ConcurrentLinkedQueue<>();
        monitorQueue.add(
                monitorEvent(MonitorEventType.CONNECTION_READY, "c1", "tcp://127.0.0.1:46301", 1L));
        monitorQueue.add(
                monitorEvent(MonitorEventType.CONNECTION_READY, "c2", "tcp://127.0.0.1:46302", 2L));

        AtomicBoolean monitorReadyFlag = new AtomicBoolean(true);
        AtomicInteger readCount = new AtomicInteger();
        AtomicBoolean injectedMidDrain = new AtomicBoolean(false);
        AtomicBoolean injectedPostDrain = new AtomicBoolean(false);
        CountDownLatch allFourObserved = new CountDownLatch(4);
        List<MonitorEventType> observed = new CopyOnWriteArrayList<>();

        ZLinkBackendRouterSocket router =
                new StubRouterSocket() {
                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        if (monitorReadyFlag.get()) {
                            return true;
                        }
                        try {
                            Thread.sleep(5);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        }
                        return false;
                    }

                    @Override
                    public boolean monitorReady() {
                        return monitorReadyFlag.get();
                    }

                    @Override
                    public ZLinkBackendSocketMonitorEvent recvMonitorDontWait() {
                        ZLinkBackendSocketMonitorEvent ev = monitorQueue.poll();
                        if (ev != null) {
                            int n = readCount.incrementAndGet();
                            if (n == 1 && injectedMidDrain.compareAndSet(false, true)) {
                                monitorQueue.add(
                                        monitorEvent(
                                                MonitorEventType.DISCONNECTED,
                                                "c1",
                                                "tcp://127.0.0.1:46301",
                                                3L));
                            }
                            return ev;
                        }
                        if (readCount.get() == 3 && injectedPostDrain.compareAndSet(false, true)) {
                            monitorQueue.add(
                                    monitorEvent(
                                            MonitorEventType.DISCONNECTED,
                                            "c2",
                                            "tcp://127.0.0.1:46302",
                                            4L));
                            monitorReadyFlag.set(true);
                            return null;
                        }
                        monitorReadyFlag.set(false);
                        return null;
                    }

                    @Override
                    public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                        return false;
                    }
                };

        ZLinkChannelReceiveLoops loops = new ZLinkChannelReceiveLoops(jobs);
        try {
            loops.startRequest(
                    router,
                    event -> {
                        observed.add(event.eventType());
                        allFourObserved.countDown();
                    },
                    (received, permit) -> false,
                    error -> {});
            assertTrue(
                    allFourObserved.await(30, TimeUnit.SECONDS),
                    "expected all 4 server monitor events; got " + observed);
            assertEquals(
                    List.of(
                            MonitorEventType.CONNECTION_READY,
                            MonitorEventType.CONNECTION_READY,
                            MonitorEventType.DISCONNECTED,
                            MonitorEventType.DISCONNECTED),
                    observed);
        } finally {
            loops.close();
            loops.awaitTermination();
            jobs.close();
        }
    }

    @Test
    void realSocketClientAndServerObserveStartupAndCloseEventsAndSkipMonitorDrainDuringTraffic()
            throws Exception {
        AtomicInteger serverNullMonitorCalls = new AtomicInteger();
        List<ZLinkBackendSocketMonitorEvent> serverEvents = new CopyOnWriteArrayList<>();
        AtomicInteger clientNullMonitorCalls = new AtomicInteger();
        List<ZLinkBackendSocketMonitorEvent> clientEvents = new CopyOnWriteArrayList<>();

        ZLinkBackendAdapterProvider serverProvider =
                countingProvider(serverNullMonitorCalls, serverEvents);
        ZLinkBackendAdapterProvider clientProvider =
                countingProvider(clientNullMonitorCalls, clientEvents);

        var serverOptions = new DefaultZLinkFrameworkOptions();
        serverOptions
                .addClientServerChannel("ping")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(PingHandler.class, PingReq.class, PingRes.class);

        try (ZLinkFrameworkRuntime server =
                ZLinkFrameworkRuntimeTestAccess.start(serverOptions, serverProvider)) {
            String endpoint =
                    server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "ping").endpoint();
            var clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions.addClientServerChannel("ping").client().connect(endpoint);

            try (ZLinkFrameworkRuntime client =
                    ZLinkFrameworkRuntimeTestAccess.start(clientOptions, clientProvider)) {
                // 1. Startup: initial CONNECTION_READY must be observed on both client and server.
                awaitCondition(
                        () ->
                                clientEvents.stream()
                                                .anyMatch(
                                                        e ->
                                                                e.eventType()
                                                                        == MonitorEventType
                                                                                .CONNECTION_READY)
                                        && serverEvents.stream()
                                                .anyMatch(
                                                        e ->
                                                                e.eventType()
                                                                        == MonitorEventType
                                                                                .CONNECTION_READY),
                        30_000,
                        "startup CONNECTION_READY monitor events not observed");

                // 2. Steady-state traffic: monitor drains only start when an event is ready, so
                // null-terminated recvMonitorDontWait() calls never exceed received events.
                for (int i = 0; i < 20; i++) {
                    PingRes res =
                            client.client()
                                    .requestToChannel("ping", new PingReq("m-" + i))
                                    .timeout(Duration.ofSeconds(30))
                                    .submit(PingRes.class)
                                    .toCompletableFuture()
                                    .get(30, TimeUnit.SECONDS);
                    assertEquals("pong:m-" + i, res.text());
                }

                assertTrue(
                        clientNullMonitorCalls.get() <= clientEvents.size(),
                        "client null monitor recv calls ("
                                + clientNullMonitorCalls.get()
                                + ") exceeded received monitor events ("
                                + clientEvents.size()
                                + ")");
                assertTrue(
                        serverNullMonitorCalls.get() <= serverEvents.size(),
                        "server null monitor recv calls ("
                                + serverNullMonitorCalls.get()
                                + ") exceeded received monitor events ("
                                + serverEvents.size()
                                + ")");
            }

            // 3. Close: closing the client must deliver DISCONNECTED to the server monitor.
            awaitCondition(
                    () ->
                            serverEvents.stream()
                                    .anyMatch(e -> e.eventType() == MonitorEventType.DISCONNECTED),
                    30_000,
                    "server did not observe DISCONNECTED when client closed");
        }

        // 4. Reverse close: closing the server must deliver DISCONNECTED to the client monitor.
        List<ZLinkBackendSocketMonitorEvent> clientEvents2 = new CopyOnWriteArrayList<>();
        AtomicInteger clientNullMonitorCalls2 = new AtomicInteger();

        var serverOptions2 = new DefaultZLinkFrameworkOptions();
        serverOptions2
                .addClientServerChannel("ping2")
                .server()
                .setBindHost("127.0.0.1")
                .listen()
                .addRequestHandler(PingHandler.class, PingReq.class, PingRes.class);

        ZLinkFrameworkRuntime server2 =
                ZLinkFrameworkRuntimeTestAccess.start(
                        serverOptions2, new ZLinkJavaBackendAdapterFactory());
        String endpoint2 =
                server2.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "ping2").endpoint();
        var clientOptions2 = new DefaultZLinkFrameworkOptions();
        clientOptions2.addClientServerChannel("ping2").client().connect(endpoint2);
        try (ZLinkFrameworkRuntime client2 =
                ZLinkFrameworkRuntimeTestAccess.start(
                        clientOptions2, countingProvider(clientNullMonitorCalls2, clientEvents2))) {
            awaitCondition(
                    () ->
                            clientEvents2.stream()
                                    .anyMatch(
                                            e ->
                                                    e.eventType()
                                                            == MonitorEventType.CONNECTION_READY),
                    30_000,
                    "client2 did not observe startup CONNECTION_READY");
            server2.close();
            awaitCondition(
                    () ->
                            clientEvents2.stream()
                                    .anyMatch(e -> e.eventType() == MonitorEventType.DISCONNECTED),
                    30_000,
                    "client2 did not observe DISCONNECTED when server closed");
        } finally {
            server2.close();
        }
    }

    private static ZLinkBackendAdapterProvider countingProvider(
            AtomicInteger monitorCalls, List<ZLinkBackendSocketMonitorEvent> observedEvents) {
        ZLinkJavaBackendAdapterFactory delegate = new ZLinkJavaBackendAdapterFactory();
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                ZLinkChannelBackendAdapter raw = delegate.createChannelAdapter(options);
                return (ZLinkChannelBackendAdapter)
                        Proxy.newProxyInstance(
                                ZLinkChannelBackendAdapter.class.getClassLoader(),
                                new Class<?>[] {ZLinkChannelBackendAdapter.class},
                                (proxy, method, args) -> {
                                    Object result = invokeUnwrapped(raw, method, args);
                                    if ("createDealerSocket".equals(method.getName())
                                            && result instanceof ZLinkBackendDealerSocket dealer) {
                                        return wrapSocket(
                                                ZLinkBackendDealerSocket.class,
                                                dealer,
                                                monitorCalls,
                                                observedEvents);
                                    }
                                    if ("createRouterSocket".equals(method.getName())
                                            && result instanceof ZLinkBackendRouterSocket router) {
                                        return wrapSocket(
                                                ZLinkBackendRouterSocket.class,
                                                router,
                                                monitorCalls,
                                                observedEvents);
                                    }
                                    return result;
                                });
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
            public ZLinkStreamBackendAdapter createStreamAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createStreamAdapter(options);
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createMonitoringAdapter(options);
            }
        };
    }

    @SuppressWarnings("unchecked")
    private static <T> T wrapSocket(
            Class<T> iface,
            T target,
            AtomicInteger monitorCalls,
            List<ZLinkBackendSocketMonitorEvent> observedEvents) {
        return (T)
                Proxy.newProxyInstance(
                        iface.getClassLoader(),
                        new Class<?>[] {iface},
                        (proxy, method, args) -> {
                            Object result = invokeUnwrapped(target, method, args);
                            if ("recvMonitorDontWait".equals(method.getName())) {
                                if (result instanceof ZLinkBackendSocketMonitorEvent event) {
                                    observedEvents.add(event);
                                } else {
                                    monitorCalls.incrementAndGet();
                                }
                            }
                            return result;
                        });
    }

    private static Object invokeUnwrapped(
            Object target, java.lang.reflect.Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException ex) {
            throw ex.getTargetException();
        }
    }

    private static void awaitCondition(
            java.util.function.BooleanSupplier condition, long timeoutMs, String failureMessage)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), failureMessage);
    }

    private static ConnectionAttempt connectedAttempt(String endpoint) {
        return new ConnectionAttempt(
                endpoint,
                1L,
                0L,
                0L,
                ConnectionAttemptState.CONNECTED,
                new ConnectionFailure(
                        ConnectionFailureKind.NONE, ConnectionFailureStage.NONE, 0, 0L));
    }

    private static ZLinkBackendSocketMonitorEvent monitorEvent(
            MonitorEventType type, String routingId, String remoteAddress, long seq) {
        return new ZLinkBackendSocketMonitorEvent(
                type, Optional.of(RoutingId.from(routingId)), "", remoteAddress, 0, 0L, seq);
    }

    private static class CountingDealerSocket implements ZLinkBackendDealerSocket {
        private final BlockingQueue<Integer> turns;
        private final AtomicReference<List<ConnectionAttempt>> attemptsRef;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        CountingDealerSocket(
                BlockingQueue<Integer> turns,
                AtomicReference<List<ConnectionAttempt>> attemptsRef) {
            this.turns = turns;
            this.attemptsRef = attemptsRef;
        }

        @Override
        public int waitForClientServerEvents(Duration timeout) {
            if (closed.get()) {
                return 0;
            }
            try {
                Integer next = turns.poll(timeout.toMillis(), TimeUnit.MILLISECONDS);
                return next == null ? 0 : next;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return 0;
            }
        }

        @Override
        public void signalClientServerPoller() {
            turns.offer(ZLinkBackendDealerSocket.EVENT_OWNER_WAKE);
        }

        @Override
        public List<ConnectionAttempt> connectionAttemptsSnapshot() {
            return attemptsRef.get();
        }

        @Override
        public boolean recvDontWait(Received target) {
            return false;
        }

        @Override
        public String name() {
            return "stub";
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public RequestSubmission submitRequestDirect(Message record, Duration timeout) {
            throw new UnsupportedOperationException("not used in monitor poll test");
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts, Duration timeout, CompletableFuture<Void> requestAdmission) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public void close() {
            closed.set(true);
            turns.offer(0);
        }
    }

    private abstract static class StubRouterSocket implements ZLinkBackendRouterSocket {
        @Override
        public String name() {
            return "stub";
        }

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
            return 0;
        }

        @Override
        public void setPeerWeight(int weight) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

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
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public void close() {}
    }
}
