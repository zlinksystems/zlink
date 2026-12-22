package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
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
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/** The sender address follows Core ready edges, not the ready-count snapshots sent on departure. */
class ZLinkClientServerSenderAddressTest {
    private static final RoutingId PEER = RoutingId.from("sender-address-peer");
    private static final int EDGE = MonitorEventFlags.CONNECTION_READY_EDGE.mask();
    private static final Duration POLL = Duration.ofMillis(20);

    @Test
    void readyCountSnapshotNeitherRecordsNorReplacesTheAddress() {
        try (ServerRouter server = new ServerRouter()) {
            server.state.onMonitorEvent(
                    event(MonitorEventType.CONNECTION_READY, "tcp://127.0.0.1:50001", 0, 10L));
            assertEquals("unknown", server.state.senderAddress(PEER));

            server.state.onMonitorEvent(
                    event(MonitorEventType.CONNECTION_READY, "tcp://127.0.0.1:50001", EDGE, 10L));
            server.state.onMonitorEvent(
                    event(MonitorEventType.CONNECTION_READY, "tcp://127.0.0.1:50002", 0, 11L));
            assertEquals("tcp://127.0.0.1:50001", server.state.senderAddress(PEER));
        }
    }

    @Test
    void readyCountSnapshotAfterDisconnectDoesNotRestoreTheAddress() {
        try (ServerRouter server = new ServerRouter()) {
            server.state.onMonitorEvent(
                    event(MonitorEventType.CONNECTION_READY, "tcp://127.0.0.1:50001", EDGE, 10L));
            server.state.onMonitorEvent(
                    event(MonitorEventType.DISCONNECTED, "tcp://127.0.0.1:50001", 0, 10L));
            server.state.onMonitorEvent(
                    event(MonitorEventType.CONNECTION_READY, "tcp://127.0.0.1:50001", 0, 10L));

            assertEquals("unknown", server.state.senderAddress(PEER));
        }
    }

    /** Core's REJECT policy keeps the first connection and closes the second one. */
    @Test
    void rejectedDuplicateConnectionKeepsTheLivePeerAddress() throws Exception {
        try (ServerRouter server = new ServerRouter();
                Context context = Zlink.createContext();
                RouterSocket router = context.createRouterSocket();
                SocketMonitor monitor =
                        router.monitorOpen(
                                MonitorEventType.ACCEPTED,
                                MonitorEventType.CONNECTION_READY,
                                MonitorEventType.DISCONNECTED);
                Poller poller = Zlink.createPoller()) {
            router.options().linger(Duration.ZERO);
            router.options().handover(false);
            router.setRoutingId(RoutingId.from("sender-address-reject-server"));
            router.bind("tcp://127.0.0.1:0");
            poller.add(router, 1L, PollEventFlags.POLLIN);
            poller.add(monitor, 2L, PollEventFlags.POLLIN);
            PollEvents ready = new PollEvents(2);
            Supplier<ZLinkBackendSocketMonitorEvent> events =
                    () -> {
                        poller.wait(ready, POLL);
                        var next = monitor.recv(RecvFlags.DONT_WAIT);
                        return next == null
                                ? null
                                : new ZLinkBackendSocketMonitorEvent(
                                        next.event(),
                                        next.routingId(),
                                        next.localAddr(),
                                        next.remoteAddr(),
                                        next.flags(),
                                        next.value(),
                                        next.connectionId());
                    };
            String endpoint = router.options().lastEndpoint();

            try (Peer first = new Peer(context, PEER, endpoint)) {
                var live = applyUntil(events, server.state, readyEdge());
                try (Peer second = new Peer(context, PEER, endpoint)) {
                    var rejected =
                            applyUntil(
                                    events,
                                    server.state,
                                    next ->
                                            next.eventType() == MonitorEventType.DISCONNECTED
                                                    && next.routingId().isPresent());
                    assertNotEquals(live.connectionId(), rejected.connectionId());
                    applyUntil(events, server.state, readyCountSnapshot(rejected.connectionId()));
                    assertEquals(live.remoteAddress(), server.state.senderAddress(PEER));
                }
            }
        }
    }

    /** The ClientServer ROUTER uses HANDOVER: the second connection owns the routing id. */
    @Test
    void departureOfTheSupersededConnectionKeepsTheCurrentPeerAddress() throws Exception {
        try (ServerRouter server = new ServerRouter();
                Context context = Zlink.createContext()) {
            String endpoint = server.bind();
            Supplier<ZLinkBackendSocketMonitorEvent> events =
                    () -> {
                        server.router.waitForReadable(POLL);
                        return server.router.recvMonitorDontWait();
                    };

            try (Peer first = new Peer(context, PEER, endpoint)) {
                var superseded = applyUntil(events, server.state, readyEdge());
                try (Peer second = new Peer(context, PEER, endpoint)) {
                    var current = applyUntil(events, server.state, readyEdge());
                    assertNotEquals(superseded.remoteAddress(), current.remoteAddress());

                    first.close();
                    applyUntil(
                            events,
                            server.state,
                            next ->
                                    next.eventType() == MonitorEventType.DISCONNECTED
                                            && next.connectionId() == superseded.connectionId());
                    applyUntil(events, server.state, readyCountSnapshot(superseded.connectionId()));
                    assertEquals(current.remoteAddress(), server.state.senderAddress(PEER));
                }
            }
        }
    }

    @Test
    void departedPeersLeaveNoAddress() throws Exception {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders")
                .server()
                .setBindHost("127.0.0.1")
                .addRequestHandler(
                        ZLinkClientServerProtocolTest.EchoHandler.class,
                        ZLinkClientServerProtocolTest.Ping.class,
                        ZLinkClientServerProtocolTest.Pong.class)
                .listen();
        try (ZLinkChannelRuntime runtime =
                        new ZLinkChannelRuntime(
                                adapter(),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                type ->
                                        type == ZLinkClientServerProtocolTest.EchoHandler.class
                                                ? new ZLinkClientServerProtocolTest.EchoHandler()
                                                : null);
                Context context = Zlink.createContext()) {
            ZLinkClientServerServerState state = runtime.clientServerServerState("orders");
            String endpoint = runtime.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "orders");
            List<RoutingId> departing =
                    IntStream.range(0, 8)
                            .mapToObj(i -> RoutingId.from("departing-peer-" + i))
                            .toList();
            Predicate<RoutingId> unknown = rid -> "unknown".equals(state.senderAddress(rid));
            List<Peer> peers = new ArrayList<>();
            try {
                for (RoutingId rid : departing) {
                    peers.add(new Peer(context, rid, endpoint));
                }
                await(() -> departing.stream().noneMatch(unknown), "every peer address is known");
            } finally {
                for (Peer peer : peers) {
                    peer.close();
                }
            }
            await(() -> departing.stream().allMatch(unknown), "departed peers leave no address");

            // The receive loop applies monitor events in order, so a later peer's address shows
            // that the departures before it were applied and restored nothing.
            try (Peer later = new Peer(context, PEER, endpoint)) {
                await(() -> !unknown.test(PEER), "later peer is known");
                assertTrue(departing.stream().allMatch(unknown), "no address came back");
            }
        }
    }

    private static ZLinkBackendSocketMonitorEvent event(
            MonitorEventType type, String remoteAddress, int flags, long connectionId) {
        return new ZLinkBackendSocketMonitorEvent(
                type,
                Optional.of(PEER),
                "tcp://127.0.0.1:9000",
                remoteAddress,
                flags,
                0L,
                connectionId);
    }

    private static Predicate<ZLinkBackendSocketMonitorEvent> readyEdge() {
        return next ->
                next.eventType() == MonitorEventType.CONNECTION_READY && (next.flags() & EDGE) != 0;
    }

    private static Predicate<ZLinkBackendSocketMonitorEvent> readyCountSnapshot(long connectionId) {
        return next ->
                next.eventType() == MonitorEventType.CONNECTION_READY
                        && (next.flags() & EDGE) == 0
                        && next.connectionId() == connectionId;
    }

    /** Applies every monitor event to the state, up to and including the awaited one. */
    private static ZLinkBackendSocketMonitorEvent applyUntil(
            Supplier<ZLinkBackendSocketMonitorEvent> events,
            ZLinkClientServerServerState state,
            Predicate<ZLinkBackendSocketMonitorEvent> awaited) {
        List<ZLinkBackendSocketMonitorEvent> applied = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (System.nanoTime() < deadline) {
            var next = events.get();
            if (next == null) {
                continue;
            }
            state.onMonitorEvent(next);
            applied.add(next);
            if (awaited.test(next)) {
                return next;
            }
        }
        throw new AssertionError("awaited monitor event did not arrive; applied " + applied);
    }

    private static void await(BooleanSupplier condition, String expectation)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(condition.getAsBoolean(), expectation);
    }

    private static ZLinkChannelBackendAdapter adapter() {
        return new ZLinkJavaBackendAdapterFactory()
                .createChannelAdapter(new ZLinkBackendAdapterOptions(Duration.ofSeconds(5)));
    }

    /** The ROUTER a ClientServer Server channel creates, with its monitor and state. */
    private static final class ServerRouter implements AutoCloseable {
        private final ZLinkBackendContext context;
        private final ZLinkBackendRouterSocket router;
        private final ZLinkClientServerServerState state;

        ServerRouter() {
            ZLinkChannelBackendAdapter adapter = adapter();
            context = adapter.createContext();
            router = adapter.createRouterSocket(context);
            router.setRoutingId(RoutingId.from("sender-address-server"));
            router.enableClientServerMonitor();
            state = new ZLinkClientServerServerState("orders", router, 100);
        }

        String bind() {
            router.bind("tcp://127.0.0.1:0");
            return router.lastEndpoint();
        }

        @Override
        public void close() {
            router.close();
            context.close();
        }
    }

    private static final class Peer implements AutoCloseable {
        private final DealerSocket dealer;
        private final AutoCloseable poller;
        private boolean closed;

        Peer(Context context, RoutingId routingId, String endpoint) {
            dealer = context.createDealerSocket();
            dealer.options().linger(Duration.ZERO);
            dealer.setRoutingId(routingId);
            dealer.connect(endpoint);
            poller = ZLinkClientServerProtocolTest.startDealerPoller(dealer);
        }

        @Override
        public void close() throws Exception {
            if (closed) {
                return;
            }
            closed = true;
            poller.close();
            dealer.close();
        }
    }
}
