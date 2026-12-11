package systems.zlink.framework.runtime.binding;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;
import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkJavaRawMeshNodeLivenessCloseTest {
    private static final Duration OBSERVE_WINDOW = Duration.ofSeconds(2);
    private static final Duration POLL_WAIT = Duration.ofMillis(10);

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void expiryFinishesBatchBeforeReportingDisconnectFailure(boolean missing) throws Exception {
        try (var context = Zlink.createContext()) {
            var port = new ZLinkJavaRawServicePort(context);
            var local = descriptor(RoutingId.from("batch-local"));
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            var calls = new java.util.ArrayList<RoutingId>();
            var failure =
                    new systems.zlink.contracts.errors.ZlinkConnectException(
                            missing
                                    ? systems.zlink.contracts.errors.ConnectResult.NOT_FOUND
                                    : systems.zlink.contracts.errors.ConnectResult.INTERNAL_ERROR,
                            5);
            var router =
                    (systems.zlink.contracts.sockets.RouterSocket)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    systems.zlink.contracts.sockets.RouterSocket.class
                                            .getClassLoader(),
                                    new Class<?>[] {
                                        systems.zlink.contracts.sockets.RouterSocket.class
                                    },
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("disconnectRid")) {
                                            calls.add((RoutingId) args[0]);
                                            if (calls.size() == 1) throw failure;
                                        }
                                        return null;
                                    });
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "liveness-close",
                            port,
                            router,
                            local,
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var rids =
                        List.of(
                                RoutingId.from("expired-a"),
                                RoutingId.from("expired-b"),
                                RoutingId.from("expired-c"));
                for (var rid : rids) {
                    assertEquals(
                            ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                            topology.admit(
                                    descriptor(rid),
                                    "route:" + rid,
                                    ServiceRecord.ADMIT_FIELD_NUMBER));
                    topology.bindLiveness(
                            rid, node.livenessForTest().admit(rid, "route:" + rid, 0));
                }
                var signals = new AtomicInteger();
                var initial = new java.util.concurrent.CompletableFuture<Void>();
                var cleaned = new java.util.concurrent.CompletableFuture<Void>();
                try (var observation =
                        node.onStateChanged(
                                () -> {
                                    int count = signals.incrementAndGet();
                                    if (count == 1) initial.complete(null);
                                    if (count == 4) cleaned.complete(null);
                                })) {
                    initial.get(2, java.util.concurrent.TimeUnit.SECONDS);
                    if (missing)
                        assertDoesNotThrow(
                                () -> node.tickLiveness(Duration.ofSeconds(15).toNanos()));
                    else
                        assertSame(
                                failure,
                                assertThrows(
                                        RuntimeException.class,
                                        () -> node.tickLiveness(Duration.ofSeconds(15).toNanos())));
                    assertEquals(new java.util.HashSet<>(rids), new java.util.HashSet<>(calls));
                    assertEquals(3, calls.size());
                    cleaned.get(2, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(4, signals.get());
                    assertTrue(topology.peers().isEmpty());
                    assertEquals(0, node.livenessForTest().size());
                    node.tickLiveness(Duration.ofSeconds(16).toNanos());
                    assertEquals(3, calls.size());
                    assertEquals(4, signals.get());
                }
            }
        }
    }

    @Test
    void expiryRemovesPhysicalTargetAndSettlesPendingSendOnce() throws Exception {
        verify(false);
    }

    @Test
    void currentReceiveKeepsPhysicalTarget() throws Exception {
        verify(true);
    }

    @Test
    void retiredDeadlineDoesNotCloseReplacementAdmission() throws Exception {
        try (var context = Zlink.createContext()) {
            var port = new ZLinkJavaRawServicePort(context);
            var local = descriptor(RoutingId.from("replacement-local"));
            var peer = RoutingId.from("replacement-peer");
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            var disconnected = new java.util.ArrayList<RoutingId>();
            var router =
                    (systems.zlink.contracts.sockets.RouterSocket)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    systems.zlink.contracts.sockets.RouterSocket.class
                                            .getClassLoader(),
                                    new Class<?>[] {
                                        systems.zlink.contracts.sockets.RouterSocket.class
                                    },
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("disconnectRid")) {
                                            disconnected.add((RoutingId) args[0]);
                                            return null;
                                        }
                                        if (method.getName().equals("close")) return null;
                                        throw new AssertionError(method.getName());
                                    });
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "liveness-close",
                            port,
                            router,
                            local,
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var liveness = node.livenessForTest();
                topology.admit(descriptor(peer), "route:11", ServiceRecord.HELLO_FIELD_NUMBER);
                topology.bindLiveness(peer, liveness.admit(peer, "route:11", 0));
                topology.admit(descriptor(peer), "route:12", ServiceRecord.HELLO_FIELD_NUMBER);
                topology.bindLiveness(
                        peer, liveness.admit(peer, "route:12", Duration.ofSeconds(14).toNanos()));

                assertEquals(1, liveness.tick(Duration.ofSeconds(14).toNanos()).probes().size());

                node.tickLiveness(Duration.ofSeconds(15).toNanos());

                assertTrue(topology.peer(peer).isPresent());
                assertEquals(1, liveness.size());
                assertTrue(
                        disconnected.isEmpty(),
                        "the retired deadline must not disconnect its replacement");

                node.tickLiveness(Duration.ofSeconds(29).toNanos());

                assertTrue(topology.peer(peer).isEmpty());
                assertEquals(0, liveness.size());
                assertEquals(List.of(peer), disconnected);
                node.tickLiveness(Duration.ofSeconds(30).toNanos());
                assertEquals(List.of(peer), disconnected);
            }
        }
    }

    @Test
    void closeRemovesAllAdmissionsReadinessLivenessAndChannelTargets() throws Exception {
        try (var context = Zlink.createContext()) {
            var port = new ZLinkJavaRawServicePort(context);
            var local = descriptor(RoutingId.from("close-local"));
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "liveness-close",
                            port,
                            null,
                            local,
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var liveness = node.livenessForTest();
                var channels = List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 1));
                var peers = List.of(RoutingId.from("close-a"), RoutingId.from("close-b"));
                for (var peer : peers) {
                    assertEquals(
                            ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                            topology.admit(
                                    descriptor(peer, channels),
                                    "route:" + peer,
                                    ServiceRecord.ADMIT_FIELD_NUMBER));
                    topology.bindLiveness(peer, liveness.admit(peer, "route:" + peer, 0));
                    assertTrue(topology.isReady(peer));
                }
                assertTrue(topology.selectChannel("orders").isPresent());
                assertTrue(topology.selectReadyChannel("orders").isPresent());
                assertEquals(2, liveness.size());

                node.close();

                assertTrue(topology.peers().isEmpty());
                for (var peer : peers) {
                    assertFalse(topology.isReady(peer));
                }
                assertEquals(0, liveness.size());
                assertTrue(topology.selectChannel("orders").isEmpty());
                assertTrue(topology.selectReadyChannel("orders").isEmpty());
                assertTrue(node.peers().isEmpty());
            }
        }
    }

    private static void verify(boolean receive) throws Exception {
        var local = RoutingId.from("liveness-local");
        var peer = RoutingId.from("liveness-peer");
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "liveness-close");
                var target = context.createDealerSocket()) {
            var port = node.port;
            context.options().autoHwmEnabled(false);
            var source = port.openRouter(local, true);
            target.setRoutingId(peer);
            node.router = source;
            final int recordBytes = 65536;
            target.options().recvHwm(recordBytes + 64);
            target.options().receiveFlowState(ReceiveFlowState.PAUSED);
            source.options().sendHwm(recordBytes + 64);
            String endpoint = "inproc://liveness-close-" + System.nanoTime();
            source.bind(endpoint);
            target.connect(endpoint);
            port.ensureReceivePollerRegistered(source);
            long readyBy = System.nanoTime() + OBSERVE_WINDOW.toNanos();
            var routes = port.routesSnapshot(source);
            while (routes.isEmpty() && System.nanoTime() < readyBy) {
                int ready = port.waitForReady(source, POLL_WAIT);
                if ((ready & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED) != 0) {
                    routes = port.routesSnapshot(source);
                }
            }
            assertEquals(1, routes.size());
            var topology = new ZLinkServiceTopologyRegistry(descriptor(local));
            node.topology = topology;
            topology.observeChanges(node::publishPeerObservation);
            assertEquals(
                    ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                    topology.admit(
                            descriptor(peer), "route:11", ServiceRecord.HELLO_FIELD_NUMBER));
            var liveness = node.liveness;
            var retired = liveness.admit(peer, "route:11", 0);
            topology.bindLiveness(peer, retired);
            CompletionStage<Void> pending = null;
            for (int i = 0; i < 16; i++) {
                var send = port.send(source, peer, List.of(new byte[recordBytes]));
                pending = send;
            }
            assertNotNull(pending, "fixture must create pending admission");
            assertFalse(
                    pending.toCompletableFuture().isDone(),
                    pending.toCompletableFuture().toString());
            var terminals = new AtomicInteger();
            var observed = pending.whenComplete((ignored, failure) -> terminals.incrementAndGet());
            if (receive) retired.recordReceived(Duration.ofSeconds(14).toNanos());
            node.tickLiveness(Duration.ofSeconds(15).toNanos());
            if (receive) {
                assertTrue(topology.peer(peer).isPresent());
                assertEquals(1, port.routesSnapshot(source).size());
                assertFalse(pending.toCompletableFuture().isDone());
                source.disconnectRid(peer);
            } else {
                assertTrue(topology.peer(peer).isEmpty());
                node.tickLiveness(Duration.ofSeconds(16).toNanos());
            }
            long end = System.nanoTime() + OBSERVE_WINDOW.toNanos();
            while (!observed.toCompletableFuture().isDone() && System.nanoTime() < end) {
                int ready = port.waitForReady(source, POLL_WAIT);
                if ((ready & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED) != 0) {
                    routes = port.routesSnapshot(source);
                }
            }
            assertTrue(observed.toCompletableFuture().isCompletedExceptionally());
            assertEquals(1, terminals.get());
            // disconnectRid settles the waiting send at once, but the selected-route row leaves
            // the snapshot only after the asynchronous pipe termination (Core socket
            // zlink_disconnect_rid, Core ROUTER §10.1). The two have no order between them.
            routes = port.routesSnapshot(source);
            while (!routes.isEmpty() && System.nanoTime() < end) {
                int ready = port.waitForReady(source, POLL_WAIT);
                if ((ready & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED) != 0) {
                    routes = port.routesSnapshot(source);
                }
            }
            assertTrue(routes.isEmpty());
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return descriptor(rid, List.of());
    }

    private static ZLinkServiceNodeDescriptor descriptor(
            RoutingId rid, List<ZLinkServiceNodeDescriptor.Channel> channels) {
        return new ZLinkServiceNodeDescriptor(
                "liveness-close",
                rid,
                1,
                1,
                "inproc://" + rid,
                channels,
                ZLinkServiceNodeDescriptor.State.SERVING,
                "test-security",
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }
}
