package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.RejectReason;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * A request that starts after a connection was removed and made again. No receive pump runs: the
 * test hands every Core record and readiness to the node, which fixes their order.
 */
final class ZLinkJavaRawMeshNodeReconnectionTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    /** MeshNode §7.1: the peer drops a request on a route whose HELLO it has not admitted. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void admitForAnEndedRouteDoesNotReadyTheRouteThatReplacedIt(boolean peerHelloFirst)
            throws Exception {
        try (var fixture = new Fixture()) {
            fixture.admitRoute();
            fixture.reconnect();
            fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            var waiting = fixture.request();
            if (peerHelloFirst) {
                // Answering the peer's HELLO starts the exchange before this node's own HELLO.
                fixture.send(ServiceRecord.HELLO_FIELD_NUMBER);
                fixture.dispatch(ServiceRecord.HELLO_FIELD_NUMBER);
                fixture.assertPeerReceives(ServiceRecord.ADMIT_FIELD_NUMBER);
            }

            // The peer answered the ended route's HELLO, but Core sends that ADMIT on the new one.
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertTrue(fixture.node.isPeerTransportConnected(fixture.peerRid));
            assertFalse(fixture.node.observePeerRoute(fixture.peerRid).ready());
            assertEquals(0, fixture.node.readyPeerCount());

            fixture.admitRoute();
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.assertAnswered(waiting);
        }
    }

    /** A HELLO that Core refused never reached the peer, so an ADMIT cannot be its answer. */
    @Test
    void admitAfterARefusedHelloDoesNotReadyTheRoute() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            fixture.refuseHello();

            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertTrue(fixture.node.isPeerTransportConnected(fixture.peerRid));
            assertFalse(fixture.node.observePeerRoute(fixture.peerRid).ready());

            fixture.node.tickLiveness(System.nanoTime() + Duration.ofSeconds(5).toNanos());
            fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
        }
    }

    /**
     * An ADMIT that comes before Core accepts the HELLO can answer it or an earlier route's HELLO.
     * The node asks again when Core accepts, instead of trusting it or waiting for the next period.
     */
    @Test
    void admitBeforeCoreAcceptsTheHelloIsAskedForAgain() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            var exchange = fixture.refuseHello();
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertFalse(fixture.node.observePeerRoute(fixture.peerRid).ready());

            // Core's answer to a HELLO that had to wait, which here comes after the ADMIT.
            fixture.node
                    .helloAccepted(exchange, fixture.hello())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
        }
    }

    /** The route that replaced an ended one receives its own HELLO, not the ended route's. */
    @Test
    void helloAcceptedAfterItsExchangeEndedIsNotAskedForAgain() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            var ended = fixture.refuseHello();
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.node.helloExchanges.remove(fixture.peerRid);

            fixture.node
                    .helloAccepted(ended, fixture.hello())
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            // The peer's next record is this ADMIT, so no HELLO came before it.
            fixture.port
                    .send(
                            fixture.router,
                            fixture.peerRid,
                            List.of(
                                    fixture.wire.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER,
                                            fixture.descriptor(fixture.localRid))))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            fixture.assertPeerReceives(ServiceRecord.ADMIT_FIELD_NUMBER);
        }
    }

    /** MeshNode §7.1: an ADMIT answers any HELLO of its route, also while the next one is due. */
    @Test
    void admitForTheFirstHelloReadiesTheRouteWhileItsRetryIsQueued() throws Exception {
        try (var fixture = new Fixture()) {
            ZLinkJavaRawMeshNodeTesting.submitHello(fixture.node, fixture.peerRid);
            fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            var first = fixture.node.helloExchanges.get(fixture.peerRid);
            var release = new CompletableFuture<Void>();
            assertTrue(fixture.node.descriptorStateLaneForTest().tryPost(() -> release));
            ZLinkJavaRawMeshNode.ClaimedRecord admit;
            try {
                fixture.node.tickLiveness(System.nanoTime() + Duration.ofSeconds(5).toNanos());
                assertNotSame(first, fixture.node.helloExchanges.get(fixture.peerRid));
                fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
                var inbound = fixture.receive(ServiceRecord.ADMIT_FIELD_NUMBER);
                admit = fixture.port.inStateLane(() -> fixture.node.claimRecord(inbound));
                assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            } finally {
                release.complete(null);
            }
            admit.afterCommit.run();
            admit.inbound.close();
        }
    }

    /** Submit §5: a request waits on the connections that exist when it starts to wait. */
    @Test
    void requestAfterARemovalDoesNotWaitOnTheRemovedConnection() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.admitRoute();
            long removed = fixture.connectionIntent();
            long previouslyObservedRoute = fixture.node.selectedRoutes.get(fixture.peerRid);
            fixture.observe(ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED);

            fixture.reconnect();
            // Core has not reported the removal to the node when the request starts to wait.
            var waiting = fixture.request();
            assertNotEquals(removed, fixture.connectionIntent());
            assertEquals(previouslyObservedRoute, fixture.node.selectedRoutes.get(fixture.peerRid));
            fixture.observe(
                    ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED
                            | ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);

            fixture.admitRoute();
            fixture.assertAnswered(waiting);
        }
    }

    @Test
    void requestSubmissionReportsTheFrameworkResult() throws Exception {
        try (var fixture = new Fixture();
                var body = Message.from("question")) {
            fixture.admitRoute();
            fixture.settle();
            var selected = fixture.port.routesSnapshot(fixture.router);
            fixture.node.removePeerConnection(fixture.intent);
            long deadline = System.nanoTime() + WAIT.toNanos();
            while ((fixture.port.waitForReady(fixture.router, Duration.ofMillis(10))
                            & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED)
                    == 0) assertTrue(System.nanoTime() < deadline, "Core must signal route loss");
            // Deliver the last selected route with the connection change. The receive
            // pump has not yet observed the route ending when the real binding is called.
            fixture.node.router =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) ->
                                            method.getName().equals("routesSnapshot")
                                                    ? selected
                                                    : method.invoke(fixture.router, args));
            try {
                fixture.observe(ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED);
            } finally {
                fixture.node.router = fixture.router;
            }
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            var request =
                    fixture.node
                            .requestNode(
                                    fixture.peerRid,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(body),
                                    WAIT,
                                    null,
                                    null,
                                    null)
                            .toCompletableFuture();
            var failure =
                    assertThrows(ExecutionException.class, () -> request.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
            int ready = fixture.port.waitForReady(fixture.router, Duration.ZERO);
            assertNotEquals(0, ready & ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            fixture.observe(ready);
            assertFalse(fixture.node.observePeerRoute(fixture.peerRid).ready());
            var waiting = fixture.request();
            Fixture.awaitRouteEnd(fixture.peerPort, fixture.peer);
            fixture.connect();
            fixture.observe(
                    ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED
                            | ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            fixture.admitRoute();
            fixture.assertAnswered(waiting);
        }
    }

    @Test
    void endpointRemovalCommitsAfterTransportAcceptance() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.admitRoute();
            fixture.node.router =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("disconnect"))
                                            throw new IllegalStateException("disconnect");
                                        return method.invoke(fixture.router, args);
                                    });
            try {
                assertThrows(
                        IllegalStateException.class,
                        () -> fixture.node.removePeerConnection(fixture.intent));
            } finally {
                fixture.node.router = fixture.router;
            }
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.node.removePeerConnection(fixture.intent);
            Fixture.awaitRouteEnd(fixture.port, fixture.router);
            fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            assertFalse(fixture.node.observePeerRoute(fixture.peerRid).ready());
        }
    }

    @Test
    void endpointRemovalAndReceiveObservationPreserveThePeerRoute() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.admitRoute();
            fixture.settle();
            fixture.node.router =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) -> {
                                        var result = method.invoke(fixture.router, args);
                                        if (method.getName().equals("disconnect"))
                                            fixture.observe(
                                                    ZLinkJavaSocketReceivePoller
                                                            .CONNECTION_CHANGED);
                                        return result;
                                    });
            try {
                fixture.node.removePeerConnection(fixture.intent);
            } finally {
                fixture.node.router = fixture.router;
            }
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.assertAnswered(fixture.startRequest());
        }
    }

    @Test
    void endpointRemovalAcceptsAnAlreadyAbsentRegistration() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.admitRoute();
            fixture.router.disconnect(fixture.remote.advertisedEndpoint());
            assertFalse(fixture.node.peerIntentIsClosed(fixture.intent));
            fixture.node.removePeerConnection(fixture.intent);
            assertTrue(fixture.node.peerIntentIsClosed(fixture.intent));
        }
    }

    /** MeshNode §7.1: same-route intent removal preserves an in-progress admission exchange. */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void removalThatKeepsTheRoutePreservesAdmissionProgress(boolean exchangeOpen) throws Exception {
        try (var fixture = new Fixture(true)) {
            ZLinkJavaRawMeshNodeTesting.submitHello(fixture.node, fixture.peerRid);
            fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            var inbound = fixture.receive(ServiceRecord.ADMIT_FIELD_NUMBER);
            var admit = fixture.port.inStateLane(() -> fixture.node.claimRecord(inbound));
            var admitToPeer = new CompletableFuture<Void>();
            if (exchangeOpen) {
                // This node's own ADMIT still waits in Core.
                fixture.node.helloExchanges.get(fixture.peerRid).admitSubmission = admitToPeer;
            } else {
                admit.afterCommit.run();
            }
            assertEquals(exchangeOpen, fixture.node.helloExchanges.containsKey(fixture.peerRid));
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            assertEquals(fixture.localRoute, fixture.node.selectedRoutes.get(fixture.peerRid));

            fixture.node.removePeerConnection(fixture.intent);
            assertTrue(fixture.node.isPeerTransportConnected(fixture.peerRid));
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            if (exchangeOpen) admit.afterCommit.run();
            admit.inbound.close();

            fixture.node.tickLiveness(System.nanoTime());
            fixture.node.publishLocalDescriptor(Fixture.descriptor(fixture.localRid, 2));
            admitToPeer.complete(null);
            fixture.assertPeerReceives(ServiceRecord.UPDATE_FIELD_NUMBER);
            fixture.node
                    .descriptorStateLaneForTest()
                    .runAsync(() -> null)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertFalse(fixture.node.helloExchanges.containsKey(fixture.peerRid));
            assertEquals(fixture.localRoute, fixture.node.selectedRoutes.get(fixture.peerRid));
        }
    }

    /** MeshNode §7.1: removing an intent does not end the admitted peer's lifetime. */
    @Test
    void removalThatKeepsTheRouteDoesNotEndPeerLifetime() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.admitRoute();
            fixture.expectPeer(1);
            fixture.node.removePeerConnection(fixture.intent);
            var request = fixture.startRequest();
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.settle();
            fixture.assertAnswered(request);
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.forgetPeer();
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
        }
    }

    /** MeshNode §7.1: an admitted route owned by the peer survives local intent removal. */
    @Test
    void intentRemovalFollowsMeshNodeRouteLifecycle() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.expectPeer(fixture.remote.lifecycleGeneration());
            fixture.admitRoute();
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            fixture.assertAnswered(fixture.startRequest());
            fixture.forgetPeer();
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());

            fixture.node.removePeerConnection(fixture.intent);
            fixture.settle();

            assertTrue(fixture.node.isPeerTransportConnected(fixture.peerRid));
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
            assertEquals(fixture.localRoute, fixture.node.selectedRoutes.get(fixture.peerRid));
            fixture.assertAnswered(fixture.startRequest());
        }
    }

    /** MeshNode §7.1: after this node refuses the peer, intent removal starts admission again. */
    @Test
    void removalAfterThisNodeRefusedThePeerSendsHello() throws Exception {
        try (var fixture = new Fixture(true)) {
            fixture.admitRoute();
            // The peer is admitted when the node learns that it must have another lifecycle.
            fixture.expectPeer(2);
            fixture.send(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.assertPeerReceives(ServiceRecord.REJECT_FIELD_NUMBER);
            fixture.forgetPeer();
            assertTrue(fixture.node.rejectedPeers.contains(fixture.peerRid));

            fixture.node.removePeerConnection(fixture.intent);
            fixture.node.tickLiveness(System.nanoTime());
            fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            fixture.send(ServiceRecord.ADMIT_FIELD_NUMBER);
            fixture.dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertTrue(fixture.node.observePeerRoute(fixture.peerRid).ready());
        }
    }

    private enum NoHello {
        HOST_SEALED,
        REFUSED_BY_PEER,
        ROUTE_ENDED
    }

    /** MeshNode §7.1: after the peer's REJECT the next HELLO waits for its period. */
    @ParameterizedTest
    @EnumSource(NoHello.class)
    void removalSendsNoHelloWhenNoneIsDue(NoHello reason) throws Exception {
        try (var fixture = new Fixture(reason != NoHello.ROUTE_ENDED)) {
            fixture.admitRoute();
            if (reason == NoHello.HOST_SEALED) fixture.node.peerAdmissionSealed = () -> true;
            long period = System.nanoTime();
            if (reason == NoHello.REFUSED_BY_PEER) {
                fixture.send(ServiceRecord.REJECT_FIELD_NUMBER);
                fixture.dispatch(ServiceRecord.REJECT_FIELD_NUMBER);
                period = System.nanoTime();
                fixture.node.tickLiveness(period);
                fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
                fixture.send(ServiceRecord.REJECT_FIELD_NUMBER);
                fixture.dispatch(ServiceRecord.REJECT_FIELD_NUMBER);
            }
            fixture.node.removePeerConnection(fixture.intent);

            if (reason == NoHello.ROUTE_ENDED) {
                Fixture.awaitRouteEnd(fixture.port, fixture.router);
                fixture.observe(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
                assertTrue(fixture.node.topology.peers().isEmpty());
                fixture.node.tickLiveness(System.nanoTime());
                assertTrue(fixture.node.helloExchanges.isEmpty());
                return;
            }
            assertEquals(reason == NoHello.HOST_SEALED, !fixture.node.topology.peers().isEmpty());
            fixture.node.tickLiveness(System.nanoTime());
            // A HELLO would have been submitted before this turn and arrive before this record.
            fixture.node
                    .descriptorStateLaneForTest()
                    .runAsync(() -> null)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            fixture.port
                    .send(
                            fixture.router,
                            fixture.peerRid,
                            List.of(
                                    fixture.wire.encodeAdmission(
                                            ServiceRecord.UPDATE_FIELD_NUMBER, fixture.remote)))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            fixture.assertPeerReceives(ServiceRecord.UPDATE_FIELD_NUMBER);
            if (reason == NoHello.REFUSED_BY_PEER) {
                // The removal does not move the period that the refused HELLO started.
                fixture.node.tickLiveness(
                        period + ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL.toNanos());
                fixture.assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            }
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final String id = UUID.randomUUID().toString();
        private final RoutingId localRid = RoutingId.from("local-" + id);
        private final RoutingId peerRid = RoutingId.from("peer-" + id);
        private final ZLinkServiceM6AWireCodec wire = new ZLinkServiceM6AWireCodec();
        private final Context context = Zlink.createContext();
        private final ZLinkJavaRawServicePort port = new ZLinkJavaRawServicePort(context);
        private final ZLinkJavaRawServicePort peerPort = new ZLinkJavaRawServicePort(context);
        private final RouterSocket router = port.openRouter(localRid, true);
        private final RouterSocket peer = peerPort.openRouter(peerRid, true);
        private final ZLinkServiceNodeDescriptor remote = descriptor(peerRid);
        private final ZLinkJavaRawMeshNode node =
                ZLinkJavaRawMeshNodeTesting.create(
                        "reconnection",
                        port,
                        router,
                        descriptor(localRid),
                        new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane()),
                        Map.of(),
                        Runnable::run);
        private long intent;
        private long localRoute;
        private long peerRoute;

        Fixture() {
            this(false);
        }

        /**
         * With {@code peerConnects} the route is the peer's connection and the node's never ends.
         */
        Fixture(boolean peerConnects) {
            if (!peerConnects) {
                peer.bind(remote.advertisedEndpoint());
                connect();
                return;
            }
            String endpoint = descriptor(localRid).advertisedEndpoint();
            router.bind(endpoint);
            peer.connect(endpoint);
            connect();
        }

        private void connect() {
            intent = node.connectPeer(remote.advertisedEndpoint(), peerRid);
            localRoute = awaitNewRoute(port, router, peerRid, localRoute);
            peerRoute = awaitNewRoute(peerPort, peer, localRid, peerRoute);
        }

        /**
         * Removes the connection and makes it again; the node observes neither yet. Core can lose a
         * connection made while the removed one still has its route, and such a failure ends a
         * waiting request (Submit §5).
         */
        void reconnect() {
            node.removePeerConnection(intent);
            awaitRouteEnd(port, router);
            awaitRouteEnd(peerPort, peer);
            connect();
        }

        void observe(int readiness) {
            node.observeTransportState(readiness);
        }

        /** Takes every readiness Core still has, so that only a new one ends the next wait. */
        void settle() {
            observe(
                    ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED
                            | ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            assertEquals(0, port.waitForReady(router, Duration.ZERO));
        }

        /** Exchanges the node's HELLO for the peer's ADMIT on the selected route. */
        void admitRoute() throws Exception {
            ZLinkJavaRawMeshNodeTesting.submitHello(node, peerRid);
            assertPeerReceives(ServiceRecord.HELLO_FIELD_NUMBER);
            send(ServiceRecord.ADMIT_FIELD_NUMBER);
            dispatch(ServiceRecord.ADMIT_FIELD_NUMBER);
            assertEquals(localRoute, node.selectedRoutes.get(peerRid));
        }

        void assertPeerReceives(int command) {
            try (var record = receive(peerPort, peer)) {
                assertEquals(command, command(record));
                assertEquals(peerRoute, record.routeGeneration());
            }
        }

        void expectPeer(long lifecycleGeneration) throws Exception {
            node.observePeerAdmissionExpectation(
                            peerRid,
                            remote.advertisedEndpoint(),
                            lifecycleGeneration,
                            remote.securityIdentity(),
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        void forgetPeer() throws Exception {
            node.forgetPeerAdmissionExpectation(peerRid)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        /** The peer sends its HELLO, ADMIT or REJECT on the route Core selected last. */
        void send(int command) throws Exception {
            var record =
                    command == ServiceRecord.REJECT_FIELD_NUMBER
                            ? wire.encodeReject(RejectReason.REJECT_REASON_IDENTITY_MISMATCH)
                            : wire.encodeAdmission(command, remote);
            peerPort.send(peer, localRid, List.of(record))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        void dispatch(int command) {
            node.dispatch(receive(command));
        }

        ZLinkJavaRawServicePort.Inbound receive(int command) {
            var inbound = receive(port, router);
            assertEquals(command, command(inbound));
            assertEquals(localRoute, inbound.routeGeneration());
            return inbound;
        }

        /** Submits the due HELLO on a socket without a route to the peer, so Core refuses it. */
        ZLinkJavaRawMeshNode.HelloExchange refuseHello() {
            node.router = port.openRouter(RoutingId.from("unconnected"), true);
            try {
                node.tickLiveness(System.nanoTime());
                var exchange = node.helloExchanges.get(peerRid);
                assertThrows(
                        ExecutionException.class,
                        () -> exchange.submission().get(5, TimeUnit.SECONDS));
                return exchange;
            } finally {
                node.router = router;
            }
        }

        byte[] hello() {
            return wire.encodeAdmission(ServiceRecord.HELLO_FIELD_NUMBER, descriptor(localRid));
        }

        /** Starts a request that waits for the peer. */
        CompletableFuture<ZLinkBackendReceived> request() {
            var result = startRequest();
            // The request's turn precedes this one on the transport lane.
            assertEquals(1, port.inStateLane(node.stateListeners::size));
            return result;
        }

        /** Starts a request without driving the receive pump. */
        CompletableFuture<ZLinkBackendReceived> startRequest() {
            try (var body = Message.from("question")) {
                var result =
                        node.requestNode(
                                        peerRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(body),
                                        WAIT,
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture();
                assertFalse(result.isDone());
                return result;
            }
        }

        void assertAnswered(CompletableFuture<ZLinkBackendReceived> result) throws Exception {
            try (var request = receive(peerPort, peer);
                    var body = Message.from("answer")) {
                assertEquals(ServiceRecord.NODE_REQUEST_FIELD_NUMBER, command(request));
                long correlation =
                        ZLinkJavaRawMeshNodeTesting.record(request.frames().getFirst())
                                .getNodeRequest()
                                .getCorrelation();
                peerPort.replyMessages(
                        peer,
                        localRid,
                        request.requestSequence(),
                        ZLinkServiceM6AWireCodec.encodeGenericReply(correlation, List.of(body)));
            }
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!result.isDone() && System.nanoTime() < deadline)
                port.waitForReady(router, Duration.ofMillis(10));
            try (var answer = result.get(1, TimeUnit.SECONDS)) {
                assertEquals("answer", answer.parts().getFirst().toUtf8String());
            }
        }

        long connectionIntent() {
            var attempts = router.connectionAttemptsSnapshot();
            assertEquals(1, attempts.size());
            return attempts.getFirst().intentId();
        }

        private static long awaitNewRoute(
                ZLinkJavaRawServicePort port,
                RouterSocket router,
                RoutingId target,
                long previous) {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (true) {
                for (RouterRoute route : port.routesSnapshot(router)) {
                    if (route.routingId().equals(target) && route.routeGeneration() != previous)
                        return route.routeGeneration();
                }
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "Core must select a new route");
                port.waitForReady(router, Duration.ofMillis(10));
            }
        }

        private static void awaitRouteEnd(ZLinkJavaRawServicePort port, RouterSocket router) {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!port.routesSnapshot(router).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core must end the removed route");
                port.waitForReady(router, Duration.ofMillis(10));
            }
        }

        /** Takes the next record other than a liveness probe. */
        private static ZLinkJavaRawServicePort.Inbound receive(
                ZLinkJavaRawServicePort port, RouterSocket router) {
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (true) {
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "expected a record from Core");
                if (!port.waitForReadable(router, Duration.ofNanos(remaining))) continue;
                var inbound = port.receiveNow(router);
                assertNotNull(inbound);
                if (command(inbound) != ServiceRecord.LIVENESS_PROBE_FIELD_NUMBER) return inbound;
                inbound.close();
            }
        }

        private static int command(ZLinkJavaRawServicePort.Inbound inbound) {
            return ZLinkJavaRawMeshNodeTesting.observedCommand(inbound.frames().getFirst());
        }

        private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
            return descriptor(rid, 1);
        }

        private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid, long revision) {
            return new ZLinkServiceNodeDescriptor(
                    "reconnection",
                    rid,
                    1,
                    revision,
                    "inproc://" + rid,
                    List.of(),
                    ZLinkServiceNodeDescriptor.State.SERVING,
                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                    1,
                    List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                    ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                    1,
                    1,
                    0,
                    0,
                    0);
        }

        @Override
        public void close() {
            try (context;
                    port;
                    peerPort;
                    node) {
                // Close the node and both sockets before the context.
            }
        }
    }
}
