package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.service.ZLinkControlWireTestDecoder;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicLong;

final class ZLinkJavaRawMeshNodeHelloRetryTest {
    private static final Duration IO_DEADLINE = Duration.ofSeconds(2);

    @ParameterizedTest
    @CsvSource({
        "false,false,false", "true,false,false", "false,true,false", "true,true,false",
        "false,false,true", "true,false,true", "false,true,true", "true,true,true"
    })
    void rejectClearsAdmissionAndRetriesHelloWithoutEndingIntent(
            boolean admitted, boolean withIntent, boolean priorLocalRejection) throws Exception {
        var localRid = RoutingId.from("reject-local");
        var remoteRid = RoutingId.from("reject-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "hello-retry");
                var peerPort = new ZLinkJavaRawServicePort(context);
                var peer = peerPort.openRouter(remoteRid)) {
            var port = node.port;
            var router = port.openRouter(localRid);
            node.router = router;
            node.localDescriptor = descriptor(localRid, 2);
            node.topology =
                    new ZLinkServiceTopologyRegistry(node.localDescriptor, port.stateLane());
            node.topology.observeChanges(node::publishPeerObservation);
            String endpoint = descriptor(remoteRid, 2).advertisedEndpoint();
            if (withIntent) {
                peer.bind(endpoint);
                node.connectPeer(endpoint, remoteRid);
            } else {
                router.bind(endpoint);
                peer.options().probe(true);
                peer.connect(endpoint);
            }
            port.ensureReceivePollerRegistered(router);
            long deadline = System.nanoTime() + IO_DEADLINE.toNanos();
            while (port.routesSnapshot(router).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core route did not become selectable");
                port.waitForReady(router, IO_DEADLINE);
            }
            node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            tick(node, 0);
            node.helloExchanges
                    .get(remoteRid)
                    .submission()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(ServiceRecord.HELLO_FIELD_NUMBER, receive(peerPort, peer, wire));
            var intents = node.connectionIntentIds();
            if (admitted) {
                var remote = descriptor(remoteRid, 2);
                peerPort.send(
                                peer,
                                localRid,
                                List.of(
                                        wire.encodeAdmission(
                                                ServiceRecord.ADMIT_FIELD_NUMBER, remote)))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                dispatchNext(node, port, router, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertEquals(1, node.readyPeerCount());
                assertNotNull(node.livenessForTest().connection(remoteRid));
                // A buffered REJECT from another generation cannot revoke this admission.
                node.dispatch(
                        new ZLinkJavaRawServicePort.Inbound(
                                remoteRid,
                                null,
                                List.of(
                                        wire.encodeReject(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .RejectReason
                                                        .REJECT_REASON_IDENTITY_MISMATCH)),
                                new systems.zlink.contracts.messaging.Received()));
                assertEquals(1, node.readyPeerCount());
                // A truncated selected-route REJECT leaves admission intact.
                byte[] valid =
                        wire.encodeReject(
                                zlink.framework.service.v1.ServiceWireV1.RejectReason
                                        .REJECT_REASON_IDENTITY_MISMATCH);
                byte[] malformed = java.util.Arrays.copyOf(valid, valid.length - 1);
                org.junit.jupiter.api.Assertions.assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                ZLinkServiceM6AWireCodec.parseRecord(
                                        java.nio.ByteBuffer.wrap(malformed)));
                peerPort.send(peer, localRid, List.of(malformed))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                dispatchNext(node, port, router);
                assertEquals(1, node.readyPeerCount());
            }
            // A prior expected-route mismatch can leave this local rejection observation.
            if (priorLocalRejection) node.rejectedPeers.add(remoteRid);
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeReject(
                                            zlink.framework.service.v1.ServiceWireV1.RejectReason
                                                    .REJECT_REASON_IDENTITY_MISMATCH)))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router, ServiceRecord.REJECT_FIELD_NUMBER);
            assertTrue(node.topology.peer(remoteRid).isEmpty(), "REJECT must remove admission");
            assertNull(
                    node.livenessForTest().connection(remoteRid),
                    "REJECT must remove liveness admission");
            assertEquals(
                    intents, node.connectionIntentIds(), "REJECT must retain connection intent");
            assertFalse(
                    node.rejectedPeers.contains(remoteRid),
                    "REJECT must not create a terminal peer state");
            assertFalse(node.observePeerRoute(remoteRid).ready());
            tick(node, Duration.ofSeconds(5).toNanos());
            tick(node, Duration.ofSeconds(10).toNanos());
            var retry = node.helloExchanges.get(remoteRid);
            assertNotNull(retry, "REJECT must resume the existing ADMIT wait");
            retry.submission().get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(ServiceRecord.HELLO_FIELD_NUMBER, receive(peerPort, peer, wire));
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER,
                                            descriptor(remoteRid, 2))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router, ServiceRecord.ADMIT_FIELD_NUMBER);
            assertEquals(1, node.readyPeerCount(), "ADMIT after REJECT must restore readiness");
            assertNotNull(node.livenessForTest().connection(remoteRid));
        }
    }

    @Test
    void admitBeforeFirstHelloRetainsSnapshotUntilRemoteAdmit() throws Exception {
        var localRid = RoutingId.from("admit-first-local");
        var remoteRid = RoutingId.from("admit-first-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "hello-retry");
                var peerPort = new ZLinkJavaRawServicePort(context);
                var peer = peerPort.openRouter(remoteRid)) {
            var port = node.port;
            var router = port.openRouter(localRid);
            node.router = router;
            node.localDescriptor = descriptor(localRid);
            node.topology =
                    new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            String endpoint = "inproc://admit-first-" + java.util.UUID.randomUUID();
            peer.bind(endpoint);
            router.connect(endpoint);
            port.ensureReceivePollerRegistered(router);
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER,
                                            descriptor(remoteRid))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router, ServiceRecord.HELLO_FIELD_NUMBER);
            var admit = receiveFrame(peerPort, peer);
            assertEquals(
                    descriptor(localRid),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire, admit, ServiceRecord.ADMIT_FIELD_NUMBER, localRid));
            node.descriptorStateLaneForTest()
                    .runAsync(() -> node.publishLocalDescriptor(descriptor(localRid, 2)))
                    .toCompletableFuture()
                    .join();
            tick(node, System.nanoTime());
            node.helloExchanges
                    .get(remoteRid)
                    .submission()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            var hello = receiveAdmissionFrame(peerPort, peer, wire);
            assertEquals(
                    descriptor(localRid),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire, hello, ServiceRecord.HELLO_FIELD_NUMBER, localRid));
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER,
                                            descriptor(remoteRid))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router, ServiceRecord.ADMIT_FIELD_NUMBER);
            byte[] update = receiveAdmissionFrame(peerPort, peer, wire);
            assertEquals(
                    descriptor(localRid, 2),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire, update, ServiceRecord.UPDATE_FIELD_NUMBER, localRid));
            assertFalse(node.helloExchanges.containsKey(remoteRid));
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER,
                                            descriptor(remoteRid))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router, ServiceRecord.HELLO_FIELD_NUMBER);
            assertEquals(
                    descriptor(localRid, 2),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire,
                            receiveFrame(peerPort, peer),
                            ServiceRecord.ADMIT_FIELD_NUMBER,
                            localRid));
            assertFalse(node.helloExchanges.containsKey(remoteRid));
            node.descriptorStateLaneForTest()
                    .runAsync(() -> node.publishLocalDescriptor(descriptor(localRid, 3)))
                    .toCompletableFuture()
                    .join();
            assertEquals(
                    descriptor(localRid, 3),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire,
                            receiveFrame(peerPort, peer),
                            ServiceRecord.UPDATE_FIELD_NUMBER,
                            localRid));
        }
    }

    @Test
    void selectedHelloBeforeSnapshotReadiesBothPeersOnFirstExchange() throws Exception {
        var localRid = RoutingId.from("snapshot-local");
        var remoteRid = RoutingId.from("snapshot-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext()) {
            var localPort = new ZLinkJavaRawServicePort(context);
            var remotePort = new ZLinkJavaRawServicePort(context);
            var localRouter = localPort.openRouter(localRid);
            var remoteRouter = remotePort.openRouter(remoteRid);
            var localDescriptor = descriptor(localRid, 2);
            var remoteDescriptor = descriptor(remoteRid, 2);
            var mutations = new AtomicLong();
            var offOwnerMutations = new AtomicLong();
            var readiness =
                    new java.util.HashMap<RoutingId, String>() {
                        @Override
                        public String put(RoutingId rid, String connection) {
                            mutations.incrementAndGet();
                            if (!localPort.stateLane().isOnLane())
                                offOwnerMutations.incrementAndGet();
                            return super.put(rid, connection);
                        }
                    };
            var localTopology =
                    systems.zlink.framework.runtime.internal.service
                            .ZLinkServiceTopologyRegistryTesting.create(
                            localDescriptor, localPort.stateLane(), readiness);
            var remoteTopology =
                    new ZLinkServiceTopologyRegistry(remoteDescriptor, remotePort.stateLane());
            try (var local =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "hello-retry",
                                    localPort,
                                    localRouter,
                                    localDescriptor,
                                    localTopology,
                                    java.util.Map.of(),
                                    Runnable::run);
                    var remote =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "hello-retry",
                                    remotePort,
                                    remoteRouter,
                                    remoteDescriptor,
                                    remoteTopology,
                                    java.util.Map.of(),
                                    Runnable::run);
                    var events =
                            new PeerReadyEvents(
                                    remoteRid,
                                    localPort.stateLane()::isOnLane,
                                    local::readyPeerCount)) {
                var endpoint = "inproc://snapshot-" + java.util.UUID.randomUUID();
                localRouter.options().probe(true);
                remoteRouter.options().probe(true);
                localRouter.bind(endpoint);
                remoteRouter.connect(endpoint);
                localPort.ensureReceivePollerRegistered(localRouter);
                remotePort.ensureReceivePollerRegistered(remoteRouter);
                long deadline = System.nanoTime() + IO_DEADLINE.toNanos();
                while (localPort.routesSnapshot(localRouter).isEmpty()
                        || remotePort.routesSnapshot(remoteRouter).isEmpty()) {
                    assertTrue(System.nanoTime() < deadline, "Core must select both routes");
                    Thread.onSpinWait();
                }
                // No pump/tick/framework route observation precedes these first HELLOs.
                localPort
                        .send(
                                localRouter,
                                remoteRid,
                                List.of(
                                        wire.encodeAdmission(
                                                ServiceRecord.HELLO_FIELD_NUMBER, localDescriptor)))
                        .toCompletableFuture()
                        .join();
                remotePort
                        .send(
                                remoteRouter,
                                localRid,
                                List.of(
                                        wire.encodeAdmission(
                                                ServiceRecord.HELLO_FIELD_NUMBER,
                                                remoteDescriptor)))
                        .toCompletableFuture()
                        .join();
                long delivered =
                        dispatchNext(
                                local, localPort, localRouter, ServiceRecord.HELLO_FIELD_NUMBER);
                assertNotEquals(0L, delivered);
                assertEquals(
                        ZLinkJavaRawMeshNode.routeConnectionId(delivered),
                        localTopology.peer(remoteRid).orElseThrow().connectionId());
                dispatchNext(remote, remotePort, remoteRouter, ServiceRecord.HELLO_FIELD_NUMBER);
                dispatchNext(remote, remotePort, remoteRouter, ServiceRecord.ADMIT_FIELD_NUMBER);
                dispatchNext(local, localPort, localRouter, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(localTopology.isReady(remoteRid));
                assertTrue(remoteTopology.isReady(localRid));
                assertEquals(1, local.readyPeerCount());
                assertEquals(1, remote.readyPeerCount());
                assertTrue(local.observePeerRoute(remoteRid).ready());
                assertTrue(remote.observePeerRoute(localRid).ready());
                assertTrue(mutations.get() > 0, "actual admission mutates the injected source map");
                assertEquals(0, offOwnerMutations.get());
                ZLinkTelemetryTestFence.awaitIdle();
                assertEquals(1, events.count.get());
                assertEquals(0, events.ownerCallbacks.get());
                assertEquals(
                        1,
                        events.observedReadyCount.get(),
                        "READY handler reenters the final root");

                local.observePeerAdmissionExpectation(
                                remoteRid,
                                remoteDescriptor.advertisedEndpoint(),
                                remoteDescriptor.lifecycleGeneration(),
                                "mismatched-security",
                                systems.zlink.framework.locations.ZLinkMeshNodeObjectRole.SERVER)
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                remotePort
                        .send(
                                remoteRouter,
                                localRid,
                                List.of(
                                        wire.encodeAdmission(
                                                ServiceRecord.HELLO_FIELD_NUMBER,
                                                remoteDescriptor)))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                dispatchNext(local, localPort, localRouter, ServiceRecord.HELLO_FIELD_NUMBER);
                assertEquals(
                        ServiceRecord.REJECT_FIELD_NUMBER, receive(remotePort, remoteRouter, wire));
                ZLinkTelemetryTestFence.awaitIdle();
                assertEquals(1, events.warnings.get());
                assertEquals(2, events.observedCallbacks.get(), "both log callbacks were observed");
                assertEquals(
                        0,
                        events.ownerCallbacks.get(),
                        "warning and READY handlers run after the owner commit");
                assertEquals(
                        1,
                        events.observedReadyCount.get(),
                        "warning handler can reenter the published root");
                assertEquals(0, offOwnerMutations.get());
            }
        }
    }

    @Test
    void invalidAdmissionPayloadStillRejectsAfterTheHeaderClaimCloses() throws Exception {
        var localRid = RoutingId.from("invalid-local");
        var remoteRid = RoutingId.from("invalid-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var remotePort = new ZLinkJavaRawServicePort(context)) {
            var localPort = new ZLinkJavaRawServicePort(context);
            var localRouter = localPort.openRouter(localRid, true);
            var localDescriptor = descriptor(localRid, 2);
            var topology = new ZLinkServiceTopologyRegistry(localDescriptor, localPort.stateLane());
            try (var local =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "hello-retry",
                            localPort,
                            localRouter,
                            localDescriptor,
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var remoteRouter = remotePort.openRouter(remoteRid);
                remoteRouter.options().probe(true);
                String endpoint = "inproc://invalid-admission-" + java.util.UUID.randomUUID();
                localRouter.bind(endpoint);
                remoteRouter.connect(endpoint);
                var invalid =
                        zlink.framework.service.v1.ServiceWireV1.ServiceRecord.newBuilder()
                                .setAdmit(
                                        zlink.framework.service.v1.ServiceWireV1.Admit
                                                .getDefaultInstance())
                                .build()
                                .toByteArray();
                remotePort
                        .send(
                                remoteRouter,
                                localRid,
                                List.of(
                                        systems.zlink.framework.testfixtures.ZLinkWireFiles
                                                .serviceRecord(invalid)))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                dispatchNext(local, localPort, localRouter, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(topology.peers().isEmpty());
                assertTrue(local.peers().isEmpty());
                assertEquals(
                        ServiceRecord.REJECT_FIELD_NUMBER,
                        ZLinkJavaRawMeshNodeTesting.observedCommand(
                                receiveFrame(remotePort, remoteRouter)));
            }
        }
    }

    @Test
    void helloAwaitingAdmitUsesLivenessPeriodsRatherThanReceiveRotations() throws Exception {
        var now = new AtomicLong();
        var interval = Duration.ofSeconds(5);
        var localRid = RoutingId.from("hello-cadence-local");
        var remoteRid = RoutingId.from("hello-cadence-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var node =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "hello-retry",
                                () -> 0L,
                                now::get,
                                interval,
                                Duration.ofSeconds(15));
                var peerPort = new ZLinkJavaRawServicePort(context);
                var peer = peerPort.openRouter(remoteRid)) {
            var port = node.port;
            var router = port.openRouter(localRid);
            node.router = router;
            node.localDescriptor = descriptor(localRid);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            node.topology = topology;
            topology.observeChanges(node::publishPeerObservation);
            String endpoint = "inproc://hello-cadence-" + java.util.UUID.randomUUID();
            peer.bind(endpoint);
            node.connectPeer(endpoint, remoteRid);
            port.ensureReceivePollerRegistered(router);
            long deadline = System.nanoTime() + IO_DEADLINE.toNanos();
            while (port.routesSnapshot(router).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core route did not become selectable");
                port.waitForReady(router, IO_DEADLINE);
            }
            node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            tick(node, now.get());
            var exchange = node.helloExchanges.get(remoteRid);
            exchange.submission().get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(ServiceRecord.HELLO_FIELD_NUMBER, receive(peerPort, peer, wire));
            int sent = 1;
            for (int period = 1; period <= 5; period++) {
                long due = interval.toNanos() * period;
                for (long time : new long[] {due - interval.toNanos() + 1, due - 1}) {
                    now.set(time);
                    tick(node, time);
                    assertSame(
                            exchange,
                            node.helloExchanges.get(remoteRid),
                            "a receive rotation before the management deadline must not submit"
                                    + " HELLO");
                    assertTrue(
                            node.managementDeadlineNanos(time) - time > 0,
                            "waiting for ADMIT must not pin the management deadline to now");
                }
                now.set(due);
                tick(node, due);
                var next = node.helloExchanges.get(remoteRid);
                assertNotSame(exchange, next, "the next liveness period must submit HELLO");
                next.submission().get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(ServiceRecord.HELLO_FIELD_NUMBER, receive(peerPort, peer, wire));
                sent++;
                exchange = next;
            }
            assertEquals(6, sent, "initial HELLO plus five liveness periods");
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    void eachLivenessPeriodResendsHelloUntilAdmitIncludingInboundRoutes(
            boolean withIntent, boolean pausePublication) throws Exception {
        var localRid = RoutingId.from("hello-retry-local");
        var remoteRid = RoutingId.from("hello-retry-remote");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "hello-retry");
                var peerPort = new ZLinkJavaRawServicePort(context);
                var peer = peerPort.openRouter(remoteRid);
                var readyEvents = new PeerReadyEvents(remoteRid)) {
            var port = node.port;
            var router = port.openRouter(localRid);
            String endpoint = "inproc://hello-retry-" + java.util.UUID.randomUUID();
            router.bind(endpoint);
            node.router = router;
            node.localDescriptor = descriptor(localRid);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            node.topology = topology;
            topology.observeChanges(node::publishPeerObservation);
            if (withIntent) {
                String peerEndpoint = descriptor(remoteRid, 2).advertisedEndpoint();
                peer.bind(peerEndpoint);
                node.connectPeer(peerEndpoint, remoteRid);
            } else {
                peer.options().probe(true);
                peer.connect(endpoint);
            }
            port.ensureReceivePollerRegistered(router);
            long deadline = System.nanoTime() + IO_DEADLINE.toNanos();
            while (port.routesSnapshot(router).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core route did not become selectable");
                port.waitForReady(router, IO_DEADLINE);
            }
            node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            if (pausePublication) {
                var lane = node.descriptorStateLaneForTest();
                var entered = new java.util.concurrent.CompletableFuture<Void>();
                var release = new java.util.concurrent.CompletableFuture<Void>();
                lane.runAsync(
                        () -> {
                            entered.complete(null);
                            release.join();
                            return null;
                        });
                try {
                    entered.get(2, java.util.concurrent.TimeUnit.SECONDS);
                    tick(node, 0);
                    var queued = node.helloExchanges.get(remoteRid).submission();
                    tick(node, 1);
                    release.complete(null);
                    queued.get(2, java.util.concurrent.TimeUnit.SECONDS);
                    lane.runAsync(() -> null)
                            .toCompletableFuture()
                            .get(2, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(ServiceRecord.HELLO_FIELD_NUMBER, receive(peerPort, peer, wire));
                    port.send(
                                    router,
                                    remoteRid,
                                    List.of(
                                            wire.encodeAdmission(
                                                    ServiceRecord.UPDATE_FIELD_NUMBER,
                                                    descriptor(localRid))))
                            .toCompletableFuture()
                            .get(2, java.util.concurrent.TimeUnit.SECONDS);
                    assertEquals(
                            ServiceRecord.UPDATE_FIELD_NUMBER,
                            receive(peerPort, peer, wire),
                            "a queued HELLO must not be submitted twice before its completion");
                } finally {
                    release.complete(null);
                }
            }
            // No receive pump or wall-clock retry runs. Advance only the specified probe cadence.
            long firstPeriod = pausePublication ? Duration.ofSeconds(5).toNanos() : 0;
            tick(node, firstPeriod);
            var first = node.helloExchanges.get(remoteRid);
            if (first != null && first.submission() != null)
                first.submission().get(2, java.util.concurrent.TimeUnit.SECONDS);
            byte[] firstHello = receiveFrame(peerPort, peer);
            assertEquals(
                    ServiceRecord.HELLO_FIELD_NUMBER,
                    ZLinkJavaRawMeshNodeTesting.observedCommand(firstHello));
            // The peer is known locally, but our outbound HELLO still awaits ADMIT.
            // Publication must not overtake that exchange with a higher revision UPDATE.
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER,
                                            descriptor(remoteRid, 2))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router);
            assertEquals(ServiceRecord.ADMIT_FIELD_NUMBER, receive(peerPort, peer, wire));
            assertEquals(
                    0,
                    node.status().admittedPeerCount(),
                    "successful local ADMIT submission must not make the peer ready");
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(0, readyEvents.count.get());
            assertFalse(node.isCanonicalRelocationTargetAdmitted(remoteRid, 1));
            assertFalse(node.observePeerRoute(remoteRid).ready());
            assertEquals(0, node.readyPeerCount());
            assertEquals(0, node.readyChannelMemberCount("orders"));
            assertTrue(node.selectPlacementTarget().isEmpty());
            try (var body = Message.from(new byte[] {1})) {
                assertNotReady(
                        node.sendNode(
                                remoteRid, MetadataFrame.getDefaultInstance(), List.of(body)));
                var pendingRequest =
                        node.requestNode(
                                        remoteRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(body),
                                        IO_DEADLINE,
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture();
                assertFalse(pendingRequest.isDone(), "request must wait for remote ADMIT");
                assertTrue(pendingRequest.cancel(false));
                assertThrows(
                        java.util.concurrent.CancellationException.class, pendingRequest::join);
                assertNotReady(
                        node.sendChannel(
                                "orders", MetadataFrame.getDefaultInstance(), List.of(body)));
                assertNotReady(
                        node.requestChannel(
                                "orders",
                                MetadataFrame.getDefaultInstance(),
                                List.of(body),
                                IO_DEADLINE,
                                null,
                                null,
                                null));
            }
            var lane = node.descriptorStateLaneForTest();
            lane.runAsync(() -> node.publishLocalDescriptor(descriptor(localRid, 2)))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            tick(node, firstPeriod + Duration.ofSeconds(5).toNanos());
            var second = node.helloExchanges.get(remoteRid);
            if (second != null && second.submission() != null)
                second.submission().get(2, java.util.concurrent.TimeUnit.SECONDS);
            assertArrayEquals(
                    firstHello,
                    receiveFrame(peerPort, peer),
                    "HELLO retries must retain the first descriptor until ADMIT");

            // A crossing HELLO must receive the same descriptor snapshot in ADMIT.
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER,
                                            descriptor(remoteRid, 2))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router);
            byte[] reply = receiveFrame(peerPort, peer);
            assertEquals(
                    descriptor(localRid),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire, reply, ServiceRecord.ADMIT_FIELD_NUMBER, localRid));

            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER,
                                            descriptor(remoteRid, 2))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router);
            assertEquals(1, node.status().admittedPeerCount());
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, readyEvents.count.get());
            assertTrue(node.isCanonicalRelocationTargetAdmitted(remoteRid, 1));
            assertTrue(node.observePeerRoute(remoteRid).ready());
            assertEquals(1, node.readyPeerCount());
            assertEquals(1, node.readyChannelMemberCount("orders"));
            assertEquals(remoteRid, node.selectPlacementTarget().orElseThrow());
            byte[] update = receiveFrame(peerPort, peer);
            assertEquals(
                    descriptor(localRid, 2),
                    ZLinkControlWireTestDecoder.decodeAdmission(
                            wire, update, ServiceRecord.UPDATE_FIELD_NUMBER, localRid));
            peerPort.send(
                            peer,
                            localRid,
                            List.of(
                                    wire.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER,
                                            descriptor(remoteRid, 2))))
                    .toCompletableFuture()
                    .get(2, java.util.concurrent.TimeUnit.SECONDS);
            dispatchNext(node, port, router);
            assertEquals(1, node.status().admittedPeerCount(), "duplicate ADMIT is idempotent");
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(
                    1, readyEvents.count.get(), "duplicate ADMIT must not announce ready again");
            assertEquals(1, node.readyChannelMemberCount("orders"));
            try (var body = Message.from(new byte[] {1})) {
                node.sendNode(remoteRid, MetadataFrame.getDefaultInstance(), List.of(body))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(
                        ServiceRecord.NODE_SEND_FIELD_NUMBER,
                        receive(peerPort, peer, wire),
                        "duplicate ADMIT must not emit an UPDATE");
                node.sendChannel("orders", MetadataFrame.getDefaultInstance(), List.of(body))
                        .toCompletableFuture()
                        .get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertEquals(
                        ServiceRecord.CHANNEL_SEND_FIELD_NUMBER, receive(peerPort, peer, wire));
            }
            for (int period = 0; period < 2; period++) {
                tick(node, System.nanoTime() + Duration.ofSeconds(5L * period).toNanos());
                // A subsequent probe proves this management turn submitted no HELLO.
                int command;
                do {
                    command = receive(peerPort, peer, wire);
                    assertNotEquals(ServiceRecord.HELLO_FIELD_NUMBER, command);
                } while (command != ServiceRecord.LIVENESS_PROBE_FIELD_NUMBER);
            }
        }
    }

    private static final class PeerReadyEvents extends java.util.logging.Handler
            implements AutoCloseable {
        private final java.util.logging.Logger logger =
                java.util.logging.Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        private final String message;
        private final AtomicLong count = new AtomicLong();
        private final AtomicLong warnings = new AtomicLong();
        private final AtomicLong ownerCallbacks = new AtomicLong();
        private final AtomicLong observedCallbacks = new AtomicLong();
        private final AtomicLong observedReadyCount = new AtomicLong();
        private final String warningSuffix;
        private final java.util.function.BooleanSupplier isOnLane;
        private final java.util.function.LongSupplier readyPeerCount;

        PeerReadyEvents(RoutingId peer) {
            this(peer, null, null);
        }

        PeerReadyEvents(
                RoutingId peer,
                java.util.function.BooleanSupplier isOnLane,
                java.util.function.LongSupplier readyPeerCount) {
            message = "ZLINK_FRAMEWORK_PEER_READY mesh=hello-retry peer=" + peer;
            warningSuffix = " advertisedEndpoint=" + descriptor(peer, 2).advertisedEndpoint();
            this.isOnLane = isOnLane;
            this.readyPeerCount = readyPeerCount;
            logger.addHandler(this);
        }

        @Override
        public void publish(java.util.logging.LogRecord record) {
            boolean ready = message.equals(record.getMessage());
            boolean warning =
                    record.getMessage().contains("expected-route-mismatch mismatchFields=")
                            && record.getMessage().endsWith(warningSuffix);
            if (ready) count.incrementAndGet();
            if (warning) warnings.incrementAndGet();
            if ((ready || warning) && isOnLane != null) {
                observedCallbacks.incrementAndGet();
                if (isOnLane.getAsBoolean()) ownerCallbacks.incrementAndGet();
                observedReadyCount.set(readyPeerCount.getAsLong());
            }
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private static void assertNotReady(CompletionStage<?> result) {
        var failure =
                assertThrows(CompletionException.class, () -> result.toCompletableFuture().join());
        var cause = failure.getCause();
        if (cause instanceof ZlinkSubmitException submit) {
            assertEquals(SubmitResult.NOT_CONNECTED, submit.getResult());
        } else if (cause instanceof ZlinkRequestException request) {
            assertEquals(RequestResult.NOT_CONNECTED, request.getResult());
        } else {
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, cause).kind());
        }
    }

    private static int receive(
            ZLinkJavaRawServicePort port, RouterSocket router, ZLinkServiceM6AWireCodec wire) {
        return ZLinkJavaRawMeshNodeTesting.observedCommand(receiveFrame(port, router));
    }

    // A HELLO tick may also emit a liveness probe; only admission order is checked.
    private static byte[] receiveAdmissionFrame(
            ZLinkJavaRawServicePort port, RouterSocket router, ZLinkServiceM6AWireCodec wire) {
        while (true) {
            byte[] frame = receiveFrame(port, router);
            if (ZLinkJavaRawMeshNodeTesting.observedCommand(frame)
                    != ServiceRecord.LIVENESS_PROBE_FIELD_NUMBER) return frame;
        }
    }

    private static byte[] receiveFrame(ZLinkJavaRawServicePort port, RouterSocket router) {
        while (true) {
            assertTrue(port.waitForReadable(router, IO_DEADLINE), "expected protocol record");
            try (var inbound = port.receive(router)) {
                assertNotNull(inbound);
                if (inbound.frames().getFirst().length == 0) continue;
                return inbound.frames().getFirst();
            }
        }
    }

    private static long dispatchNext(
            ZLinkJavaRawMeshNode node, ZLinkJavaRawServicePort port, RouterSocket router)
            throws Exception {
        return dispatchNext(node, port, router, -1);
    }

    private static long dispatchNext(
            ZLinkJavaRawMeshNode node,
            ZLinkJavaRawServicePort port,
            RouterSocket router,
            int expectedCommand)
            throws Exception {
        long deadline = System.nanoTime() + IO_DEADLINE.toNanos();
        while (true) {
            assertTrue(System.nanoTime() < deadline, "expected admission record before deadline");
            assertTrue(port.waitForReadable(router, IO_DEADLINE));
            var inbound = port.receive(router);
            assertNotNull(inbound);
            if (inbound.frames().getFirst().length == 0) {
                inbound.close();
                continue;
            }
            long generation = inbound.routeGeneration();
            if (expectedCommand >= 0) {
                try {
                    assertEquals(
                            expectedCommand,
                            ZLinkJavaRawMeshNodeTesting.observedCommand(
                                    inbound.frames().getFirst()));
                } catch (Throwable failure) {
                    inbound.close();
                    throw failure;
                }
            }
            node.dispatch(inbound);
            return generation;
        }
    }

    private static void tick(ZLinkJavaRawMeshNode node, long now) {
        node.tickLiveness(now);
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return descriptor(rid, 1);
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid, long revision) {
        return new ZLinkServiceNodeDescriptor(
                "hello-retry",
                rid,
                1,
                revision,
                "inproc://" + rid,
                List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                revision == 1
                        ? ZLinkServiceNodeDescriptor.State.PREPARING
                        : ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.SERVER,
                1,
                1,
                100,
                0,
                0);
    }
}
