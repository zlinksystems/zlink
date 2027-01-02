package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceSpotFollow;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SpotRouteFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

final class ZLinkJavaRawMeshNodeEndedRouteClaimTest {
    private static final Duration WAIT = Duration.ofSeconds(5);

    @Test
    void deliversBufferedChannelSendAfterTheAdmittedRouteEnds() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            long ended = fixture.queueAndEndRoute();
            fixture.dispatch(ended);
            assertEquals(List.of("buffered"), fixture.channelPayloads);
        }
    }

    @Test
    void claimsBufferedInstanceSpotFollowAfterTheAdmittedRouteEnds() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            var diagnostics =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            fixture.node.setDispatchErrorReporter(diagnostics);
            long ended = fixture.queueAndEndRoute(true);
            try (var inbound = fixture.receive(ended)) {
                var claimed = fixture.port.inStateLane(() -> fixture.node.claimRecord(inbound));
                assertEquals(ServiceRecord.CommandCase.INSTANCE_SPOT_FOLLOW, claimed.command);
                assertEquals(1L, claimed.applicationSourceLifecycle);
            }
            // The second buffered record reaches the Instance Spot dispatcher.
            // Its target does not exist, so the dispatcher reports the rejected fence.
            fixture.dispatch(ended);
            assertEquals(1, diagnostics.reportedCount());
        }
    }

    @Test
    void replacementNeedsAdmitAndThenRetiresTheEndedAdmission() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            long ended = fixture.queueAndEndRoute();
            // Take the records Core still returns before a new selection can discard them.
            try (var beforeAdmit = fixture.receive(ended);
                    var afterAdmit = fixture.receive(ended);
                    var replacement = fixture.connect()) {
                fixture.sendChannel(replacement, "before handshake");
                long selected = fixture.dispatch();
                assertNotEquals(ended, selected);
                assertTrue(fixture.channelPayloads.isEmpty());

                fixture.handshake(replacement, ServiceRecord.HELLO_FIELD_NUMBER);
                assertFalse(fixture.topology.isReady(fixture.sourceRid));
                // The receiver admitted the replacement HELLO, so it processes the record
                // before its own HELLO is answered (mesh-node receive admission).
                fixture.sendChannel(replacement, "before ADMIT");
                fixture.dispatch(selected);
                assertEquals(List.of("before ADMIT"), fixture.channelPayloads);

                fixture.node.dispatch(beforeAdmit);
                assertEquals(List.of("before ADMIT", "buffered"), fixture.channelPayloads);

                fixture.handshake(replacement, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(fixture.topology.isReady(fixture.sourceRid));
                fixture.node.dispatch(afterAdmit);
                fixture.sendChannel(replacement, "after ADMIT");
                fixture.dispatch(selected);
                assertEquals(
                        List.of("before ADMIT", "buffered", "after ADMIT"),
                        fixture.channelPayloads);
            }
        }
    }

    @Test
    void descriptorWithdrawalRetiresTheEndedAdmissionAfterEmptyReceive() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            fixture.observeDescriptor(1);
            long ended = fixture.queueAndEndRoute();
            try (var afterEmpty = fixture.receive(ended)) {
                fixture.node
                        .forgetPeerAdmissionExpectation(fixture.sourceRid)
                        .toCompletableFuture()
                        .join();
                fixture.dispatch(ended);
                assertEquals(List.of("buffered"), fixture.channelPayloads);

                fixture.node.drainIngressBatchForTest(fixture.target);
                fixture.node.dispatch(afterEmpty);
                assertEquals(List.of("buffered"), fixture.channelPayloads);
            }
        }
    }

    @Test
    void withdrawalWhileSelectedRetiresTheEndedAdmissionAfterRouteEndAndEmptyReceive()
            throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            fixture.observeDescriptor(1);
            long ended;
            try (var source = fixture.connect()) {
                ended = fixture.handshake(source, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(fixture.topology.isReady(fixture.sourceRid));
                fixture.node
                        .forgetPeerAdmissionExpectation(fixture.sourceRid)
                        .toCompletableFuture()
                        .join();
                fixture.node.drainIngressBatchForTest(fixture.target);
                fixture.sendChannel(source, "buffered");
                fixture.sendChannel(source, "buffered-second");
            }
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!fixture.port.routesSnapshot(fixture.target).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core did not observe route loss");
                fixture.port.waitForReady(fixture.target, Duration.ZERO);
            }
            fixture.node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            assertTrue(fixture.topology.peer(fixture.sourceRid).isEmpty());

            try (var afterEmpty = fixture.receive(ended)) {
                fixture.dispatch(ended);
                assertEquals(List.of("buffered-second"), fixture.channelPayloads);

                fixture.node.drainIngressBatchForTest(fixture.target);
                fixture.node.dispatch(afterEmpty);
                assertEquals(List.of("buffered-second"), fixture.channelPayloads);
            }
        }
    }

    @Test
    void descriptorLifecycleChangeRetiresTheEndedAdmission() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            fixture.observeDescriptor(1);
            long ended = fixture.queueAndEndRoute();
            fixture.dispatch(ended);
            assertEquals(List.of("buffered"), fixture.channelPayloads);

            fixture.observeDescriptor(2);
            fixture.dispatch(ended);
            assertEquals(List.of("buffered"), fixture.channelPayloads);
        }
    }

    @Test
    void endedRouteCannotReadmitItselfWithABufferedAdmit() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            long ended = fixture.queueAndEndRoute();
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            assertEquals(List.of("buffered", "buffered"), fixture.channelPayloads);
            assertTrue(fixture.topology.peer(fixture.sourceRid).isEmpty());
        }
    }

    @Test
    void directDisconnectOfAdmittedPeerClearsWithdrawnLifecycleRecord() throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            fixture.observeDescriptor(1);
            try (var source = fixture.connect()) {
                long generation = fixture.handshake(source, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(fixture.topology.isReady(fixture.sourceRid));

                fixture.node
                        .forgetPeerAdmissionExpectation(fixture.sourceRid)
                        .toCompletableFuture()
                        .join();
                assertTrue(fixture.node.hasWithdrawnAdmittedLifecycleForTest(fixture.sourceRid));

                String connectionId =
                        fixture.port.inStateLane(
                                () ->
                                        fixture.topology
                                                .peerFromOwner(fixture.sourceRid)
                                                .orElseThrow()
                                                .connectionId());
                assertTrue(
                        fixture.port.inStateLane(
                                () ->
                                        fixture.node.disconnectAdmitted(
                                                fixture.sourceRid, connectionId)));
                assertFalse(fixture.node.hasWithdrawnAdmittedLifecycleForTest(fixture.sourceRid));
            }
        }
    }

    @Test
    void missingDescriptorDefersIntentRemovalAndRetainsAuthorityUntilEndedAdmissionClears()
            throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            long ended = fixture.queueAndEndRoute();
            // While ended admission remains, node still retains peer admission for both
            // auto-connect deferral and authority cache pruning.
            assertTrue(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));

            // Retiring on deferral marks ended admission retired; empty receive clears it.
            fixture.node.retireEndedAdmission(fixture.sourceRid, 1L);
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.node.drainIngressBatchForTest(fixture.target);
            assertFalse(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));
        }
    }

    @Test
    void authorityResolverRetainsEntryDuringEndedAdmissionAndPrunesWithoutReconnect()
            throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            long ended = fixture.queueAndEndRoute();
            var store =
                    new systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository();
            store.claimOwnerLease("peer-owner", Duration.ofSeconds(60))
                    .toCompletableFuture()
                    .join();
            var resolver =
                    new systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver(
                            store);
            var desc =
                    new systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor(
                            fixture.mesh,
                            fixture.sourceRid,
                            1L,
                            1L,
                            fixture.endpoint + "-peer",
                            Map.of("orders", 100),
                            1L,
                            List.of(),
                            ZLinkMeshNodeObjectRole.SERVER,
                            java.util.Optional.empty(),
                            100,
                            new systems.zlink.framework.locations.ZLinkPlacementCapacity(
                                    new systems.zlink.framework.locations.ZLinkCapacityUsage(
                                            0, 0, 0),
                                    new systems.zlink.framework.locations.ZLinkCapacityUsage(
                                            0, 0, 0),
                                    List.of()),
                            new systems.zlink.framework.locations.ZLinkActivationConcurrency(0, 1),
                            java.util.Optional.empty(),
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            "peer-owner",
                            1L,
                            java.time.Instant.now());
            resolver.observeDescriptors(
                    fixture.mesh,
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch()),
                    List.of(desc),
                    fixture.node::retainsPeerAdmission);
            assertTrue(
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join()
                            .isPresent());

            // Descriptor disappears while ended admission still exists: entry is retained.
            var missingScan1 =
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch());
            resolver.observeDescriptors(
                    fixture.mesh, missingScan1, List.of(), fixture.node::retainsPeerAdmission);
            resolver.completeScan(fixture.mesh, missingScan1);
            assertTrue(
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join()
                            .isPresent());

            // Retire and drain ended admission without reconnect: next scan prunes entry.
            fixture.node.retireEndedAdmission(fixture.sourceRid, 1L);
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.node.drainIngressBatchForTest(fixture.target);
            assertFalse(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));

            var missingScan2 =
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch());
            resolver.observeDescriptors(
                    fixture.mesh, missingScan2, List.of(), fixture.node::retainsPeerAdmission);
            resolver.completeScan(fixture.mesh, missingScan2);
            assertTrue(
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join()
                            .isEmpty());
        }
    }

    @Test
    void manualConnectionRetainsGracefulLeaseReleaseUntilDescriptorWithdrawnAndEmptyReceive()
            throws Exception {
        try (var fixture = new EndedRouteFixture()) {
            var t0 = java.time.Instant.parse("2027-01-02T00:00:00Z");
            var store =
                    new systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository(
                            java.time.Clock.fixed(t0, java.time.ZoneOffset.UTC));
            store.claimOwnerLease("peer-owner", Duration.ofSeconds(60))
                    .toCompletableFuture()
                    .join();
            var ownerToken =
                    new systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken(
                            "peer-owner", 1L);
            var resolver =
                    new systems.zlink.framework.runtime.locations.ZLinkMeshPeerAuthorityResolver(
                            store);
            resolver.bindRouteRetention(fixture.mesh, fixture.node::retainsPeerAdmission);
            fixture.node.setPeerAuthorityResolver(resolver);

            var desc =
                    new systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor(
                            fixture.mesh,
                            fixture.sourceRid,
                            1L,
                            1L,
                            fixture.endpoint + "-peer",
                            Map.of("orders", 100),
                            1L,
                            List.of(),
                            ZLinkMeshNodeObjectRole.SERVER,
                            java.util.Optional.empty(),
                            100,
                            new systems.zlink.framework.locations.ZLinkPlacementCapacity(
                                    new systems.zlink.framework.locations.ZLinkCapacityUsage(
                                            0, 0, 0),
                                    new systems.zlink.framework.locations.ZLinkCapacityUsage(
                                            0, 0, 0),
                                    List.of()),
                            new systems.zlink.framework.locations.ZLinkActivationConcurrency(0, 1),
                            java.util.Optional.empty(),
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            "peer-owner",
                            1L,
                            t0);
            // 1. Real peer connects, buffers records, and disconnects -> ended admission recorded.
            long ended = fixture.queueAndEndRoute();
            assertTrue(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));

            resolver.observeDescriptors(
                    fixture.mesh,
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch()),
                    List.of(desc),
                    fixture.node::retainsPeerAdmission);
            var expectedFence =
                    new systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode
                            .PeerAuthorityFence(fixture.sourceRid, 1L, "peer-owner", 1L);
            assertEquals(
                    java.util.Optional.of(expectedFence),
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join());

            // 2. Owner lease is released gracefully before expiry (storeNow < expiresAt).
            store.releaseOwnerLease(ownerToken).toCompletableFuture().join();
            resolver.onOwnerLeaseRead(
                    "peer-owner",
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch()),
                    new systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseMissing(
                            t0.plusSeconds(5)));

            // 3. Excluded as new target, but inbound source verification succeeds while ended
            // admission remains.
            assertTrue(resolver.excludesChannelTarget(fixture.mesh, fixture.sourceRid, 1L));
            assertEquals(
                    java.util.Optional.of(expectedFence),
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join());
            fixture.dispatch(ended);
            assertEquals(List.of("buffered"), fixture.channelPayloads);

            // 4. Full scan still containing descriptor keeps ended admission and graceful value.
            var scanWithDesc =
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch());
            resolver.observeDescriptors(
                    fixture.mesh, scanWithDesc, List.of(desc), fixture.node::retainsPeerAdmission);
            resolver.completeScan(fixture.mesh, scanWithDesc);
            fixture.node.retireMissingManualPeerAdmissions(
                    (rid, gen) -> resolver.isDescriptorMissingFromScan(fixture.mesh, rid, gen));
            assertTrue(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));
            assertEquals(
                    java.util.Optional.of(expectedFence),
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join());

            // 5. Full scan without descriptor retires ended admission; draining buffered records
            // and an empty receive removes it and calls onEndedAdmissionRemoved -> discarded.
            var scanWithoutDesc =
                    systems.zlink.framework.runtime.locations.ZLinkOwnerLeaseReadOrder.begin(
                            resolver.storeEpoch());
            resolver.observeDescriptors(
                    fixture.mesh, scanWithoutDesc, List.of(), fixture.node::retainsPeerAdmission);
            resolver.completeScan(fixture.mesh, scanWithoutDesc);
            fixture.node.retireMissingManualPeerAdmissions(
                    (rid, gen) -> resolver.isDescriptorMissingFromScan(fixture.mesh, rid, gen));
            fixture.dispatch(ended);
            fixture.dispatch(ended);
            fixture.node.drainIngressBatchForTest(fixture.target);
            assertFalse(fixture.node.retainsPeerAdmission(fixture.sourceRid, 1L));
            assertEquals(
                    java.util.Optional.empty(),
                    resolver.resolve(fixture.mesh, fixture.sourceRid, 1L)
                            .toCompletableFuture()
                            .join());
        }
    }

    @Test
    void retiredEndedAdmissionWakesIdlePumpOnceAndDoesNotSpinWhenPaused() throws Exception {
        String endpoint = "inproc://retired-pause-" + UUID.randomUUID();
        var peerRid = RoutingId.from("retired-pause-peer-" + UUID.randomUUID());
        try (var context = Zlink.createContext();
                var queue =
                        systems.zlink.framework.runtime.internal.dispatch
                                .ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                systems.zlink.framework.configuration
                                        .ZLinkApplicationJobQueueProfile.BALANCED,
                                java.util.OptionalLong.of(1),
                                new systems.zlink.framework.runtime.internal.dispatch
                                        .ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                1L);
                var node =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "retired-pause-mesh",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofSeconds(5),
                                Duration.ofSeconds(15))) {
            node.setRoutingId(RoutingId.from("retired-pause-local-" + UUID.randomUUID()));
            node.setBind(endpoint);
            node.addChannel("orders");
            node.setApplicationJobQueue(queue);
            var claimCalls = new java.util.concurrent.atomic.AtomicInteger();
            node.start();
            node.startDispatch(
                    record -> {
                        try (record) {}
                    });

            // 1. Admit peer and close it to create an ended admission while pump is running.
            try (var source = context.createDealerSocket()) {
                source.setRoutingId(peerRid);
                source.connect(endpoint);
                var wire = new ZLinkServiceM6AWireCodec();
                var desc =
                        new ZLinkServiceNodeDescriptor(
                                "retired-pause-mesh",
                                peerRid,
                                1,
                                1,
                                "inproc://" + peerRid,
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
                try (var msg =
                        Message.from(
                                wire.encodeAdmission(ServiceRecord.HELLO_FIELD_NUMBER, desc))) {
                    source.send().message(msg).submit();
                }
                long deadline = System.nanoTime() + WAIT.toNanos();
                while (!node.isCanonicalRelocationTargetAdmitted(peerRid, 1L)) {
                    try (var msg =
                            Message.from(
                                    wire.encodeAdmission(ServiceRecord.ADMIT_FIELD_NUMBER, desc))) {
                        source.send().message(msg).submit();
                    }
                    assertTrue(System.nanoTime() < deadline, "peer did not reach admitted");
                    Thread.sleep(5);
                }
            }
            long closeDeadline = System.nanoTime() + WAIT.toNanos();
            while (node.isCanonicalRelocationTargetAdmitted(peerRid, 1L)) {
                assertTrue(System.nanoTime() < closeDeadline, "peer did not leave admitted");
                Thread.sleep(5);
            }
            assertTrue(node.retainsPeerAdmission(peerRid, 1L));

            // 2. Hold a queued permit at the memory limit so receive is paused.
            try (var held =
                    queue.acquire(
                                    systems.zlink.framework.runtime.internal.dispatch
                                            .ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join()) {
                held.setPayloadBytes(2048L);
                held.queued();
                node.retireEndedAdmission(peerRid, 1L);
                long pauseDeadline = System.nanoTime() + WAIT.toNanos();
                while (!node.livenessForTest().isReceivePaused()) {
                    assertTrue(
                            System.nanoTime() < pauseDeadline,
                            "receive pump did not enter permit-paused state");
                    Thread.sleep(5);
                }
                // While receive is paused, ended admission must NOT be cleared.
                assertTrue(node.retainsPeerAdmission(peerRid, 1L));
            }

            // 3. Permit released: pump resumes, drains empty receive, and clears ended admission.
            long clearDeadline = System.nanoTime() + WAIT.toNanos();
            while (node.retainsPeerAdmission(peerRid, 1L)) {
                assertTrue(
                        System.nanoTime() < clearDeadline,
                        "retired ended admission did not clear after resume");
                Thread.sleep(5);
            }
            assertEquals(0, claimCalls.get());
        }
    }

    private static final class EndedRouteFixture implements AutoCloseable {
        private final String id = UUID.randomUUID().toString();
        private final String mesh = "ended-route-" + id;
        private final String endpoint = "inproc://" + mesh;
        private final RoutingId targetRid = RoutingId.from("target-" + id);
        private final RoutingId sourceRid = RoutingId.from("source-" + id);
        private final ZLinkServiceM6AWireCodec wire = new ZLinkServiceM6AWireCodec();
        private final List<String> channelPayloads = new ArrayList<>();
        private final Context context = Zlink.createContext();
        private final ZLinkJavaRawServicePort port = new ZLinkJavaRawServicePort(context);
        private final RouterSocket target = port.openRouter(targetRid, true);
        private final ZLinkServiceNodeDescriptor local = descriptor(targetRid);
        private final ZLinkServiceTopologyRegistry topology =
                new ZLinkServiceTopologyRegistry(local, port.stateLane());
        private final ZLinkJavaRawMeshNode node =
                ZLinkJavaRawMeshNodeTesting.create(
                        mesh, port, target, local, topology, Map.of(), Runnable::run);

        EndedRouteFixture() {
            target.bind(endpoint);
            node.startDispatch(
                    record -> {
                        try (record) {
                            assertEquals(RecordKind.CHANNEL_SEND, record.receive().kind());
                            assertEquals("orders", record.receive().channelName());
                            channelPayloads.add(record.parts().getFirst().toUtf8String());
                        }
                    });
        }

        DealerSocket connect() {
            var source = context.createDealerSocket();
            try {
                source.setRoutingId(sourceRid);
                source.connect(endpoint);
                return source;
            } catch (RuntimeException | Error failure) {
                source.close();
                throw failure;
            }
        }

        long queueAndEndRoute() throws Exception {
            return queueAndEndRoute(false);
        }

        long queueAndEndRoute(boolean follow) throws Exception {
            long generation;
            try (var source = connect()) {
                generation = handshake(source, ServiceRecord.ADMIT_FIELD_NUMBER);
                assertTrue(topology.isReady(sourceRid));
                assertEquals(generation, port.routesSnapshot(target).getFirst().routeGeneration());
                if (follow) {
                    var fence = new SpotRouteFence("instance", 1, targetRid, 1, 1, 1);
                    try (var packet = Message.from("Packet");
                            var payload = Message.from("buffered")) {
                        var frames =
                                ZLinkJavaRawMeshNodeTestAccess.instanceSpotFollowFrames(
                                        new InstanceSpotFollow(1, sourceRid, null, 0, fence),
                                        fence,
                                        List.of(packet, payload));
                        send(source, frames);
                        send(source, frames);
                    }
                } else {
                    sendChannel(source, "buffered");
                    sendChannel(source, "buffered");
                }
                sendAdmission(source, ServiceRecord.ADMIT_FIELD_NUMBER);
                awaitReadable();
            }
            long deadline = System.nanoTime() + WAIT.toNanos();
            while (!port.routesSnapshot(target).isEmpty()) {
                assertTrue(System.nanoTime() < deadline, "Core did not observe route loss");
                port.waitForReady(target, Duration.ZERO);
            }
            node.observeTransportState(ZLinkJavaSocketReceivePoller.ROUTE_CHANGED);
            assertTrue(topology.peer(sourceRid).isEmpty());
            return generation;
        }

        long handshake(DealerSocket source, int command) throws Exception {
            if (command == ServiceRecord.ADMIT_FIELD_NUMBER)
                ZLinkJavaRawMeshNodeTesting.submitHello(node, sourceRid);
            sendAdmission(source, command);
            return dispatch();
        }

        private void sendAdmission(DealerSocket source, int command) {
            send(source, List.of(wire.encodeAdmission(command, descriptor(sourceRid))));
        }

        void sendChannel(DealerSocket source, String payload) {
            try (var message = Message.from(payload)) {
                send(
                        source,
                        ZLinkRouteMeshApplicationWire.bytes(
                                ZLinkRouteMeshApplicationWire.channel(
                                        com.google.protobuf.ByteString.copyFromUtf8("orders"),
                                        null),
                                List.of(message)));
            }
        }

        void observeDescriptor(long lifecycle) {
            node.observePeerAdmissionExpectation(
                            sourceRid,
                            descriptor(sourceRid).advertisedEndpoint(),
                            lifecycle,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .join();
        }

        private void awaitReadable() {
            long deadline = System.nanoTime() + WAIT.toNanos();
            int ready;
            do {
                long remaining = deadline - System.nanoTime();
                assertTrue(remaining > 0, "Expected Core to return a queued record");
                ready = port.waitForReady(target, Duration.ofNanos(remaining));
                if ((ready
                                & (ZLinkJavaSocketReceivePoller.ROUTE_CHANGED
                                        | ZLinkJavaSocketReceivePoller.CONNECTION_CHANGED))
                        != 0) {
                    node.observeTransportState(ready);
                }
            } while ((ready & ZLinkJavaSocketReceivePoller.READABLE) == 0);
        }

        private ZLinkJavaRawServicePort.Inbound receive() {
            awaitReadable();
            var inbound = port.receiveNow(target);
            assertNotNull(inbound);
            return inbound;
        }

        ZLinkJavaRawServicePort.Inbound receive(long generation) {
            var inbound = receive();
            long actual = inbound.routeGeneration();
            if (actual != generation) {
                inbound.close();
                assertEquals(generation, actual);
            }
            return inbound;
        }

        long dispatch() {
            var inbound = receive();
            long generation = inbound.routeGeneration();
            node.dispatch(inbound);
            return generation;
        }

        void dispatch(long generation) {
            node.dispatch(receive(generation));
        }

        private static void send(DealerSocket socket, List<byte[]> record) {
            List<Message> frames = record.stream().map(Message::from).toList();
            try {
                var operation = socket.send().message(frames.getFirst());
                for (int index = 1; index < frames.size(); index++) {
                    operation.message(frames.get(index));
                }
                operation.submit_sync();
            } finally {
                frames.forEach(Message::close);
            }
        }

        private ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
            return new ZLinkServiceNodeDescriptor(
                    mesh,
                    rid,
                    1,
                    1,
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
                    node) {
                // Close the node and its socket before the context.
            }
        }
    }
}
