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
