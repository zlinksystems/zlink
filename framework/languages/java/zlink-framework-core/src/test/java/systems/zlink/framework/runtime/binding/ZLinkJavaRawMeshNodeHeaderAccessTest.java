package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.util.AbstractList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkJavaRawMeshNodeHeaderAccessTest {
    private static final RoutingId SOURCE = RoutingId.from("header-peer");

    @Test
    void nonInfrastructureHeaderIsCopiedOnceBeforeUnadmittedSourceIsDropped() throws Exception {
        try (var context = Zlink.createContext();
                var node = node(context);
                var record =
                        new Record(
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        nodeSendHead(), new byte[] {0}))) {
            dispatch(node, record);
            record.assertClosed();
            assertEquals(1, record.frames.headerReads);
        }
    }

    @Test
    void emptyRecordIsDroppedWithoutReadingAHeader() throws Exception {
        try (var context = Zlink.createContext();
                var node = node(context);
                var record = new Record()) {
            dispatch(node, record);
            record.assertClosed();
            assertEquals(0, record.frames.headerReads);
        }
    }

    @Test
    void shortHeaderIsDroppedAfterOneRead() throws Exception {
        try (var context = Zlink.createContext();
                var node = node(context);
                var record = new Record(java.util.Arrays.copyOf(nodeSendHead(), 1))) {
            dispatch(node, record);
            record.assertClosed();
            assertEquals(1, record.frames.headerReads);
        }
    }

    @Test
    void invalidProtobufTagIsDroppedAndOwnedMessageIsClosed() throws Exception {
        byte[] head = nodeSendHead();
        head[0] = 0;
        byte[] wire = systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(head);
        try (var context = Zlink.createContext();
                var node = node(context);
                var record = new Record(wire)) {
            dispatch(node, record);
            record.assertClosed();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void infrastructureRejectKeepsItsShapeValidationAndClosesAllOwnedParts(boolean extraPart)
            throws Exception {
        byte[] reject =
                new ZLinkServiceM6AWireCodec()
                        .encodeReject(
                                zlink.framework.service.v1.ServiceWireV1.RejectReason
                                        .REJECT_REASON_PROTOCOL_VERSION_UNSUPPORTED);
        try (var context = Zlink.createContext();
                var node = node(context);
                var record = extraPart ? new Record(reject, new byte[] {1}) : new Record(reject)) {
            dispatch(node, record);
            record.assertClosed();
            assertEquals(extraPart ? 0 : 1, record.frames.headerReads);
            assertEquals(
                    0, record.frames.nonHeaderReads, "invalid shape must not read extra parts");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void updateOnlyChangesTheAdmittedRouteDescriptor(boolean admittedRoute) throws Exception {
        var local = descriptor(RoutingId.from("header-local"), 1);
        var topology = new ZLinkServiceTopologyRegistry(local);
        topology.admit(
                descriptor(SOURCE, 1), admittedRoute ? "0" : "1", ServiceRecord.HELLO_FIELD_NUMBER);
        byte[] update =
                new ZLinkServiceM6AWireCodec()
                        .encodeAdmission(ServiceRecord.UPDATE_FIELD_NUMBER, descriptor(SOURCE, 2));
        try (var context = Zlink.createContext();
                var node = node(context, local, topology);
                var record = new Record(update)) {
            dispatch(node, record);
            record.assertClosed();
            assertEquals(
                    admittedRoute ? 2 : 1,
                    topology.peer(SOURCE).orElseThrow().descriptor().descriptorRevision());
            assertEquals(
                    admittedRoute ? "0" : "1", topology.peer(SOURCE).orElseThrow().connectionId());
        }
    }

    @Test
    void ownerMutationFailureIsReportedAndClosesClaimWithoutPublishingPartialAdmission() {
        var local = descriptor(RoutingId.from("header-local"), 1);
        var original = descriptor(SOURCE, 1);
        var failure = new IllegalStateException("owner mutation");
        var fault = new java.util.concurrent.atomic.AtomicBoolean();
        var readiness =
                new java.util.HashMap<RoutingId, String>() {
                    @Override
                    public String put(RoutingId rid, String connection) {
                        if (fault.get()) throw failure;
                        return super.put(rid, connection);
                    }
                };
        try (var reports = new DispatchReports();
                var context = Zlink.createContext()) {
            var port = new ZLinkJavaRawServicePort(context);
            var topology =
                    systems.zlink.framework.runtime.internal.service
                            .ZLinkServiceTopologyRegistryTesting.create(
                            local, port.stateLane(), readiness);
            topology.admit(original, "0", ServiceRecord.ADMIT_FIELD_NUMBER);
            try (var node =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "header",
                                    port,
                                    null,
                                    local,
                                    topology,
                                    java.util.Map.of(),
                                    Runnable::run);
                    var record =
                            new Record(
                                    new ZLinkServiceM6AWireCodec()
                                            .encodeAdmission(
                                                    ServiceRecord.UPDATE_FIELD_NUMBER,
                                                    descriptor(SOURCE, 2)))) {
                fault.set(true);
                node.dispatch(record.inbound);
                reports.assertSingleFailure(failure);
                record.assertClosed();
                assertEquals(1, record.frames.headerReads);
                assertEquals(
                        2,
                        topology.peer(SOURCE).orElseThrow().descriptor().descriptorRevision(),
                        "the original mutation is not rolled back by a new compensation policy");
                assertEquals(
                        1,
                        node.peers().getFirst().descriptorRevision(),
                        "an incomplete commit must not replace the observation root");
                fault.set(false);
            }
        }
    }

    @Test
    void headMaterializationFailureIsReportedAndClosesTheReceivedRecord() {
        var failure = new IllegalStateException("head access");
        try (var reports = new DispatchReports();
                var context = Zlink.createContext()) {
            var port = new ZLinkJavaRawServicePort(context);
            var local = descriptor(RoutingId.from("header-local"), 1);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var node =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "header",
                                    port,
                                    null,
                                    local,
                                    topology,
                                    java.util.Map.of(),
                                    Runnable::run);
                    var received =
                            new Received(SOURCE, new Message[] {Message.from(new byte[] {1})})) {
                var frames =
                        new AbstractList<byte[]>() {
                            @Override
                            public int size() {
                                return 1;
                            }

                            @Override
                            public byte[] get(int index) {
                                throw failure;
                            }
                        };
                var inbound = new ZLinkJavaRawServicePort.Inbound(SOURCE, null, frames, received);
                node.dispatch(inbound);
                reports.assertSingleFailure(failure);
                assertThrows(IllegalStateException.class, received::parts);
            }
        }
    }

    private static ZLinkJavaRawMeshNode node(Context context) throws Exception {
        var local = descriptor(RoutingId.from("header-local"), 1);
        return node(context, local, new ZLinkServiceTopologyRegistry(local));
    }

    private static ZLinkJavaRawMeshNode node(
            Context context,
            ZLinkServiceNodeDescriptor local,
            ZLinkServiceTopologyRegistry topology) {
        return ZLinkJavaRawMeshNodeTesting.create(
                "header",
                new ZLinkJavaRawServicePort(context),
                null,
                local,
                topology,
                java.util.Map.of(),
                Runnable::run);
    }

    private static void dispatch(ZLinkJavaRawMeshNode node, Record record) {
        node.dispatch(record.inbound);
    }

    private static byte[] nodeSendHead() {
        return ZLinkRouteMeshApplicationWire.node(null, MetadataFrame.getDefaultInstance())
                .toByteArray();
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid, long revision) {
        return new ZLinkServiceNodeDescriptor(
                "header",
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

    private static final class Record implements AutoCloseable {
        private final List<Message> messages;
        private final Received received;
        private final CopyingFrames frames;
        private final ZLinkJavaRawServicePort.Inbound inbound;

        private Record(byte[]... parts) {
            messages = java.util.Arrays.stream(parts).map(Message::from).toList();
            received = new Received(SOURCE, messages.toArray(Message[]::new));
            frames = new CopyingFrames(received, messages.size());
            inbound = new ZLinkJavaRawServicePort.Inbound(SOURCE, null, frames, received);
        }

        private void assertClosed() {
            assertThrows(IllegalStateException.class, received::parts);
            for (Message message : messages) {
                assertEquals(0, message.size(), "dispatch must close each owned native message");
            }
        }

        @Override
        public void close() {
            received.close();
        }
    }

    // Match RawServicePort.receiveNow: every indexed access materializes a fresh native part copy.
    private static final class CopyingFrames extends AbstractList<byte[]> {
        private final Received received;
        private final int count;
        private int headerReads;
        private int nonHeaderReads;

        private CopyingFrames(Received received, int count) {
            this.received = received;
            this.count = count;
        }

        @Override
        public byte[] get(int index) {
            if (index == 0) {
                headerReads++;
            } else {
                nonHeaderReads++;
            }
            return received.parts().get(index).toByteArray();
        }

        @Override
        public int size() {
            return count;
        }
    }

    private static final class DispatchReports implements AutoCloseable {
        private final List<LogRecord> failures = new CopyOnWriteArrayList<>();
        private final Logger logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        private final Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getThrown() != null) failures.add(record);
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };

        private DispatchReports() {
            logger.addHandler(handler);
        }

        private void assertSingleFailure(RuntimeException failure) {
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(1, failures.size());
            var report = failures.getFirst();
            assertEquals(Level.WARNING, report.getLevel());
            assertEquals("Service record dispatch failed", report.getMessage());
            assertSame(failure, report.getThrown());
            assertEquals(failure.getMessage(), report.getThrown().getMessage());
        }

        @Override
        public void close() {
            logger.removeHandler(handler);
        }
    }
}
