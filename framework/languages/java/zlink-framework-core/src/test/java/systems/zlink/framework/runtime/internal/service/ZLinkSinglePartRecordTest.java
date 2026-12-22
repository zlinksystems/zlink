// SPDX-License-Identifier: Elastic-2.0
package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;

final class ZLinkSinglePartRecordTest {
    private static final ZLinkChannelEnvelope.Header HEADER =
            ZLinkChannelEnvelope.create(
                    ZLinkChannelEnvelope.KIND_COMMAND,
                    "orders",
                    "test",
                    null,
                    null,
                    Map.of(),
                    null);

    @Test
    void encodesServiceRecordWithoutPayload() {
        var record =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(ServiceWireV1.LivenessProbe.newBuilder().setProbeId(1))
                        .build();
        assertArrayEquals(
                wire(1, record.toByteArray(), new byte[0]),
                ZLinkServiceM6AWireCodec.encodeRecord(record));
    }

    @Test
    void encodesChannelRecordWithBytesOrEmptyPayload() {
        for (byte[] payload : List.of(new byte[] {42, 43}, new byte[0])) {
            try (var body = Message.from(payload)) {
                var parts = ZLinkChannelEnvelope.encodeRecord(HEADER, body);
                try {
                    assertEquals(1, parts.size());
                    assertArrayEquals(
                            wire(2, ZLinkChannelEnvelope.encodeHeaderBytes(HEADER), payload),
                            parts.getFirst().data());
                } finally {
                    ZLinkFrameworkMultipartView.closeAll(parts);
                }
            }
        }
    }

    @Test
    void decodesChannelRecordWithBytesOrEmptyPayload() {
        for (byte[] payload : List.of(new byte[] {42, 43}, new byte[0])) {
            try (var part =
                    Message.from(
                            wire(2, ZLinkChannelEnvelope.encodeHeaderBytes(HEADER), payload))) {
                var decoded = ZLinkChannelEnvelope.decodeRecord(List.of(part), false);
                assertEquals(HEADER, decoded.header());
                ByteBuffer body = decoded.payload();
                byte[] actual = new byte[body.remaining()];
                body.slice().get(actual);
                assertEquals(payload.length, actual.length);
                assertArrayEquals(payload, actual);
            }
        }
    }

    @Test
    void rejectsMalformedPhysicalRecords() {
        byte[] head = ZLinkChannelEnvelope.encodeHeaderBytes(HEADER);
        try (var first = Message.from(wire(2, head, new byte[0]));
                var second = Message.allocate(0);
                var shortPrefix = Message.from(new byte[] {2, 0, 0, 0});
                var unknownKind = Message.from(wire(3, head, new byte[0]));
                var oversizedHead = Message.from(new byte[] {2, 0, 0, 0, 1})) {
            for (var parts :
                    List.of(
                            List.of(first, second),
                            List.of(shortPrefix),
                            List.of(unknownKind),
                            List.of(oversizedHead))) {
                var failure =
                        assertThrows(
                                ZLinkFrameworkException.class,
                                () -> ZLinkChannelEnvelope.decodeRecord(parts, false));
                assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, failure.kind());
            }
        }
    }

    @Test
    void decodesServiceRecordAndBorrowsPayloadFromItsPart() {
        var record =
                ZLinkRouteMeshApplicationWire.node(
                        null, ServiceWireV1.MetadataFrame.getDefaultInstance());
        for (byte[] payload : List.of(new byte[] {42, 43}, new byte[0])) {
            byte[] encoded =
                    ZLinkServiceM6AWireCodec.encodeRecord(record, ByteBuffer.wrap(payload));
            assertArrayEquals(wire(1, record.toByteArray(), payload), encoded);
            try (var part = Message.from(encoded)) {
                var ranges = ZLinkServiceM6AWireCodec.serviceMessages(List.of(part));
                assertEquals(record, ZLinkServiceM6AWireCodec.parseHead(ranges.head()));
                assertEquals(payload.length, ranges.payload().remaining());
                if (payload.length != 0) {
                    int offset = 5 + record.getSerializedSize();
                    assertEquals(payload[0], ranges.payload().get(0));
                    part.mutableDataBuffer().put(offset, (byte) 87);
                    assertEquals((byte) 87, ranges.payload().get(0));
                }
            }
        }
    }

    @Test
    void decodePreservesRecordPositionLimitAndOrderAndReturnsReadOnlyRanges() {
        byte[] head = ZLinkChannelEnvelope.encodeHeaderBytes(HEADER);
        byte[] payload = new byte[] {1, 2, 3, 4, 5};
        byte[] raw = wire(2, head, payload);
        ByteBuffer backing = ByteBuffer.allocateDirect(raw.length + 10);
        backing.position(4);
        backing.put(raw);
        backing.position(4);
        backing.limit(4 + raw.length);
        backing.order(java.nio.ByteOrder.LITTLE_ENDIAN);
        ByteBuffer readOnly = backing.asReadOnlyBuffer();
        readOnly.order(java.nio.ByteOrder.LITTLE_ENDIAN);

        ZLinkRecordCodec.Ranges ranges = ZLinkRecordCodec.decode(readOnly);
        assertEquals(4, readOnly.position());
        assertEquals(4 + raw.length, readOnly.limit());
        assertEquals(java.nio.ByteOrder.LITTLE_ENDIAN, readOnly.order());
        assertEquals(ZLinkRecordCodec.CHANNEL, ranges.kind());
        assertEquals(true, ranges.head().isReadOnly());
        assertEquals(0, ranges.head().position());
        assertEquals(head.length, ranges.head().remaining());
        assertEquals(true, ranges.payload().isReadOnly());
        assertEquals(0, ranges.payload().position());
        assertEquals(payload.length, ranges.payload().remaining());
        assertArrayEquals(payload, ranges.copyPayload());

        // Writable input still yields read-only slices and preserves original metadata.
        ZLinkRecordCodec.Ranges fromWritable = ZLinkRecordCodec.decode(backing);
        assertEquals(4, backing.position());
        assertEquals(4 + raw.length, backing.limit());
        assertEquals(java.nio.ByteOrder.LITTLE_ENDIAN, backing.order());
        assertEquals(true, fromWritable.head().isReadOnly());
        assertEquals(true, fromWritable.payload().isReadOnly());
        assertArrayEquals(payload, fromWritable.copyPayload());
    }

    @Test
    void decodeReadOnlyDirectBufferAllocatesAtMostTwoDirectByteBuffersPerCall() throws Exception {
        var javaBin =
                ProcessHandle.current()
                        .info()
                        .command()
                        .orElse(
                                java.nio.file.Path.of(
                                                System.getProperty("java.home"), "bin", "java")
                                        .toString());
        var process =
                new ProcessBuilder(
                                javaBin,
                                "-XX:-UseTLAB",
                                "-XX:-DoEscapeAnalysis",
                                "-XX:ActiveProcessorCount=2",
                                "-cp",
                                System.getProperty("java.class.path"),
                                DirectBufferDecodeProbe.class.getName())
                        .redirectErrorStream(true)
                        .start();
        String output =
                new String(
                        process.getInputStream().readAllBytes(),
                        java.nio.charset.StandardCharsets.UTF_8);
        int exitCode = process.waitFor();
        assertEquals(0, exitCode, output);
    }

    public static final class DirectBufferDecodeProbe {
        public static void main(String[] args) throws Exception {
            byte[] head = ZLinkChannelEnvelope.encodeHeaderBytes(HEADER);
            byte[] payload = new byte[] {10, 20, 30, 40};
            byte[] raw = wire(2, head, payload);
            ByteBuffer writable = ByteBuffer.allocateDirect(raw.length);
            writable.put(raw).flip();
            ByteBuffer readOnly = writable.asReadOnlyBuffer();

            // Warm up classes before recording.
            for (int i = 0; i < 10; i++) {
                ZLinkRecordCodec.Ranges ranges = ZLinkRecordCodec.decode(readOnly);
                if (ranges.kind() != ZLinkRecordCodec.CHANNEL) {
                    throw new AssertionError("unexpected kind: " + ranges.kind());
                }
            }

            final int iterations = 200;
            java.nio.file.Path jfrFile =
                    java.nio.file.Files.createTempFile("zlink-record-decode-", ".jfr");
            long directBufferAllocations = 0L;
            try {
                try (var recording = new jdk.jfr.Recording()) {
                    recording.enable("jdk.ObjectAllocationOutsideTLAB");
                    recording.start();
                    try {
                        for (int i = 0; i < iterations; i++) {
                            ZLinkRecordCodec.Ranges ranges = ZLinkRecordCodec.decode(readOnly);
                            if (ranges.payload().remaining() != payload.length) {
                                throw new AssertionError("unexpected payload length");
                            }
                        }
                    } finally {
                        recording.stop();
                        recording.dump(jfrFile);
                    }
                }
                try (var reader = new jdk.jfr.consumer.RecordingFile(jfrFile)) {
                    while (reader.hasMoreEvents()) {
                        var event = reader.readEvent();
                        if (event.getEventType()
                                        .getName()
                                        .equals("jdk.ObjectAllocationOutsideTLAB")
                                && event.getClass("objectClass")
                                        .getName()
                                        .startsWith("java.nio.DirectByteBuffer")) {
                            directBufferAllocations++;
                        }
                    }
                }
            } finally {
                java.nio.file.Files.deleteIfExists(jfrFile);
            }
            if (directBufferAllocations > 2L * iterations) {
                throw new AssertionError(
                        "Expected <= "
                                + (2L * iterations)
                                + " DirectByteBuffer allocations for "
                                + iterations
                                + " decodes, got "
                                + directBufferAllocations);
            }
            System.out.println(
                    "DIRECT_BYTE_BUFFER_ALLOCS="
                            + directBufferAllocations
                            + " for N="
                            + iterations);
        }
    }

    private static byte[] wire(int kind, byte[] head, byte[] payload) {
        return ByteBuffer.allocate(5 + head.length + payload.length)
                .put((byte) kind)
                .putInt(head.length)
                .put(head)
                .put(payload)
                .array();
    }
}
