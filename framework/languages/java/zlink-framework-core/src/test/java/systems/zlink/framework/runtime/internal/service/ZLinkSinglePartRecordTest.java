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

    private static byte[] wire(int kind, byte[] head, byte[] payload) {
        return ByteBuffer.allocate(5 + head.length + payload.length)
                .put((byte) kind)
                .putInt(head.length)
                .put(head)
                .put(payload)
                .array();
    }
}
