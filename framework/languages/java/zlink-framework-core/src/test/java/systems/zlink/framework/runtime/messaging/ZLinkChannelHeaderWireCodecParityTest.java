package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.UnknownFieldSet;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.PreparedNames;

import zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader;
import zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Verifies exact wire-byte encode parity and accept/reject decode parity between the direct {@link
 * ZLinkChannelHeaderWireCodec} and the generated {@link ChannelHeader} protobuf codec.
 */
final class ZLinkChannelHeaderWireCodecParityTest {
    private static final String VALID_FLOW_ID = "01950000-0000-7000-8000-000000000001";
    private static final Comparator<String> UTF8_ORDER =
            (left, right) -> {
                int li = 0;
                int ri = 0;
                while (li < left.length() && ri < right.length()) {
                    int lcp = left.codePointAt(li);
                    int rcp = right.codePointAt(ri);
                    if (lcp != rcp) return Integer.compare(lcp, rcp);
                    li += Character.charCount(lcp);
                    ri += Character.charCount(rcp);
                }
                return Integer.compare(left.length() - li, right.length() - ri);
            };

    @Test
    void encodeMatchesGeneratedProtobufAcrossAllFieldsPresenceEmptyLongAndKorean() {
        String longAscii = "a".repeat(250);
        String veryLongValue = "한글값-".repeat(1200); // > 4096 bytes (exceeds retained scratch)
        Map<String, String> multiMeta = new LinkedHashMap<>();
        multiMeta.put("zeta", "끝");
        multiMeta.put("alpha", "");
        multiMeta.put("한글키", "한글값😀");
        multiMeta.put("emoji😀", "surrogate-pair");
        multiMeta.put("long-key-" + "k".repeat(130), "long-val-" + "v".repeat(200));

        List<Header> cases =
                List.of(
                        // Minimal required fields only, all optional null
                        new Header(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                "orders",
                                "Create",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        // Empty fixed strings (proto3 implicit presence -> omitted)
                        new Header(
                                ZLinkChannelEnvelope.KIND_PUBLISH,
                                "",
                                "",
                                "",
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        // Empty strings on all optional fields (proto3 explicit presence ->
                        // written)
                        new Header(
                                ZLinkChannelEnvelope.KIND_ERROR,
                                "ch",
                                "msg",
                                "application/json",
                                "",
                                "",
                                "",
                                "",
                                "",
                                "",
                                Map.of("k", ""),
                                null,
                                null),
                        // All fields populated with Korean, 2-byte UTF-8, and 4-byte emoji
                        new Header(
                                ZLinkChannelEnvelope.KIND_REQUEST,
                                "주문채널-é",
                                "주문생성-Ω",
                                "application/json; charset=utf-8",
                                "corr-1234567890",
                                "2027-01-02T00:00:05.000Z",
                                "토픽.생성.😀",
                                "rejected",
                                "잘못된 요청입니다 😀",
                                "게이트웨이-1",
                                multiMeta,
                                VALID_FLOW_ID,
                                ZLinkFlowOrigin.INBOUND),
                        // Single metadata entry fast path
                        new Header(
                                ZLinkChannelEnvelope.KIND_RESPONSE,
                                "orders",
                                "Create",
                                "application/json",
                                "corr-single-meta",
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of("tenant", "알파"),
                                VALID_FLOW_ID,
                                ZLinkFlowOrigin.TIMER),
                        // Long values > 128 bytes and > 4096 bytes
                        new Header(
                                ZLinkChannelEnvelope.KIND_ERROR,
                                longAscii,
                                "메시지-" + longAscii,
                                "application/octet-stream",
                                "corr-long-test",
                                "2027-01-02T00:00:05.000Z",
                                "topic-" + longAscii,
                                "internal_failure",
                                veryLongValue,
                                "source-" + longAscii,
                                Map.of("k1", "v1"),
                                VALID_FLOW_ID,
                                ZLinkFlowOrigin.LIFECYCLE));

        for (int i = 0; i < cases.size(); i++) {
            Header h = cases.get(i);
            byte[] expected = encodeWithGeneratedProto(h);
            byte[] actual = ZLinkChannelEnvelope.encodeHeaderBytes(h);
            assertArrayEquals(expected, actual, "encodeHeaderBytes mismatch on case " + i);

            PreparedNames names =
                    new PreparedNames(h.channelName(), h.messageName(), h.contentType());
            assertArrayEquals(
                    expected,
                    ZLinkChannelEnvelope.encodeHeaderBytes(h, names),
                    "encodeHeaderBytes(prepared) mismatch on case " + i);

            byte[] payload = "payload".getBytes(StandardCharsets.UTF_8);
            try (Message record =
                    ZLinkChannelEnvelope.encodeChannelRecord(
                            h,
                            ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                            null,
                            names,
                            null)) {
                var ranges =
                        ZLinkRecordCodec.decode(record.dataBuffer())
                                .requireKind(ZLinkRecordCodec.CHANNEL);
                byte[] headBytes = new byte[ranges.head().remaining()];
                ranges.head().duplicate().get(headBytes);
                assertArrayEquals(expected, headBytes, "encodeChannelRecord mismatch on case " + i);
            }
        }
    }

    @Test
    void decodeAcceptsUnknownFieldsOutOfOrderFieldsAndRepeatedFieldsMatchingGenerated()
            throws Exception {
        // 1. Unknown fields: varint (99), fixed64 (100), length-delimited (101),
        //    group (102), fixed32 (103), wrong wire type for known field 1 (wire type 2)
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CodedOutputStream cos = CodedOutputStream.newInstance(out);
        cos.writeUInt64(99, 123456789012345L);
        cos.writeFixed64(100, 0x0102030405060708L);
        cos.writeBytes(101, ByteString.copyFromUtf8("unknown-bytes"));
        cos.writeTag(102, 3); // START_GROUP 102
        cos.writeString(1, "inside-group");
        cos.writeTag(102, 4); // END_GROUP 102
        cos.writeFixed32(103, 0x11223344);
        cos.writeString(1, "wrong-wire-type-for-kind-is-unknown");
        // Out of order known fields (reverse order) + repeated fields (last wins)
        cos.writeString(12, "first-topic");
        cos.writeString(12, "final-topic-한글");
        cos.writeString(11, "src-1");
        cos.writeEnum(10, 2); // TIMER
        cos.writeEnum(10, 3); // APPLICATION (last wins)
        cos.writeString(9, "01950000-0000-7000-8000-000000000099");
        cos.writeString(9, VALID_FLOW_ID);
        // MetadataEntry with value before key, repeated key, and unknown field inside entry
        ByteArrayOutputStream metaOut = new ByteArrayOutputStream();
        CodedOutputStream metaCos = CodedOutputStream.newInstance(metaOut);
        metaCos.writeUInt32(50, 777); // unknown field inside MetadataEntry
        metaCos.writeString(2, "old-val");
        metaCos.writeString(2, "새값");
        metaCos.writeString(1, "old-key");
        metaCos.writeString(1, "최종키");
        metaCos.flush();
        cos.writeByteArray(13, metaOut.toByteArray());
        cos.writeString(5, "corr-old");
        cos.writeString(5, "corr-final");
        cos.writeString(4, "application/json");
        cos.writeString(3, "Move");
        cos.writeString(2, "orders");
        cos.writeEnum(1, ZLinkChannelEnvelope.KIND_COMMAND);
        cos.writeEnum(1, ZLinkChannelEnvelope.KIND_REQUEST);
        cos.flush();

        byte[] wire = out.toByteArray();
        for (boolean captureFlow : new boolean[] {false, true}) {
            Header expected = decodeWithGeneratedProto(wire, captureFlow);
            assertParityDecode(wire, captureFlow, expected);
        }
    }

    @Test
    void decodeRejectsTruncatedInputsMatchingGenerated() {
        Header full =
                new Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders",
                        "Create",
                        "application/json",
                        "corr-123",
                        "2027-01-02T00:00:05.000Z",
                        "topic-1",
                        null,
                        null,
                        "src-1",
                        Map.of("k1", "v1", "한글", "값"),
                        VALID_FLOW_ID,
                        ZLinkFlowOrigin.INBOUND);
        byte[] wire = encodeWithGeneratedProto(full);

        // Every truncated prefix must match generated accept/reject
        for (int len = 0; len < wire.length; len++) {
            byte[] prefix = Arrays.copyOf(wire, len);
            assertMatchesGeneratedAcceptOrReject(prefix, true, "prefix len=" + len);
            assertMatchesGeneratedAcceptOrReject(prefix, false, "prefix len=" + len);
        }
    }

    @Test
    void decodeRejectsInvalidUtf8AndMalformedWireInputsMatchingGenerated() throws Exception {
        byte[][] badUtf8Payloads = {
            {(byte) 0x80}, // lone continuation
            {(byte) 0xBF}, // lone continuation
            {(byte) 0xC0, (byte) 0xAF}, // overlong 2-byte
            {(byte) 0xC1, (byte) 0x80}, // overlong 2-byte
            {(byte) 0xC2}, // truncated 2-byte
            {(byte) 0xC2, 0x41}, // invalid continuation
            {(byte) 0xE0, (byte) 0x80, (byte) 0x80}, // overlong 3-byte
            {(byte) 0xE0, (byte) 0x9F, (byte) 0xBF}, // overlong 3-byte
            {(byte) 0xED, (byte) 0xA0, (byte) 0x80}, // UTF-16 high surrogate
            {(byte) 0xED, (byte) 0xBF, (byte) 0xBF}, // UTF-16 low surrogate
            {(byte) 0xE2, (byte) 0x82}, // truncated 3-byte
            {(byte) 0xF0, (byte) 0x80, (byte) 0x80, (byte) 0x80}, // overlong 4-byte
            {(byte) 0xF4, (byte) 0x90, (byte) 0x80, (byte) 0x80}, // > U+10FFFF
            {(byte) 0xF5, (byte) 0x80, (byte) 0x80, (byte) 0x80}, // > U+10FFFF
            {(byte) 0xF0, (byte) 0x9F, (byte) 0x98}, // truncated 4-byte
        };

        for (byte[] bad : badUtf8Payloads) {
            // Invalid UTF-8 in channelName
            byte[] inChannel = buildRawHeaderWithStringField(2, bad);
            assertRejectedByBoth(inChannel, false, "bad UTF-8 in channelName");

            // Invalid UTF-8 in flowId must be rejected even when captureFlow=false
            byte[] inFlowId = buildRawHeaderWithStringField(9, bad);
            assertRejectedByBoth(inFlowId, false, "bad UTF-8 in flowId (captureFlow=false)");
            assertRejectedByBoth(inFlowId, true, "bad UTF-8 in flowId (captureFlow=true)");

            // Invalid UTF-8 in an earlier overwritten repeated field must still be rejected
            ByteArrayOutputStream rep = new ByteArrayOutputStream();
            CodedOutputStream cos = CodedOutputStream.newInstance(rep);
            cos.writeEnum(1, ZLinkChannelEnvelope.KIND_COMMAND);
            cos.writeByteArray(2, bad);
            cos.writeString(2, "valid-channel");
            cos.writeString(3, "Move");
            cos.writeString(4, "application/json");
            cos.flush();
            assertRejectedByBoth(rep.toByteArray(), false, "bad UTF-8 in overwritten field");

            // Invalid UTF-8 in metadata value
            ByteArrayOutputStream metaOut = new ByteArrayOutputStream();
            CodedOutputStream mcos = CodedOutputStream.newInstance(metaOut);
            mcos.writeString(1, "k");
            mcos.writeByteArray(2, bad);
            mcos.flush();
            ByteArrayOutputStream hdrOut = new ByteArrayOutputStream();
            CodedOutputStream hcos = CodedOutputStream.newInstance(hdrOut);
            hcos.writeEnum(1, ZLinkChannelEnvelope.KIND_COMMAND);
            hcos.writeByteArray(13, metaOut.toByteArray());
            hcos.flush();
            assertRejectedByBoth(hdrOut.toByteArray(), false, "bad UTF-8 in metadata value");
        }

        // Malformed wire syntax cases
        byte[][] malformedWire = {
            {0x00}, // tag 0
            {0x02, 0x00}, // field number 0, wire type 2
            {0x0E}, // invalid wire type 6
            {0x0F}, // invalid wire type 7
            {0x0C}, // unmatched END_GROUP
            {0x08, (byte) 0x80}, // truncated varint
            { // 11-byte varint (malformed)
                0x08,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                (byte) 0x80,
                0x01
            },
            { // negative length varint
                0x12,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                (byte) 0xFF,
                0x01
            },
            {0x08, 0x01, (byte) 0x85, 0x01, 0x01, 0x02}, // truncated fixed32
            {0x08, 0x01, (byte) 0x81, 0x01, 0x01, 0x02, 0x03}, // truncated fixed64
            {0x08, 0x01, (byte) 0x83, 0x01}, // unclosed START_GROUP
        };
        for (int i = 0; i < malformedWire.length; i++) {
            assertRejectedByBoth(malformedWire[i], true, "malformedWire[" + i + "]");
        }
    }

    @Test
    void decodedFieldsSurviveInputBufferOverwriteAndScratchReuse() {
        Header first =
                new Header(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders-한글",
                        "Create",
                        "application/json",
                        "corr-first",
                        "2027-01-02T00:00:05.000Z",
                        "topic-first",
                        null,
                        null,
                        "source-first",
                        Map.of("tenant", "alpha"),
                        VALID_FLOW_ID,
                        ZLinkFlowOrigin.INBOUND);
        Header second =
                new Header(
                        ZLinkChannelEnvelope.KIND_RESPONSE,
                        "other",
                        "Other",
                        "application/octet-stream",
                        "corr-second",
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of("tenant", "beta"),
                        null,
                        null);

        byte[] firstWire = ZLinkChannelEnvelope.encodeHeaderBytes(first);
        ByteBuffer directFirst = ByteBuffer.allocateDirect(firstWire.length);
        directFirst.put(firstWire).flip();

        Header decodedFirst = ZLinkChannelEnvelope.decodeHeader(directFirst, true);

        // Overwrite the received direct buffer and decode a second direct buffer to clobber scratch
        for (int i = 0; i < directFirst.capacity(); i++) {
            directFirst.put(i, (byte) 0x55);
        }
        byte[] secondWire = ZLinkChannelEnvelope.encodeHeaderBytes(second);
        ByteBuffer directSecond = ByteBuffer.allocateDirect(secondWire.length);
        directSecond.put(secondWire).flip();
        Header decodedSecond = ZLinkChannelEnvelope.decodeHeader(directSecond, false);

        assertEquals(first, decodedFirst);
        assertEquals(second, decodedSecond);
    }

    @Test
    void duplicateMetadataKeyWithValidCorrelationPreservesHeaderDecodeException() {
        byte[] wire =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType("application/json")
                        .setCorrelationId("corr-dup-meta")
                        .addMetadata(MetadataEntry.newBuilder().setKey("a").setValue("1"))
                        .addMetadata(MetadataEntry.newBuilder().setKey("a").setValue("2"))
                        .build()
                        .toByteArray();
        var ex =
                assertThrows(
                        ZLinkChannelEnvelope.HeaderDecodeException.class,
                        () -> ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(wire), false));
        assertNotNull(ex.header());
        assertEquals("corr-dup-meta", ex.header().correlationId());
    }

    private static byte[] buildRawHeaderWithStringField(int fieldNumber, byte[] rawBytes)
            throws Exception {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        CodedOutputStream cos = CodedOutputStream.newInstance(out);
        cos.writeEnum(1, ZLinkChannelEnvelope.KIND_COMMAND);
        cos.writeByteArray(fieldNumber, rawBytes);
        cos.flush();
        return out.toByteArray();
    }

    private static void assertRejectedByBoth(byte[] wire, boolean captureFlow, String label) {
        assertThrows(
                Exception.class,
                () -> decodeWithGeneratedProto(wire, captureFlow),
                "generated should reject: " + label);
        ByteBuffer direct = ByteBuffer.allocateDirect(wire.length).put(wire).flip();
        ZLinkFrameworkException ex =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> ZLinkChannelEnvelope.decodeHeader(direct, captureFlow),
                        "direct should reject: " + label);
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, ex.kind(), label);
        assertEquals(0, direct.position(), label + " position restored");
    }

    private static void assertMatchesGeneratedAcceptOrReject(
            byte[] wire, boolean captureFlow, String label) {
        Header expected = null;
        boolean generatedRejected = false;
        try {
            expected = decodeWithGeneratedProto(wire, captureFlow);
        } catch (Exception ignored) {
            generatedRejected = true;
        }
        if (generatedRejected) {
            ByteBuffer direct = ByteBuffer.allocateDirect(wire.length).put(wire).flip();
            ZLinkFrameworkException ex =
                    assertThrows(
                            ZLinkFrameworkException.class,
                            () -> ZLinkChannelEnvelope.decodeHeader(direct, captureFlow),
                            "direct should reject like generated: " + label);
            assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, ex.kind(), label);
            assertEquals(0, direct.position(), label);
        } else {
            assertParityDecode(wire, captureFlow, expected);
        }
    }

    private static void assertParityDecode(byte[] wire, boolean captureFlow, Header expected) {
        // Heap ByteBuffer with non-zero arrayOffset and position
        byte[] padded = new byte[wire.length + 7];
        System.arraycopy(wire, 0, padded, 3, wire.length);
        ByteBuffer slicedHeap = ByteBuffer.wrap(padded, 3, wire.length).slice();
        assertEquals(expected, ZLinkChannelEnvelope.decodeHeader(slicedHeap, captureFlow));
        assertEquals(slicedHeap.limit(), slicedHeap.position());

        // Direct read-only ByteBuffer (matching native Message.dataBuffer())
        ByteBuffer direct =
                ByteBuffer.allocateDirect(wire.length).put(wire).flip().asReadOnlyBuffer();
        assertEquals(expected, ZLinkChannelEnvelope.decodeHeader(direct, captureFlow));
        assertEquals(direct.limit(), direct.position());
    }

    private static byte[] encodeWithGeneratedProto(Header header) {
        ChannelHeader.Builder b =
                ChannelHeader.newBuilder()
                        .setKindValue(header.kind())
                        .setChannelName(header.channelName())
                        .setMessageName(header.messageName())
                        .setContentType(header.contentType());
        if (header.correlationId() != null) b.setCorrelationId(header.correlationId());
        if (header.deadline() != null) b.setDeadline(header.deadline());
        if (header.errorCode() != null) b.setErrorCode(header.errorCode());
        if (header.errorMessage() != null) b.setErrorMessage(header.errorMessage());
        if (header.flowId() != null) b.setFlowId(header.flowId());
        if (header.flowOrigin() != null) {
            b.setFlowOriginValue(ZLinkChannelEnvelope.flowOriginWireValue(header.flowOrigin()));
        }
        if (header.source() != null) b.setSource(header.source());
        if (header.topic() != null) b.setTopic(header.topic());
        if (!header.metadata().isEmpty()) {
            var entries = new ArrayList<>(header.metadata().entrySet());
            entries.sort(Map.Entry.comparingByKey(UTF8_ORDER));
            for (var entry : entries) {
                b.addMetadata(
                        MetadataEntry.newBuilder()
                                .setKey(entry.getKey())
                                .setValue(entry.getValue())
                                .build());
            }
        }
        return b.build().toByteArray();
    }

    private static Header decodeWithGeneratedProto(byte[] wire, boolean captureFlow)
            throws InvalidProtocolBufferException {
        CodedInputStream input = CodedInputStream.newInstance(wire, 0, wire.length);
        ChannelHeader proto = ChannelHeader.parser().parseFrom(input);
        input.checkLastTagWas(0);
        Map<String, String> metadata = new LinkedHashMap<>();
        int metadataBytes = 0;
        for (MetadataEntry entry : proto.getMetadataList()) {
            var clean =
                    entry.getUnknownFields().asMap().isEmpty()
                            ? entry
                            : entry.toBuilder()
                                    .setUnknownFields(UnknownFieldSet.getDefaultInstance())
                                    .build();
            metadataBytes +=
                    CodedOutputStream.computeMessageSize(
                            ChannelHeader.METADATA_FIELD_NUMBER, clean);
            if (metadata.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "duplicate", null);
            }
        }
        boolean hasFlowId = captureFlow && proto.hasFlowId();
        boolean hasFlowOrigin = captureFlow && proto.hasFlowOrigin();
        String flowId = hasFlowId ? proto.getFlowId() : null;
        ZLinkFlowOrigin origin =
                hasFlowOrigin
                        ? ZLinkChannelEnvelope.flowOriginFromWire(proto.getFlowOriginValue())
                        : null;
        Header h =
                new Header(
                        proto.getKindValue(),
                        proto.getChannelName(),
                        proto.getMessageName(),
                        proto.getContentType(),
                        proto.hasCorrelationId() ? proto.getCorrelationId() : null,
                        proto.hasDeadline() ? proto.getDeadline() : null,
                        proto.hasTopic() ? proto.getTopic() : null,
                        proto.hasErrorCode() ? proto.getErrorCode() : null,
                        proto.hasErrorMessage() ? proto.getErrorMessage() : null,
                        proto.hasSource() ? proto.getSource() : null,
                        metadata,
                        flowId,
                        origin);
        ZLinkChannelEnvelope.validateHeader(
                h, captureFlow, hasFlowId, hasFlowOrigin, metadataBytes);
        return h;
    }
}
