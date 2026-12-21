package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.testsupport.JfrAllocations;

import zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader;
import zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

final class ZLinkChannelEnvelopeFastPathTest {
    private static final int SAMPLES = 100;

    @Test
    void requestAndReplyCorrelationOnlyEncodingMatchesProtobufBytesAndRoundTrips() {
        int[] kinds = {ZLinkChannelEnvelope.KIND_REQUEST, ZLinkChannelEnvelope.KIND_RESPONSE};
        String[] corrIds = {
            "a",
            "0123456789abcdef0123456789abcdef",
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
        };
        var names =
                new ZLinkChannelEnvelope.PreparedNames(
                        "orders", "Create", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
        byte[] payload = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);

        for (int kind : kinds) {
            for (String corrId : corrIds) {
                var header =
                        new ZLinkChannelEnvelope.Header(
                                kind,
                                "orders",
                                "Create",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                corrId,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null);
                byte[] expected =
                        ChannelHeader.newBuilder()
                                .setKindValue(kind)
                                .setChannelName("orders")
                                .setMessageName("Create")
                                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                .setCorrelationId(corrId)
                                .build()
                                .toByteArray();

                // Warm PreparedNames prefix cache and verify both cache-miss and cache-hit calls.
                byte[] encodedNoCache = ZLinkChannelEnvelope.encodeHeaderBytes(header);
                byte[] encodedCached = ZLinkChannelEnvelope.encodeHeaderBytes(header, names);
                assertArrayEquals(expected, encodedNoCache);
                assertArrayEquals(expected, encodedCached);

                // Round-trip heap buffer.
                ByteBuffer heap = ByteBuffer.wrap(encodedCached);
                assertEquals(header, ZLinkChannelEnvelope.decodeHeader(heap, false));
                assertEquals(heap.limit(), heap.position());

                // Round-trip direct buffer.
                ByteBuffer direct = ByteBuffer.allocateDirect(encodedCached.length + 4);
                direct.position(2);
                direct.put(encodedCached);
                direct.flip().position(2);
                assertEquals(header, ZLinkChannelEnvelope.decodeHeader(direct, false));
                assertEquals(direct.limit(), direct.position());

                // Verify encodeChannelRecord header bytes match too.
                try (Message record =
                        ZLinkChannelEnvelope.encodeChannelRecord(
                                header,
                                ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                                null,
                                names,
                                null)) {
                    var ranges =
                            ZLinkRecordCodec.decode(record.dataBuffer())
                                    .requireKind(ZLinkRecordCodec.CHANNEL);
                    byte[] recordHead = new byte[ranges.head().remaining()];
                    ranges.head().duplicate().get(recordHead);
                    assertArrayEquals(expected, recordHead);
                    assertEquals(header, ZLinkChannelEnvelope.decodeRecord(ranges, false).header());
                }
            }
        }
    }

    @Test
    void decodeHeaderMatchesProtobufForFastPathAndFallbackCases() {
        List<ChannelHeader> fastAndUnicode =
                List.of(
                        ChannelHeader.newBuilder()
                                .setKindValue(ZLinkChannelEnvelope.KIND_COMMAND)
                                .setChannelName("orders")
                                .setMessageName("Submit")
                                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                .build(),
                        ChannelHeader.newBuilder()
                                .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                                .setChannelName("")
                                .setMessageName("")
                                .setContentType("")
                                .setCorrelationId("abc-123")
                                .build(),
                        ChannelHeader.newBuilder()
                                .setKindValue(ZLinkChannelEnvelope.KIND_RESPONSE)
                                .setChannelName("주문")
                                .setMessageName("생성")
                                .setContentType("application/json; charset=utf-8")
                                .setCorrelationId("0123456789abcdef0123456789abcdef")
                                .build());

        for (ChannelHeader proto : fastAndUnicode) {
            byte[] wire = proto.toByteArray();
            ZLinkChannelEnvelope.Header decodedHeap =
                    ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(wire), false);
            ByteBuffer direct = ByteBuffer.allocateDirect(wire.length);
            direct.put(wire).flip();
            ZLinkChannelEnvelope.Header decodedDirect =
                    ZLinkChannelEnvelope.decodeHeader(direct, false);
            assertEquals(proto.getKindValue(), decodedHeap.kind());
            assertEquals(proto.getChannelName(), decodedHeap.channelName());
            assertEquals(proto.getMessageName(), decodedHeap.messageName());
            assertEquals(proto.getContentType(), decodedHeap.contentType());
            assertEquals(
                    proto.hasCorrelationId() ? proto.getCorrelationId() : null,
                    decodedHeap.correlationId());
            assertEquals(decodedHeap, decodedDirect);
        }

        // Metadata fallback
        ChannelHeader withMeta =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId("req-1")
                        .addMetadata(MetadataEntry.newBuilder().setKey("k").setValue("v"))
                        .build();
        var decodedMeta =
                ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(withMeta.toByteArray()), false);
        assertEquals(Map.of("k", "v"), decodedMeta.metadata());

        // Deadline fallback
        ChannelHeader withDeadline =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId("req-2")
                        .setDeadline("2026-12-31T00:00:00Z")
                        .build();
        assertEquals(
                "2026-12-31T00:00:00Z",
                ZLinkChannelEnvelope.decodeHeader(
                                ByteBuffer.wrap(withDeadline.toByteArray()), false)
                        .deadline());

        // Flow fallback
        String flowId = "0195c0f0-0000-7000-8000-000000000001";
        ChannelHeader withFlow =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_COMMAND)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setFlowId(flowId)
                        .setFlowOriginValue(
                                ZLinkChannelEnvelope.flowOriginWireValue(ZLinkFlowOrigin.INBOUND))
                        .build();
        var decodedFlow =
                ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(withFlow.toByteArray()), true);
        assertEquals(flowId, decodedFlow.flowId());
        assertEquals(ZLinkFlowOrigin.INBOUND, decodedFlow.flowOrigin());

        // Error fallback
        ChannelHeader withError =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_ERROR)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId("req-3")
                        .setErrorCode("rejected")
                        .setErrorMessage("denied")
                        .build();
        var decodedErr =
                ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(withError.toByteArray()), false);
        assertEquals("rejected", decodedErr.errorCode());
        assertEquals("denied", decodedErr.errorMessage());

        // Unknown field fallback
        ChannelHeader withUnknown =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId("req-4")
                        .setUnknownFields(
                                UnknownFieldSet.newBuilder()
                                        .addField(
                                                99,
                                                UnknownFieldSet.Field.newBuilder()
                                                        .addLengthDelimited(
                                                                ByteString.copyFromUtf8("extra"))
                                                        .build())
                                        .build())
                        .build();
        var decodedUnknown =
                ZLinkChannelEnvelope.decodeHeader(
                        ByteBuffer.wrap(withUnknown.toByteArray()), false);
        assertEquals("req-4", decodedUnknown.correlationId());

        // Empty correlationId fallback preserves HeaderDecodeException semantics.
        byte[] emptyCorr =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId("")
                        .build()
                        .toByteArray();
        ZLinkFrameworkException emptyCorrErr =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(emptyCorr), false));
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, emptyCorrErr.kind());

        // Truncated bytes fallback preserves buffer position and PROTOCOL_ERROR.
        byte[] valid = withMeta.toByteArray();
        byte[] truncated = Arrays.copyOf(valid, valid.length - 2);
        ByteBuffer truncatedBuf = ByteBuffer.wrap(truncated);
        ZLinkFrameworkException truncatedErr =
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> ZLinkChannelEnvelope.decodeHeader(truncatedBuf, false));
        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, truncatedErr.kind());
        assertEquals(0, truncatedBuf.position());

        // Invalid UTF-8 byte fallback preserves PROTOCOL_ERROR.
        byte[] badUtf8 = {
            (byte) ((ChannelHeader.KIND_FIELD_NUMBER << 3) | 0),
            (byte) ZLinkChannelEnvelope.KIND_REQUEST,
            (byte) ((ChannelHeader.CHANNEL_NAME_FIELD_NUMBER << 3) | 2),
            (byte) 2,
            (byte) 0xFF,
            (byte) 0xFE
        };
        ByteBuffer badUtf8Buf = ByteBuffer.wrap(badUtf8);
        assertNotNull(
                assertThrows(
                        ZLinkFrameworkException.class,
                        () -> ZLinkChannelEnvelope.decodeHeader(badUtf8Buf, false)));
        assertEquals(0, badUtf8Buf.position());
    }

    @Test
    void warmRequestAndReplyEncodeAndDecodeAllocateNoChannelHeader() throws Exception {
        JfrAllocations.runInChild(AllocationProbe.class);
    }

    public static final class AllocationProbe {
        private AllocationProbe() {}

        public static void main(String[] args) throws Exception {
            var names =
                    new ZLinkChannelEnvelope.PreparedNames(
                            "orders", "Move", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
            var request =
                    new ZLinkChannelEnvelope.Header(
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            "orders",
                            "Move",
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            "0123456789abcdef0123456789abcdef",
                            null,
                            null,
                            null,
                            null,
                            null,
                            Map.of(),
                            null,
                            null);
            var reply = ZLinkChannelEnvelope.reply(request);
            byte[] payload = new byte[64];
            byte[] requestWire = ZLinkChannelEnvelope.encodeHeaderBytes(request, names);
            byte[] replyWire = ZLinkChannelEnvelope.encodeHeaderBytes(reply, names);
            ByteBuffer requestDirect = ByteBuffer.allocateDirect(requestWire.length);
            requestDirect.put(requestWire).flip();
            ByteBuffer replyDirect = ByteBuffer.allocateDirect(replyWire.length);
            replyDirect.put(replyWire).flip();

            // Warm up PreparedNames cache and fast path.
            for (int i = 0; i < 32; i++) {
                try (Message m =
                        ZLinkChannelEnvelope.encodeChannelRecord(
                                request,
                                ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                                null,
                                names,
                                null)) {
                    if (m.size() == 0) throw new AssertionError();
                }
                ZLinkChannelEnvelope.encodeHeaderBytes(reply, names);
                requestDirect.position(0);
                replyDirect.position(0);
                ZLinkChannelEnvelope.decodeHeader(requestDirect, false);
                ZLinkChannelEnvelope.decodeHeader(replyDirect, false);
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    try (Message m =
                                            ZLinkChannelEnvelope.encodeChannelRecord(
                                                    request,
                                                    ZLinkFrameworkMultipartView.owned(
                                                            Message.from(payload)),
                                                    null,
                                                    names,
                                                    null)) {
                                        if (m.size() == 0) throw new AssertionError();
                                    }
                                    ZLinkChannelEnvelope.encodeHeaderBytes(reply, names);
                                    requestDirect.position(0);
                                    replyDirect.position(0);
                                    ZLinkChannelEnvelope.decodeHeader(requestDirect, false);
                                    ZLinkChannelEnvelope.decodeHeader(replyDirect, false);
                                }
                            });

            String channelHeaderType = ChannelHeader.class.getName();
            String channelHeaderBuilderType = ChannelHeader.Builder.class.getName();
            long messageAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(Message.class.getName()));
            long headerAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(channelHeaderType));
            long builderAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(channelHeaderBuilderType));

            System.out.println(
                    "HEADER_FASTPATH_ALLOC samples="
                            + SAMPLES
                            + " messageAllocs="
                            + messageAllocs
                            + " channelHeaderAllocs="
                            + headerAllocs
                            + " channelHeaderBuilderAllocs="
                            + builderAllocs);
            assertTrue(
                    messageAllocs >= SAMPLES,
                    "expected positive control Message allocations >= "
                            + SAMPLES
                            + ", got "
                            + messageAllocs);
            assertEquals(
                    0,
                    headerAllocs,
                    "warm request/reply encode+decode must not allocate ChannelHeader");
            assertEquals(
                    0,
                    builderAllocs,
                    "warm request/reply encode+decode must not allocate ChannelHeader.Builder");
        }
    }

    @Test
    void nextCorrelationIdIsUniqueAsciiAndRoundTripsThroughEnvelope() {
        int count = 10_000;
        Set<String> seen = HashSet.newHashSet(count);
        for (int i = 0; i < count; i++) {
            String correlationId = ZLinkServiceOperationIds.nextCorrelationId();
            assertEquals(16, correlationId.length());
            for (int j = 0; j < correlationId.length(); j++) {
                char c = correlationId.charAt(j);
                assertTrue(
                        (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'),
                        "correlationId must be lowercase hex ASCII: " + correlationId);
            }
            assertTrue(seen.add(correlationId), "duplicate correlationId: " + correlationId);
        }

        String correlationId = ZLinkServiceOperationIds.nextCorrelationId();
        var names =
                new ZLinkChannelEnvelope.PreparedNames(
                        "orders", "Create", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
        byte[] payload = "{\"ok\":true}".getBytes(StandardCharsets.UTF_8);
        var header =
                ZLinkChannelEnvelope.createWithCorrelationId(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "orders",
                        "Create",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null,
                        correlationId);
        assertTrue(header.canCorrelateReply());
        byte[] expected =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId(correlationId)
                        .build()
                        .toByteArray();
        try (Message record =
                ZLinkChannelEnvelope.encodeChannelRecord(
                        header,
                        ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                        null,
                        names,
                        null)) {
            var ranges =
                    ZLinkRecordCodec.decode(record.dataBuffer())
                            .requireKind(ZLinkRecordCodec.CHANNEL);
            byte[] recordHead = new byte[ranges.head().remaining()];
            ranges.head().duplicate().get(recordHead);
            assertArrayEquals(expected, recordHead);
            assertEquals(header, ZLinkChannelEnvelope.decodeRecord(ranges, false).header());
        }
    }

    @Test
    void requestCorrelationIdGenerationAndEncodeAllocatesNoUuid() throws Exception {
        JfrAllocations.runInChild(CorrelationIdAllocationProbe.class);
    }

    public static final class CorrelationIdAllocationProbe {
        private CorrelationIdAllocationProbe() {}

        public static void main(String[] args) throws Exception {
            var names =
                    new ZLinkChannelEnvelope.PreparedNames(
                            "orders", "Move", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
            byte[] payload = new byte[64];

            // Warm up PreparedNames cache and fast path.
            for (int i = 0; i < 32; i++) {
                String correlationId = ZLinkServiceOperationIds.nextCorrelationId();
                var request =
                        ZLinkChannelEnvelope.createWithCorrelationId(
                                ZLinkChannelEnvelope.KIND_REQUEST,
                                "orders",
                                "Move",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null,
                                correlationId);
                try (Message m =
                        ZLinkChannelEnvelope.encodeChannelRecord(
                                request,
                                ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                                null,
                                names,
                                null)) {
                    if (m.size() == 0) throw new AssertionError();
                }
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    String correlationId =
                                            ZLinkServiceOperationIds.nextCorrelationId();
                                    var request =
                                            ZLinkChannelEnvelope.createWithCorrelationId(
                                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                                    "orders",
                                                    "Move",
                                                    ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                                    null,
                                                    Map.of(),
                                                    null,
                                                    correlationId);
                                    try (Message m =
                                            ZLinkChannelEnvelope.encodeChannelRecord(
                                                    request,
                                                    ZLinkFrameworkMultipartView.owned(
                                                            Message.from(payload)),
                                                    null,
                                                    names,
                                                    null)) {
                                        if (m.size() == 0) throw new AssertionError();
                                    }
                                }
                            });

            long messageAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(Message.class.getName()));
            long uuidAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(UUID.class.getName()));

            System.out.println(
                    "CORRELATION_ID_ALLOC samples="
                            + SAMPLES
                            + " messageAllocs="
                            + messageAllocs
                            + " uuidAllocs="
                            + uuidAllocs);
            assertTrue(
                    messageAllocs >= SAMPLES,
                    "expected positive control Message allocations >= "
                            + SAMPLES
                            + ", got "
                            + messageAllocs);
            assertEquals(
                    0,
                    uuidAllocs,
                    "request correlationId generation and encode must not allocate java.util.UUID");
        }
    }
}
