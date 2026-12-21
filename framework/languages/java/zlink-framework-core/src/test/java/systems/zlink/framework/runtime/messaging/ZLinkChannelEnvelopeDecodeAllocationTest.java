package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.testsupport.JfrAllocations;

import zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader;
import zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

final class ZLinkChannelEnvelopeDecodeAllocationTest {
    private static final int SAMPLES = 100;

    @Test
    void emptyMetadataDecodeRecordAllocatesNoHashMapOrHeadDuplicate() throws Exception {
        JfrAllocations.runInChild(Probe.class);
    }

    @Test
    void decodeRecordLeavesHeadPositionUnchangedWhilePublicDecodeHeaderConsumes() {
        var header =
                new ZLinkChannelEnvelope.Header(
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
                        null);
        byte[] payload = "hello".getBytes(StandardCharsets.UTF_8);
        try (Message record =
                ZLinkChannelEnvelope.encodeChannelRecord(
                        header,
                        ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                        null,
                        null,
                        null)) {
            var ranges =
                    ZLinkRecordCodec.messages(List.of(record))
                            .requireKind(ZLinkRecordCodec.CHANNEL);
            int before = ranges.head().position();
            int limitBefore = ranges.head().limit();
            var decoded = ZLinkChannelEnvelope.decodeRecord(ranges, false);
            assertEquals(header, decoded.header());
            assertTrue(decoded.header().metadata().isEmpty());
            assertEquals(before, ranges.head().position());
            assertEquals(limitBefore, ranges.head().limit());
            byte[] decodedPayload = new byte[decoded.payload().remaining()];
            decoded.payload().duplicate().get(decodedPayload);
            assertArrayEquals(payload, decodedPayload);

            ByteBuffer headCopy = ranges.head().duplicate();
            int headLimit = headCopy.limit();
            assertEquals(header, ZLinkChannelEnvelope.decodeHeader(headCopy, false));
            assertEquals(headLimit, headCopy.position());
            assertEquals(headLimit, headCopy.limit());
        }

        byte[] invalidHeader = new byte[] {0x00, 0x00, (byte) 0xFF, (byte) 0xFF, 0x01, 0x02};
        ByteBuffer offsetHead = ByteBuffer.allocate(invalidHeader.length + 4);
        offsetHead.position(2);
        offsetHead.put(invalidHeader);
        offsetHead.flip().position(2);
        int failStart = offsetHead.position();
        int failLimit = offsetHead.limit();
        assertThrows(
                ZLinkFrameworkException.class,
                () -> ZLinkChannelEnvelope.decodeHeader(offsetHead, false));
        assertEquals(failStart, offsetHead.position());
        assertEquals(failLimit, offsetHead.limit());

        ByteBuffer invalidRecord =
                ByteBuffer.allocate(5 + invalidHeader.length)
                        .put((byte) ZLinkRecordCodec.CHANNEL)
                        .putInt(invalidHeader.length)
                        .put(invalidHeader)
                        .flip();
        var invalidRanges =
                ZLinkRecordCodec.decode(invalidRecord).requireKind(ZLinkRecordCodec.CHANNEL);
        int recordFailStart = invalidRanges.head().position();
        int recordFailLimit = invalidRanges.head().limit();
        assertThrows(
                ZLinkFrameworkException.class,
                () -> ZLinkChannelEnvelope.decodeRecord(invalidRanges, false));
        assertEquals(recordFailStart, invalidRanges.head().position());
        assertEquals(recordFailLimit, invalidRanges.head().limit());
    }

    @Test
    void nonEmptyMetadataValidatesDuplicatesAndSizeBoundary() {
        ChannelHeader duplicateProto =
                ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_COMMAND)
                        .setChannelName("orders")
                        .setMessageName("Create")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .addMetadata(MetadataEntry.newBuilder().setKey("a").setValue("1"))
                        .addMetadata(MetadataEntry.newBuilder().setKey("a").setValue("2"))
                        .build();
        assertThrows(
                ZLinkFrameworkException.class,
                () ->
                        ZLinkChannelEnvelope.decodeHeader(
                                ByteBuffer.wrap(duplicateProto.toByteArray()), false));

        var valid =
                new ZLinkChannelEnvelope.Header(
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
                        Map.of("z", "last", "a", "first"),
                        null,
                        null);
        byte[] encoded = ZLinkChannelEnvelope.encodeHeaderBytes(valid);
        var decoded = ZLinkChannelEnvelope.decodeHeader(ByteBuffer.wrap(encoded), false);
        assertEquals(valid.metadata(), decoded.metadata());
    }

    public static final class Probe {
        private Probe() {}

        public static void main(String[] args) throws Exception {
            var header =
                    new ZLinkChannelEnvelope.Header(
                            ZLinkChannelEnvelope.KIND_COMMAND,
                            "orders",
                            "Move",
                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            Map.of(),
                            null,
                            null);
            byte[] payload = new byte[1024];
            byte[] recordBytes;
            try (Message record =
                    ZLinkChannelEnvelope.encodeChannelRecord(
                            header,
                            ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                            null,
                            null,
                            null)) {
                ByteBuffer buf = record.dataBuffer();
                recordBytes = new byte[buf.remaining()];
                buf.duplicate().get(recordBytes);
            }
            var ranges =
                    ZLinkRecordCodec.decode(ByteBuffer.wrap(recordBytes))
                            .requireKind(ZLinkRecordCodec.CHANNEL);

            // Warm up once outside the recording.
            for (int i = 0; i < 16; i++) {
                ZLinkChannelEnvelope.decodeRecord(ranges, false);
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    ZLinkChannelEnvelope.decodeRecord(ranges, false);
                                }
                            });

            long recordAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type()
                                            .equals(
                                                    ZLinkChannelEnvelope.ChannelRecord.class
                                                            .getName()));
            long hashMapAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type().equals("java.util.HashMap")
                                            && e.passesThrough(
                                                    ZLinkChannelEnvelope.class.getName(),
                                                    "fromProto"));
            long duplicateAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type().startsWith("java.nio.")
                                            && e.type().contains("ByteBuffer")
                                            && e.passesThrough(
                                                    ZLinkChannelEnvelope.class.getName(),
                                                    "decodeRecord"));

            System.out.println(
                    "DECODE_ALLOC samples="
                            + SAMPLES
                            + " recordAllocs="
                            + recordAllocs
                            + " hashMapAllocs="
                            + hashMapAllocs
                            + " duplicateAllocs="
                            + duplicateAllocs);
            assertTrue(
                    recordAllocs >= SAMPLES,
                    "expected positive control ChannelRecord allocations >= "
                            + SAMPLES
                            + ", got "
                            + recordAllocs);
            assertEquals(0, hashMapAllocs, "empty metadata decode must not allocate HashMap");
            assertEquals(
                    0, duplicateAllocs, "decodeRecord must not allocate ByteBuffer.duplicate()");
        }
    }
}
