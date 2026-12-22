package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkChannelEnvelopeEncodeAllocationTest {
    private static final int SAMPLES = 100;

    @Test
    void encodeChannelRecordAllocatesNoHeaderEncodingOrLambdas() throws Exception {
        JfrAllocations.runInChild(Probe.class);
    }

    @Test
    void encodeChannelRecordMatchesLegacyEncodeRecordBytes() {
        var names =
                new ZLinkChannelEnvelope.PreparedNames(
                        "orders", "Create", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
        byte[][] payloads = {
            "{\"id\":1}".getBytes(StandardCharsets.UTF_8), new byte[0],
        };
        List<ZLinkChannelEnvelope.Header> headers =
                List.of(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                "orders",
                                "Create",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_REQUEST,
                                "orders",
                                "Create",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of("b", "2", "a", "1"),
                                null));
        for (byte[] payload : payloads) {
            for (var header : headers) {
                assertMatchesLegacy(header, payload, names);
                assertMatchesLegacy(header, payload, null);
            }
        }
    }

    private static void assertMatchesLegacy(
            ZLinkChannelEnvelope.Header header,
            byte[] payload,
            ZLinkChannelEnvelope.PreparedNames names) {
        List<Message> legacy = ZLinkChannelEnvelope.encodeRecord(header, Message.from(payload));
        try (Message direct =
                ZLinkChannelEnvelope.encodeChannelRecord(
                        header,
                        ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                        null,
                        names,
                        null)) {
            byte[] expected = copy(legacy.getFirst().dataBuffer());
            byte[] actual = copy(direct.dataBuffer());
            assertArrayEquals(expected, actual);
        } finally {
            legacy.forEach(Message::close);
        }
    }

    @Test
    void encodeChannelRecordPropagatesPayloadCloseFailureOnce() {
        var header =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "orders",
                        "Create",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        byte[] payload = "{\"id\":1}".getBytes(StandardCharsets.UTF_8);
        IllegalStateException closeFailure = new IllegalStateException("payload close failure");
        AtomicInteger closeCalls = new AtomicInteger();
        var body =
                ZLinkFrameworkMultipartView.owned(
                        new ZLinkFrameworkMultipartView.EncodedPart() {
                            @Override
                            public int size() {
                                return payload.length;
                            }

                            @Override
                            public ByteBuffer buffer() {
                                return ByteBuffer.wrap(payload).asReadOnlyBuffer();
                            }

                            @Override
                            public void writeTo(ByteBuffer target) {
                                target.put(payload);
                            }

                            @Override
                            public void close() {
                                closeCalls.incrementAndGet();
                                throw closeFailure;
                            }
                        });
        IllegalStateException thrown =
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                ZLinkChannelEnvelope.encodeChannelRecord(
                                        header, body, null, null, null));
        assertSame(closeFailure, thrown);
        assertEquals(0, thrown.getSuppressed().length);
        assertEquals(1, closeCalls.get());
    }

    private static byte[] copy(ByteBuffer buffer) {
        ByteBuffer dup = buffer.duplicate();
        byte[] out = new byte[dup.remaining()];
        dup.get(out);
        return out;
    }

    public static final class Probe {
        private Probe() {}

        public static void main(String[] args) throws Exception {
            var names =
                    new ZLinkChannelEnvelope.PreparedNames(
                            "orders", "Move", ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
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

            // Warm up PreparedNames cache outside recording.
            for (int i = 0; i < 16; i++) {
                try (Message m =
                        ZLinkChannelEnvelope.encodeChannelRecord(
                                header,
                                ZLinkFrameworkMultipartView.owned(Message.from(payload)),
                                null,
                                names,
                                null)) {
                    assertEquals(
                            ZLinkRecordCodec.CHANNEL, ZLinkRecordCodec.peekKind(m.dataBuffer()));
                }
            }

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    try (Message m =
                                            ZLinkChannelEnvelope.encodeChannelRecord(
                                                    header,
                                                    ZLinkFrameworkMultipartView.owned(
                                                            Message.from(payload)),
                                                    null,
                                                    names,
                                                    null)) {
                                        if (m.size() == 0) throw new AssertionError();
                                    }
                                }
                            });

            String headerEncodingType = ZLinkChannelEnvelope.class.getName() + "$HeaderEncoding";
            long messageAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(Message.class.getName()));
            long headerEncodingAllocs =
                    JfrAllocations.count(events, e -> e.type().equals(headerEncodingType));
            long lambdaAllocs =
                    JfrAllocations.count(
                            events,
                            e ->
                                    e.type().contains("$$Lambda")
                                            && (e.type()
                                                            .startsWith(
                                                                    ZLinkChannelEnvelope.class
                                                                            .getName())
                                                    || e.type()
                                                            .startsWith(
                                                                    ZLinkRecordCodec.class
                                                                            .getName())));

            System.out.println(
                    "ENCODE_ALLOC samples="
                            + SAMPLES
                            + " messageAllocs="
                            + messageAllocs
                            + " headerEncodingAllocs="
                            + headerEncodingAllocs
                            + " lambdaAllocs="
                            + lambdaAllocs);
            assertTrue(
                    messageAllocs >= SAMPLES,
                    "expected positive control Message allocations >= "
                            + SAMPLES
                            + ", got "
                            + messageAllocs);
            assertEquals(
                    0,
                    headerEncodingAllocs,
                    "encodeChannelRecord must not allocate HeaderEncoding");
            assertEquals(
                    0,
                    lambdaAllocs,
                    "encodeChannelRecord must not allocate Envelope/RecordCodec lambdas");
        }
    }
}
