package systems.zlink.framework.runtime.messaging;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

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
        byte[] payload = "{\"id\":1}".getBytes(StandardCharsets.UTF_8);
        for (var header :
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
                                null))) {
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
                legacy.forEach(Message::close);
            }
        }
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
                    assertEquals(ZLinkRecordCodec.CHANNEL, ZLinkRecordCodec.peekKind(m.dataBuffer()));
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

            String headerEncodingType =
                    ZLinkChannelEnvelope.class.getName() + "$HeaderEncoding";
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
                            + " headerEncodingAllocs="
                            + headerEncodingAllocs
                            + " lambdaAllocs="
                            + lambdaAllocs);
            assertEquals(
                    0, headerEncodingAllocs, "encodeChannelRecord must not allocate HeaderEncoding");
            assertEquals(
                    0,
                    lambdaAllocs,
                    "encodeChannelRecord must not allocate Envelope/RecordCodec lambdas");
        }
    }
}
