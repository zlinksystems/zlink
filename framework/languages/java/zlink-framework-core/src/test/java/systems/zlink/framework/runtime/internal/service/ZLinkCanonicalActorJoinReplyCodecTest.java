package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedOutputStream;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.HexFormat;

final class ZLinkCanonicalActorJoinReplyCodecTest {
    private static final int JOIN =
            ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_JOIN_VALUE;

    @Test
    void sharedCanonicalVectorsRoundTripByteForByte() throws Exception {
        var fixture = fixture("actor-join-reply-v2.json");
        var previous = fixture("actor-join-reply-v1.json");
        assertEquals(4, fixture.path("canonical").size());
        for (var entry : fixture.path("canonical")) {
            String name = entry.path("name").asText();
            var legacy = byName(previous, name);
            long correlation = Long.parseUnsignedLong(legacy.path("correlation").asText());
            byte[] bytes = ZLinkWireFiles.serviceRecord(head(entry));
            var reply =
                    ZLinkServiceM6AWireCodec.readReply(ByteBuffer.wrap(bytes), JOIN, correlation);
            var fields = legacy.path("decoded");
            var join = reply.getTail().getCase2().getJoin();
            assertEquals(
                    fields.path("joinResult").asText().equals("accepted"), join.hasCase1(), name);
            assertEquals(correlation, reply.getCorrelation(), name);
            var spot = fields.path("spot");
            if (join.hasCase1()) {
                assertEquals(spot.path("spotId").asText(), join.getCase1().getSpotId(), name);
                assertEquals(
                        Long.parseUnsignedLong(spot.path("generation").asText()),
                        join.getCase1().getSpotObjectGeneration(),
                        name);
                assertEquals(
                        Long.parseUnsignedLong(fields.path("membershipEpoch").asText()),
                        join.getCase1().getMembershipEpoch(),
                        name);
                assertEquals(
                        fields.path("receiveChunkLimitBytes").asLong(),
                        join.getCase1().getReceiveChunkLimitBytes(),
                        name);
            } else {
                assertEquals(!spot.isMissingNode(), join.getCase2().hasSpot(), name);
                if (join.getCase2().hasSpot()) {
                    assertEquals(
                            spot.path("spotId").asText(),
                            join.getCase2().getSpot().getSpotId(),
                            name);
                    assertEquals(
                            Long.parseUnsignedLong(spot.path("generation").asText()),
                            join.getCase2().getSpot().getSpotObjectGeneration(),
                            name);
                }
            }
            var encoded =
                    ZLinkServiceM6AWireCodec.encodeReplyParts(
                            correlation, reply.getTail(), JOIN, null);
            try {
                assertEquals(1, encoded.size(), name);
                assertArrayEquals(bytes, encoded.getFirst().toByteArray(), name);
            } finally {
                Message.closeAll(encoded);
            }
            byte[] truncated = Arrays.copyOf(bytes, bytes.length - 1);
            assertThrows(IllegalArgumentException.class, () -> readReply(truncated), name);
        }
    }

    @Test
    void zeroReceiveChunkLimitRoundTripsProtobufAndFailsValidation() {
        byte[] head =
                HexFormat.of()
                        .parseHex("a2011a08071001221412120a100a0e0a0673706f742d37100118012000");
        var record = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(head));
        var accepted = record.getReply().getTail().getCase2().getJoin().getCase1();
        assertEquals(0, accepted.getReceiveChunkLimitBytes());
        assertEquals(1, accepted.getMembershipEpoch());
        assertEquals("spot-7", accepted.getSpotId());
        assertEquals(1, accepted.getSpotObjectGeneration());
        assertArrayEquals(head, record.toByteArray());
        assertThrows(
                IllegalArgumentException.class,
                () -> readReply(ZLinkWireFiles.serviceRecord(head)));
    }

    @Test
    void sharedMalformedVectorsAreRejected() throws Exception {
        var fixture = fixture("actor-join-reply-v2.json");
        assertEquals(6, fixture.path("reject").size());
        for (var entry : fixture.path("reject")) {
            byte[] bytes = ZLinkWireFiles.serviceRecord(head(entry));
            var failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> readReply(bytes),
                            entry.path("name").asText());
            assertFalse(failure.getMessage().isEmpty());
        }
        byte[] valid = head(byName(fixture, "actorJoinAcceptedTypical"));
        long correlation = ServiceWireV1.ServiceRecord.parseFrom(valid).getReply().getCorrelation();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.readReply(
                                ZLinkServiceM6AWireCodec.serviceBytes(
                                        java.util.List.of(
                                                ZLinkWireFiles.serviceRecord(valid), new byte[0])),
                                JOIN,
                                correlation));
        var message = ServiceWireV1.ServiceRecord.parseFrom(valid).getReply().toByteArray();
        var encoded = new ByteArrayOutputStream();
        var output = CodedOutputStream.newInstance(encoded);
        output.writeTag(20, 2);
        output.writeUInt32NoTag(message.length + 1);
        output.writeRawBytes(message);
        output.flush();
        assertThrows(
                IllegalArgumentException.class,
                () -> readReply(ZLinkWireFiles.serviceRecord(encoded.toByteArray())));
    }

    private static ServiceWireV1.Reply readReply(byte[] head) {
        long correlation =
                ZLinkServiceM6AWireCodec.parseHead(
                                ZLinkRecordCodec.decode(ByteBuffer.wrap(head)).head())
                        .getReply()
                        .getCorrelation();
        return ZLinkServiceM6AWireCodec.readReply(ByteBuffer.wrap(head), JOIN, correlation);
    }

    private static byte[] head(JsonNode entry) {
        return HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
    }

    private static JsonNode byName(JsonNode fixture, String name) {
        for (var entry : fixture.path("canonical")) {
            if (name.equals(entry.path("name").asText())) return entry;
        }
        throw new IllegalArgumentException("missing Join vector " + name);
    }

    private static JsonNode fixture(String name) throws Exception {
        return new ObjectMapper().readTree(Files.readString(ZLinkWireFiles.golden(name)));
    }
}
