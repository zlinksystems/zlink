package systems.zlink.framework.runtime.streams;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.util.EnumSet;
import java.util.Map;
import java.util.Optional;

final class ZLinkStreamHeaderCodecTest {
    @Test
    void traceCorrelationDoesNotInventValueFromRequestSequence() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "RequestWithoutCorrelation",
                        Map.of());
        assertEquals(null, ZLinkStreamCorrelations.forTrace(request));
    }

    @Test
    void encodeDecodePreservesDotnetHeaderFields() {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        Optional.of(42L),
                        "JsonRelayReq",
                        Map.of("trace-id", "abc", "tenant", "sample"));

        ZLinkStreamHeader decoded =
                ZLinkStreamHeaderCodec.decodeOrPlain(ZLinkStreamHeaderCodec.encode(header));

        assertEquals(ZLinkStreamMessageKind.REQUEST, decoded.kind());
        assertEquals(ZLinkStreamCodec.JSON, decoded.codec());
        assertEquals(Optional.of(42L), decoded.requestSequence());
        assertEquals("JsonRelayReq", decoded.packetName());
        assertEquals(header.metadata(), decoded.metadata());
        assertTrue(decoded.flags().contains(ZLinkStreamHeaderFlag.HAS_REQUEST_SEQUENCE));
        assertTrue(decoded.flags().contains(ZLinkStreamHeaderFlag.HAS_METADATA));
        assertTrue(decoded.flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
    }

    @Test
    void headerProtocol_matchesConnectorGoldenVector() {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "Join",
                        Map.of("trace", "abc"));

        byte[] encoded = ZLinkStreamHeaderCodec.encode(header);

        assertArrayEquals(
                hex(
                        "f2 02 01 03 00 00 00 00 00 00 00 07 04 4a 6f 69 6e "
                                + "00 0c 01 05 74 72 61 63 65 00 03 61 62 63"),
                encoded);
        assertEquals(header, ZLinkStreamHeaderCodec.decodeOrPlain(encoded));
    }

    @Test
    void encodeDecodePreservesCorrelationId() {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        "MatchBingoReq",
                        Map.of(),
                        Optional.of("corr-java-bingo"));

        ZLinkStreamHeader decoded =
                ZLinkStreamHeaderCodec.decodeOrPlain(ZLinkStreamHeaderCodec.encode(header));

        assertEquals(ZLinkStreamMessageKind.SEND, decoded.kind());
        assertEquals(ZLinkStreamCodec.JSON, decoded.codec());
        assertEquals(Optional.empty(), decoded.requestSequence());
        assertEquals("MatchBingoReq", decoded.packetName());
        assertEquals(Optional.of("corr-java-bingo"), decoded.correlationId());
        assertTrue(decoded.flags().contains(ZLinkStreamHeaderFlag.HAS_CORRELATION_ID));
    }

    @Test
    void actorSlotRoundTripsAfterFlowTrailerAndControlRejectsIt() {
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.SEND,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "ActorPush",
                                Map.of())
                        .withActorSlot(513);

        byte[] encoded = ZLinkStreamHeaderCodec.encode(header);
        ZLinkStreamHeader decoded = ZLinkStreamHeaderCodec.decodeOrPlain(encoded);

        assertEquals(Optional.of(513), decoded.actorSlot());
        assertTrue(decoded.flags().contains(ZLinkStreamHeaderFlag.HAS_ACTOR_SLOT));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.CONTROL,
                                ZLinkStreamCodec.RAW,
                                EnumSet.of(ZLinkStreamHeaderFlag.HAS_ACTOR_SLOT),
                                Optional.empty(),
                                "$zlink.actor.bound",
                                Map.of(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(1)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                hex("f2 01 01 20 09 41 63 74 6f 72 50 75 73 68 00 00")));
    }

    @Test
    void createResponseEchoesRequestSequenceAndCorrelationId() {
        ZLinkStreamHeader request =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(7L),
                        "RequestPacket",
                        Map.of(),
                        Optional.of("corr-7"));

        ZLinkStreamHeader response =
                ZLinkStreamHeader.createResponse(
                        request,
                        ZLinkStreamCodec.JSON,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        "ReplyPacket",
                        Map.of("trace-id", "abc"));

        assertEquals(ZLinkStreamMessageKind.RESPONSE, response.kind());
        assertEquals(Optional.of(7L), response.requestSequence());
        assertEquals(Optional.of("corr-7"), response.correlationId());
        assertEquals("", response.packetName());
        assertTrue(response.flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
        assertTrue(response.flags().contains(ZLinkStreamHeaderFlag.HAS_METADATA));
    }

    @Test
    void headerRejectsWireRuleViolations() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.SEND,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.of(7L),
                                "Send",
                                Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.REQUEST,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "Request",
                                Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.RESPONSE,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "Response",
                                Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.ERROR,
                                ZLinkStreamCodec.RAW,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.of(7L),
                                "Error",
                                Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.CONTROL,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "Ping",
                                Map.of()));
    }

    @Test
    void headerRejectsInvalidWireLengths() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.REQUEST,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.of(0L),
                                "Request",
                                Map.of()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkStreamHeader(
                                ZLinkStreamMessageKind.SEND,
                                ZLinkStreamCodec.JSON,
                                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                Optional.empty(),
                                "x".repeat(256),
                                Map.of()));
    }

    @Test
    void decodeRejectsHeadersThatViolateWireRules() {
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.decodeOrPlain(hex("f2 02 01 00 04 4a 6f 69 6e")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                hex("f2 04 00 01 00 00 00 00 00 00 00 07 05 45 72 72 6f 72")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                hex("f2 03 01 01 00 00 00 00 00 00 00 07 01 52")));
    }

    private static ZLinkStreamHeader send(String name) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.SEND,
                ZLinkStreamCodec.RAW,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Optional.empty(),
                name,
                Map.of());
    }

    @Test
    void unreliableHeaderPutsChannelAndGenerationRightAfterFlags() {
        byte[] encoded = ZLinkStreamHeaderCodec.encode(send("A").asUnreliable(200, 0));

        // marker, kind 6, codec, flags, channel u8, binding_generation u16, name_len, name
        assertArrayEquals(
                new byte[] {
                    (byte) 0xF2, 6, (byte) ZLinkStreamCodec.RAW.value(), 0, (byte) 200, 0, 0, 1, 'A'
                },
                encoded);
        ZLinkStreamHeader decoded = ZLinkStreamHeaderCodec.decodeOrPlain(encoded);
        assertEquals(ZLinkStreamMessageKind.SEND, decoded.kind());
        assertEquals(new ZLinkStreamHeader.Unreliable(200, 0), decoded.unreliable().orElseThrow());
        assertEquals("A", decoded.packetName());
    }

    @Test
    void unreliableHeaderWithActorSlotCarriesTheSlotGeneration() {
        byte[] encoded =
                ZLinkStreamHeaderCodec.encode(send("A").withActorSlot(7).asUnreliable(3, 0x0102));

        assertEquals(6, encoded[1]);
        assertEquals(3, encoded[4]);
        assertEquals(0x01, encoded[5]);
        assertEquals(0x02, encoded[6]);
        ZLinkStreamHeader decoded = ZLinkStreamHeaderCodec.decodeOrPlain(encoded);
        assertEquals(7, decoded.actorSlot().orElseThrow());
        assertEquals(0x0102, decoded.unreliable().orElseThrow().bindingGeneration());
    }

    @Test
    void unreliableHeaderRulesFollowSpecSections43And45() {
        // slot without generation, generation without slot
        assertThrows(
                IllegalArgumentException.class,
                () -> send("A").withActorSlot(7).asUnreliable(1, 0));
        assertThrows(IllegalArgumentException.class, () -> send("A").asUnreliable(1, 1));
        // compressed flag
        ZLinkStreamHeader compressed =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                        Optional.empty(),
                        "A",
                        Map.of());
        assertThrows(IllegalArgumentException.class, () -> compressed.asUnreliable(1, 0));
        // only a Send can be unreliable; channel is a u8
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeader.createErrorResponse(send("A"), "").asUnreliable(1, 0));
        assertThrows(IllegalArgumentException.class, () -> send("A").asUnreliable(256, 0));
        // decode: request seq flag, compressed flag, slot flag with generation 0, truncated
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                hex("f2 06 00 01 05 00 00 00 00 00 00 00 00 07 01 41")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.decodeOrPlain(hex("f2 06 00 04 05 00 00 01 41")));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                hex("f2 06 00 20 05 00 00 01 41 00 07")));
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.decodeOrPlain(hex("f2 06 00 00 05 00")));
        // generation 1 without a slot
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.decodeOrPlain(hex("f2 06 00 00 05 00 01 01 41")));
    }

    @Test
    void kindSixOnAUdpConnectionIsADecodeError() {
        ZLinkStreamHeader unreliable = send("A").asUnreliable(1, 0);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkStreamHeaderCodec.rejectUnreliableOnDatagram(unreliable));
        ZLinkStreamHeaderCodec.rejectUnreliableOnDatagram(send("A"));
    }

    @Test
    void boundActorFrameBecomesKindSixWithSlotAndGenerationInOnePass() {
        byte[] frame = ZLinkStreamFrameCodec.encode(send("Push"), new byte[] {1, 2, 3});
        try (var slotted =
                ZLinkStreamFrameCodec.withActorSlot(
                        java.nio.ByteBuffer.wrap(frame),
                        9,
                        new ZLinkStreamHeader.Unreliable(5, 2))) {
            var decoded = ZLinkStreamFrameCodec.tryDecode(slotted.toByteArray()).orElseThrow();
            ZLinkStreamHeader header = ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header());
            assertEquals(new ZLinkStreamHeader.Unreliable(5, 2), header.unreliable().orElseThrow());
            assertEquals(9, header.actorSlot().orElseThrow());
            assertEquals("Push", header.packetName());
            assertArrayEquals(new byte[] {1, 2, 3}, decoded.body());
            // the same bytes as building the model once
            assertArrayEquals(
                    ZLinkStreamHeaderCodec.encode(send("Push").withActorSlot(9).asUnreliable(5, 2)),
                    decoded.header());
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkStreamFrameCodec.withActorSlot(
                                java.nio.ByteBuffer.wrap(frame),
                                9,
                                new ZLinkStreamHeader.Unreliable(5, 0)));
    }

    private static byte[] hex(String value) {
        String compact = value.replace(" ", "");
        byte[] bytes = new byte[compact.length() / 2];
        for (int i = 0; i < bytes.length; i++) {
            bytes[i] = (byte) Integer.parseInt(compact.substring(i * 2, i * 2 + 2), 16);
        }
        return bytes;
    }
}
