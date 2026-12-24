package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.HexFormat;

final class ZLinkServiceAuthorityPayloadCodecTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test
    void spotAuthorityNodeGenerationMustBeInPositiveLongRange() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        var state = ZLinkServiceAuthorityPayloadCodec.State.READY;
        var node = RoutingId.from("node");
        for (long generation : new long[] {1, Long.MAX_VALUE}) {
            var user =
                    codec.encodeUser(
                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                            "room",
                            "spot",
                            "owner",
                            1,
                            "mesh",
                            node,
                            generation);
            var instance =
                    codec.encodeInstance(
                            ZLinkServiceAuthorityPayloadCodec.State.READY,
                            "room",
                            "spot",
                            "owner",
                            1,
                            "mesh",
                            node,
                            generation);
            assertEquals(generation, codec.decode(user).orElseThrow().nodeGeneration());
            assertEquals(generation, codec.decode(instance).orElseThrow().nodeGeneration());
        }
        for (long generation : new long[] {0, Long.MIN_VALUE, -1}) {
            var user = codec.encodeUser(state, "room", "spot", "owner", 1, "mesh", node, 1);
            var instance = codec.encodeInstance(state, "room", "spot", "owner", 1, "mesh", node, 1);
            for (byte[] encoded : new byte[][] {user, instance}) {
                int generationOffset =
                        encoded.length - Integer.BYTES - 2 * (1 + Integer.BYTES) - Long.BYTES;
                ByteBuffer.wrap(encoded).putLong(generationOffset, generation);
                updateChecksum(encoded);
                assertTrue(codec.decode(encoded).isEmpty());
            }
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            codec.encodeUser(
                                    state, "room", "spot", "owner", 1, "mesh", node, generation));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            codec.encodeInstance(
                                    state, "room", "spot", "owner", 1, "mesh", node, generation));
        }
    }

    @Test
    void rejectsLegacyActivationPointerWithValidChecksum() throws IOException {
        byte[] encoded = HexFormat.of().parseHex(goldenEncodedHex());
        var codec = new ZLinkServiceAuthorityPayloadCodec();

        assertTrue(codec.decode(encoded).isEmpty());
    }

    @Test
    void instanceAuthorityRequiresZeroPresenceAndZeroLength() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        for (var state : ZLinkServiceAuthorityPayloadCodec.State.values()) {
            var payload =
                    codec.encodeInstance(
                            state, "room", "spot", "owner", 1, "mesh", RoutingId.from("node"), 1);
            int offset = payload.length - Integer.BYTES - 5;
            assertArrayEquals(
                    new byte[5], java.util.Arrays.copyOfRange(payload, offset, offset + 5));
            assertArrayEquals(payload, codec.encode(codec.decode(payload).orElseThrow()));
            payload[offset] = 1;
            updateChecksum(payload);
            assertTrue(codec.decode(payload).isEmpty());
            payload[offset] = 0;
            payload[offset + 4] = 1;
            updateChecksum(payload);
            assertTrue(codec.decode(payload).isEmpty());
        }
    }

    @Test
    void readyUserSpotRoundTripsIntoDurableRouteFields() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        String spotId = "spot-17";
        RoutingId nodeRid = RoutingId.from("node-b");

        byte[] payload =
                codec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        "game.player",
                        spotId,
                        "owner-b",
                        31,
                        "game",
                        nodeRid,
                        17);

        var decoded = codec.decode(payload).orElseThrow();
        assertInstanceOf(ZLinkServiceAuthorityPayloadCodec.UserSpotAuthority.class, decoded);
        assertTrue(decoded.user().isPresent());
        assertTrue(decoded.instance().isEmpty());
        assertEquals(ZLinkServiceAuthorityPayloadCodec.State.READY, decoded.state());
        assertEquals("game.player", decoded.stableType());
        assertEquals(spotId, decoded.spotId());
        assertEquals("owner-b", decoded.ownerId());
        assertEquals(31, decoded.ownerLeaseGeneration());
        assertEquals("game", decoded.meshName());
        assertEquals(nodeRid, decoded.nodeRid());
        assertEquals(17, decoded.nodeGeneration());
    }

    private static void updateChecksum(byte[] payload) {
        var checksum = new java.util.zip.CRC32C();
        int checksumOffset = payload.length - Integer.BYTES;
        checksum.update(payload, 0, checksumOffset);
        long value = checksum.getValue();
        for (int shift = 24; shift >= 0; shift -= 8) {
            payload[checksumOffset++] = (byte) (value >>> shift);
        }
    }

    @Test
    void spotIdUsesUtf8TextRatherThanTransportRoutingIdentity() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        String spotId = "room/서울:alpha";

        var decoded =
                codec.decode(
                                codec.encodeUser(
                                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                                        "game.room",
                                        spotId,
                                        "owner-b",
                                        31,
                                        "game",
                                        RoutingId.from("node-b"),
                                        17))
                        .orElseThrow();

        assertEquals(spotId, decoded.spotId());
    }

    @Test
    void corruptedAuthorityNeverEntersDurableRouteCache() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        byte[] payload =
                codec.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                        "game.player",
                        "spot-17",
                        "owner-b",
                        31,
                        "game",
                        RoutingId.from("node-b"),
                        17);
        payload[payload.length - 1] ^= 1;

        assertTrue(codec.decode(payload).isEmpty());
    }

    @Test
    void spotAuthorityKeyUsesCanonicalLengthAndEscaping() {
        assertEquals("zla1:s:3:a%3Ab", ZLinkAuthorityKeyCodec.spot("a:b"));
    }

    @Test
    void spotIdUsesExactUtf8IdentityAndEnforcesByteBoundary() {
        assertNotEquals(ZLinkAuthorityKeyCodec.spot("Room"), ZLinkAuthorityKeyCodec.spot("room"));
        assertNotEquals(
                ZLinkAuthorityKeyCodec.spot("\u00e9"), ZLinkAuthorityKeyCodec.spot("e\u0301"));
        assertEquals("zla1:s:255:" + "a".repeat(255), ZLinkAuthorityKeyCodec.spot("a".repeat(255)));
        assertThrows(IllegalArgumentException.class, () -> ZLinkAuthorityKeyCodec.spot(""));
        assertThrows(
                IllegalArgumentException.class, () -> ZLinkAuthorityKeyCodec.spot("a".repeat(256)));
        assertThrows(IllegalArgumentException.class, () -> ZLinkAuthorityKeyCodec.spot("\u0000"));
    }

    @Test
    void everyLifecycleStateDecodesIntoTheSemanticSpotVariant() {
        var codec = new ZLinkServiceAuthorityPayloadCodec();
        for (ZLinkServiceAuthorityPayloadCodec.State state :
                ZLinkServiceAuthorityPayloadCodec.State.values()) {
            var user =
                    codec.decode(
                                    codec.encodeUser(
                                            state,
                                            "game.user",
                                            "user",
                                            "owner",
                                            1,
                                            "mesh",
                                            RoutingId.from("node"),
                                            2))
                            .orElseThrow();
            var instance =
                    codec.decode(
                                    codec.encodeInstance(
                                            state,
                                            "game.instance",
                                            "instance",
                                            "owner",
                                            1,
                                            "mesh",
                                            RoutingId.from("node"),
                                            2))
                            .orElseThrow();

            assertEquals(state, user.state());
            assertTrue(user.user().isPresent());
            assertTrue(user.instance().isEmpty());
            assertEquals(state, instance.state());
            assertTrue(instance.instance().isPresent());
            assertTrue(instance.user().isEmpty());
            assertEquals("instance", instance.spotId());
        }
    }

    private static String goldenEncodedHex() throws IOException {
        try (InputStream resource =
                ZLinkServiceAuthorityPayloadCodecTest.class.getResourceAsStream(
                        "/durable-authority-v1.json")) {
            if (resource == null) {
                throw new IllegalStateException("durable authority golden fixture was not found");
            }
            JsonNode fixture = JSON.readTree(resource);
            assertEquals(
                    "authority-payload-v1",
                    fixture.path("format").asText(),
                    "durable authority golden format");
            assertTrue(
                    fixture.path("consumers").isArray(),
                    "durable authority golden consumers must be an array");
            boolean hasJvmConsumer = false;
            for (JsonNode consumer : fixture.path("consumers")) {
                if ("jvm".equals(consumer.asText())) {
                    hasJvmConsumer = true;
                    break;
                }
            }
            assertTrue(hasJvmConsumer, "durable authority golden must include the jvm consumer");
            JsonNode encodedHex = fixture.path("encodedHex");
            if (!encodedHex.isTextual()) {
                throw new IllegalStateException("durable authority golden encodedHex is missing");
            }
            return encodedHex.textValue();
        }
    }
}
