package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

final class ZLinkActorFrozenFollowHopTest {
    private static final String HOP_KEY = "__zlink.messageFollowHopCount";

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7, 8})
    void writesCanonicalHopMetadata(int hop) {
        ByteBuffer record = ByteBuffer.wrap(encode(hop));
        record.position(metadataOffset(record));
        assertEquals(hop == 0 ? 0 : 1, record.get(), "metadata presence");
        if (hop != 0) {
            assertEquals(1, record.get(), "metadata version");
            assertEquals(1, record.get(), "metadata entry count");
            byte[] key = new byte[Byte.toUnsignedInt(record.get())];
            record.get(key);
            assertEquals(HOP_KEY, new String(key, StandardCharsets.UTF_8));
            assertEquals(1, record.getShort(), "metadata value length");
            assertEquals('0' + hop, record.get(), "metadata value");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "9", "08", "-1", "x"})
    void rejectsMalformedReceivedHop(String value) {
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceFrozenRecordCodec.decodeActor(receivedRecord(value)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "8"})
    void doesNotExposeReceivedHopAsApplicationMetadata(String value) {
        assertEquals(
                Map.of(),
                ZLinkServiceFrozenRecordCodec.decodeActor(receivedRecord(value)).metadata());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7, 8})
    void restoresReceivedHopWithoutExposingInternalMetadata(int hop) {
        var decoded =
                ZLinkServiceFrozenRecordCodec.decodeActor(receivedRecord(Integer.toString(hop)));
        assertEquals(hop, decoded.messageFollowHopCount());
        assertEquals(Map.of(), decoded.metadata());
        assertEquals(1, decoded.operationHigh());
        assertEquals(2, decoded.operationLow());
        assertArrayEquals(new byte[] {1}, decoded.payload());
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 9})
    void rejectsOutOfRangeWriterHop(int hop) {
        assertThrows(IllegalArgumentException.class, () -> encode(hop));
    }

    @Test
    void replacesTheHopOnRoutedFollowWithTheOtherRecordBytesIntact() {
        Map<String, String> metadata = Map.of("key", "value");
        byte[] before = encode(7, metadata, true);
        byte[] forwarded = ZLinkServiceFrozenRecordCodec.withActorMessageFollowHopCount(before, 8);
        assertArrayEquals(encode(8, metadata, true), forwarded);
        var decoded = ZLinkServiceFrozenRecordCodec.decodeActor(forwarded);
        assertEquals(8, decoded.messageFollowHopCount());
        assertEquals(metadata, decoded.metadata());
        assertEquals(3, decoded.replyRouteId().orElseThrow());
        assertEquals(7, ZLinkServiceFrozenRecordCodec.decodeActor(before).messageFollowHopCount());
    }

    @Test
    void readsExistingRecordsWithoutHopMetadataAsZero() {
        assertEquals(
                0, ZLinkServiceFrozenRecordCodec.decodeActor(encode(0)).messageFollowHopCount());
    }

    @Test
    void rejectsAnApplicationSuppliedHop() {
        assertThrows(IllegalArgumentException.class, () -> encode(0, Map.of(HOP_KEY, "8"), false));
    }

    private static int metadataOffset(ByteBuffer record) {
        int sourceLengthOffset = 2;
        return sourceLengthOffset
                + Short.BYTES
                + Short.toUnsignedInt(record.getShort(sourceLengthOffset));
    }

    private static byte[] receivedRecord(String hop) {
        byte[] base = encode(0);
        int offset = metadataOffset(ByteBuffer.wrap(base));
        byte[] key = HOP_KEY.getBytes(StandardCharsets.UTF_8);
        byte[] value = hop.getBytes(StandardCharsets.UTF_8);
        return ByteBuffer.allocate(base.length + 5 + key.length + value.length)
                .put(base, 0, offset)
                .put((byte) 1) // metadata presence
                .put((byte) 1) // metadata frame version
                .put((byte) 1) // entry count
                .put((byte) key.length)
                .put(key)
                .putShort((short) value.length)
                .put(value)
                .put(base, offset + 1, base.length - offset - 1)
                .array();
    }

    private static byte[] encode(int hop) {
        return encode(hop, Map.of(), false);
    }

    private static byte[] encode(int hop, Map<String, String> metadata, boolean request) {
        RoutingId rid = RoutingId.from("owner");
        var authority = new ZLinkInternalMeshNode.PeerAuthorityFence(rid, 1, "owner", 1);
        var operation =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        request,
                        0,
                        request ? 3L : null,
                        1,
                        2,
                        hop,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(rid, "actor", 1), 1, 1, 1));
        var wire = new ZLinkServiceM6AWireCodec();
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                authority,
                authority,
                operation,
                metadata,
                wire.encodeApplicationPayload(
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                "packet", "application/json", new byte[] {1})));
    }
}
