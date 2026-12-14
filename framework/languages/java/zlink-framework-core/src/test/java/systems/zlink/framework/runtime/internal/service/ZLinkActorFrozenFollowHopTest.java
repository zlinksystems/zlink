package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;

import zlink.framework.service.v1.ServiceWireV1;

import java.util.Map;

final class ZLinkActorFrozenFollowHopTest {
    private static final String HOP_KEY = "__zlink.messageFollowHopCount";

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7, 8})
    void writesCanonicalHopMetadata(int hop) {
        var record = encode(hop).header();
        assertEquals(hop != 0, record.hasMetadata());
        if (hop != 0) {
            assertEquals(1, record.getMetadata().getItemsCount());
            var entry = record.getMetadata().getItems(0);
            assertEquals(HOP_KEY, entry.getKey());
            assertEquals(Integer.toString(hop), entry.getValue());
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
        var before = encode(7, metadata, true);
        var forwarded = ZLinkServiceFrozenRecordCodec.withActorMessageFollowHopCount(before, 8);
        assertEquals(encode(8, metadata, true), forwarded);
        assertSame(before.payload(), forwarded.payload());
        assertEquals(
                before.header().toBuilder().clearMetadata().build(),
                forwarded.header().toBuilder().clearMetadata().build());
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

    private static WireRecord receivedRecord(String hop) {
        var base = encode(0);
        var header =
                base.header().toBuilder()
                        .setMetadata(
                                ServiceWireV1.MetadataFrame.newBuilder()
                                        .addItems(
                                                ServiceWireV1.MetadataEntry.newBuilder()
                                                        .setKey(HOP_KEY)
                                                        .setValue(hop)))
                        .build();
        return new WireRecord(header, base.payload());
    }

    private static WireRecord encode(int hop) {
        return encode(hop, Map.of(), false);
    }

    private static WireRecord encode(int hop, Map<String, String> metadata, boolean request) {
        RoutingId rid = RoutingId.from("owner");
        var authority = new ZLinkInternalMeshNode.PeerAuthorityFence(rid, 1, "owner", 1);
        var operation =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        request,
                        request ? 3L : null,
                        1,
                        2,
                        hop,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(rid, "actor", 1), 1, 1, 1));
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                authority,
                authority,
                operation,
                metadata,
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", new byte[] {1}));
    }
}
