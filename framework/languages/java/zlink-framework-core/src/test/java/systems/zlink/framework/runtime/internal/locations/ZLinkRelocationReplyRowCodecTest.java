package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator.RelocationDataLostException;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;

final class ZLinkRelocationReplyRowCodecTest {
    private static final String MAX_UINT64 = "18446744073709551615";

    @Test
    void roundTripsMaximumUnsignedLeaseGenerations() {
        var row =
                new ZLinkRelocationReplyRow(
                        new UUID(1, 2),
                        ZLinkAuthorityKeyCodec.actor("actor"),
                        new ZLinkRelocationReplyRow.Source("source", -1L, "61", -1L),
                        "00000000000000000000000000000001",
                        "1",
                        new ZLinkLocationOwnerToken("writer", Long.parseUnsignedLong(MAX_UINT64)),
                        State.ACCEPTED,
                        null);
        var decoded = ZLinkRelocationReplyRow.decode(row.key(), row.encode());
        assertEquals(-1L, decoded.source().leaseGeneration());
        assertEquals(-1L, decoded.source().nodeGeneration());
        assertEquals(MAX_UINT64, Long.toUnsignedString(decoded.writer().leaseGeneration()));
    }

    @Test
    void rejectsZeroSourceGenerations() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new ZLinkRelocationReplyRow.Source("source", 0, "61", 1));
        assertThrows(
                IllegalArgumentException.class,
                () -> new ZLinkRelocationReplyRow.Source("source", 1, "61", 0));
    }

    @Test
    void rejectsUnknownWireStateAndOutOfRangeGenerationAsDataLost() {
        var row =
                new ZLinkRelocationReplyRow(
                        new UUID(1, 2),
                        ZLinkAuthorityKeyCodec.actor("actor"),
                        new ZLinkRelocationReplyRow.Source("source", -1L, "61", 1),
                        "00000000000000000000000000000001",
                        "1",
                        new ZLinkLocationOwnerToken("writer", 1),
                        State.ACCEPTED,
                        null);
        String encoded = new String(row.encode(), StandardCharsets.UTF_8);
        for (String invalid :
                List.of(
                        encoded.replace("\"accepted\"", "\"invalid\""),
                        encoded.replace(MAX_UINT64, "18446744073709551616"))) {
            assertThrows(
                    RelocationDataLostException.class,
                    () ->
                            ZLinkRelocationReplyRow.decode(
                                    row.key(), invalid.getBytes(StandardCharsets.UTF_8)));
        }
    }
}
