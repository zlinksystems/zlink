package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.ByteBuffer;
import java.util.Arrays;

final class ZLinkServiceMessageFollowWireCodecTest {
    private final ZLinkServiceMessageFollowWireCodec codec =
            new ZLinkServiceMessageFollowWireCodec();

    @Test
    void actorNoticeRoundTripsWithExactGeneratedHead() {
        var source =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 11, RoutingId.from("source-node"), 12, 13, 14);
        var target =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 11, RoutingId.from("target-node"), 15, 16, 17);
        var notice =
                new ZLinkServiceMessageFollowWireCodec.Notice(
                        source, target, 1, 3, 4096, 21, 22, 23);

        byte[] encoded = codec.encode(notice);
        var head = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded));
        assertEquals(ServiceRecord.CommandCase.MESSAGE_FOLLOW, head.getCommandCase());
        assertEquals(1, head.getMessageFollow().getRoute().getHopCount());
        assertEquals(encoded.length, ZLinkRecordCodec.PREFIX_BYTES + head.getSerializedSize());
        assertEquals(notice, codec.decode(encoded));
        assertArrayEquals(encoded, codec.encode(codec.decode(encoded)));
    }

    @Test
    void spotNoticeRoundTripsAndRejectsMixedRouteKinds() {
        var spot =
                new ZLinkServiceMessageFollowWireCodec.SpotRoute(
                        "spot", 3, RoutingId.from("node"), 4, 5, 6);
        var notice =
                new ZLinkServiceMessageFollowWireCodec.Notice(
                        spot, spot, 8, 1024, 16L * 1024L * 1024L, 1, 0, 0);
        assertEquals(notice, codec.decode(codec.encode(notice)));

        var actor =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        "actor", 3, RoutingId.from("node"), 4, 5, 6);
        assertThrows(
                ZLinkServiceWireException.class,
                () -> new ZLinkServiceMessageFollowWireCodec.Notice(actor, spot, 1, 0, 0, 1, 0, 0));
    }

    @Test
    void highBitTargetGenerationRoundTripsAsAnOpaqueU64() {
        long highBit = Long.MIN_VALUE;
        var route =
                new ZLinkServiceMessageFollowWireCodec.SpotRoute(
                        "spot", 3, RoutingId.from("node"), highBit, 5, 6);
        var notice = new ZLinkServiceMessageFollowWireCodec.Notice(route, route, 1, 0, 0, 1, 2, 3);
        assertEquals(notice, codec.decode(codec.encode(notice)));
    }

    @Test
    void rejectsMissingRouteTruncationTrailingBytesAndZeroOperation() {
        var route =
                new ZLinkServiceMessageFollowWireCodec.SpotRoute(
                        "spot", 3, RoutingId.from("node"), 4, 5, 6);
        byte[] encoded =
                codec.encode(
                        new ZLinkServiceMessageFollowWireCodec.Notice(
                                route, route, 1, 0, 0, 7, 8, 0));

        var missingRoute =
                ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(encoded)).toBuilder();
        missingRoute.getMessageFollowBuilder().clearRoute();
        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        codec.decode(
                                systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                        missingRoute.build().toByteArray())));

        byte[] trailing = Arrays.copyOf(encoded, encoded.length + 1);
        assertThrows(ZLinkServiceWireException.class, () -> codec.decode(trailing));

        byte[] shortBody = Arrays.copyOf(encoded, encoded.length - 1);
        assertThrows(ZLinkServiceWireException.class, () -> codec.decode(shortBody));

        assertThrows(
                ZLinkServiceWireException.class,
                () ->
                        new ZLinkServiceMessageFollowWireCodec.Notice(
                                route, route, 1, 0, 0, 0, 0, 0));
    }
}
