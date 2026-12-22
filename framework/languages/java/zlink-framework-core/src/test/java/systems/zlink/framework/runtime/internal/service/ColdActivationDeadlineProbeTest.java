package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;

final class ColdActivationDeadlineProbeTest {
    // Independent protoc 25.1 encodings for the fixed deadline and operation below.
    private static final String ROUTE =
            "0a3712350a056f776e65721101000000000000001a0473706f7422046d657368"
                    + "2a0474797065320a64657363726970746f723880d095ffbc31"
                    + "1101000000000000001a06736f75726365";
    private static final String DESCRIPTOR =
            "4a380a175a4c696e6b4672616d65776f726b4d756c746970617274"
                    + "121d6170706c69636174696f6e2f782d7a6c696e6b2d6d756c746970617274";

    @Test
    void targetAcceptsCanonicalColdActivationDeadline() {
        long deadline = 1_700_000_000_000L;
        var cold =
                new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                        RoutingId.from("owner"), 1, "spot", "mesh", "type", "descriptor", deadline);
        var request =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        cold, true, 1, RoutingId.from("source"), null, true, 1, 1, 1L);
        try (var payload = Message.from("{}")) {
            var frames =
                    ZLinkRouteMeshApplicationWire.bytes(
                            ZLinkRouteMeshApplicationWire.instance(
                                    request, MetadataFrame.getDefaultInstance()),
                            List.of(payload));
            var hex = HexFormat.of();
            byte[] expected =
                    hex.parseHex(
                            "ba029701"
                                    + ROUTE
                                    + "2803320b09010000000000000010013a020801"
                                    + DESCRIPTOR);
            byte[] body = hex.parseHex("00000001000000027b7d");
            assertEquals(1, frames.size());
            assertArrayEquals(
                    systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                            expected, body),
                    frames.getFirst());
            var record =
                    assertDoesNotThrow(
                            () -> read(expected, body),
                            "target decoder must accept canonical route case 2 carrying the activation deadline");
            assertEquals(
                    deadline, record.getInstanceSpot().getRoute().getCase2().getDeadlineUnixMs());
            var decodedRequest = ZLinkRouteMeshApplicationWire.instance(record.getInstanceSpot());
            assertArrayEquals(
                    expected,
                    ZLinkRouteMeshApplicationWire.instance(
                                    decodedRequest, MetadataFrame.getDefaultInstance())
                            .toByteArray());

            byte[] send =
                    hex.parseHex(
                            "ba029301" + ROUTE + "2802320b0901000000000000001001" + DESCRIPTOR);
            var decodedSend =
                    ZLinkRouteMeshApplicationWire.instance(read(send, body).getInstanceSpot());
            assertFalse(decodedSend.request());
            assertEquals(1, decodedSend.operationHigh());
            assertEquals(1, decodedSend.operationLow());

            byte[] invalid =
                    hex.parseHex(
                            "ba029301" + ROUTE + "2802320b0900000000000000001000" + DESCRIPTOR);
            assertThrows(
                    ZLinkServiceWireException.class,
                    () -> read(invalid, body),
                    "cold send must retain a nonzero operation identity");
        }
    }

    private static ServiceWireV1.ServiceRecord read(byte[] protobuf, byte[] payload) {
        return ZLinkServiceM6AWireCodec.decodeRecord(
                ByteBuffer.wrap(
                        systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                protobuf, payload)));
    }
}
