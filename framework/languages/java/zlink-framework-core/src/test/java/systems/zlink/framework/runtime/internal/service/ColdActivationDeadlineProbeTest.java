package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import zlink.framework.service.v1.ServiceWireV1;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.ByteBuffer;
import java.util.List;

final class ColdActivationDeadlineProbeTest {
    @Test
    void targetAcceptsCanonicalColdActivationDeadline() {
        long deadline = System.currentTimeMillis() + 1000;
        var cold = new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                RoutingId.from("owner"), 1, "spot", "mesh", "type", "descriptor", deadline);
        var request = new ZLinkServiceM6BWireCodec.InstanceSpotMessage( cold, true, 1, RoutingId.from("source"), null, true, 1, 1, 1L);
        try (var payload = Message.from("{}")) {
            var frames = ZLinkRouteMeshApplicationWire.bytes(
                    ZLinkRouteMeshApplicationWire.instance(request, MetadataFrame.getDefaultInstance()), List.of(payload));
            var record = assertDoesNotThrow(() -> read(frames.getFirst(), frames.get(1).length),
                    "target decoder must accept canonical route case 2 carrying the activation deadline");
            assertEquals(deadline, record.getInstanceSpot().getRoute().getCase2().getDeadlineUnixMs());
            var decodedRequest = ZLinkRouteMeshApplicationWire.instance(record.getInstanceSpot());
            assertArrayEquals(frames.getFirst(),
                    ZLinkRouteMeshApplicationWire.instance(decodedRequest, MetadataFrame.getDefaultInstance()).toByteArray());

            var send = record.getInstanceSpot().toBuilder()
                    .setOperationKind(ServiceWireV1.InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND)
                    .clearReplyRoute();
            var sendRecord = record.toBuilder().setInstanceSpot(send).build();
            var decodedSend = ZLinkRouteMeshApplicationWire.instance(
                    read(sendRecord.toByteArray(), frames.get(1).length).getInstanceSpot());
            assertFalse(decodedSend.request());
            assertEquals(1, decodedSend.operationHigh());
            assertEquals(1, decodedSend.operationLow());

            send.setOperation(ServiceWireV1.OperationId.getDefaultInstance());
            byte[] invalid = record.toBuilder().setInstanceSpot(send).build().toByteArray();
            assertThrows(ZLinkServiceWireException.class, () -> read(invalid, frames.get(1).length),
                    "cold send must retain a nonzero operation identity");
        }
    }

    private static ServiceWireV1.ServiceRecord read(byte[] bytes, int payloadLength) {
        var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(bytes));
        ZLinkServiceM6AWireCodec.validateRecord(record, 2, payloadLength);
        return record;
    }
}
