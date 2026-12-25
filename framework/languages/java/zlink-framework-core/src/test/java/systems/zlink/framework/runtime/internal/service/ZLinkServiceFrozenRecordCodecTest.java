package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataEntry;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.List;
import java.util.Map;

final class ZLinkServiceFrozenRecordCodecTest {
    @Test
    void spotRecordPreservesAcceptedSourceFenceAndReplyRoute() {
        RoutingId sourceRid = RoutingId.from("frozen-source");
        RoutingId targetRid = RoutingId.from("frozen-target");
        var operation =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        true,
                        71L,
                        73,
                        79,
                        0,
                        "source-spot",
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "target-spot", 83, targetRid, 89, 97, 101));
        var metadata =
                MetadataFrame.newBuilder()
                        .addItems(MetadataEntry.newBuilder().setKey("key").setValue("value"))
                        .build();
        var encoded =
                ZLinkServiceFrozenRecordCodec.encodeSpot(
                        fence(sourceRid, 11, "source-owner", 13),
                        fence(targetRid, 89, "target-owner", 101),
                        operation,
                        metadata,
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                "packet", "application/json", new byte[] {1, 2, 3}));

        var decoded = ZLinkServiceFrozenRecordCodec.decodeSpot(encoded);
        assertEquals(sourceRid, decoded.sourceNodeRid());
        assertEquals("source-spot", decoded.sourceSpotId().orElseThrow());
        assertEquals(71, decoded.replyRouteId().orElseThrow());
        assertEquals("target-spot", decoded.targetSpotId());
        assertEquals("packet", decoded.packetName());
        assertEquals(metadata, decoded.metadataFrame());
        assertSame(encoded.header().getMetadata(), decoded.metadataFrame());
        assertArrayEquals(new byte[] {1, 2, 3}, decoded.payload());
    }

    @Test
    void replyRouteMustFitTheNonzeroSignedRange() {
        var decoded = ZLinkServiceFrozenRecordCodec.decodeSpot(spotRequest(Long.MAX_VALUE));
        assertEquals(Long.MAX_VALUE, decoded.replyRouteId().orElseThrow());
        assertThrows(IllegalArgumentException.class, () -> spotRequest(0));
        assertThrows(IllegalArgumentException.class, () -> spotRequest(Long.MIN_VALUE));
    }

    private static ZLinkServiceFrozenRecordCodec.WireRecord spotRequest(long correlation) {
        RoutingId sourceRid = RoutingId.from("frozen-source");
        RoutingId targetRid = RoutingId.from("frozen-target");
        var operation =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        true,
                        correlation,
                        73,
                        79,
                        0,
                        "source-spot",
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                "target-spot", 83, targetRid, 89, 97, 101));
        return ZLinkServiceFrozenRecordCodec.encodeSpot(
                fence(sourceRid, 11, "source-owner", 13),
                fence(targetRid, 89, "target-owner", 101),
                operation,
                MetadataFrame.getDefaultInstance(),
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", new byte[0]));
    }

    @Test
    void boundActorRecordPreservesSessionIdentityAndCanonicalPayload() {
        RoutingId sourceRid = RoutingId.from("session-owner");
        RoutingId targetRid = RoutingId.from("actor-owner");
        RoutingId sessionRid = RoutingId.from("session");
        var operation =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        false,
                        null,
                        103,
                        107,
                        0,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(targetRid, "actor-1", 109), 113, 127, 131),
                        new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 131, 137));
        var encoded =
                ZLinkServiceFrozenRecordCodec.encodeActor(
                        fence(sourceRid, 139, "session-owner-id", 149),
                        fence(targetRid, 113, "actor-owner-id", 151),
                        operation,
                        Map.of(),
                        new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                "actor-packet", "application/octet-stream", new byte[] {5, 8, 13}));

        var decoded = ZLinkServiceFrozenRecordCodec.decodeActor(encoded);
        assertEquals("actor-1", decoded.actorId());
        assertEquals(sourceRid, decoded.sourceNodeRid());
        assertEquals(sessionRid, decoded.sourceSessionRid());
        assertTrue(decoded.replyRouteId().isEmpty());
        assertEquals("actor-packet", decoded.packetName());
        assertArrayEquals(new byte[] {5, 8, 13}, decoded.payload());
    }

    @Test
    void publishRecordSurvivesTheRelocationStreamUnchanged() throws Exception {
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", new byte[] {3, 1, 4});
        var metadata =
                MetadataFrame.newBuilder()
                        .addItems(MetadataEntry.newBuilder().setKey("key").setValue("value"))
                        .build();
        var record =
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        publishHeader(payload.descriptor()).setMetadata(metadata).build(),
                        payload.payload());

        byte[] sent = spotStream(record);
        var savedWork = ZLinkRelocationStreamFixture.decode(sent).savedWork();
        assertEquals(1, savedWork.size(), "the stream must carry the publish");
        var received = savedWork.getFirst().frozenRecord();

        assertEquals(record, received);
        assertArrayEquals(sent, spotStream(received));
        assertFalse(ZLinkServiceFrozenRecordCodec.isActorRecord(received));
        assertFalse(ZLinkServiceFrozenRecordCodec.mayHaveReplyRoute(received));
        var decoded = ZLinkServiceFrozenRecordCodec.decodeSpot(received);
        assertEquals(
                new ZLinkServiceFrozenRecordCodec.Publication("events", "orders"),
                decoded.publication());
        assertEquals(RoutingId.from("frozen-source"), decoded.sourceNodeRid());
        assertTrue(decoded.replyRouteId().isEmpty());
        assertEquals("packet", decoded.packetName());
        assertEquals("application/json", decoded.contentType());
        assertEquals(metadata, decoded.metadataFrame());
        assertArrayEquals(new byte[] {3, 1, 4}, decoded.payload());
    }

    @Test
    void acceptedPublishIsFrozenWithTheFieldsOtherLanguagesWrite() {
        var payload =
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "packet", "application/json", new byte[] {3, 1, 4});
        var metadata =
                MetadataFrame.newBuilder()
                        .addItems(MetadataEntry.newBuilder().setKey("key").setValue("value"))
                        .build();
        var record =
                ZLinkServiceFrozenRecordCodec.encodePublish(
                        fence(RoutingId.from("frozen-source"), 11, "source-owner", 13),
                        "events",
                        "orders",
                        metadata,
                        payload);
        assertEquals(
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        publishHeader(payload.descriptor()).setMetadata(metadata).build(),
                        payload.payload()),
                record);
        assertEquals(record, ZLinkServiceFrozenRecordCodec.withAuthorityOwnerGeneration(record, 7));
    }

    @Test
    void publishRecordIsRejectedForAnActorOrWithAReplyRoute() {
        var descriptor =
                ServiceWireV1.PayloadDescriptor.newBuilder()
                        .setPacketName("packet")
                        .setContentType("application/json")
                        .build();
        var publish =
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        publishHeader(descriptor).build(), new byte[0]);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceFrozenRecordCodec.decodeActor(publish));

        var withReply =
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        publishHeader(descriptor)
                                .setReplyRoute(
                                        ServiceWireV1.FrozenReplyRoute.newBuilder()
                                                .setCase3(
                                                        ServiceWireV1.FrozenReplyRoute.Case3
                                                                .newBuilder()
                                                                .setReplyRouteId(7)))
                                .build(),
                        new byte[0]);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceFrozenRecordCodec.decodeSpot(withReply));
    }

    @Test
    void kindsARelocationDoesNotCarryStayRejected() {
        for (var body :
                List.of(
                        ServiceWireV1.FrozenRecordBody.getDefaultInstance(),
                        ServiceWireV1.FrozenRecordBody.newBuilder()
                                .setCase1(ServiceWireV1.FrozenRecordBody.Case1.getDefaultInstance())
                                .build(),
                        ServiceWireV1.FrozenRecordBody.newBuilder()
                                .setCase3(ServiceWireV1.FrozenRecordBody.Case3.getDefaultInstance())
                                .build(),
                        ServiceWireV1.FrozenRecordBody.newBuilder()
                                .setCase11(
                                        ServiceWireV1.FrozenRecordBody.Case11.getDefaultInstance())
                                .build())) {
            var record =
                    new ZLinkServiceFrozenRecordCodec.WireRecord(
                            ServiceWireV1.FrozenRecord.newBuilder().setBody(body).build(),
                            new byte[0]);
            assertFalse(ZLinkServiceFrozenRecordCodec.isCanonical(record));
            assertFalse(ZLinkServiceFrozenRecordCodec.isActorRecord(record));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ZLinkServiceFrozenRecordCodec.decodeSpot(record));
        }
    }

    /** The fields the C++ relocation envelope codec writes for a queued publish. */
    private static ServiceWireV1.FrozenRecord.Builder publishHeader(
            ServiceWireV1.PayloadDescriptor descriptor) {
        return ServiceWireV1.FrozenRecord.newBuilder()
                .setSource(
                        ServiceWireV1.FrozenSourceIdentity.newBuilder()
                                .setCase1(
                                        ServiceWireV1.FrozenSourceIdentity.Case1.newBuilder()
                                                .setSourceNodeRid(
                                                        com.google.protobuf.ByteString.copyFrom(
                                                                RoutingId.from("frozen-source")
                                                                        .toBytes()))
                                                .setSourceNodeGeneration(11)
                                                .setSourceOwnerId("source-owner")
                                                .setSourceOwnerLeaseGeneration(13)))
                .setBody(
                        ServiceWireV1.FrozenRecordBody.newBuilder()
                                .setCase7(
                                        ServiceWireV1.FrozenRecordBody.Case7.newBuilder()
                                                .setChannelName("events")
                                                .setTopic("orders")
                                                .setPayloadDescriptor(descriptor)));
    }

    private static byte[] spotStream(ZLinkServiceFrozenRecordCodec.WireRecord record)
            throws java.io.IOException {
        var writer =
                new ZLinkServiceRelocationEnvelopeCodec.Writer(
                        ServiceWireV1.RelocationId.newBuilder().setHigh(1).setLow(9).build(),
                        ServiceWireV1.RelocationObjectIdentity.newBuilder()
                                .setCase2(
                                        ServiceWireV1.RelocationObjectIdentity.Case2.newBuilder()
                                                .setSpotId("target-spot")
                                                .setSpotObjectGeneration(1)
                                                .setExpectedAuthorityOwnerGeneration(1))
                                .build(),
                        1);
        writer.writeApplicationState(1, false, null);
        writer.writeJournal(1, 1, record);
        return writer.finish();
    }

    private static ZLinkInternalMeshNode.PeerAuthorityFence fence(
            RoutingId rid, long nodeGeneration, String ownerId, long ownerLeaseGeneration) {
        return new ZLinkInternalMeshNode.PeerAuthorityFence(
                rid, nodeGeneration, ownerId, ownerLeaseGeneration);
    }
}
