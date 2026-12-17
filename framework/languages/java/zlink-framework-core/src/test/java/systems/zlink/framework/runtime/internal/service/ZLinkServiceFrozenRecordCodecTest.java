package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;

import zlink.framework.service.v1.ServiceWireV1.MetadataEntry;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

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

    private static ZLinkInternalMeshNode.PeerAuthorityFence fence(
            RoutingId rid, long nodeGeneration, String ownerId, long ownerLeaseGeneration) {
        return new ZLinkInternalMeshNode.PeerAuthorityFence(
                rid, nodeGeneration, ownerId, ownerLeaseGeneration);
    }
}
