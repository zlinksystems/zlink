package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.Map;

final class ZLinkAcceptedJournalTestRecords {
    private ZLinkAcceptedJournalTestRecords() {}

    static WireRecord actor(
            String actorId,
            long replyRouteId,
            String packetName,
            Map<String, String> metadata,
            byte[] payload) {
        return actor(
                actorId,
                replyRouteId,
                metadata,
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        packetName, "application/zlink-framework-json-v1", payload));
    }

    static WireRecord actorMultipart(String actorId, ZLinkStreamHeader header, byte[] payload) {
        try (Message headerPart = Message.from(ZLinkStreamHeaderCodec.encode(header));
                Message payloadPart = Message.from(payload)) {
            return actor(
                    actorId,
                    header.requestSequence().orElse(0L),
                    Map.of(),
                    ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                            java.util.List.of(headerPart, payloadPart)));
        }
    }

    private static WireRecord actor(
            String actorId,
            long replyRouteId,
            Map<String, String> metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload applicationPayload) {
        RoutingId nodeRid = RoutingId.from("journal-node");
        var owner = new ZLinkInternalMeshNode.PeerAuthorityFence(nodeRid, 1, "journal-owner", 1);
        var operation =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        replyRouteId != 0,
                        replyRouteId == 0 ? null : replyRouteId,
                        1,
                        2,
                        0,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(nodeRid, actorId, 1), 1, 1, 1),
                        new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                RoutingId.from("journal-session"), 1, 1));
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                owner,
                owner,
                operation,
                metadata,
                applicationPayload);
    }

    static WireRecord spot(
            String sourceSpotId,
            String targetSpotId,
            long replyRouteId,
            String packetName,
            Map<String, String> metadata,
            byte[] payload) {
        return spot(sourceSpotId, targetSpotId, replyRouteId, packetName, metadata, payload, 2);
    }

    static WireRecord spot(
            String sourceSpotId,
            String targetSpotId,
            long replyRouteId,
            String packetName,
            Map<String, String> metadata,
            byte[] payload,
            long operationLow) {
        return spot(
                sourceSpotId,
                targetSpotId,
                replyRouteId,
                metadata,
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        packetName, "application/zlink-framework-json-v1", payload),
                operationLow);
    }

    static WireRecord spotMultipart(
            String sourceSpotId,
            String targetSpotId,
            long replyRouteId,
            java.util.List<Message> parts) {
        return spot(
                sourceSpotId,
                targetSpotId,
                replyRouteId,
                Map.of(),
                ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts),
                2);
    }

    private static WireRecord spot(
            String sourceSpotId,
            String targetSpotId,
            long replyRouteId,
            Map<String, String> metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload applicationPayload,
            long operationLow) {
        RoutingId nodeRid = RoutingId.from("journal-node");
        var owner = new ZLinkInternalMeshNode.PeerAuthorityFence(nodeRid, 1, "journal-owner", 1);
        var operation =
                new ZLinkServiceM6BWireCodec.SpotMessage(
                        replyRouteId != 0,
                        replyRouteId == 0 ? null : replyRouteId,
                        1,
                        operationLow,
                        0,
                        sourceSpotId,
                        new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                targetSpotId, 1, nodeRid, 1, 1, 1));
        return ZLinkServiceFrozenRecordCodec.encodeSpot(
                owner,
                owner,
                operation,
                metadata(metadata),
                applicationPayload);
    }

    private static MetadataFrame metadata(Map<String, String> metadata) {
        return systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata.copyOf(metadata).frame();
    }
}
