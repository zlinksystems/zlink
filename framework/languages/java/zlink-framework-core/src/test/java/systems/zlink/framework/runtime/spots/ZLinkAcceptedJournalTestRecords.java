package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;

import zlink.framework.service.v1.ServiceWireV1;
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
                owner, owner, operation, metadata, applicationPayload);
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

    /** A record of a kind no relocation target runs. */
    static WireRecord unsupported() {
        WireRecord publish;
        try (Message payload = Message.from("payload")) {
            publish = publish("events", "orders", java.util.List.of(payload));
        }
        return new WireRecord(
                publish.header().toBuilder()
                        .setBody(
                                ServiceWireV1.FrozenRecordBody.newBuilder()
                                        .setCase1(
                                                ServiceWireV1.FrozenRecordBody.Case1.newBuilder()
                                                        .setPayloadDescriptor(
                                                                ZLinkServiceM6AWireCodec
                                                                        .multipartDescriptor())))
                        .build(),
                new byte[] {1});
    }

    /** The same record with a payload its descriptor does not describe. */
    static WireRecord undecodable(WireRecord record) {
        return new WireRecord(record.header(), new byte[] {1});
    }

    /** A publish as another node freezes it: a subscription, no target Spot, no reply route. */
    static WireRecord publish(String channelName, String topic, java.util.List<Message> parts) {
        var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
        return new WireRecord(
                ServiceWireV1.FrozenRecord.newBuilder()
                        .setSource(
                                ServiceWireV1.FrozenSourceIdentity.newBuilder()
                                        .setCase2(
                                                ServiceWireV1.FrozenSourceIdentity.Case2
                                                        .newBuilder()
                                                        .setSourceNodeRid(
                                                                com.google.protobuf.ByteString
                                                                        .copyFrom(
                                                                                RoutingId.from(
                                                                                                "journal-node")
                                                                                        .toBytes()))
                                                        .setSourceNodeGeneration(1)
                                                        .setSourceOwnerId("journal-owner")
                                                        .setSourceOwnerLeaseGeneration(1)
                                                        .setSourceSpotId("publisher-spot")))
                        .setBody(
                                ServiceWireV1.FrozenRecordBody.newBuilder()
                                        .setCase7(
                                                ServiceWireV1.FrozenRecordBody.Case7.newBuilder()
                                                        .setChannelName(channelName)
                                                        .setTopic(topic)
                                                        .setPayloadDescriptor(
                                                                payload.descriptor())))
                        .build(),
                payload.payload());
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
                owner, owner, operation, metadata(metadata), applicationPayload);
    }

    private static MetadataFrame metadata(Map<String, String> metadata) {
        return systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata.copyOf(metadata)
                .frame();
    }
}
