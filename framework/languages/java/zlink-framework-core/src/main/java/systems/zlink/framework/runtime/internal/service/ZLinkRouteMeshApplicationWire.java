package systems.zlink.framework.runtime.internal.service;

import static zlink.framework.service.v1.ServiceWireV1.*;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;

/** Projects RouteMesh application bodies at the transport boundary. */
public final class ZLinkRouteMeshApplicationWire {
    private ZLinkRouteMeshApplicationWire() {}

    public static List<Message> messages(ServiceRecord record, List<Message> parts) {
        return List.of(ZLinkServiceM6AWireCodec.encodeMultipartMessage(record, parts));
    }

    public static List<byte[]> bytes(ServiceRecord record, List<Message> parts) {
        return List.of(ZLinkServiceM6AWireCodec.encodeMultipartRecord(record, parts));
    }

    public static List<byte[]> bytes(ServiceRecord record, byte[] payload) {
        return List.of(ZLinkServiceM6AWireCodec.encodeRecord(record, ByteBuffer.wrap(payload)));
    }

    public static List<Message> channelMessages(
            ServiceRecord record, MetadataFrame metadata, List<Message> parts) {
        try (Message header = channelHeaderWithMetadata(metadata, parts)) {
            return messages(record, replaceChannelHeader(parts, header));
        }
    }

    public static List<byte[]> channelBytes(
            ServiceRecord record, MetadataFrame metadata, List<Message> parts) {
        try (Message header = channelHeaderWithMetadata(metadata, parts)) {
            return bytes(record, replaceChannelHeader(parts, header));
        }
    }

    private static List<Message> replaceChannelHeader(List<Message> parts, Message header) {
        if (header == null) return parts;
        var updated = new ArrayList<>(parts);
        updated.set(0, header);
        return updated;
    }

    private static Message channelHeaderWithMetadata(MetadataFrame metadata, List<Message> parts) {
        if (!present(metadata)) return null;
        var header = ZLinkChannelEnvelope.decodeDispatchHeader(parts, true);
        var values = new LinkedHashMap<>(header.metadata());
        for (var entry : metadata.getItemsList()) values.put(entry.getKey(), entry.getValue());
        if (values.equals(header.metadata())) return null;
        return ZLinkChannelEnvelope.encodeHeader(
                new ZLinkChannelEnvelope.Header(
                        header.kind(),
                        header.channelName(),
                        header.messageName(),
                        header.contentType(),
                        header.correlationId(),
                        header.deadline(),
                        header.topic(),
                        header.errorCode(),
                        header.errorMessage(),
                        header.source(),
                        values,
                        header.flowId(),
                        header.flowOrigin()));
    }

    public static ServiceRecord node(Long correlation, MetadataFrame metadata) {
        var descriptor = ZLinkServiceM6AWireCodec.multipartDescriptor();
        var record = ServiceRecord.newBuilder();
        if (correlation == null) {
            var send = NodeSend.newBuilder().setPayloadDescriptor(descriptor);
            if (present(metadata)) send.setMetadata(metadata);
            return record.setNodeSend(send).build();
        }
        var request =
                NodeRequest.newBuilder()
                        .setCorrelation(correlation)
                        .setPayloadDescriptor(descriptor);
        if (present(metadata)) request.setMetadata(metadata);
        return record.setNodeRequest(request).build();
    }

    public static ServiceRecord channel(ByteString channel, Long correlation) {
        var descriptor = ZLinkServiceM6AWireCodec.multipartDescriptor();
        var record = ServiceRecord.newBuilder();
        return correlation == null
                ? record.setChannelSend(
                                ChannelSend.newBuilder()
                                        .setChannelNameBytes(channel)
                                        .setPayloadDescriptor(descriptor))
                        .build()
                : record.setChannelRequest(
                                ChannelRequest.newBuilder()
                                        .setChannelNameBytes(channel)
                                        .setCorrelation(correlation)
                                        .setPayloadDescriptor(descriptor))
                        .build();
    }

    public static ServiceRecord multicast(
            String channel, String topic, String source, MetadataFrame metadata) {
        var send =
                ServiceWireV1.LogicalMulticast.newBuilder()
                        .setChannelName(channel)
                        .setTopic(topic)
                        .setSourceSpotId(source)
                        .setPayloadDescriptor(ZLinkServiceM6AWireCodec.multipartDescriptor());
        if (present(metadata)) send.setMetadata(metadata);
        return ServiceRecord.newBuilder().setLogicalMulticast(send).build();
    }

    public static ServiceRecord spot(ZLinkServiceM6BWireCodec.SpotMessage message) {
        var descriptor = ZLinkServiceM6AWireCodec.multipartDescriptor();
        var operation =
                OperationId.newBuilder()
                        .setHigh(message.operationHigh())
                        .setLow(message.operationLow());
        var target = spotRoute(message.target());
        var record = ServiceRecord.newBuilder();
        if (message.request()) {
            var body =
                    SpotRequest.newBuilder()
                            .setOperation(operation)
                            .setMessageFollowHopCount(message.messageFollowHopCount())
                            .setTargetSpot(target)
                            .setPayloadDescriptor(descriptor);
            body.setCorrelation(message.correlation());
            body.setSourceSpotId(message.sourceSpotId());
            return record.setSpotRequest(body).build();
        }
        var body =
                SpotSend.newBuilder()
                        .setOperation(operation)
                        .setMessageFollowHopCount(message.messageFollowHopCount())
                        .setTargetSpot(target)
                        .setPayloadDescriptor(descriptor);
        body.setSourceSpotId(message.sourceSpotId());
        return record.setSpotSend(body).build();
    }

    public static ZLinkServiceM6BWireCodec.SpotMessage spot(ServiceRecord record) {
        if (record.hasSpotRequest()) {
            var body = record.getSpotRequest();
            return new ZLinkServiceM6BWireCodec.SpotMessage(
                    true,
                    body.getCorrelation(),
                    body.getOperation().getHigh(),
                    body.getOperation().getLow(),
                    body.getMessageFollowHopCount(),
                    body.getSourceSpotId(),
                    spotRoute(body.getTargetSpot()));
        }
        var body = record.getSpotSend();
        return new ZLinkServiceM6BWireCodec.SpotMessage(
                false,
                null,
                body.getOperation().getHigh(),
                body.getOperation().getLow(),
                body.getMessageFollowHopCount(),
                body.getSourceSpotId(),
                spotRoute(body.getTargetSpot()));
    }

    public static ServiceRecord actor(
            ZLinkServiceM6BWireCodec.ActorMessage message, MetadataFrame metadata) {
        var descriptor = ZLinkServiceM6AWireCodec.multipartDescriptor();
        var operation =
                OperationId.newBuilder()
                        .setHigh(message.operationHigh())
                        .setLow(message.operationLow());
        var target = ZLinkServiceM6BWireCodec.protobufActorRoute(message.target());
        var record = ServiceRecord.newBuilder();
        var source =
                message.sourceActor() == null
                        ? null
                        : ActorRef.newBuilder()
                                .setActorId(message.sourceActor().actorId())
                                .setGeneration(message.sourceActor().generation());
        var session = message.boundSession();
        var tail =
                session == null
                        ? null
                        : BoundSessionTail.newBuilder()
                                .setSourceSessionRid(rid(session.sourceSessionRid()))
                                .setSourceBindingGeneration(session.sourceBindingGeneration())
                                .setSourceSessionSequence(session.sourceSessionSequence());
        if (message.request()) {
            var body =
                    ActorRequest.newBuilder()
                            .setOperation(operation)
                            .setMessageFollowHopCount(message.messageFollowHopCount())
                            .setTargetActor(target)
                            .setPayloadDescriptor(descriptor);
            body.setCorrelation(message.correlation());
            if (message.deadline() != null) body.setDeadlineUnixMs(message.deadline().unixMs());
            if (source != null) body.setSourceActor(source);
            if (tail != null) body.setBoundSessionTail(tail);
            if (present(metadata)) body.setMetadata(metadata);
            return record.setActorRequest(body).build();
        }
        var body =
                ActorSend.newBuilder()
                        .setOperation(operation)
                        .setMessageFollowHopCount(message.messageFollowHopCount())
                        .setTargetActor(target)
                        .setPayloadDescriptor(descriptor);
        if (source != null) body.setSourceActor(source);
        if (tail != null) body.setBoundSessionTail(tail);
        if (present(metadata)) body.setMetadata(metadata);
        return record.setActorSend(body).build();
    }

    public static ZLinkServiceM6BWireCodec.ActorMessage actor(ServiceRecord record) {
        if (record.hasActorRequest()) {
            var body = record.getActorRequest();
            return actor(
                    body.getCorrelation(),
                    body.hasDeadlineUnixMs() ? body.getDeadlineUnixMs() : null,
                    body.getOperation(),
                    body.getMessageFollowHopCount(),
                    body.hasSourceActor() ? body.getSourceActor() : null,
                    body.getTargetActor(),
                    body.hasBoundSessionTail() ? body.getBoundSessionTail() : null);
        }
        var body = record.getActorSend();
        return actor(
                null,
                null,
                body.getOperation(),
                body.getMessageFollowHopCount(),
                body.hasSourceActor() ? body.getSourceActor() : null,
                body.getTargetActor(),
                body.hasBoundSessionTail() ? body.getBoundSessionTail() : null);
    }

    private static ZLinkServiceM6BWireCodec.ActorMessage actor(
            Long correlation,
            Long deadlineUnixMs,
            OperationId operation,
            int hop,
            ActorRef source,
            ActorRouteFence target,
            BoundSessionTail tail) {
        return new ZLinkServiceM6BWireCodec.ActorMessage(
                correlation != null,
                correlation,
                operation.getHigh(),
                operation.getLow(),
                hop,
                source == null
                        ? null
                        : new ZLinkServiceM6BWireCodec.ActorIdentity(
                                source.getActorId(), source.getGeneration()),
                ZLinkServiceM6BWireCodec.projectActorRoute(target),
                tail == null
                        ? null
                        : new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                RoutingId.from(tail.getSourceSessionRid().toByteArray()),
                                tail.getSourceBindingGeneration(),
                                tail.getSourceSessionSequence()),
                deadlineUnixMs == null
                        ? null
                        : ZLinkServiceM6BWireCodec.ActorDeadline.received(deadlineUnixMs));
    }

    public static ServiceRecord boundSession(
            ZLinkServiceM6BWireCodec.ActorRouteFence actor, long generation, int channel) {
        var body =
                BoundSessionSend.newBuilder()
                        .setActor(ZLinkServiceM6BWireCodec.protobufActorRoute(actor))
                        .setExpectedBindingGeneration(generation)
                        .setPayloadDescriptor(ZLinkServiceM6AWireCodec.multipartDescriptor());
        if (channel >= 0) body.setChannel(channel);
        return ServiceRecord.newBuilder().setBoundSessionSend(body).build();
    }

    public static ZLinkServiceM6BWireCodec.BoundSessionSend boundSession(BoundSessionSend body) {
        return new ZLinkServiceM6BWireCodec.BoundSessionSend(
                ZLinkServiceM6BWireCodec.projectActorRoute(body.getActor()),
                body.getExpectedBindingGeneration(),
                body.hasChannel() ? body.getChannel() : -1);
    }

    private static SpotRouteFence spotRoute(ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        return SpotRouteFence.newBuilder()
                .setSpotId(target.spotId())
                .setSpotObjectGeneration(target.spotGeneration())
                .setTargetNodeRid(rid(target.targetNodeRid()))
                .setTargetNodeGeneration(target.targetNodeGeneration())
                .setExpectedAuthorityOwnerGeneration(target.authorityOwnerGeneration())
                .setExpectedOwnerLeaseGeneration(target.ownerLeaseGeneration())
                .build();
    }

    private static ZLinkServiceM6BWireCodec.SpotRouteFence spotRoute(SpotRouteFence target) {
        return new ZLinkServiceM6BWireCodec.SpotRouteFence(
                target.getSpotId(),
                target.getSpotObjectGeneration(),
                RoutingId.from(target.getTargetNodeRid().toByteArray()),
                target.getTargetNodeGeneration(),
                target.getExpectedAuthorityOwnerGeneration(),
                target.getExpectedOwnerLeaseGeneration());
    }

    private static ByteString rid(RoutingId rid) {
        return ByteString.copyFrom(rid.toBytes());
    }

    public static ServiceRecord instance(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage message, MetadataFrame metadata) {
        var body =
                InstanceSpot.newBuilder()
                        .setRoute(instanceRoute(message))
                        .setSourceNodeGeneration(message.sourceNodeGeneration())
                        .setSourceNodeRid(rid(message.sourceNodeRid()))
                        .setOperationKind(
                                message.request()
                                        ? InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST
                                        : InstanceOperationKind.INSTANCE_OPERATION_KIND_SEND)
                        .setPayloadDescriptor(ZLinkServiceM6AWireCodec.multipartDescriptor());
        if (message.sourceSpotId() != null) body.setSourceSpotId(message.sourceSpotId());
        if (message.request()
                || message.route() instanceof ZLinkServiceM6BWireCodec.InstanceColdActivation)
            body.setOperation(
                    OperationId.newBuilder()
                            .setHigh(message.operationHigh())
                            .setLow(message.operationLow()));
        if (message.request())
            body.setReplyRoute(
                    InstanceReplyRoute.newBuilder().setReplyRouteId(message.replyRouteId()));
        if (present(metadata)) body.setMetadata(metadata);
        return ServiceRecord.newBuilder().setInstanceSpot(body).build();
    }

    public static ZLinkServiceM6BWireCodec.InstanceSpotMessage instance(InstanceSpot body) {
        var ready = body.getRoute().getCase1();
        var cold = body.getRoute().getCase2();
        var authority = ready.getAuthority();
        boolean isReady = body.getRoute().hasCase1();
        ZLinkServiceM6BWireCodec.InstanceRoute route =
                isReady
                        ? new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                RoutingId.from(ready.getTargetNodeRid().toByteArray()),
                                ready.getTargetNodeGeneration(),
                                ready.getTargetSpotId(),
                                authority.getObjectGeneration(),
                                authority.getOwnerId(),
                                authority.getAuthorityOwnerGeneration(),
                                authority.getLeaseGeneration(),
                                authority.getStoreVersion())
                        : new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                RoutingId.from(cold.getTargetNodeRid().toByteArray()),
                                cold.getTargetNodeGeneration(),
                                cold.getTargetSpotId(),
                                cold.getTargetMeshName(),
                                cold.getStableType(),
                                cold.getTargetDescriptorVersion(),
                                cold.getDeadlineUnixMs());
        return new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                route,
                !isReady || ready.getInstanceIntent(),
                body.getSourceNodeGeneration(),
                RoutingId.from(body.getSourceNodeRid().toByteArray()),
                body.hasSourceSpotId() ? body.getSourceSpotId() : null,
                body.getOperationKind() == InstanceOperationKind.INSTANCE_OPERATION_KIND_REQUEST,
                body.getOperation().getHigh(),
                body.getOperation().getLow(),
                body.hasReplyRoute() ? body.getReplyRoute().getReplyRouteId() : null);
    }

    private static InstanceRouteV1 instanceRoute(
            ZLinkServiceM6BWireCodec.InstanceSpotMessage message) {
        var route = InstanceRouteV1.newBuilder();
        if (message.route() instanceof ZLinkServiceM6BWireCodec.InstanceRouteFence ready) {
            return route.setCase1(
                            InstanceRouteV1.Case1.newBuilder()
                                    .setTargetNodeRid(rid(ready.targetNodeRid()))
                                    .setTargetNodeGeneration(ready.targetNodeGeneration())
                                    .setTargetSpotId(ready.targetSpotId())
                                    .setInstanceIntent(message.instanceIntent())
                                    .setAuthority(
                                            AuthorityGenerationFence.newBuilder()
                                                    .setObjectGeneration(ready.objectGeneration())
                                                    .setOwnerId(ready.ownerId())
                                                    .setAuthorityOwnerGeneration(
                                                            ready.authorityOwnerGeneration())
                                                    .setLeaseGeneration(ready.leaseGeneration())
                                                    .setStoreVersion(ready.storeVersion())))
                    .build();
        }
        var cold = (ZLinkServiceM6BWireCodec.InstanceColdActivation) message.route();
        return route.setCase2(
                        InstanceRouteV1.Case2.newBuilder()
                                .setTargetNodeRid(rid(cold.targetNodeRid()))
                                .setTargetNodeGeneration(cold.targetNodeGeneration())
                                .setTargetSpotId(cold.targetSpotId())
                                .setTargetMeshName(cold.targetMeshName())
                                .setStableType(cold.stableType())
                                .setTargetDescriptorVersion(cold.targetDescriptorVersion())
                                .setDeadlineUnixMs(cold.deadlineUnixMs()))
                .build();
    }

    public static ServiceRecord follow(
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            ZLinkServiceM6BWireCodec.SpotRouteFence target,
            MetadataFrame metadata,
            PayloadDescriptor descriptor) {
        var body =
                InstanceSpotFollow.newBuilder()
                        .setSourceNodeGeneration(follow.sourceNodeGeneration())
                        .setSourceNodeRid(rid(follow.sourceNodeRid()))
                        .setMessageFollowHopCount(follow.hop() + 1)
                        .setTargetSpot(spotRoute(target))
                        .setPayloadDescriptor(descriptor);
        if (follow.sourceSpotId() != null) body.setSourceSpotId(follow.sourceSpotId());
        if (present(metadata)) body.setMetadata(metadata);
        return ServiceRecord.newBuilder().setInstanceSpotFollow(body).build();
    }

    public static ZLinkServiceM6BWireCodec.InstanceSpotFollow follow(InstanceSpotFollow body) {
        return new ZLinkServiceM6BWireCodec.InstanceSpotFollow(
                body.getSourceNodeGeneration(),
                RoutingId.from(body.getSourceNodeRid().toByteArray()),
                body.hasSourceSpotId() ? body.getSourceSpotId() : null,
                body.getMessageFollowHopCount(),
                spotRoute(body.getTargetSpot()));
    }

    public static MetadataFrame channelMetadata(List<Message> parts) {
        var header = ZLinkChannelEnvelope.tryDecodeHeader(parts, false);
        return header == null
                ? MetadataFrame.getDefaultInstance()
                : ZLinkApplicationMetadata.frameOf(header.metadata());
    }

    private static boolean present(MetadataFrame metadata) {
        return metadata.getItemsCount() != 0;
    }

    public static ZLinkFrameworkMultipartView parts(
            PayloadDescriptor descriptor, ByteBuffer payload) {
        return ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(descriptor, payload);
    }

    public static ZLinkFrameworkMultipartView ownedParts(
            ServiceWireV1.PayloadDescriptor descriptor, Message owner) {
        try {
            return ownedParts(descriptor, owner.dataBuffer(), owner);
        } catch (RuntimeException | Error failure) {
            owner.close();
            throw failure;
        }
    }

    public static ZLinkFrameworkMultipartView ownedParts(
            PayloadDescriptor descriptor, ByteBuffer payload, AutoCloseable owner) {
        return ZLinkServiceM6AWireCodec.decodeApplicationPayloadView(descriptor, payload, owner);
    }

    public static ZLinkServiceM6AWireCodec.ApplicationPayload application(
            PayloadDescriptor descriptor, ByteBuffer payload) {
        return new ZLinkServiceM6AWireCodec.ApplicationPayload(
                descriptor.getPacketName(), descriptor.getContentType(), payload);
    }
}
