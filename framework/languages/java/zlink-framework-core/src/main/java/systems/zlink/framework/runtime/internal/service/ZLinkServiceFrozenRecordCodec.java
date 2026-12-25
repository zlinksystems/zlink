package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Captures and projects accepted Spot and Actor operations using relocation record headers. */
public final class ZLinkServiceFrozenRecordCodec {
    public static final int ACCEPTED_RECORD_OVERHEAD_BYTES = 512;
    private static final int MAX_UTF8_BYTES_PER_UTF16_CODE_UNIT = 3;
    private static final String MESSAGE_FOLLOW_HOP_METADATA_KEY = "__zlink.messageFollowHopCount";

    private ZLinkServiceFrozenRecordCodec() {}

    /** Owns the raw payload array. Consumers must not modify it. */
    public record WireRecord(
            ServiceWireV1.FrozenRecord header, byte[] payload, ByteString receivedHeader) {
        public WireRecord(ServiceWireV1.FrozenRecord header, byte[] payload) {
            this(header, payload, null);
        }

        public WireRecord {
            Objects.requireNonNull(header, "header");
        }

        public ByteString headerBytes() {
            return receivedHeader == null ? header.toByteString() : receivedHeader;
        }

        public int size() {
            int headerSize =
                    receivedHeader == null ? header.getSerializedSize() : receivedHeader.size();
            return Math.addExact(headerSize, payload == null ? 0 : payload.length);
        }

        @Override
        public boolean equals(Object other) {
            return this == other
                    || other instanceof WireRecord record
                            && header.equals(record.header)
                            && Arrays.equals(payload, record.payload);
        }

        @Override
        public int hashCode() {
            return 31 * header.hashCode() + Arrays.hashCode(payload);
        }
    }

    private enum Destination {
        SPOT,
        ACTOR,
        UNSUPPORTED
    }

    /** The only list of record kinds a relocation accepts, by the queue that runs them. */
    private static Destination destination(WireRecord record) {
        if (record == null) return Destination.UNSUPPORTED;
        return switch (record.header().getBody().getSelectedCaseCase()) {
            case CASE_5, CASE_6, CASE_7, CASE_14 -> Destination.SPOT;
            case CASE_9, CASE_10 -> Destination.ACTOR;
            default -> Destination.UNSUPPORTED;
        };
    }

    public static boolean isCanonical(WireRecord record) {
        return destination(record) != Destination.UNSUPPORTED;
    }

    public static boolean isSpotRecord(WireRecord record) {
        return destination(record) == Destination.SPOT;
    }

    public static boolean isActorRecord(WireRecord record) {
        return destination(record) == Destination.ACTOR;
    }

    public static boolean mayHaveReplyRoute(WireRecord record) {
        return isCanonical(record) && record.header().hasReplyRoute();
    }

    public static DecodedSpot decodeSpot(WireRecord record) {
        var header = record.header();
        var body = header.getBody();
        String spotId;
        long generation;
        ServiceWireV1.PayloadDescriptor descriptor;
        Publication publication = null;
        if (body.hasCase7()) {
            // A publish names a subscription instead of a target Spot and never has a reply.
            if (header.hasReplyRoute()) {
                throw new IllegalArgumentException("frozen publish record has a reply route");
            }
            var publish = body.getCase7();
            publication = new Publication(publish.getChannelName(), publish.getTopic());
            spotId = null;
            generation = 0;
            descriptor = publish.getPayloadDescriptor();
        } else if (body.hasCase14()) {
            var activation = body.getCase14();
            if (!activation.getRoute().hasCase1()) {
                throw new IllegalArgumentException(
                        "accepted Instance Spot record has no Ready fence");
            }
            var route = activation.getRoute().getCase1();
            spotId = route.getTargetSpotId();
            generation = route.getAuthority().getObjectGeneration();
            descriptor = activation.getPayloadDescriptor();
        } else {
            ServiceWireV1.SpotRouteFence route;
            if (body.hasCase5()) {
                route = body.getCase5().getTargetSpot();
                descriptor = body.getCase5().getPayloadDescriptor();
            } else if (body.hasCase6()) {
                route = body.getCase6().getTargetSpot();
                descriptor = body.getCase6().getPayloadDescriptor();
            } else {
                throw new IllegalArgumentException("frozen record is not a Spot operation");
            }
            spotId = route.getSpotId();
            generation = route.getSpotObjectGeneration();
        }
        Source source = source(header.getSource());
        var id = header.getOperationId();
        return new DecodedSpot(
                source.nodeRid(),
                source.nodeGeneration(),
                source.ownerId(),
                source.ownerLeaseGeneration(),
                source.spotId(),
                id.getHigh(),
                id.getLow(),
                replyRoute(header.getReplyRoute()),
                header.getMetadata(),
                descriptor.getPacketName(),
                descriptor.getContentType(),
                record.payload(),
                spotId,
                generation,
                publication);
    }

    public static DecodedActor decodeActor(WireRecord record) {
        var header = record.header();
        var body = header.getBody();
        ServiceWireV1.ActorRouteFence target;
        ServiceWireV1.PayloadDescriptor descriptor;
        if (body.hasCase9()) {
            target = body.getCase9().getTargetActor();
            descriptor = body.getCase9().getPayloadDescriptor();
        } else if (body.hasCase10()) {
            target = body.getCase10().getTargetActor();
            descriptor = body.getCase10().getPayloadDescriptor();
        } else {
            throw new IllegalArgumentException("frozen record is not an Actor operation");
        }
        Map<String, String> metadata = actorMetadata(header);
        int hop = removeActorMessageFollowHopCount(metadata);
        Source source = source(header.getSource());
        var id = header.getOperationId();
        return new DecodedActor(
                target.getActorId(),
                source.nodeRid(),
                source.nodeGeneration(),
                source.ownerId(),
                source.ownerLeaseGeneration(),
                source.sessionRid(),
                source.bindingGeneration(),
                source.sessionSequence(),
                id.getHigh(),
                id.getLow(),
                replyRoute(header.getReplyRoute()),
                metadata,
                hop,
                descriptor.getPacketName(),
                descriptor.getContentType(),
                record.payload(),
                target.getActorObjectGeneration());
    }

    public static WireRecord encodeSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner,
            ZLinkServiceM6BWireCodec.SpotMessage operation,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        var target = operation.target();
        var route =
                ServiceWireV1.SpotRouteFence.newBuilder()
                        .setSpotId(target.spotId())
                        .setSpotObjectGeneration(target.spotGeneration())
                        .setTargetNodeRid(rid(target.targetNodeRid()))
                        .setTargetNodeGeneration(target.targetNodeGeneration())
                        .setExpectedAuthorityOwnerGeneration(target.authorityOwnerGeneration())
                        .setExpectedOwnerLeaseGeneration(targetOwner.ownerLeaseGeneration());
        var header =
                header(
                        sourceIdentity(source, operation.sourceSpotId(), null, null),
                        metadata,
                        operation.operationHigh(),
                        operation.operationLow());
        var body = ServiceWireV1.FrozenRecordBody.newBuilder();
        if (operation.request()) {
            header.setOperationKind(
                    ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_SPOT_REQUEST);
            if (operation.correlation() != null) {
                header.setReplyRoute(
                        ServiceWireV1.FrozenReplyRoute.newBuilder()
                                .setCase3(
                                        ServiceWireV1.FrozenReplyRoute.Case3.newBuilder()
                                                .setReplyRouteId(operation.correlation())));
            }
            body.setCase6(
                    ServiceWireV1.FrozenRecordBody.Case6.newBuilder()
                            .setTargetSpot(route)
                            .setPayloadDescriptor(payload.descriptor()));
        } else {
            body.setCase5(
                    ServiceWireV1.FrozenRecordBody.Case5.newBuilder()
                            .setTargetSpot(route)
                            .setPayloadDescriptor(payload.descriptor()));
        }
        return encode(header.setBody(body), payload);
    }

    /**
     * A publish one of this node's subscriptions has accepted. It has no operation or reply route,
     * and {@code owner} is the node that gives it to the relocation.
     */
    public static WireRecord encodePublish(
            ZLinkInternalMeshNode.PeerAuthorityFence owner,
            String channelName,
            String topic,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        var body =
                ServiceWireV1.FrozenRecordBody.newBuilder()
                        .setCase7(
                                ServiceWireV1.FrozenRecordBody.Case7.newBuilder()
                                        .setChannelName(channelName)
                                        .setTopic(topic)
                                        .setPayloadDescriptor(payload.descriptor()));
        return encode(
                header(sourceIdentity(owner, null, null, null), metadata, 0, 0).setBody(body),
                payload);
    }

    public static int instanceAcceptedRecordOverhead(
            ZLinkServiceM6BWireCodec.InstanceRouteFence target) {
        return ACCEPTED_RECORD_OVERHEAD_BYTES
                + MAX_UTF8_BYTES_PER_UTF16_CODE_UNIT
                        * (target.ownerId().length() + target.storeVersion().length());
    }

    public static WireRecord encodeInstanceSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.InstanceSpotMessage operation,
            ZLinkServiceM6BWireCodec.InstanceRouteFence target,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        var route =
                ServiceWireV1.InstanceRouteV1.newBuilder()
                        .setCase1(
                                ServiceWireV1.InstanceRouteV1.Case1.newBuilder()
                                        .setTargetNodeRid(rid(target.targetNodeRid()))
                                        .setTargetNodeGeneration(target.targetNodeGeneration())
                                        .setTargetSpotId(target.targetSpotId())
                                        .setInstanceIntent(operation.instanceIntent())
                                        .setAuthority(
                                                ServiceWireV1.AuthorityGenerationFence.newBuilder()
                                                        .setObjectGeneration(
                                                                target.objectGeneration())
                                                        .setOwnerId(target.ownerId())
                                                        .setAuthorityOwnerGeneration(
                                                                target.authorityOwnerGeneration())
                                                        .setLeaseGeneration(
                                                                target.leaseGeneration())
                                                        .setStoreVersion(target.storeVersion())));
        var header =
                header(
                        sourceIdentity(source, operation.sourceSpotId(), null, null),
                        metadata,
                        operation.operationHigh(),
                        operation.operationLow());
        if (operation.replyRouteId() != null) {
            header.setReplyRoute(
                    ServiceWireV1.FrozenReplyRoute.newBuilder()
                            .setCase5(
                                    ServiceWireV1.FrozenReplyRoute.Case5.newBuilder()
                                            .setReplyRouteId(operation.replyRouteId())));
        }
        if (operation.request()) {
            header.setOperationKind(
                    ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_INSTANCE_SPOT_REQUEST);
        }
        var body =
                ServiceWireV1.FrozenRecordBody.newBuilder()
                        .setCase14(
                                ServiceWireV1.FrozenRecordBody.Case14.newBuilder()
                                        .setRoute(route)
                                        .setSourceNodeGeneration(operation.sourceNodeGeneration())
                                        .setOperationKind(
                                                operation.request()
                                                        ? ServiceWireV1.InstanceOperationKind
                                                                .INSTANCE_OPERATION_KIND_REQUEST
                                                        : ServiceWireV1.InstanceOperationKind
                                                                .INSTANCE_OPERATION_KIND_SEND)
                                        .setPayloadDescriptor(payload.descriptor()));
        return encode(header.setBody(body), payload);
    }

    public static WireRecord encodeActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkInternalMeshNode.PeerAuthorityFence targetOwner,
            ZLinkServiceM6BWireCodec.ActorMessage operation,
            Map<String, String> metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        var target = operation.target();
        var route =
                ServiceWireV1.ActorRouteFence.newBuilder()
                        .setActorId(target.actor().actorId())
                        .setActorObjectGeneration(target.actor().generation())
                        .setTargetNodeRid(rid(target.actor().nodeRid()))
                        .setTargetNodeGeneration(target.targetNodeGeneration())
                        .setExpectedAuthorityOwnerGeneration(target.authorityOwnerGeneration())
                        .setExpectedOwnerLeaseGeneration(targetOwner.ownerLeaseGeneration());
        var actor = operation.sourceActor();
        if (actor == null && operation.boundSession() != null) {
            actor =
                    new ZLinkServiceM6BWireCodec.ActorIdentity(
                            target.actor().actorId(), target.actor().generation());
        }
        var header =
                header(
                        sourceIdentity(source, null, actor, operation.boundSession()),
                        actorMetadata(metadata, operation.messageFollowHopCount()),
                        operation.operationHigh(),
                        operation.operationLow());
        var body = ServiceWireV1.FrozenRecordBody.newBuilder();
        if (operation.request()) {
            header.setOperationKind(
                    ServiceWireV1.MeshOperationKind.MESH_OPERATION_KIND_ACTOR_REQUEST);
            if (operation.correlation() != null) {
                header.setReplyRoute(
                        ServiceWireV1.FrozenReplyRoute.newBuilder()
                                .setCase4(
                                        ServiceWireV1.FrozenReplyRoute.Case4.newBuilder()
                                                .setReplyRouteId(operation.correlation())));
            }
            body.setCase10(
                    ServiceWireV1.FrozenRecordBody.Case10.newBuilder()
                            .setTargetActor(route)
                            .setPayloadDescriptor(payload.descriptor()));
        } else {
            body.setCase9(
                    ServiceWireV1.FrozenRecordBody.Case9.newBuilder()
                            .setTargetActor(route)
                            .setPayloadDescriptor(payload.descriptor()));
        }
        return encode(header.setBody(body), payload);
    }

    /**
     * The same Spot or Actor operation, addressed to the generation its target has now. A publish
     * names a subscription instead of a target, so it stays as it is.
     */
    public static WireRecord withAuthorityOwnerGeneration(WireRecord record, long generation) {
        if (record.header().getBody().hasCase7()) return record;
        var header = record.header().toBuilder();
        var body = header.getBodyBuilder();
        switch (body.getSelectedCaseCase()) {
            case CASE_5 ->
                    body.getCase5Builder()
                            .getTargetSpotBuilder()
                            .setExpectedAuthorityOwnerGeneration(generation);
            case CASE_6 ->
                    body.getCase6Builder()
                            .getTargetSpotBuilder()
                            .setExpectedAuthorityOwnerGeneration(generation);
            case CASE_9 ->
                    body.getCase9Builder()
                            .getTargetActorBuilder()
                            .setExpectedAuthorityOwnerGeneration(generation);
            case CASE_10 ->
                    body.getCase10Builder()
                            .getTargetActorBuilder()
                            .setExpectedAuthorityOwnerGeneration(generation);
            default ->
                    throw new IllegalArgumentException(
                            "frozen record has no direct Spot or Actor target");
        }
        return new WireRecord(header.build(), record.payload());
    }

    public static WireRecord withActorMessageFollowHopCount(WireRecord record, int hop) {
        if (!isActorRecord(record)) {
            throw new IllegalArgumentException("frozen record is not an Actor operation");
        }
        var header = record.header().toBuilder();
        var metadata = actorMetadata(record.header());
        removeActorMessageFollowHopCount(metadata);
        var updated = actorMetadata(metadata, hop);
        if (updated.getItemsCount() != 0) requireValid(ServiceWireValidator.validate(updated));
        setMetadata(header, updated);
        return new WireRecord(header.build(), record.payload());
    }

    private static Map<String, String> actorMetadata(ServiceWireV1.FrozenRecord header) {
        Map<String, String> metadata = new LinkedHashMap<>();
        for (var entry : header.getMetadata().getItemsList()) {
            metadata.put(entry.getKey(), entry.getValue());
        }
        return metadata;
    }

    private static int removeActorMessageFollowHopCount(Map<String, String> metadata) {
        String text = metadata.remove(MESSAGE_FOLLOW_HOP_METADATA_KEY);
        if (text == null) return 0;
        if (text.length() != 1) {
            throw new IllegalArgumentException("invalid frozen Actor Message Follow hop count");
        }
        int hop = text.charAt(0) - '0';
        requireActorMessageFollowHopCount(hop);
        return hop;
    }

    private static void requireActorMessageFollowHopCount(int hop) {
        if (hop < 0 || hop > ServiceWireValidator.BOUNDS.messageFollowHopCount) {
            throw new IllegalArgumentException("invalid frozen Actor Message Follow hop count");
        }
    }

    private static ServiceWireV1.MetadataFrame actorMetadata(
            Map<String, String> metadata, int hop) {
        requireActorMessageFollowHopCount(hop);
        if (metadata.containsKey(MESSAGE_FOLLOW_HOP_METADATA_KEY)) {
            throw new IllegalArgumentException("reserved frozen Actor Message Follow metadata key");
        }
        if (hop == 0) return ZLinkApplicationMetadata.frameOf(metadata);
        var values = new LinkedHashMap<>(metadata);
        values.put(MESSAGE_FOLLOW_HOP_METADATA_KEY, Integer.toString(hop));
        return ZLinkApplicationMetadata.frameOf(values);
    }

    private static ServiceWireV1.FrozenRecord.Builder header(
            ServiceWireV1.FrozenSourceIdentity source,
            ServiceWireV1.MetadataFrame metadata,
            long operationHigh,
            long operationLow) {
        var header = ServiceWireV1.FrozenRecord.newBuilder().setSource(source);
        setMetadata(header, metadata);
        if (operationHigh != 0 || operationLow != 0) {
            header.setOperationId(
                    ServiceWireV1.OperationId.newBuilder()
                            .setHigh(operationHigh)
                            .setLow(operationLow));
        }
        return header;
    }

    private static void setMetadata(
            ServiceWireV1.FrozenRecord.Builder header, ServiceWireV1.MetadataFrame metadata) {
        if (metadata.getItemsCount() == 0) header.clearMetadata();
        else header.setMetadata(metadata);
    }

    private static WireRecord encode(
            ServiceWireV1.FrozenRecord.Builder header,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload) {
        var record = header.build();
        requireValid(ServiceWireValidator.validate(record));
        return new WireRecord(record, payload.payload());
    }

    private static void requireValid(ServiceWireValidator.ValidationError error) {
        if (error != null) {
            throw new ZLinkServiceWireException(
                    "invalid frozen record " + error.rule() + " at " + error.field());
        }
    }

    private static ServiceWireV1.FrozenSourceIdentity sourceIdentity(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            String spotId,
            ZLinkServiceM6BWireCodec.ActorIdentity actor,
            ZLinkServiceM6BWireCodec.BoundSessionTail session) {
        var result = ServiceWireV1.FrozenSourceIdentity.newBuilder();
        var rid = rid(source.sourceNodeRid());
        long generation = source.sourceNodeGeneration();
        String owner = source.ownerId();
        long lease = source.ownerLeaseGeneration();
        if (session != null) {
            result.setCase4(
                    ServiceWireV1.FrozenSourceIdentity.Case4.newBuilder()
                            .setSourceNodeRid(rid)
                            .setSourceNodeGeneration(generation)
                            .setSourceOwnerId(owner)
                            .setSourceOwnerLeaseGeneration(lease)
                            .setSourceActorId(actor.actorId())
                            .setSourceActorObjectGeneration(actor.generation())
                            .setSourceSessionRid(rid(session.sourceSessionRid()))
                            .setSourceBindingGeneration(session.sourceBindingGeneration())
                            .setSourceSessionSequence(session.sourceSessionSequence()));
        } else if (actor != null) {
            result.setCase3(
                    ServiceWireV1.FrozenSourceIdentity.Case3.newBuilder()
                            .setSourceNodeRid(rid)
                            .setSourceNodeGeneration(generation)
                            .setSourceOwnerId(owner)
                            .setSourceOwnerLeaseGeneration(lease)
                            .setSourceActorId(actor.actorId())
                            .setSourceActorObjectGeneration(actor.generation()));
        } else if (spotId != null && !spotId.isBlank()) {
            result.setCase2(
                    ServiceWireV1.FrozenSourceIdentity.Case2.newBuilder()
                            .setSourceNodeRid(rid)
                            .setSourceNodeGeneration(generation)
                            .setSourceOwnerId(owner)
                            .setSourceOwnerLeaseGeneration(lease)
                            .setSourceSpotId(spotId));
        } else {
            result.setCase1(
                    ServiceWireV1.FrozenSourceIdentity.Case1.newBuilder()
                            .setSourceNodeRid(rid)
                            .setSourceNodeGeneration(generation)
                            .setSourceOwnerId(owner)
                            .setSourceOwnerLeaseGeneration(lease));
        }
        return result.build();
    }

    private static Source source(ServiceWireV1.FrozenSourceIdentity identity) {
        return switch (identity.getSelectedCaseCase()) {
            case CASE_1 -> {
                var value = identity.getCase1();
                yield new Source(
                        value.getSourceNodeRid(),
                        value.getSourceNodeGeneration(),
                        value.getSourceOwnerId(),
                        value.getSourceOwnerLeaseGeneration());
            }
            case CASE_2 -> {
                var value = identity.getCase2();
                yield new Source(
                        RoutingId.from(value.getSourceNodeRid().toByteArray()),
                        value.getSourceNodeGeneration(),
                        value.getSourceOwnerId(),
                        value.getSourceOwnerLeaseGeneration(),
                        Optional.of(value.getSourceSpotId()),
                        null,
                        0,
                        0);
            }
            case CASE_3 -> {
                var value = identity.getCase3();
                yield new Source(
                        value.getSourceNodeRid(),
                        value.getSourceNodeGeneration(),
                        value.getSourceOwnerId(),
                        value.getSourceOwnerLeaseGeneration());
            }
            case CASE_4 -> {
                var value = identity.getCase4();
                yield new Source(
                        RoutingId.from(value.getSourceNodeRid().toByteArray()),
                        value.getSourceNodeGeneration(),
                        value.getSourceOwnerId(),
                        value.getSourceOwnerLeaseGeneration(),
                        Optional.empty(),
                        RoutingId.from(value.getSourceSessionRid().toByteArray()),
                        value.getSourceBindingGeneration(),
                        value.getSourceSessionSequence());
            }
            default -> throw new IllegalArgumentException("missing frozen source identity");
        };
    }

    private static Optional<Long> replyRoute(ServiceWireV1.FrozenReplyRoute reply) {
        return switch (reply.getSelectedCaseCase()) {
            case CASE_3 -> Optional.of(reply.getCase3().getReplyRouteId());
            case CASE_4 -> Optional.of(reply.getCase4().getReplyRouteId());
            case CASE_5 -> Optional.of(reply.getCase5().getReplyRouteId());
            default -> Optional.empty();
        };
    }

    private static ByteString rid(RoutingId rid) {
        return ByteString.copyFrom(rid.toBytes());
    }

    /** The subscription a frozen publish was accepted for. */
    public record Publication(String channelName, String topic) {}

    /** {@code publication} is set only for a publish, which has no target Spot or generation. */
    public record DecodedSpot(
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            Optional<String> sourceSpotId,
            long operationHigh,
            long operationLow,
            Optional<Long> replyRouteId,
            MetadataFrame metadataFrame,
            String packetName,
            String contentType,
            byte[] payload,
            String targetSpotId,
            long objectGeneration,
            Publication publication) {
        public DecodedSpot {
            payload = payload.clone();
        }
    }

    public record DecodedActor(
            String actorId,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId sourceSessionRid,
            long sourceBindingGeneration,
            long sourceSessionSequence,
            long operationHigh,
            long operationLow,
            Optional<Long> replyRouteId,
            Map<String, String> metadata,
            int messageFollowHopCount,
            String packetName,
            String contentType,
            byte[] payload,
            long objectGeneration) {
        public DecodedActor {
            metadata = Map.copyOf(metadata);
            payload = payload.clone();
        }
    }

    private record Source(
            RoutingId nodeRid,
            long nodeGeneration,
            String ownerId,
            long ownerLeaseGeneration,
            Optional<String> spotId,
            RoutingId sessionRid,
            long bindingGeneration,
            long sessionSequence) {
        Source(ByteString rid, long generation, String owner, long lease) {
            this(
                    RoutingId.from(rid.toByteArray()),
                    generation,
                    owner,
                    lease,
                    Optional.empty(),
                    null,
                    0,
                    0);
        }
    }
}
