package systems.zlink.framework.runtime.internal.service;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Encodes and projects the typed Join attachment in a relocation logical stream. */
public final class ZLinkActorJoinRecoveryCodec {
    public static final String PACKET_NAME = ServiceWireValidator.CONSTANTS.joinRecoveryPacketName;
    public static final String CONTENT_TYPE =
            ServiceWireValidator.CONSTANTS.joinRecoveryContentType;
    public static final String RECREATE_CONTENT_TYPE =
            ServiceWireValidator.CONSTANTS.joinRelocationRecreateContentType;
    public static final String SNAPSHOT_CONTENT_TYPE =
            ServiceWireValidator.CONSTANTS.joinRelocationSnapshotContentType;

    private static final long FRAMEWORK_METADATA_RESERVATION_BYTES = 64L * 1024;
    private static final long ACCEPTED_JOURNAL_RESERVATION_BYTES = 16L * 1024 * 1024;
    private static final long SNAPSHOT_STATE_RESERVATION_BYTES = 64L * 1024 * 1024;

    private ZLinkActorJoinRecoveryCodec() {}

    public static UUID canonicalHandoffId(
            byte[] sourceActorNodeRid,
            String actorId,
            long actorGeneration,
            long sourceActorNodeGeneration,
            long correlation) {
        byte[] source = Objects.requireNonNull(sourceActorNodeRid, "sourceActorNodeRid").clone();
        byte[] actor = requireText(actorId, "actorId").getBytes(StandardCharsets.UTF_8);
        if (actor.length > 0xffff) {
            throw new IllegalArgumentException("Actor id exceeds u16 bytes");
        }
        ByteBuffer material =
                ByteBuffer.allocate(
                        Math.addExact(
                                Math.addExact(source.length, Short.BYTES + actor.length),
                                Long.BYTES * 3));
        material.put(source);
        material.putShort((short) actor.length);
        material.put(actor);
        material.putLong(actorGeneration);
        material.putLong(sourceActorNodeGeneration);
        material.putLong(correlation);
        byte[] hash;
        try {
            hash = MessageDigest.getInstance("SHA-256").digest(material.array());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is unavailable", impossible);
        }
        // Guid(byte[16]) uses little endian for the first three components.
        byte[] guid =
                new byte[] {
                    hash[3], hash[2], hash[1], hash[0],
                    hash[5], hash[4], hash[7], hash[6],
                    hash[8], hash[9], hash[10], hash[11],
                    hash[12], hash[13], hash[14], hash[15]
                };
        ByteBuffer bytes = ByteBuffer.wrap(guid);
        return new UUID(bytes.getLong(), bytes.getLong());
    }

    public static long reservedPayloadBytes(int requestBytes, String relocationContentType) {
        if (requestBytes < 0) {
            throw new IllegalArgumentException("requestBytes must not be negative");
        }
        boolean snapshot = SNAPSHOT_CONTENT_TYPE.equals(relocationContentType);
        if (!snapshot && !RECREATE_CONTENT_TYPE.equals(relocationContentType)) {
            throw new IllegalArgumentException("Actor Join relocation content type is invalid");
        }
        long result =
                Math.addExact(
                        FRAMEWORK_METADATA_RESERVATION_BYTES, ACCEPTED_JOURNAL_RESERVATION_BYTES);
        result = Math.addExact(result, requestBytes);
        return snapshot ? Math.addExact(result, SNAPSHOT_STATE_RESERVATION_BYTES) : result;
    }

    public static ZLinkServiceFrozenRecordCodec.WireRecord encodeSavedWork(Recovery value) {
        var relocation =
                ServiceWireV1.RelocationId.newBuilder()
                        .setHigh(value.relocationId().getMostSignificantBits())
                        .setLow(value.relocationId().getLeastSignificantBits())
                        .build();
        var join =
                ServiceWireV1.JoinRelocationSavedWork.newBuilder()
                        .setRelocation(relocation)
                        .setHandoffId(relocation)
                        .setOperation(
                                ServiceWireV1.OperationId.newBuilder()
                                        .setHigh(value.operationId().high())
                                        .setLow(value.operationId().low()))
                        .setPayloadDescriptor(
                                ServiceWireV1.PayloadDescriptor.newBuilder()
                                        .setPacketName(PACKET_NAME)
                                        .setContentType(CONTENT_TYPE));
        if (value.completionRequested()) {
            join.setCompletion(ServiceWireV1.JoinCompletionRequested.getDefaultInstance());
        }
        var coordinator = value.coordinator();
        var header =
                ServiceWireV1.FrozenRecord.newBuilder()
                        .setSource(
                                ServiceWireV1.FrozenSourceIdentity.newBuilder()
                                        .setCase1(
                                                ServiceWireV1.FrozenSourceIdentity.Case1
                                                        .newBuilder()
                                                        .setSourceNodeRid(
                                                                ByteString.copyFrom(
                                                                        value.sourceNodeRid()
                                                                                .toBytes()))
                                                        .setSourceNodeGeneration(
                                                                value.actorNodeGeneration())
                                                        .setSourceOwnerId(coordinator.ownerId())
                                                        .setSourceOwnerLeaseGeneration(
                                                                coordinator.leaseGeneration())))
                        .setBody(
                                ServiceWireV1.FrozenRecordBody.newBuilder()
                                        .setJoinRelocationSavedWork(join))
                        .build();
        var metadata =
                ServiceWireV1.JoinRelocationSavedWorkMetadata.newBuilder()
                        .setActorId(value.actorId())
                        .setActorType(value.actorType())
                        .setSourceSpotId(value.sourceSpotId())
                        .setActorGeneration(value.actorGeneration())
                        .setActorAuthorityOwnerGeneration(value.actorAuthorityOwnerGeneration())
                        .setExpectedOwnerLeaseGeneration(value.expectedOwnerLeaseGeneration())
                        .setRelocationContentType(value.relocationContentType())
                        .setRequestContentType(value.requestContentType())
                        .setReservationToken(compact(value.relocationId()))
                        .setReservedPayloadBytes(
                                reservedPayloadBytes(
                                        value.request.length, value.relocationContentType()))
                        .setTargetSpotId(value.targetSpotId())
                        .setTargetNodeRid(ByteString.copyFrom(value.targetNodeRid().toBytes()))
                        .setTargetNodeGeneration(value.targetNodeGeneration())
                        .setTargetSpotGeneration(value.targetSpotGeneration())
                        .setTargetAuthorityOwnerGeneration(value.targetAuthorityOwnerGeneration())
                        .setTargetSpotAuthorityOwnerGeneration(
                                value.targetSpotAuthorityOwnerGeneration())
                        .setActorNodeGeneration(value.actorNodeGeneration())
                        .setCoordinator(
                                ServiceWireV1.RelocationCoordinatorFence.newBuilder()
                                        .setCoordinatorOwnerId(coordinator.ownerId())
                                        .setCoordinatorLeaseGeneration(
                                                coordinator.leaseGeneration())
                                        .setCoordinatorNodeRid(
                                                ByteString.copyFrom(
                                                        coordinator.nodeRid().toBytes()))
                                        .setCoordinatorNodeGeneration(coordinator.nodeGeneration())
                                        .setExpectedAuthorityStoreVersion(
                                                coordinator.expectedAuthorityStoreVersion()));
        var payload =
                ServiceWireV1.JoinRelocationSavedWorkPayload.newBuilder()
                        .setMetadata(metadata)
                        .setRequest(ByteString.copyFrom(value.request))
                        .setReply(ByteString.copyFrom(value.reply));
        if (value.replyContentType() != null) {
            payload.setReplyContentType(value.replyContentType());
        }
        var attachment = payload.build();
        var violation = ServiceWireValidator.validate(attachment);
        if (violation != null) {
            throw new IllegalArgumentException(violation.rule() + " " + violation.field());
        }
        if (ServiceWireValidator.knownEncodedSize(attachment.getMetadata())
                > ServiceWireValidator.BOUNDS.joinRelocationMetadataBytes) {
            throw new IllegalArgumentException(
                    "Actor Join recovery metadata exceeds its wire limit");
        }
        return new ZLinkServiceFrozenRecordCodec.WireRecord(header, attachment.toByteArray());
    }

    static Recovery projectSavedWork(
            ServiceWireV1.FrozenRecord header,
            ServiceWireV1.JoinRelocationSavedWorkPayload payload) {
        var join = header.getBody().getJoinRelocationSavedWork();
        var source = header.getSource().getCase1();
        var metadata = payload.getMetadata();
        var coordinator = metadata.getCoordinator();
        var relocation = new UUID(join.getRelocation().getHigh(), join.getRelocation().getLow());
        var sourceRid = RoutingId.from(source.getSourceNodeRid().toByteArray());
        if (!join.getHandoffId().equals(join.getRelocation())
                || !metadata.getReservationToken().equals(compact(relocation))
                || !source.getSourceNodeRid().equals(coordinator.getCoordinatorNodeRid())
                || source.getSourceNodeGeneration() != coordinator.getCoordinatorNodeGeneration()
                || source.getSourceOwnerLeaseGeneration()
                        != metadata.getExpectedOwnerLeaseGeneration()
                || metadata.getReservedPayloadBytes()
                        != reservedPayloadBytes(
                                payload.getRequest().size(), metadata.getRelocationContentType())) {
            throw new IllegalArgumentException(
                    "Actor Join recovery reservation or source fence differs");
        }
        return new Recovery(
                metadata.getActorId(),
                metadata.getActorType(),
                relocation,
                metadata.getSourceSpotId(),
                sourceRid,
                metadata.getActorGeneration(),
                metadata.getActorAuthorityOwnerGeneration(),
                metadata.getActorNodeGeneration(),
                metadata.getExpectedOwnerLeaseGeneration(),
                metadata.getRelocationContentType(),
                metadata.getRequestContentType(),
                payload.getRequest().toByteArray(),
                metadata.getTargetSpotId(),
                RoutingId.from(metadata.getTargetNodeRid().toByteArray()),
                metadata.getTargetNodeGeneration(),
                metadata.getTargetSpotGeneration(),
                metadata.getTargetAuthorityOwnerGeneration(),
                metadata.getTargetSpotAuthorityOwnerGeneration(),
                new Coordinator(
                        coordinator.getCoordinatorOwnerId(),
                        coordinator.getCoordinatorLeaseGeneration(),
                        sourceRid,
                        coordinator.getCoordinatorNodeGeneration(),
                        coordinator.getExpectedAuthorityStoreVersion()),
                new ZLinkActorJoinOperationId(
                        join.getOperation().getHigh(), join.getOperation().getLow()),
                payload.hasReplyContentType() ? payload.getReplyContentType() : null,
                payload.getReply().toByteArray(),
                join.hasCompletion());
    }

    public static Optional<Recovery> decodeFromEnvelope(
            ZLinkServiceRelocationEnvelopeCodec.Envelope root) {
        Recovery found = null;
        for (var work : root.savedWork()) {
            if (work.joinRecovery() == null) continue;
            if (found != null) {
                throw new IllegalArgumentException("Actor Join recovery saved work is duplicated");
            }
            found = work.joinRecovery();
        }
        return Optional.ofNullable(found);
    }

    private static String compact(UUID value) {
        return value.toString().replace("-", "");
    }

    private static String requireText(String value, String field) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0) {
            throw new IllegalArgumentException(field + " is invalid");
        }
        return value;
    }

    public record Coordinator(
            String ownerId,
            long leaseGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            String expectedAuthorityStoreVersion) {
        public Coordinator {
            Objects.requireNonNull(nodeRid, "nodeRid");
        }
    }

    public record Recovery(
            String actorId,
            String actorType,
            UUID relocationId,
            String sourceSpotId,
            RoutingId sourceNodeRid,
            long actorGeneration,
            long actorAuthorityOwnerGeneration,
            long actorNodeGeneration,
            long expectedOwnerLeaseGeneration,
            String relocationContentType,
            String requestContentType,
            byte[] request,
            String targetSpotId,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long targetSpotGeneration,
            long targetAuthorityOwnerGeneration,
            long targetSpotAuthorityOwnerGeneration,
            Coordinator coordinator,
            ZLinkActorJoinOperationId operationId,
            String replyContentType,
            byte[] reply,
            boolean completionRequested) {
        public Recovery {
            request = Objects.requireNonNull(request, "request").clone();
            reply = Objects.requireNonNull(reply, "reply").clone();
        }

        @Override
        public byte[] request() {
            return request.clone();
        }

        @Override
        public byte[] reply() {
            return reply.clone();
        }
    }
}
