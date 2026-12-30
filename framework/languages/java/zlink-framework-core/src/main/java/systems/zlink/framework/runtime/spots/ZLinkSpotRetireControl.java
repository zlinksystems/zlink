package systems.zlink.framework.runtime.spots;

import com.google.protobuf.ByteString;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator.TargetIngressAuthority;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Target relocation contracts and canonical reply submission. */
final class ZLinkSpotRetireControl {
    private static final int MAX_TEXT_BYTES = 4096;
    private static final int MAX_PARTICIPANTS = 1024;

    private ZLinkSpotRetireControl() {}

    static Client client(ZLinkInternalMeshNode node) {
        return new Client(node);
    }

    static final class Client {
        private final ZLinkInternalMeshNode node;

        private Client(ZLinkInternalMeshNode node) {
            this.node = Objects.requireNonNull(node, "node");
        }

        ZLinkBindingSubmissions.Relay reserveReply(SessionRouteFence route) {
            return node.reserveSessionReply(
                    route.sessionOwnerNodeRid(), route.sessionRid(), route.bindingGeneration());
        }

        CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> relayCanonicalReply(
                RoutingId landingNodeRid,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                ZLinkServiceRelocationWireCodec.StoredReply reply,
                Duration timeout) {
            return node.requestRelocationReplyRelay(landingNodeRid, expectedSource, reply, timeout);
        }

        CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> relayCanonicalReply(
                RoutingId landingNodeRid,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                ZLinkServiceRelocationWireCodec.StoredReply reply,
                Duration timeout,
                CompletableFuture<Void> submitted) {
            return relayCanonicalReply(
                    landingNodeRid, expectedSource, reply, timeout, submitted, () -> true);
        }

        CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> relayCanonicalReply(
                RoutingId landingNodeRid,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                ZLinkServiceRelocationWireCodec.StoredReply reply,
                Duration timeout,
                CompletableFuture<Void> submitted,
                BooleanSupplier currentAttempt) {
            if (submitted == null) {
                return relayCanonicalReply(landingNodeRid, expectedSource, reply, timeout);
            }
            return node.requestRelocationReplyRelay(
                    landingNodeRid, expectedSource, reply, timeout, submitted, currentAttempt);
        }
    }

    interface TargetEndpoint {
        default ZLinkActorJoinCanonicalAdapter actorJoin() {
            return null;
        }

        default boolean hasHiddenStage(Fence fence) {
            return false;
        }

        default boolean isTargetClosing() {
            return false;
        }

        default void checkAdmissionAfterPublication() {}

        default void bindStopDeadline(BooleanSupplier stopDeadlineReached) {}

        /** Reports whether PREPARE took ownership of an Actor Join preparation. */
        default CompletionStage<Boolean> beginPrepare(
                UUID relocationId,
                Instant arrivedAt,
                CompletionStage<Void> terminal,
                Runnable superseded) {
            return CompletableFuture.completedFuture(false);
        }

        default CompletionStage<Void> endPrepare(
                UUID relocationId, CompletionStage<Void> terminal) {
            return CompletableFuture.completedFuture(null);
        }

        /**
         * Discards an unpublished target stage and returns its restore permit if publication failed
         * after the target commit. Already-published stages are left untouched.
         */
        default CompletionStage<Void> releaseUnpublishedTarget(Fence fence) {
            return CompletableFuture.completedFuture(null);
        }

        /** Applies an admitted target-only profile before authority prepare. */
        default CompletionStage<TargetProfile> applyTargetProfile(
                TargetProfile profile, Supplier<CompletionStage<Void>> awaitShellPublication) {
            return CompletableFuture.completedFuture(profile);
        }

        CompletionStage<Void> stage(StageRequest request);

        default CompletionStage<Void> stage(
                StageRequest request, TargetIngressAuthority authority) {
            return stage(request);
        }

        ZLinkTargetRelocationReplies prepareCompletions(
                StageRequest request, List<WireRecord> verifiedBatch, Consumer<Runnable> resubmit);

        CompletionStage<Void> publish(
                StageRequest request, ZLinkTargetRelocationReplies completions);

        /**
         * Rejects a command 31 record this target cannot run, while the cutover is verified and
         * nothing is committed.
         */
        default void requireReplayable(
                ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord frozenRecord) {
            throw new IllegalStateException("relocation data staging is unavailable");
        }

        /** Opens the moved Spot's subscriptions, which the source closed at the cutover. */
        default void openSubscriptions(StageRequest request) {}

        /** Stages one command 31 frozen application record in arrival order. */
        default CompletionStage<Void> stageRelayedRecord(
                StageRequest request, WireRecord frozenRecord) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("relocation data staging is unavailable"));
        }

        CompletionStage<Void> abort(StageRequest request);

        /** The source of a finished relocation no longer passes messages on. */
        default void messageFollowEnded(UUID relocationId) {}
    }

    record TargetProfile(StageRequest request, long actorSpotGeneration, int actorSpotKind) {
        TargetProfile {
            Objects.requireNonNull(request, "request");
            if (actorSpotGeneration <= 0 || (actorSpotKind != 1 && actorSpotKind != 2)) {
                throw new IllegalArgumentException("canonical target Actor membership is invalid");
            }
        }
    }

    record Fence(UUID aggregateId, long aggregateGeneration) {
        Fence {
            Objects.requireNonNull(aggregateId, "aggregateId");
            if (aggregateGeneration <= 0) {
                throw new IllegalArgumentException("aggregate generation must be positive");
            }
        }
    }

    record StageRequest(
            Fence fence,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            String targetOwnerId,
            long targetOwnerLeaseGeneration,
            String meshName,
            String spotId,
            String stableType,
            boolean instanceSpot,
            boolean restoreSpotSnapshot,
            StreamPayload payload,
            List<ParticipantFence> participants,
            List<SessionRouteFence> sessionRoutes,
            //  Source-side planning input only, never re-derived on the target:
            //  the target's advertised relocation state chunk receive limit
            //  (spec 15 §4.2) for this exact Direct Join, or 0 when not
            //  advertised (bounds this relocation's chunk size in addition to
            //  the node-local budget's effective chunk size).
            long advertisedReceiveChunkLimitBytes) {
        StageRequest(
                Fence fence,
                RoutingId sourceNodeRid,
                long sourceNodeGeneration,
                String sourceOwnerId,
                long sourceOwnerLeaseGeneration,
                RoutingId targetNodeRid,
                long targetNodeGeneration,
                String targetOwnerId,
                long targetOwnerLeaseGeneration,
                String meshName,
                String spotId,
                String stableType,
                boolean instanceSpot,
                boolean restoreSpotSnapshot,
                StreamPayload payload,
                List<ParticipantFence> participants,
                List<SessionRouteFence> sessionRoutes) {
            this(
                    fence,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    sourceOwnerId,
                    sourceOwnerLeaseGeneration,
                    targetNodeRid,
                    targetNodeGeneration,
                    targetOwnerId,
                    targetOwnerLeaseGeneration,
                    meshName,
                    spotId,
                    stableType,
                    instanceSpot,
                    restoreSpotSnapshot,
                    payload,
                    participants,
                    sessionRoutes,
                    0L);
        }

        StageRequest(
                Fence fence,
                RoutingId sourceNodeRid,
                long sourceNodeGeneration,
                String sourceOwnerId,
                long sourceOwnerLeaseGeneration,
                RoutingId targetNodeRid,
                long targetNodeGeneration,
                String targetOwnerId,
                long targetOwnerLeaseGeneration,
                String meshName,
                String spotId,
                String stableType,
                boolean instanceSpot,
                boolean restoreSpotSnapshot,
                StreamPayload payload,
                List<ParticipantFence> participants) {
            this(
                    fence,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    sourceOwnerId,
                    sourceOwnerLeaseGeneration,
                    targetNodeRid,
                    targetNodeGeneration,
                    targetOwnerId,
                    targetOwnerLeaseGeneration,
                    meshName,
                    spotId,
                    stableType,
                    instanceSpot,
                    restoreSpotSnapshot,
                    payload,
                    participants,
                    List.of());
        }

        StageRequest {
            Objects.requireNonNull(fence, "fence");
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            requireText(sourceOwnerId, "sourceOwnerId");
            requireText(targetOwnerId, "targetOwnerId");
            requireText(meshName, "meshName");
            requireText(spotId, "spotId");
            requireText(stableType, "stableType");
            Objects.requireNonNull(payload, "payload");
            if (advertisedReceiveChunkLimitBytes < 0) {
                throw new IllegalArgumentException(
                        "advertised receive chunk limit must not be negative");
            }
            if (payload.size() == 0) {
                throw new IllegalArgumentException("relocation stage payload is required");
            }
            participants = List.copyOf(Objects.requireNonNull(participants, "participants"));
            sessionRoutes = List.copyOf(Objects.requireNonNull(sessionRoutes, "sessionRoutes"));
            if (sourceNodeGeneration == 0
                    || sourceOwnerLeaseGeneration <= 0
                    || targetNodeGeneration == 0
                    || targetOwnerLeaseGeneration <= 0) {
                throw new IllegalArgumentException(
                        "relocation stage contains an invalid generation");
            }
            if (participants.isEmpty() || participants.size() > MAX_PARTICIPANTS) {
                throw new IllegalArgumentException("relocation participant count is invalid");
            }
            String previous = null;
            for (ParticipantFence participant : participants) {
                if (previous != null && compareUtf8(previous, participant.authorityKey()) >= 0) {
                    throw new IllegalArgumentException("relocation participants are not canonical");
                }
                previous = participant.authorityKey();
            }
            Set<String> routedActorIds = new HashSet<>();
            for (SessionRouteFence route : sessionRoutes) {
                if (!routedActorIds.add(route.actorId())) {
                    throw new IllegalArgumentException("Session route ActorId is duplicated");
                }
                boolean actorMatches =
                        participants.stream()
                                .anyMatch(
                                        participant ->
                                                participant.objectKind() == 1
                                                        && participant
                                                                .objectId()
                                                                .equals(route.actorId())
                                                        && participant.objectGeneration()
                                                                == route.actorObjectGeneration()
                                                        && participant
                                                                        .sourceAuthorityOwnerGeneration()
                                                                == route
                                                                        .sourceAuthorityOwnerGeneration());
                if (!actorMatches) {
                    throw new IllegalArgumentException("Session route is outside Actor inventory");
                }
            }
        }

        int relocationPayloadSize() {
            return payload.size();
        }

        public byte[] relocationPayload() {
            return payload.bytes();
        }
    }

    record SessionRouteFence(
            String actorId,
            long actorObjectGeneration,
            long sourceAuthorityOwnerGeneration,
            String sourceAuthorityStoreVersion,
            RoutingId sessionOwnerNodeRid,
            long sessionOwnerNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            RoutingId sessionRid,
            long bindingGeneration) {
        ServiceWireV1.RelocationSessionBinding binding(long participantId) {
            return ServiceWireV1.RelocationSessionBinding.newBuilder()
                    .setParticipantId(participantId)
                    .setSessionOwnerNodeRid(ByteString.copyFrom(sessionOwnerNodeRid.toBytes()))
                    .setSessionOwnerNodeGeneration(sessionOwnerNodeGeneration)
                    .setSessionOwnerId(sessionOwnerId)
                    .setSessionOwnerLeaseGeneration(sessionOwnerLeaseGeneration)
                    .setSessionRid(ByteString.copyFrom(sessionRid.toBytes()))
                    .setBindingGeneration(bindingGeneration)
                    .build();
        }

        SessionRouteFence {
            requireText(actorId, "actorId");
            requireText(sourceAuthorityStoreVersion, "sourceAuthorityStoreVersion");
            Objects.requireNonNull(sessionOwnerNodeRid, "sessionOwnerNodeRid");
            requireText(sessionOwnerId, "sessionOwnerId");
            Objects.requireNonNull(sessionRid, "sessionRid");
            positive(actorObjectGeneration, "actorObjectGeneration");
            positive(sourceAuthorityOwnerGeneration, "sourceAuthorityOwnerGeneration");
            nonzero(sessionOwnerNodeGeneration, "sessionOwnerNodeGeneration");
            positive(sessionOwnerLeaseGeneration, "sessionOwnerLeaseGeneration");
            nonzero(bindingGeneration, "bindingGeneration");
        }
    }

    record ParticipantFence(
            String authorityKey,
            int objectKind,
            String objectId,
            String stableType,
            boolean restoreSnapshot,
            long objectGeneration,
            long sourceAuthorityOwnerGeneration) {
        ParticipantFence {
            requireText(authorityKey, "authorityKey");
            if (objectKind < 1 || objectKind > 3) {
                throw new IllegalArgumentException(
                        "participant objectKind must be Actor, User Spot or Instance Spot");
            }
            requireText(objectId, "objectId");
            requireText(stableType, "stableType");
            positive(objectGeneration, "objectGeneration");
            positive(sourceAuthorityOwnerGeneration, "sourceAuthorityOwnerGeneration");
        }

        systems.zlink.framework.locations.ZLinkPlacementObjectKind placementKind() {
            for (var kind : systems.zlink.framework.locations.ZLinkPlacementObjectKind.values()) {
                if (kind.value() == objectKind) return kind;
            }
            throw new IllegalStateException("participant objectKind");
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " is required");
        }
        int length = value.getBytes(StandardCharsets.UTF_8).length;
        if (length > MAX_TEXT_BYTES) {
            throw new IllegalArgumentException(name + " exceeds its UTF-8 bound");
        }
        return value;
    }

    private static long nonzero(long value, String name) {
        if (value == 0) {
            throw new IllegalArgumentException(name + " must be nonzero");
        }
        return value;
    }

    private static long positive(long value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    private static int compareUtf8(String left, String right) {
        return Arrays.compareUnsigned(
                left.getBytes(StandardCharsets.UTF_8), right.getBytes(StandardCharsets.UTF_8));
    }
}
