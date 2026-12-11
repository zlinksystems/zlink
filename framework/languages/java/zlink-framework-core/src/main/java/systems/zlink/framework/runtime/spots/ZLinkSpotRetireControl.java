package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import com.google.protobuf.ByteString;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator.TargetIngressAuthority;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import zlink.framework.service.v1.ServiceWireV1;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Infrastructure-only request/reply bridge for User Spot relocation control. The handoff payload
 * lives in source memory and travels directly with the stage request; commands carry the exact
 * aggregate, node and owner fences plus the payload the target assembles and restores (spec 28
 * §4.2).
 */
final class ZLinkSpotRetireControl {
    private static final int MAGIC = 0x5a4c5243; // ZLRC
    private static final int VERSION = 1;
    private static final int STAGE = 1;
    private static final int PUBLISH = 2;
    private static final int ABORT = 3;
    private static final int RELAY_REPLY = 5;
    private static final int RELAY_ACK = 126;
    private static final int ACK = 127;
    private static final int MAX_TEXT_BYTES = 4096;
    private static final int MAX_COMMAND_BYTES = 64 * 1024 * 1024;
    private static final int MAX_PARTICIPANTS = 1024;
    private static final int MAX_RELOCATION_REPLY_PARTS = 64;

    private ZLinkSpotRetireControl() {}

    static Client client(ZLinkInternalMeshNode node) {
        return new Client(node);
    }

    static Target install(
            ZLinkInternalMeshNode node, TargetEndpoint endpoint, Consumer<Runnable> resubmit) {
        Target target = new Target(endpoint, resubmit);
        node.setRelocationControlHandler(target::handle);
        return target;
    }

    static final class Client {
        private final ZLinkInternalMeshNode node;

        private Client(ZLinkInternalMeshNode node) {
            this.node = Objects.requireNonNull(node, "node");
        }

        CompletionStage<ZLinkSpotRelocationReplyRoutes.Ack> relayReply(
                RoutingId sourceNodeRid,
                Fence fence,
                ZLinkSpotRelocationReplyRoutes.Relay relay,
                Duration timeout) {
            return node.requestRelocationControl(sourceNodeRid, encodeRelay(fence, relay), timeout)
                    .thenApply(reply -> decodeRelayAck(reply, fence));
        }

        CompletionStage<ZLinkServiceRelocationWireCodec.ReplyRelayAck> relayCanonicalReply(
                RoutingId landingNodeRid,
                ZLinkServiceRelocationWireCodec.RequestSourceFence expectedSource,
                ZLinkServiceRelocationWireCodec.StoredReply reply,
                Duration timeout) {
            return node.requestRelocationReplyRelay(landingNodeRid, expectedSource, reply, timeout);
        }
    }

    static final class Target {
        private final TargetEndpoint endpoint;
        private final Consumer<Runnable> resubmit;
        // A slot's staged/published/aborted fields and this index are one C2
        // aggregate. A concurrent map would not preserve their transition.
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final Map<Fence, Slot> slots = new HashMap<>();

        private Target(TargetEndpoint endpoint, Consumer<Runnable> resubmit) {
            this.endpoint = Objects.requireNonNull(endpoint, "endpoint");
            this.resubmit = Objects.requireNonNull(resubmit, "resubmit");
        }

        CompletionStage<byte[]> handle(RoutingId transportSource, byte[] encoded) {
            Command command = decode(encoded);
            if (command instanceof RelayReplyCommand relay) {
                return endpoint.relayReply(transportSource, relay.relay())
                        .thenApply(ack -> encodeRelayAck(relay.fence(), ack));
            }
            if (command instanceof StageCommand stage) {
                if (!stage.request().sourceNodeRid().equals(transportSource)) {
                    return failed(
                            new IllegalArgumentException(
                                    "relocation source RID does not match transport"));
                }
                return stage(stage, encoded);
            }
            Slot slot = inStateLane(() -> slots.get(command.fence()));
            if (slot == null || !slot.request.sourceNodeRid().equals(transportSource)) {
                return failed(new IllegalStateException("relocation target stage is unavailable"));
            }
            if (command instanceof PublishCommand) {
                return publish(slot);
            }
            return abort(slot);
        }

        private CompletionStage<byte[]> stage(StageCommand command, byte[] encoded) {
            byte[] digest = sha256(encoded);
            Slot candidate = new Slot(command.request(), digest);
            StageState state =
                    inStateLane(
                            () -> {
                                Slot slot = slots.get(command.fence());
                                if (slot == null) {
                                    slots.put(command.fence(), candidate);
                                    return new StageState(candidate, true, null);
                                }
                                if (!Arrays.equals(slot.stageDigest, digest)) {
                                    return new StageState(
                                            null,
                                            false,
                                            new IllegalArgumentException(
                                                    "duplicate relocation stage payload differs"));
                                }
                                if (slot.aborted) {
                                    return new StageState(
                                            null,
                                            false,
                                            new IllegalStateException(
                                                    "aborted relocation cannot be staged again"));
                                }
                                return new StageState(slot, false, null);
                            });
            if (state.failure != null) {
                return failed(state.failure);
            }
            if (state.start) {
                startStage(command.fence(), candidate);
            }
            return state.slot.staged.thenApply(ignored -> encodeAck(command.fence()));
        }

        private CompletionStage<byte[]> publish(Slot slot) {
            PublishState state =
                    inStateLane(
                            () -> {
                                if (slot.aborted) {
                                    return new PublishState(
                                            null,
                                            null,
                                            new IllegalStateException(
                                                    "aborted relocation cannot be published"));
                                }
                                if (slot.published != null) {
                                    return new PublishState(slot.published, null, null);
                                }
                                CompletableFuture<byte[]> published = new CompletableFuture<>();
                                slot.published = published;
                                return new PublishState(published, slot, null);
                            });
            if (state.failure != null) {
                return failed(state.failure);
            }
            if (state.start == null) {
                return state.published;
            }
            //  Install the exact slot claim before a completed stage invokes
            //  endpoint.publish inline and reenters relocation control.
            state.start
                    .staged
                    .thenCompose(
                            ignored -> {
                                var request = state.start.request;
                                return endpoint.publish(
                                        request,
                                        endpoint.prepareCompletions(request, List.of(), resubmit));
                            })
                    .thenApply(ignored -> encodeAck(state.start.request.fence()))
                    .whenComplete(
                            (ack, failure) -> {
                                if (failure == null) {
                                    state.published.complete(ack);
                                } else {
                                    state.published.completeExceptionally(failure);
                                }
                            });
            return state.published;
        }

        private CompletionStage<byte[]> abort(Slot slot) {
            AbortState state =
                    inStateLane(
                            () -> {
                                if (slot.published != null) {
                                    return new AbortState(
                                            false,
                                            new IllegalStateException(
                                                    "published relocation cannot roll back to"
                                                            + " source"));
                                }
                                if (slot.aborted) {
                                    return new AbortState(false, null);
                                }
                                slot.aborted = true;
                                return new AbortState(true, null);
                            });
            if (state.failure != null) {
                return failed(state.failure);
            }
            if (!state.start) {
                return CompletableFuture.completedFuture(encodeAck(slot.request.fence()));
            }
            return slot.staged
                    .handle((ignored, stageFailure) -> null)
                    .thenCompose(ignored -> endpoint.abort(slot.request))
                    .thenApply(ignored -> encodeAck(slot.request.fence()));
        }

        private void startStage(Fence fence, Slot candidate) {
            try {
                endpoint.stage(candidate.request)
                        .whenComplete(
                                (ignored, failure) -> {
                                    if (failure == null) {
                                        candidate.staged.complete(null);
                                    } else {
                                        inStateLane(
                                                () -> {
                                                    slots.remove(fence, candidate);
                                                    return null;
                                                });
                                        candidate.staged.completeExceptionally(unwrap(failure));
                                    }
                                });
            } catch (RuntimeException failure) {
                inStateLane(
                        () -> {
                            slots.remove(fence, candidate);
                            return null;
                        });
                candidate.staged.completeExceptionally(failure);
            }
        }

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }

        private record StageState(Slot slot, boolean start, RuntimeException failure) {}

        private record PublishState(
                CompletableFuture<byte[]> published, Slot start, RuntimeException failure) {}

        private record AbortState(boolean start, RuntimeException failure) {}
    }

    interface TargetEndpoint {
        default ZLinkActorJoinCanonicalAdapter actorJoin() {
            return null;
        }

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

        /** Stages one command 31 frozen application record in arrival order. */
        default CompletionStage<Void> stageRelayedRecord(
                StageRequest request, WireRecord frozenRecord) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("relocation data staging is unavailable"));
        }

        CompletionStage<Void> abort(StageRequest request);

        default CompletionStage<ZLinkSpotRelocationReplyRoutes.Ack> relayReply(
                RoutingId transportSource, ZLinkSpotRelocationReplyRoutes.Relay relay) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("relocation reply relay is unavailable"));
        }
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
                byte[] relocationPayload,
                List<ParticipantFence> participants,
                List<SessionRouteFence> sessionRoutes,
                long advertisedReceiveChunkLimitBytes) {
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
                    StreamPayload.encoded(relocationPayload),
                    participants,
                    sessionRoutes,
                    advertisedReceiveChunkLimitBytes);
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
                byte[] relocationPayload,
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
                    StreamPayload.encoded(relocationPayload),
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
                byte[] relocationPayload,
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
                    relocationPayload,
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

        /** CRC-32C of the whole encoded handoff payload (spec 28 §4.2). */
        long relocationPayloadChecksumCrc32c() {
            return payload.checksumCrc32c();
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
    }

    private sealed interface Command
            permits StageCommand, PublishCommand, AbortCommand, RelayReplyCommand {
        Fence fence();
    }

    private record StageCommand(StageRequest request) implements Command {
        @Override
        public Fence fence() {
            return request.fence();
        }
    }

    private record PublishCommand(Fence fence) implements Command {}

    private record AbortCommand(Fence fence) implements Command {}

    private record RelayReplyCommand(Fence fence, ZLinkSpotRelocationReplyRoutes.Relay relay)
            implements Command {}

    private static final class Slot {
        private final StageRequest request;
        private final byte[] stageDigest;
        private final CompletableFuture<Void> staged = new CompletableFuture<>();
        private CompletableFuture<byte[]> published;
        private boolean aborted;

        private Slot(StageRequest request, byte[] stageDigest) {
            this.request = request;
            this.stageDigest = stageDigest;
        }
    }

    static byte[] encodeStage(StageRequest request) {
        return write(
                STAGE,
                output -> {
                    writeFence(output, request.fence());
                    writeRid(output, request.sourceNodeRid());
                    output.writeLong(request.sourceNodeGeneration());
                    writeText(output, request.sourceOwnerId());
                    output.writeLong(request.sourceOwnerLeaseGeneration());
                    writeRid(output, request.targetNodeRid());
                    output.writeLong(request.targetNodeGeneration());
                    writeText(output, request.targetOwnerId());
                    output.writeLong(request.targetOwnerLeaseGeneration());
                    writeText(output, request.meshName());
                    writeText(output, request.spotId());
                    writeText(output, request.stableType());
                    output.writeBoolean(request.instanceSpot());
                    output.writeBoolean(request.restoreSpotSnapshot());
                    byte[] payload = request.relocationPayload();
                    output.writeInt(payload.length);
                    output.write(payload);
                    output.writeInt(request.participants().size());
                    for (ParticipantFence participant : request.participants()) {
                        writeText(output, participant.authorityKey());
                        output.writeByte(participant.objectKind());
                        writeText(output, participant.objectId());
                        writeText(output, participant.stableType());
                        output.writeBoolean(participant.restoreSnapshot());
                        output.writeLong(participant.objectGeneration());
                        output.writeLong(participant.sourceAuthorityOwnerGeneration());
                    }
                    output.writeInt(request.sessionRoutes().size());
                    for (SessionRouteFence route : request.sessionRoutes()) {
                        writeText(output, route.actorId());
                        output.writeLong(route.actorObjectGeneration());
                        output.writeLong(route.sourceAuthorityOwnerGeneration());
                        writeText(output, route.sourceAuthorityStoreVersion());
                        writeRid(output, route.sessionOwnerNodeRid());
                        output.writeLong(route.sessionOwnerNodeGeneration());
                        writeText(output, route.sessionOwnerId());
                        output.writeLong(route.sessionOwnerLeaseGeneration());
                        writeRid(output, route.sessionRid());
                        output.writeLong(route.bindingGeneration());
                    }
                });
    }

    static byte[] encodeFence(int kind, Fence fence) {
        return write(kind, output -> writeFence(output, fence));
    }

    private static byte[] encodeRelay(Fence fence, ZLinkSpotRelocationReplyRoutes.Relay relay) {
        return write(
                RELAY_REPLY,
                output -> {
                    writeFence(output, fence);
                    output.writeLong(relay.operation().high());
                    output.writeLong(relay.operation().low());
                    output.writeLong(relay.replyRouteId());
                    writeText(output, relay.spotId());
                    output.writeLong(relay.objectGeneration());
                    writeText(output, relay.sourceOwnerId());
                    output.writeLong(relay.sourceOwnerLeaseGeneration());
                    writeRid(output, relay.sourceNodeRid());
                    output.writeLong(relay.sourceNodeGeneration());
                    output.writeLong(relay.targetNodeGeneration());
                    output.writeLong(relay.targetAttemptGeneration());
                    output.writeInt(relay.hopCount());
                    output.writeInt(relay.parts().size());
                    for (byte[] part : relay.parts()) {
                        output.writeInt(part.length);
                        output.write(part);
                    }
                });
    }

    private static byte[] encodeAck(Fence fence) {
        return write(ACK, output -> writeFence(output, fence));
    }

    private static Command decode(byte[] encoded) {
        byte[] bytes = Objects.requireNonNull(encoded, "encoded");
        if (bytes.length == 0 || bytes.length > MAX_COMMAND_BYTES) {
            throw new IllegalArgumentException("relocation command exceeds its size bound");
        }
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes));
            if (input.readInt() != MAGIC || input.readUnsignedByte() != VERSION) {
                throw new IllegalArgumentException("relocation command prefix is invalid");
            }
            int kind = input.readUnsignedByte();
            Command command;
            if (kind == STAGE) {
                Fence fence = readFence(input);
                RoutingId sourceNode = readRid(input);
                long sourceNodeGeneration = nonzero(input.readLong(), "sourceNodeGeneration");
                String sourceOwner = readText(input);
                long sourceOwnerGeneration =
                        positive(input.readLong(), "sourceOwnerLeaseGeneration");
                RoutingId targetNode = readRid(input);
                long targetNodeGeneration = nonzero(input.readLong(), "targetNodeGeneration");
                String targetOwner = readText(input);
                long targetOwnerGeneration =
                        positive(input.readLong(), "targetOwnerLeaseGeneration");
                String meshName = readText(input);
                String spotId = readText(input);
                String stableType = readText(input);
                boolean instanceSpot = input.readBoolean();
                boolean restoreSpotSnapshot = input.readBoolean();
                int payloadLength = input.readInt();
                if (payloadLength < 1 || payloadLength > MAX_COMMAND_BYTES) {
                    throw new IllegalArgumentException(
                            "relocation stage payload length is invalid");
                }
                byte[] payload = input.readNBytes(payloadLength);
                if (payload.length != payloadLength) {
                    throw new EOFException();
                }
                int participantCount = input.readInt();
                if (participantCount < 1 || participantCount > MAX_PARTICIPANTS) {
                    throw new IllegalArgumentException("relocation participant count is invalid");
                }
                ArrayList<ParticipantFence> participants = new ArrayList<>(participantCount);
                for (int index = 0; index < participantCount; index++) {
                    participants.add(
                            new ParticipantFence(
                                    readText(input),
                                    input.readUnsignedByte(),
                                    readText(input),
                                    readText(input),
                                    input.readBoolean(),
                                    positive(input.readLong(), "objectGeneration"),
                                    positive(input.readLong(), "sourceAuthorityOwnerGeneration")));
                }
                int sessionRouteCount = input.readInt();
                if (sessionRouteCount < 0 || sessionRouteCount > MAX_PARTICIPANTS) {
                    throw new IllegalArgumentException("Session route count is invalid");
                }
                ArrayList<SessionRouteFence> sessionRoutes = new ArrayList<>(sessionRouteCount);
                for (int index = 0; index < sessionRouteCount; index++) {
                    sessionRoutes.add(
                            new SessionRouteFence(
                                    readText(input),
                                    positive(input.readLong(), "actorObjectGeneration"),
                                    positive(input.readLong(), "sourceAuthorityOwnerGeneration"),
                                    readText(input),
                                    readRid(input),
                                    nonzero(input.readLong(), "sessionOwnerNodeGeneration"),
                                    readText(input),
                                    positive(input.readLong(), "sessionOwnerLeaseGeneration"),
                                    readRid(input),
                                    nonzero(input.readLong(), "bindingGeneration")));
                }
                command =
                        new StageCommand(
                                new StageRequest(
                                        fence,
                                        sourceNode,
                                        sourceNodeGeneration,
                                        sourceOwner,
                                        sourceOwnerGeneration,
                                        targetNode,
                                        targetNodeGeneration,
                                        targetOwner,
                                        targetOwnerGeneration,
                                        meshName,
                                        spotId,
                                        stableType,
                                        instanceSpot,
                                        restoreSpotSnapshot,
                                        payload,
                                        participants,
                                        sessionRoutes));
            } else if (kind == PUBLISH) {
                command = new PublishCommand(readFence(input));
            } else if (kind == ABORT) {
                command = new AbortCommand(readFence(input));
            } else if (kind == RELAY_REPLY) {
                Fence fence = readFence(input);
                var operation =
                        new ZLinkSpotRelocationReplyRoutes.OperationId(
                                input.readLong(), input.readLong());
                long replyRouteId = positive(input.readLong(), "replyRouteId");
                String spotId = readText(input);
                long objectGeneration = positive(input.readLong(), "objectGeneration");
                String sourceOwnerId = readText(input);
                long sourceOwnerLeaseGeneration =
                        positive(input.readLong(), "sourceOwnerLeaseGeneration");
                RoutingId sourceNodeRid = readRid(input);
                long sourceNodeGeneration = nonzero(input.readLong(), "sourceNodeGeneration");
                long targetNodeGeneration = nonzero(input.readLong(), "targetNodeGeneration");
                long targetAttemptGeneration =
                        positive(input.readLong(), "targetAttemptGeneration");
                int hopCount = input.readInt();
                int partCount = input.readInt();
                if (partCount < 1 || partCount > MAX_RELOCATION_REPLY_PARTS) {
                    throw new IllegalArgumentException("relocation reply part count is invalid");
                }
                ArrayList<byte[]> parts = new ArrayList<>(partCount);
                for (int index = 0; index < partCount; index++) {
                    int length = input.readInt();
                    if (length < 0 || length > MAX_COMMAND_BYTES) {
                        throw new IllegalArgumentException("relocation reply part is too large");
                    }
                    byte[] part = input.readNBytes(length);
                    if (part.length != length) {
                        throw new EOFException();
                    }
                    parts.add(part);
                }
                command =
                        new RelayReplyCommand(
                                fence,
                                new ZLinkSpotRelocationReplyRoutes.Relay(
                                        operation,
                                        replyRouteId,
                                        spotId,
                                        objectGeneration,
                                        sourceOwnerId,
                                        sourceOwnerLeaseGeneration,
                                        sourceNodeRid,
                                        sourceNodeGeneration,
                                        targetNodeGeneration,
                                        targetAttemptGeneration,
                                        hopCount,
                                        parts));
            } else {
                throw new IllegalArgumentException("relocation command kind is invalid");
            }
            if (input.available() != 0) {
                throw new IllegalArgumentException("relocation command contains trailing bytes");
            }
            return command;
        } catch (EOFException failure) {
            throw new IllegalArgumentException("relocation command is truncated", failure);
        } catch (IOException failure) {
            throw new IllegalArgumentException("relocation command is invalid", failure);
        }
    }

    private static byte[] encodeRelayAck(Fence fence, ZLinkSpotRelocationReplyRoutes.Ack ack) {
        return write(
                RELAY_ACK,
                output -> {
                    writeFence(output, fence);
                    output.writeByte(ack.ordinal());
                });
    }

    private static ZLinkSpotRelocationReplyRoutes.Ack decodeRelayAck(
            byte[] encoded, Fence expectedFence) {
        try {
            DataInputStream input = new DataInputStream(new ByteArrayInputStream(encoded));
            if (input.readInt() != MAGIC
                    || input.readUnsignedByte() != VERSION
                    || input.readUnsignedByte() != RELAY_ACK
                    || !readFence(input).equals(expectedFence)) {
                throw new IllegalArgumentException("relocation reply acknowledgment is invalid");
            }
            int state = input.readUnsignedByte();
            if (state >= ZLinkSpotRelocationReplyRoutes.Ack.values().length
                    || input.available() != 0) {
                throw new IllegalArgumentException(
                        "relocation reply acknowledgment state is invalid");
            }
            return ZLinkSpotRelocationReplyRoutes.Ack.values()[state];
        } catch (IOException failure) {
            throw new IllegalArgumentException(
                    "relocation reply acknowledgment is invalid", failure);
        }
    }

    private static byte[] write(int kind, IoWriter writer) {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream output = new DataOutputStream(bytes);
            output.writeInt(MAGIC);
            output.writeByte(VERSION);
            output.writeByte(kind);
            writer.write(output);
            output.flush();
            byte[] result = bytes.toByteArray();
            if (result.length > MAX_COMMAND_BYTES) {
                throw new IllegalArgumentException("relocation command exceeds its size bound");
            }
            return result;
        } catch (IOException failure) {
            throw new IllegalStateException("relocation command could not be encoded", failure);
        }
    }

    private static void writeFence(DataOutputStream output, Fence fence) throws IOException {
        output.writeLong(fence.aggregateId().getMostSignificantBits());
        output.writeLong(fence.aggregateId().getLeastSignificantBits());
        output.writeLong(fence.aggregateGeneration());
    }

    private static Fence readFence(DataInputStream input) throws IOException {
        return new Fence(
                new UUID(input.readLong(), input.readLong()),
                positive(input.readLong(), "aggregateGeneration"));
    }

    private static void writeRid(DataOutputStream output, RoutingId rid) throws IOException {
        byte[] bytes = rid.toBytes();
        output.writeShort(bytes.length);
        output.write(bytes);
    }

    private static RoutingId readRid(DataInputStream input) throws IOException {
        int length = input.readUnsignedShort();
        if (length < 1 || length > 255) {
            throw new IllegalArgumentException("relocation RID length is invalid");
        }
        byte[] bytes = input.readNBytes(length);
        if (bytes.length != length) {
            throw new EOFException();
        }
        return RoutingId.from(bytes);
    }

    private static void writeText(DataOutputStream output, String value) throws IOException {
        byte[] bytes = requireText(value, "value").getBytes(StandardCharsets.UTF_8);
        output.writeShort(bytes.length);
        output.write(bytes);
    }

    private static String readText(DataInputStream input) throws IOException {
        int length = input.readUnsignedShort();
        if (length < 1 || length > MAX_TEXT_BYTES) {
            throw new IllegalArgumentException("relocation text length is invalid");
        }
        byte[] bytes = input.readNBytes(length);
        if (bytes.length != length) {
            throw new EOFException();
        }
        try {
            return StandardCharsets.UTF_8
                    .newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes))
                    .toString();
        } catch (CharacterCodingException failure) {
            throw new IllegalArgumentException("relocation text is not strict UTF-8", failure);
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

    private static byte[] sha256(byte[] value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value);
        } catch (NoSuchAlgorithmException failure) {
            throw new IllegalStateException("SHA-256 is unavailable", failure);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    @FunctionalInterface
    private interface IoWriter {
        void write(DataOutputStream output) throws IOException;
    }
}
