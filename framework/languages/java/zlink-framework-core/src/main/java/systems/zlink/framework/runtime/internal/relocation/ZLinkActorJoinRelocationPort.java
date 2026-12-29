package systems.zlink.framework.runtime.internal.relocation;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Internal goal/profile seam from public Actor Join to canonical relocation. */
public interface ZLinkActorJoinRelocationPort {
    CompletionStage<Submission> relocate(Goal goal, Duration timeout);

    default CompletionStage<Void> awaitTargetPublication(
            String meshName, ZLinkBackendActorRef actor, long deadlineNanos) {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    /** Joins the existing departure terminal before preparing the same incarnation again. */
    default CompletionStage<Void> awaitSourceCleanup(String actorId, long objectGeneration) {
        return java.util.concurrent.CompletableFuture.completedFuture(null);
    }

    void admit(Admission admission);

    CompletionStage<Void> discardTargetJoins(Object targetSpot);

    /**
     * Admits a canonical inbound Actor Join and transfers {@code admissionPermit} to the new
     * registry attempt when registered. If registration does not create a new attempt, the permit
     * stays with the caller to close via {@link
     * ZLinkActivationAdmission.Permit#closeIfUntransferred()}.
     */
    void admitCanonical(
            CanonicalAdmission admission, ZLinkActivationAdmission.Permit admissionPermit);

    record Goal(
            UUID relocationId,
            ZLinkActorJoinOperationId operationId,
            ZLinkBackendActorRef sourceActor,
            String sourceMeshName,
            String actorType,
            String targetSpotId,
            long targetSpotGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long targetSpotAuthorityOwnerGeneration,
            long targetOwnerLeaseGeneration,
            byte[] rawReply,
            //  Non-null only for a deferred Join whose mailbox barrier is the
            //  actor queue's active turn: source preparation must seal that
            //  exact active turn instead of reserving a new lifecycle boundary
            //  that would queue behind the barrier itself and never activate.
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle activeTurnSeal,
            //  The target's advertised relocation state chunk receive limit
            //  from the Join Accepted reply (spec 15 §4.2); 0 means not
            //  advertised (a mixed-version peer, or a legacy admission reply).
            long advertisedReceiveChunkLimitBytes,
            String requestContentType,
            byte[] rawRequest,
            String replyContentType,
            boolean completionRequested) {
        public Goal {
            Objects.requireNonNull(relocationId, "relocationId");
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(sourceActor, "sourceActor");
            Objects.requireNonNull(sourceMeshName, "sourceMeshName");
            Objects.requireNonNull(actorType, "actorType");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            rawReply = Objects.requireNonNull(rawReply, "rawReply").clone();
            requestContentType = Objects.requireNonNull(requestContentType, "requestContentType");
            rawRequest = Objects.requireNonNull(rawRequest, "rawRequest").clone();
            if (relocationId.equals(new UUID(0L, 0L))
                    || targetSpotGeneration == 0
                    || targetNodeGeneration == 0
                    || targetSpotAuthorityOwnerGeneration == 0
                    || targetOwnerLeaseGeneration <= 0
                    || advertisedReceiveChunkLimitBytes < 0
                    || requestContentType.isBlank()) {
                throw new IllegalArgumentException(
                        "direct Join relocation target fence is invalid");
            }
        }

        @Override
        public byte[] rawReply() {
            return rawReply.clone();
        }

        @Override
        public byte[] rawRequest() {
            return rawRequest.clone();
        }
    }

    record CanonicalAdmission(
            UUID relocationId,
            String actorId,
            String actorType,
            long objectGeneration,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long sourceAuthorityOwnerGeneration,
            long sourceOwnerLeaseGeneration,
            String targetSpotId,
            long targetSpotGeneration,
            RoutingId targetNodeRid,
            long targetNodeGeneration,
            long targetSpotAuthorityOwnerGeneration,
            long targetOwnerLeaseGeneration,
            Object targetSpot,
            Function<ZLinkActor, CompletionStage<Void>> joined,
            String requestContentType,
            byte[] rawRequest,
            Instant preparationDeadline) {
        public CanonicalAdmission {
            Objects.requireNonNull(relocationId, "relocationId");
            Objects.requireNonNull(actorId, "actorId");
            Objects.requireNonNull(actorType, "actorType");
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            Objects.requireNonNull(targetNodeRid, "targetNodeRid");
            Objects.requireNonNull(targetSpot, "targetSpot");
            Objects.requireNonNull(joined, "joined");
            Objects.requireNonNull(requestContentType, "requestContentType");
            rawRequest = Objects.requireNonNull(rawRequest, "rawRequest").clone();
            Objects.requireNonNull(preparationDeadline, "preparationDeadline");
            if (relocationId.equals(new UUID(0L, 0L))
                    || actorId.isBlank()
                    || actorType.isBlank()
                    || objectGeneration <= 0
                    || sourceNodeGeneration == 0
                    || sourceAuthorityOwnerGeneration <= 0
                    || sourceOwnerLeaseGeneration <= 0
                    || targetSpotId.isBlank()
                    || targetSpotGeneration == 0
                    || targetNodeGeneration == 0
                    || targetSpotAuthorityOwnerGeneration == 0
                    || targetOwnerLeaseGeneration <= 0
                    || requestContentType.isBlank()) {
                throw new IllegalArgumentException(
                        "canonical Actor Join recovery admission fence is invalid");
            }
        }

        @Override
        public byte[] rawRequest() {
            return rawRequest.clone();
        }
    }

    record Admission(
            UUID relocationId,
            ZLinkActorJoinOperationId operationId,
            String actorId,
            //  actorType and objectGeneration identify the object the
            //  relocation temporary queue prewarm is registered for (spec 15
            //  §4.2, spec 28 §3 exact identity == relocationId here since
            //  targetAttemptGeneration/coordinator fence are not known yet at
            //  admission time).
            String actorType,
            long objectGeneration,
            String targetSpotId,
            Object targetSpot,
            Function<ZLinkActor, CompletionStage<Void>> joined,
            ZLinkMessage reply,
            Instant preparationDeadline,
            boolean completionRequested) {
        public Admission {
            Objects.requireNonNull(relocationId, "relocationId");
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(actorId, "actorId");
            Objects.requireNonNull(actorType, "actorType");
            Objects.requireNonNull(targetSpotId, "targetSpotId");
            Objects.requireNonNull(targetSpot, "targetSpot");
            Objects.requireNonNull(joined, "joined");
            Objects.requireNonNull(reply, "reply");
            if (objectGeneration <= 0) {
                throw new IllegalArgumentException(
                        "direct Join admission object generation must be positive");
            }
            Objects.requireNonNull(preparationDeadline, "preparationDeadline");
        }
    }

    /** Relay readiness and the separate source-only terminal; neither claims target commit. */
    record Submission(ZLinkBackendActorRef targetActor, CompletionStage<Void> sourceCleanup) {
        public Submission(ZLinkBackendActorRef targetActor) {
            this(targetActor, java.util.concurrent.CompletableFuture.completedFuture(null));
        }

        public Submission {
            Objects.requireNonNull(sourceCleanup, "sourceCleanup");
            Objects.requireNonNull(targetActor, "targetActor");
        }
    }
}
