package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkBoundSession;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.spots.ZLinkSpot;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

final class ZLinkActorContextState {
    private static final JoinClaim JOIN_COMPLETION_SEALED =
            new JoinClaim(new Object(), CompletableFuture.completedFuture(null));
    private ZLinkActor actor;
    private final String actorId;
    private final String meshName;
    private volatile ZLinkBackendActorRef actorRef;
    private volatile AuthorityEnd authorityEnd;

    /** One registered Join and the end of its claim. */
    private record JoinClaim(Object owner, CompletableFuture<Void> ended) {}

    enum AuthorityEnd {
        ABSENT(ZLinkFrameworkErrorKind.NOT_FOUND, "Actor authority is absent"),
        MOVED(ZLinkFrameworkErrorKind.UNAVAILABLE, "Actor authority is no longer local"),
        SHUTDOWN(ZLinkFrameworkErrorKind.SHUTTING_DOWN, "Actor owner is shutting down");

        private final ZLinkFrameworkErrorKind kind;
        private final String message;

        AuthorityEnd(ZLinkFrameworkErrorKind kind, String message) {
            this.kind = kind;
            this.message = message;
        }

        private ZLinkFrameworkException failure(String actorId) {
            return new ZLinkFrameworkException(kind, message + ": " + actorId);
        }
    }

    private ZLinkBoundSession boundSession;
    // The local token identifies this context attachment for cleanup. The SpotNode record
    // owns the Session-issued binding fence, including across relocation.
    private long sessionBindingToken;
    private RoutingId entrySpotNodeRid;
    private String entrySpotId;
    private String entryRouterChannelId;
    private String spotId;
    private ZLinkSpot<?> spot;
    private boolean joined;
    private volatile boolean destroyAdmissionClosed;
    private final AtomicReference<JoinClaim> deferredJoinClaim = new AtomicReference<>();
    // The Actor moves while this stage is open. Moves to different targets begin on different
    // threads, so one compare-and-set takes the place of an ended move.
    private final AtomicReference<CompletableFuture<Void>> moveCompletion =
            new AtomicReference<>(CompletableFuture.completedFuture(null));

    ZLinkActorContextState(ZLinkBackendActorRef actorRef, String meshName, String entrySpotId) {
        this.actorId = actorRef.actorId();
        this.meshName = meshName;
        this.actorRef = actorRef;
        this.entrySpotNodeRid = actorRef.nodeRid();
        this.entrySpotId = entrySpotId;
    }

    ZLinkActor actor() {
        return actor;
    }

    void setActor(ZLinkActor actor) {
        this.actor = actor;
    }

    String actorId() {
        return actorId;
    }

    long objectGeneration() {
        return actorRef.generation();
    }

    String meshName() {
        return meshName;
    }

    ZLinkBackendActorRef actorRef() {
        return actorRef;
    }

    RoutingId boundSessionSourceSessionRid() {
        var route = boundSessionRoute();
        return route == null ? null : route.sessionRid();
    }

    String spotId() {
        return spotId;
    }

    RoutingId entrySpotNodeRid() {
        return entrySpotNodeRid;
    }

    String entrySpotId() {
        return entrySpotId;
    }

    String entryRouterChannelId() {
        return entryRouterChannelId;
    }

    void setEntrySpotNodeRid(RoutingId entrySpotNodeRid) {
        if (entrySpotNodeRid == null) {
            throw new ZLinkConfigurationException("entrySpotNodeRid is required");
        }
        this.entrySpotNodeRid = entrySpotNodeRid;
    }

    void setEntrySpotId(String entrySpotId) {
        if (entrySpotId == null) {
            throw new ZLinkConfigurationException("entrySpotId is required");
        }
        this.entrySpotId = entrySpotId;
    }

    void setEntryRouterChannelId(String entryRouterChannelId) {
        if (entryRouterChannelId != null && !entryRouterChannelId.isBlank()) {
            this.entryRouterChannelId = entryRouterChannelId;
        }
    }

    boolean joined() {
        return joined;
    }

    boolean steady() {
        return active() && !moving();
    }

    boolean active() {
        return actorRef != null && !destroyAdmissionClosed;
    }

    boolean moving() {
        return !moveCompletion.get().isDone();
    }

    void beginMove() {
        CompletableFuture<Void> ended = moveCompletion.get();
        if (!ended.isDone() || !moveCompletion.compareAndSet(ended, new CompletableFuture<>())) {
            //  Spec 15-spot-actor:374 — the Actor is already moving: Unavailable.
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE, "actor is already moving: " + actorId);
        }
    }

    private volatile CompletionStage<?> joinedLeave;

    void retainJoinedLeave(CompletionStage<?> leave) {
        joinedLeave = leave;
    }

    void endMove() {
        var completion = moveCompletion.get();
        var leave = joinedLeave;
        joinedLeave = null;
        if (leave == null) completion.complete(null);
        else leave.whenComplete((ignored, failure) -> completion.complete(null));
    }

    void failMove(Throwable error) {
        moveCompletion.get().completeExceptionally(error);
    }

    CompletionStage<Void> moveCompletion() {
        return moveCompletion.get();
    }

    boolean tryClaimDeferredJoin(Object claim) {
        return claim != null
                && deferredJoinClaim.compareAndSet(
                        null, new JoinClaim(claim, new CompletableFuture<>()));
    }

    void releaseDeferredJoin(Object claim) {
        JoinClaim current = deferredJoinClaim.get();
        if (current != null
                && current.owner() == claim
                && deferredJoinClaim.compareAndSet(current, null)) {
            current.ended().complete(null);
        }
    }

    void sealDeferredJoin() {
        JoinClaim ended = deferredJoinClaim.getAndSet(JOIN_COMPLETION_SEALED);
        if (ended != null) ended.ended().complete(null);
    }

    /** Ends with the registered Join and the current move; both can change the membership. */
    CompletableFuture<Void> membershipSettled() {
        JoinClaim join = deferredJoinClaim.get();
        CompletableFuture<Void> move = moveCompletion.get();
        return join == null ? move : CompletableFuture.allOf(join.ended(), move);
    }

    void requireApplicationExecution() {
        if (deferredJoinClaim.get() == JOIN_COMPLETION_SEALED) {
            throw new ZLinkActorJoinCompletionSealedException(actorId);
        }
    }

    /**
     * The SpotNode that holds this Actor's current binding record, or {@code null} when the binding
     * has no SpotNode record. That record owns the binding facts, including the Session owner
     * identity (Session-Actor binding §4).
     */
    ZLinkInternalSpotNode bindingSpotNode() {
        if (boundSession instanceof ZLinkNativeBoundSessionRuntime runtime) {
            return runtime.spotNode();
        }
        if (boundSession instanceof ZLinkBoundSessionRuntime runtime) {
            return runtime.spotNode();
        }
        return null;
    }

    ZLinkBoundSession requireBoundSession() {
        if (boundSession == null) {
            throw sessionNotBound(actorId);
        }
        return boundSession;
    }

    static ZLinkFrameworkException sessionNotBound(String actorId) {
        return systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.framework(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                "actor has no bound session: " + actorId,
                zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                        .FRAMEWORK_ERROR_CODE_ACTOR_SESSION_NOT_BOUND_VALUE);
    }

    void endAuthority(AuthorityEnd end) {
        authorityEnd = end;
    }

    ZLinkFrameworkException boundSessionAuthorityFailure() {
        var end = authorityEnd;
        return end == null ? null : end.failure(actorId);
    }

    static ZLinkFrameworkException missingAuthority(String actorId) {
        return AuthorityEnd.ABSENT.failure(actorId);
    }

    /** The unbound facade reports failures at submission, including after Actor destroy. */
    ZLinkBoundSession boundSessionOrUnbound() {
        return boundSession == null ? new ZLinkUnboundSession(this) : boundSession;
    }

    ZLinkSpot<?> requireSpot() {
        if (spot == null) {
            throw new ZLinkConfigurationException("actor has not joined a user Spot");
        }
        return spot;
    }

    ZLinkSpot<?> spot() {
        return spot;
    }

    void markJoined(ZLinkBackendActorRef actorRef, String spotId, ZLinkSpot<?> spot) {
        this.actorRef = actorRef;
        notifyBoundSessionRebound(actorRef);
        this.spotId = spotId;
        this.spot = spot;
        this.joined = true;
    }

    void markMovedToEntrySpot(
            ZLinkBackendActorRef actorRef, RoutingId entrySpotNodeRid, String entrySpotId) {
        this.actorRef = actorRef;
        notifyBoundSessionRebound(actorRef);
        this.entrySpotNodeRid = entrySpotNodeRid;
        this.entrySpotId = entrySpotId;
        this.spotId = entrySpotId;
        this.spot = null;
        this.joined = true;
    }

    void markNativeActorRef(ZLinkBackendActorRef actorRef) {
        this.actorRef = actorRef;
    }

    void markLeft() {
        spotId = null;
        spot = null;
        joined = false;
    }

    long bindSession(ZLinkBoundSession boundSession) {
        this.boundSession = boundSession;
        return ++sessionBindingToken;
    }

    ZLinkInternalSpotNode.BoundSessionRoute boundSessionRoute() {
        var node = bindingSpotNode();
        return node == null || actorRef == null
                ? null
                : node.boundSessionRoute(actorRef).orElse(null);
    }

    boolean clearBoundSession(long bindingToken, RoutingId expectedSessionRid) {
        if (boundSession != null
                && bindingToken == sessionBindingToken
                && (expectedSessionRid == null
                        || (boundSession instanceof ZLinkSessionBoundSession current
                                && expectedSessionRid.equals(current.sessionRid())))) {
            boundSession = null;
            return true;
        }
        return false;
    }

    long sessionBindingToken() {
        return sessionBindingToken;
    }

    CompletionStage<Void> rebindNativeActor(ZLinkBackendActorRef targetActor, Duration timeout) {
        if (boundSession instanceof ZLinkBoundSessionRuntime runtime) {
            return runtime.rebindNativeActor(targetActor, timeout);
        }
        return CompletableFuture.completedFuture(null);
    }

    private void notifyBoundSessionRebound(ZLinkBackendActorRef targetActor) {
        if (boundSession instanceof ZLinkBoundSessionRuntime runtime) {
            runtime.markNativeRebound(targetActor);
        }
    }

    boolean hasBoundSession() {
        return boundSession != null;
    }

    boolean hasBoundSession(RoutingId sourceNodeRid, RoutingId sourceSessionRid) {
        var route = boundSessionRoute();
        return route != null
                && Objects.equals(route.sessionOwnerNodeRid(), sourceNodeRid)
                && Objects.equals(route.sessionRid(), sourceSessionRid);
    }

    CompletionStage<Void> disconnectBoundSessionForDestroy() {
        if (boundSession instanceof ZLinkSessionBoundSession current) {
            return current.disconnectForDestroy();
        }
        return CompletableFuture.completedFuture(null);
    }

    void clearRetiredState() {
        actor = null;
        boundSession = null;
        entrySpotNodeRid = null;
        entrySpotId = null;
        entryRouterChannelId = null;
        sessionBindingToken++;
        spotId = null;
        spot = null;
        joined = false;
        actorRef = null;
        failMove(new ZLinkConfigurationException("Actor context retired while moving: " + actorId));
    }

    boolean destroyedLocally() {
        return destroyAdmissionClosed && authorityEnd == AuthorityEnd.ABSENT;
    }

    void reopenDestroyAdmission() {
        if (authorityEnd == null) {
            destroyAdmissionClosed = false;
        }
    }

    void closeDestroyAdmission(RoutingId entryNodeRid, String actorId, BooleanSupplier seal) {
        if (actorRef == null) {
            throw new ZLinkConfigurationException(
                    "actor does not have a native Actor ref: " + actorId);
        }
        if (spot != null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor must leave its current Spot before destroy: " + actorId);
        }
        if (!actorRef.nodeRid().equals(entryNodeRid)) {
            throw new ZLinkConfigurationException(
                    "actor is not owned by this Entry Spot: " + actorId);
        }

        if (!seal.getAsBoolean()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor is sealed for relocation: " + actorId);
        }
        destroyAdmissionClosed = true;
    }
}
