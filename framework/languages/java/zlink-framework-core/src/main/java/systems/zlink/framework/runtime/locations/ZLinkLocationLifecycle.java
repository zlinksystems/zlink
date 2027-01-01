package systems.zlink.framework.runtime.locations;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityConflict;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDelete;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityDeleted;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityExpectFound;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityPut;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

/** Tracks process-local materializations; durable ownership is stored only as authority. */
public final class ZLinkLocationLifecycle implements AutoCloseable {
    private static final ZLinkStoreCancellation NEVER_CANCEL = () -> false;
    private final Set<String> spots = ConcurrentHashMap.newKeySet();
    private final Map<String, ActorRef> actors = new ConcurrentHashMap<>();
    private final Set<RoutingId> sessionRoutes = ConcurrentHashMap.newKeySet();
    private final ZLinkLocationRuntime runtime;
    private final ZLinkLocationRepository store;
    private final ZLinkActorAuthorityPayloadCodec actorAuthorities =
            new ZLinkActorAuthorityPayloadCodec();
    private final ZLinkServiceAuthorityPayloadCodec spotAuthorities =
            new ZLinkServiceAuthorityPayloadCodec();

    public ZLinkLocationLifecycle(ZLinkLocationRuntime runtime) {
        this.runtime = Objects.requireNonNull(runtime, "runtime");
        this.store = runtime.locationStore();
    }

    public ZLinkLocationRuntime.Execution execution(
            String actorId,
            java.util.function.BooleanSupplier steady,
            java.util.function.Supplier<String> parent,
            Runnable cleanup) {
        return executionAsync(
                actorId,
                steady,
                () -> false,
                parent,
                () ->
                        systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromRunnable(
                                cleanup));
    }

    public ZLinkLocationRuntime.Execution executionAsync(
            String actorId,
            java.util.function.BooleanSupplier steady,
            java.util.function.BooleanSupplier relocating,
            java.util.function.Supplier<String> parent,
            java.util.function.Supplier<CompletionStage<Void>> cleanup) {
        return runtime.executionAsync(
                () -> actors.containsKey(actorId) ? ZLinkAuthorityKeyCodec.actor(actorId) : null,
                steady,
                relocating,
                parent,
                cleanup);
    }

    public ZLinkLocationRuntime.Execution executionAsyncWithDetach(
            String actorId,
            java.util.function.BooleanSupplier steady,
            java.util.function.BooleanSupplier relocating,
            java.util.function.Supplier<String> parent,
            java.util.function.Function<
                            java.util.function.Consumer<Throwable>, CompletionStage<Void>>
                    cleanup) {
        return runtime.executionAsyncWithDetach(
                () -> actors.containsKey(actorId) ? ZLinkAuthorityKeyCodec.actor(actorId) : null,
                steady,
                relocating,
                parent,
                cleanup);
    }

    /** Ties one object creation to the owner lease that admits it now. */
    public ZLinkLocationRuntime.Creation startCreation() {
        return runtime.startCreation();
    }

    public ZLinkLocationOwnerToken currentOwnerToken() {
        return runtime.currentOwnerToken();
    }

    public Duration ownerLeaseRenewTimeout() {
        return runtime.ownerLeaseRenewTimeout();
    }

    public boolean holdsOwnerLease(ZLinkLocationOwnerToken token) {
        return runtime.holdsOwnerLease(token);
    }

    public systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker
            unconfirmedReservationTracker() {
        return runtime.unconfirmedReservationTracker();
    }

    /** See {@link ZLinkLocationRuntime#settleEndedCreation}. */
    public CompletionStage<Void> settleEndedCreation(String authorityKey) {
        return runtime.settleEndedCreation(authorityKey);
    }

    public boolean isOwnerAdmissionOpen() {
        return runtime.isOwnerAdmissionOpen();
    }

    public Optional<Instant> ownerAdmissionDeadline(ZLinkLocationOwnerToken owner) {
        return runtime.ownerAdmissionDeadline(owner);
    }

    public boolean isOwnerLeaseValid(ZLinkLocationOwnerToken owner) {
        return runtime.holdsOwnerLease(owner);
    }

    public void ensureOwnerAdmissionOpen() {
        runtime.ensureOwnerAdmissionOpen();
    }

    public CompletionStage<ZLinkLocationWriteStatus> claimSpot(
            String meshName,
            String spotId,
            long spotGeneration,
            String spotType,
            RoutingId nodeRid,
            ZLinkSpotKind spotKind,
            String routeEndpoint,
            Runnable deactivate) {
        spots.add(spotId);
        return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
    }

    public CompletionStage<ZLinkLocationWriteStatus> claimSpot(
            String meshName,
            String spotId,
            String spotType,
            RoutingId nodeRid,
            ZLinkSpotKind spotKind,
            String routeEndpoint,
            Runnable deactivate) {
        return claimSpot(
                meshName, spotId, 1L, spotType, nodeRid, spotKind, routeEndpoint, deactivate);
    }

    public CompletionStage<Void> releaseSpot(String meshName, String spotId) {
        spots.remove(spotId);
        return CompletableFuture.completedFuture(null);
    }

    public CompletionStage<ZLinkLocationWriteStatus> claimActor(
            String actorType, String actorId, RoutingId nodeRid, Runnable deactivate) {
        actors.putIfAbsent(actorId, nullActorRef(actorId, nodeRid));
        return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
    }

    public CompletionStage<ZLinkLocationWriteStatus> takeoverActor(
            String actorType, String actorId, RoutingId nodeRid, Runnable deactivate) {
        actors.put(actorId, nullActorRef(actorId, nodeRid));
        return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
    }

    public CompletionStage<Void> setActorRef(String actorType, String actorId, ActorRef actorRef) {
        actors.put(actorId, actorRef);
        return CompletableFuture.completedFuture(null);
    }

    public void abandonActor(String actorId) {
        actors.remove(actorId);
    }

    public CompletionStage<Void> notifyActorJoinedSpot(
            String actorType, String actorId, String meshName, String spotId) {
        return notifyActorJoinedSpot(actorType, actorId, meshName, spotId, NEVER_CANCEL);
    }

    public CompletionStage<Void> notifyActorJoinedSpot(
            String actorType,
            String actorId,
            String meshName,
            String spotId,
            ZLinkStoreCancellation cancellation) {
        ActorRef actorRef = actors.get(actorId);
        if (actorRef == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "Actor reference is unavailable for durable Spot join: " + actorId));
        }
        String actorKey = ZLinkAuthorityKeyCodec.actor(actorId);
        String spotKey = ZLinkAuthorityKeyCodec.spot(spotId);
        return CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> store.read(actorKey, cancellation))
                .thenCompose(
                        actorRead -> {
                            if (!(actorRead instanceof ZLinkAuthoritySnapshot actorSnapshot)) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Actor authority is unavailable: " + actorId));
                            }
                            var actor = actorSnapshot.requireActor(actorId);
                            requireJoinActor(
                                    actorSnapshot,
                                    actor,
                                    actorRef,
                                    actorType,
                                    actorId,
                                    actorRef.nodeRid());
                            return store.read(spotKey, cancellation)
                                    .thenCompose(
                                            spotRead -> {
                                                if (!(spotRead
                                                        instanceof
                                                        ZLinkAuthoritySnapshot spotSnapshot)) {
                                                    return CompletableFuture.failedFuture(
                                                            new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .NOT_FOUND,
                                                                    "Spot authority is unavailable:"
                                                                            + " "
                                                                            + spotId));
                                                }
                                                var spot =
                                                        spotAuthorities
                                                                .decode(spotSnapshot.payload())
                                                                .orElseThrow(
                                                                        () ->
                                                                                new IllegalStateException(
                                                                                        "Spot authority"
                                                                                                + " payload"
                                                                                                + " is invalid:"
                                                                                                + " "
                                                                                                + spotId));
                                                if (spot.user().isEmpty()
                                                        || spot.state()
                                                                != ZLinkServiceAuthorityPayloadCodec
                                                                        .State.READY
                                                        || !spot.spotId().equals(spotId)
                                                        || !spot.meshName().equals(meshName)
                                                        || !spot.nodeRid()
                                                                .equals(actorRef.nodeRid())) {
                                                    return CompletableFuture.failedFuture(
                                                            new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .UNAVAILABLE,
                                                                    "Spot authority changed before"
                                                                            + " durable Actor join: "
                                                                            + spotId));
                                                }
                                                return commitActorMembership(
                                                        actorKey,
                                                        actorSnapshot,
                                                        actor,
                                                        actorRef,
                                                        spot.spotId(),
                                                        spotSnapshot.objectGeneration(),
                                                        ZLinkSpotKind.USER,
                                                        spot.meshName(),
                                                        spot.nodeRid(),
                                                        spot.nodeGeneration(),
                                                        cancellation);
                                            });
                        })
                .exceptionallyCompose(error -> joinFailure(error, cancellation));
    }

    public CompletionStage<Void> notifyActorMovedToEntrySpot(
            String actorType, String actorId, RoutingId nodeRid) {
        return CompletableFuture.completedFuture(null);
    }

    public CompletionStage<Void> notifyActorMovedToEntrySpot(
            String actorType,
            String actorId,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration) {
        return notifyActorMovedToEntrySpot(
                actorType, actorId, nodeRid, entrySpotId, entrySpotGeneration, NEVER_CANCEL);
    }

    public CompletionStage<Void> notifyActorMovedToEntrySpot(
            String actorType,
            String actorId,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            ZLinkStoreCancellation cancellation) {
        return notifyActorMovedToEntrySpot(
                actorType, actorId, nodeRid, entrySpotId, entrySpotGeneration, cancellation, null);
    }

    public CompletionStage<Void> notifyActorMovedToEntrySpot(
            String actorType,
            String actorId,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            ZLinkStoreCancellation cancellation,
            java.util.function.Supplier<java.util.UUID> exemptRelocationId) {
        ActorRef actorRef = actors.get(actorId);
        String actorKey = ZLinkAuthorityKeyCodec.actor(actorId);
        return CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> store.read(actorKey, cancellation))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || actorRef == null) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Actor authority is unavailable: " + actorId));
                            }
                            var actor = snapshot.requireActor(actorId);
                            requireJoinActor(
                                    snapshot,
                                    actor,
                                    actorRef,
                                    actorType,
                                    actorId,
                                    nodeRid,
                                    exemptRelocationId == null ? null : exemptRelocationId.get());
                            return commitActorMembership(
                                    actorKey,
                                    snapshot,
                                    actor,
                                    actorRef,
                                    entrySpotId,
                                    entrySpotGeneration,
                                    ZLinkSpotKind.ENTRY,
                                    actor.meshName(),
                                    actor.nodeRid(),
                                    actor.nodeGeneration(),
                                    cancellation);
                        })
                .exceptionallyCompose(error -> joinFailure(error, cancellation));
    }

    private void requireJoinActor(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor,
            ActorRef actorRef,
            String actorType,
            String actorId,
            RoutingId nodeRid) {
        requireJoinActor(snapshot, actor, actorRef, actorType, actorId, nodeRid, null);
    }

    private void requireJoinActor(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor,
            ActorRef actorRef,
            String actorType,
            String actorId,
            RoutingId nodeRid,
            java.util.UUID exemptRelocationId) {
        if (snapshot.objectGeneration() != actorRef.objectGeneration())
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor authority changed before durable Spot join: " + actorId);
        if (snapshot.relocation() != null
                && snapshot.relocation().targetPublicationPending()
                && !Objects.equals(snapshot.relocation().relocationId(), exemptRelocationId)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor relocation publication is incomplete: " + actorId);
        }
        if (actor.state() != ZLinkActorAuthorityPayloadCodec.State.READY
                || !actor.actorId().equals(actorId)
                || !actor.stableType().equals(actorType)
                || !actor.nodeRid().equals(nodeRid)
                || !actorRef.nodeRid().equals(nodeRid))
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor authority changed before durable Spot join: " + actorId);
    }

    private CompletionStage<Void> joinFailure(
            Throwable error, ZLinkStoreCancellation cancellation) {
        while ((error instanceof java.util.concurrent.CompletionException
                        || error instanceof java.util.concurrent.ExecutionException)
                && error.getCause() != null) error = error.getCause();
        if (error instanceof java.util.concurrent.CancellationException)
            requireJoinDeadline(cancellation);
        return CompletableFuture.failedFuture(error);
    }

    private void requireJoinDeadline(ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested())
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, "Actor Join deadline elapsed");
    }

    private CompletionStage<Void> commitActorMembership(
            String actorKey,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority actor,
            ActorRef actorRef,
            String spotId,
            long spotGeneration,
            ZLinkSpotKind kind,
            String meshName,
            RoutingId nodeRid,
            long nodeGeneration,
            ZLinkStoreCancellation cancellation) {
        requireJoinDeadline(cancellation);
        byte[] next =
                actorAuthorities.encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        actor.stableType(),
                        actor.actorId(),
                        spotId,
                        spotGeneration,
                        kind.value(),
                        actor.ownerId(),
                        actor.ownerLeaseGeneration(),
                        meshName,
                        nodeRid,
                        nodeGeneration);
        return store.compareExchange(
                        actorKey,
                        new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                        new ZLinkAuthorityPut(next),
                        cancellation)
                .thenCompose(
                        written -> {
                            if (written instanceof ZLinkAuthorityStored stored)
                                return runtime.recordAuthorityWrite(
                                        actorKey, () -> stored.snapshot(actorKey));
                            String message =
                                    "Actor Spot join authority CAS conflicted: " + actor.actorId();
                            if (written instanceof ZLinkAuthorityConflict conflict) {
                                if (conflict.membershipFailure() != null)
                                    return CompletableFuture.failedFuture(
                                            new ZLinkFrameworkException(
                                                    conflict.membershipFailure(), message));
                                requireJoinDeadline(cancellation);
                                return store.read(actorKey, cancellation)
                                        .thenComposeAsync(
                                                current -> {
                                                    if (!(current
                                                            instanceof
                                                            ZLinkAuthoritySnapshot refreshed))
                                                        return CompletableFuture.failedFuture(
                                                                new ZLinkFrameworkException(
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        message));
                                                    var authority =
                                                            refreshed.requireActor(actor.actorId());
                                                    requireJoinActor(
                                                            refreshed,
                                                            authority,
                                                            actorRef,
                                                            actor.stableType(),
                                                            actor.actorId(),
                                                            actor.nodeRid());
                                                    if (!refreshed
                                                            .storeVersion()
                                                            .equals(snapshot.storeVersion()))
                                                        return CompletableFuture.failedFuture(
                                                                new ZLinkFrameworkException(
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        message));
                                                    return commitActorMembership(
                                                            actorKey,
                                                            snapshot,
                                                            actor,
                                                            actorRef,
                                                            spotId,
                                                            spotGeneration,
                                                            kind,
                                                            meshName,
                                                            nodeRid,
                                                            nodeGeneration,
                                                            cancellation);
                                                },
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            }
                            return CompletableFuture.failedFuture(
                                    new IllegalStateException(message));
                        });
    }

    public CompletionStage<Void> releaseActor(String actorType, String actorId) {
        actors.remove(actorId);
        return CompletableFuture.completedFuture(null);
    }

    public CompletionStage<ZLinkAuthorityReadResult> readActorDestroyAuthority(
            String actorId, ZLinkStoreCancellation cancellation) {
        return store.read(ZLinkAuthorityKeyCodec.actor(actorId), cancellation);
    }

    public CompletionStage<Boolean> hasLiveOwner(ZLinkAuthoritySnapshot snapshot) {
        return snapshot.hasLiveOwner(store);
    }

    public CompletionStage<Boolean> releaseEndedActorClosing(
            String actorId, ZLinkAuthoritySnapshot expected, ZLinkStoreCancellation cancellation) {
        return store.releaseEndedReservation(
                ZLinkAuthorityKeyCodec.actor(actorId), expected.storeVersion(), cancellation);
    }

    public CompletionStage<Void> publishActorClosing(
            String actorType, ActorRef expected, long nodeGeneration) {
        String key = ZLinkAuthorityKeyCodec.actor(expected.actorId());
        return store.read(key, NEVER_CANCEL)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                // Local actors without a durable claim have no authority to update.
                                if (!actors.containsKey(expected.actorId())) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                throw actorAuthorityChanged(expected);
                            }
                            var authority =
                                    requireDestroyAuthority(
                                            snapshot,
                                            actorType,
                                            expected,
                                            ZLinkActorAuthorityPayloadCodec.State.READY);
                            if (authority.currentSpotKind() != 1) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                        "Actor must leave its current Spot before destroy: "
                                                + expected.actorId());
                            }
                            if (authority.nodeGeneration() != nodeGeneration) {
                                throw actorAuthorityChanged(expected);
                            }
                            byte[] closing =
                                    actorAuthorities.encode(
                                            ZLinkActorAuthorityPayloadCodec.State.CLOSING,
                                            authority.stableType(),
                                            authority.actorId(),
                                            authority.currentSpotId(),
                                            authority.currentSpotGeneration(),
                                            authority.currentSpotKind(),
                                            authority.ownerId(),
                                            authority.ownerLeaseGeneration(),
                                            authority.meshName(),
                                            authority.nodeRid(),
                                            authority.nodeGeneration());
                            return store.compareExchange(
                                            key,
                                            new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                                            new ZLinkAuthorityPut(closing),
                                            NEVER_CANCEL)
                                    .thenCompose(
                                            result -> {
                                                if (!(result
                                                        instanceof ZLinkAuthorityStored stored)) {
                                                    throw actorAuthorityChanged(expected);
                                                }
                                                return runtime.recordAuthorityWrite(
                                                        key, () -> stored.snapshot(key));
                                            });
                        });
    }

    public CompletionStage<Void> releaseActorExact(String actorType, ActorRef expected) {
        String key = ZLinkAuthorityKeyCodec.actor(expected.actorId());
        return store.read(key, NEVER_CANCEL)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                actors.remove(expected.actorId(), expected);
                                return CompletableFuture.completedFuture(null);
                            }
                            requireDestroyAuthority(
                                    snapshot,
                                    actorType,
                                    expected,
                                    ZLinkActorAuthorityPayloadCodec.State.CLOSING);
                            return store.compareExchange(
                                            key,
                                            new ZLinkAuthorityExpectFound(snapshot.storeVersion()),
                                            new ZLinkAuthorityDelete(),
                                            NEVER_CANCEL)
                                    .thenAccept(
                                            result -> {
                                                if (!(result instanceof ZLinkAuthorityDeleted)) {
                                                    throw actorAuthorityChanged(expected);
                                                }
                                                actors.remove(expected.actorId(), expected);
                                            });
                        });
    }

    private ZLinkActorAuthorityPayloadCodec.ActorAuthority requireDestroyAuthority(
            ZLinkAuthoritySnapshot snapshot,
            String actorType,
            ActorRef expected,
            ZLinkActorAuthorityPayloadCodec.State state) {
        var authority = snapshot.requireActor(expected.actorId());
        if (snapshot.objectGeneration() != expected.objectGeneration()
                || !authority.actorId().equals(expected.actorId())
                || !authority.stableType().equals(actorType)
                || !authority.meshName().equals(expected.meshName())
                || !authority.nodeRid().equals(expected.nodeRid())
                || !authority.ownerId().equals(snapshot.ownerId())
                || authority.ownerLeaseGeneration() != snapshot.ownerLeaseGeneration()) {
            throw actorAuthorityChanged(expected);
        }
        if (authority.state() != state || snapshot.relocationInProgress()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor authority is unavailable for destroy: " + expected.actorId());
        }
        return authority;
    }

    private static ZLinkFrameworkException actorAuthorityChanged(ActorRef expected) {
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                "Actor authority is not the requested incarnation: " + expected.actorId());
    }

    public CompletionStage<Void> bindActorSessionRoute(
            RoutingId sessionRid, String actorId, RoutingId ownerNodeRid) {
        sessionRoutes.add(sessionRid);
        return CompletableFuture.completedFuture(null);
    }

    public CompletionStage<Void> removeActorSessionRoute(RoutingId sessionRid) {
        sessionRoutes.remove(sessionRid);
        return CompletableFuture.completedFuture(null);
    }

    boolean ownsActor(String actorType, String actorId) {
        return actors.containsKey(actorId);
    }

    @Override
    public void close() {
        spots.clear();
        actors.clear();
        sessionRoutes.clear();
    }

    private static ActorRef nullActorRef(String actorId, RoutingId nodeRid) {
        return new ActorRef(actorId, 1L, "local", nodeRid);
    }
}
