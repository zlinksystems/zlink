package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.ActorRouteFence;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationLifecycle;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.spots.SpotRef;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

final class ZLinkActorLocationCoordinator {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkActorLocationCoordinator.class.getName());
    private final Function<String, String> actorTypeResolver;
    private Function<String, String> spotMeshResolver = ignored -> null;
    private ZLinkLocationLifecycle lifecycle;
    private ZLinkStoreLocationResolvers resolvers;

    ZLinkActorLocationCoordinator(Function<String, String> actorTypeResolver) {
        this.actorTypeResolver = actorTypeResolver;
    }

    void setLifecycle(ZLinkLocationLifecycle lifecycle) {
        this.lifecycle = lifecycle;
    }

    void setResolvers(ZLinkStoreLocationResolvers resolvers) {
        this.resolvers = resolvers;
    }

    boolean hasStoreResolver() {
        return resolvers != null;
    }

    void setSpotMeshResolver(Function<String, String> spotMeshResolver) {
        this.spotMeshResolver = spotMeshResolver == null ? ignored -> null : spotMeshResolver;
    }

    boolean claimsActors(ZLinkLocationWriteIntent intent) {
        return lifecycle != null && intent != null;
    }

    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution executionAsync(
            String key,
            java.util.function.BooleanSupplier steady,
            java.util.function.BooleanSupplier relocating,
            java.util.function.Supplier<String> parent,
            java.util.function.Supplier<CompletionStage<Void>> cleanup) {
        return lifecycle == null
                ? null
                : lifecycle.executionAsync(key, steady, relocating, parent, cleanup);
    }

    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution
            executionAsyncWithDetach(
                    String key,
                    java.util.function.BooleanSupplier steady,
                    java.util.function.BooleanSupplier relocating,
                    java.util.function.Supplier<String> parent,
                    java.util.function.Function<
                                    java.util.function.Consumer<Throwable>, CompletionStage<Void>>
                            cleanup) {
        return lifecycle == null
                ? null
                : lifecycle.executionAsyncWithDetach(key, steady, relocating, parent, cleanup);
    }

    /** Null on a host without a Location Store: no lease can end its creations. */
    systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation startCreation() {
        return lifecycle == null ? null : lifecycle.startCreation();
    }

    systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken currentOwnerToken() {
        return lifecycle == null ? null : lifecycle.currentOwnerToken();
    }

    /** Uses the configured location timeout when this host has no lifecycle. */
    java.time.Duration ownerLeaseRenewTimeout() {
        return lifecycle == null
                ? new systems.zlink.framework.locations.ZLinkLocationOptions()
                        .ownerLeaseRenewTimeout()
                : lifecycle.ownerLeaseRenewTimeout();
    }

    boolean holdsOwnerLease(
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken token) {
        return lifecycle == null || lifecycle.holdsOwnerLease(token);
    }

    systems.zlink.framework.runtime.internal.locations.ZLinkUnconfirmedReservationTracker
            unconfirmedReservationTracker() {
        return lifecycle == null
                ? systems.zlink.framework.runtime.internal.locations
                        .ZLinkUnconfirmedReservationTracker.NOOP
                : lifecycle.unconfirmedReservationTracker();
    }

    /** Before this host uses the record of an Actor whose creation ended here (§10). */
    CompletionStage<Void> settleEndedCreation(String actorId) {
        return lifecycle == null
                ? CompletableFuture.completedFuture(null)
                : lifecycle.settleEndedCreation(ZLinkAuthorityKeyCodec.actor(actorId));
    }

    void ensureOwnerAdmissionOpen() {
        if (lifecycle != null) {
            lifecycle.ensureOwnerAdmissionOpen();
        }
    }

    boolean isOwnerAdmissionOpen() {
        return lifecycle == null || lifecycle.isOwnerAdmissionOpen();
    }

    CompletionStage<Void> claimActor(
            String actorType,
            String actorId,
            RoutingId ownerNodeRid,
            ZLinkLocationWriteIntent intent,
            Runnable ownershipLost) {
        if (lifecycle == null || intent == null) {
            return CompletableFuture.completedFuture(null);
        }
        CompletionStage<ZLinkLocationWriteStatus> claim =
                intent == ZLinkLocationWriteIntent.TAKEOVER
                        ? lifecycle.takeoverActor(actorType, actorId, ownerNodeRid, ownershipLost)
                        : lifecycle.claimActor(actorType, actorId, ownerNodeRid, ownershipLost);
        return claim.thenCompose(
                status -> {
                    if (status == ZLinkLocationWriteStatus.STORED) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return CompletableFuture.failedFuture(
                            actorCreateLocationFailure(actorId, status));
                });
    }

    CompletionStage<Void> setActorRef(String actorType, String actorId, ActorRef actorRef) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.setActorRef(actorType, actorId, actorRef);
    }

    CompletionStage<Optional<ActorRef>> findStoredActorRef(String actorId) {
        ensureOwnerAdmissionOpen();
        if (resolvers == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return resolvers
                .resolveActor(actorId)
                .thenApply(row -> row == null ? Optional.empty() : Optional.of(row.actorRef()));
    }

    //  Resolves the Spot an Actor currently belongs to. The Actor authority row
    //  already carries the current Spot id, so this reads the same row `find`
    //  uses instead of taking a second lookup path.
    CompletionStage<Optional<SpotRef>> findStoredSpotRef(String actorId) {
        ensureOwnerAdmissionOpen();
        if (resolvers == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return resolvers
                .resolveActor(actorId)
                .thenApply(
                        row ->
                                row == null || row.spotId() == null || row.spotId().isEmpty()
                                        ? Optional.empty()
                                        : Optional.of(
                                                new SpotRef(
                                                        row.spotId(),
                                                        row.spotGeneration(),
                                                        row.meshName(),
                                                        row.nodeRid())));
    }

    CompletionStage<ZLinkStoreLocationResolvers.ActorRoute> resolveStoredActorRoute(
            String actorId) {
        if (resolvers == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Location Store resolver is unavailable"));
        }
        return resolvers.readActor(actorId);
    }

    CompletionStage<ZLinkStoreLocationResolvers.ActorRoute> resolveSessionBindingRoute(
            ZLinkBackendActorRef actor) {
        if (resolvers == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("Location Store resolver is unavailable"));
        }
        return resolvers.readActorSessionBindingRoute(actor);
    }

    CompletionStage<Optional<ActorRef>> findStoredActorRefExact(String actorId) {
        ensureOwnerAdmissionOpen();
        if (resolvers == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return settleEndedCreation(actorId)
                .thenCompose(ignored -> resolvers.findActor(actorId))
                .thenApply(row -> row == null ? Optional.empty() : Optional.of(row.actorRef()));
    }

    CompletionStage<Void> actorJoinedSpot(
            ZLinkActor actor,
            String spotId,
            systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation
                    cancellation) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        String actorType = actorTypeFor(actor);
        if (actorType == null) {
            return CompletableFuture.completedFuture(null);
        }
        String meshName = spotMeshResolver.apply(spotId);
        if (meshName == null || meshName.isBlank()) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.notifyActorJoinedSpot(
                actorType, actor.context().actorId(), meshName, spotId, cancellation);
    }

    CompletionStage<Void> actorMovedToEntrySpot(ZLinkActor actor, RoutingId nodeRid) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        String actorType = actorTypeFor(actor);
        if (actorType == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.notifyActorMovedToEntrySpot(actorType, actor.context().actorId(), nodeRid);
    }

    CompletionStage<Void> actorMovedToEntrySpot(
            ZLinkActor actor,
            RoutingId nodeRid,
            String entrySpotId,
            long entrySpotGeneration,
            systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation cancellation,
            java.util.function.Supplier<java.util.UUID> exemptRelocationId) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        String actorType = actorTypeFor(actor);
        if (actorType == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.notifyActorMovedToEntrySpot(
                actorType,
                actor.context().actorId(),
                nodeRid,
                entrySpotId,
                entrySpotGeneration,
                cancellation,
                exemptRelocationId);
    }

    CompletionStage<Void> releaseActor(String actorType, String actorId) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.releaseActor(actorType == null ? "" : actorType, actorId);
    }

    CompletionStage<Boolean> destroy(
            ActorRef requested,
            ZLinkInternalMeshNode node,
            Duration timeout,
            Function<ActorRef, CompletionStage<Boolean>> localDestroy) {
        if (lifecycle == null || node == null) {
            return localDestroy.apply(requested);
        }
        long deadline = Math.addExact(System.currentTimeMillis(), timeout.toMillis());
        ZLinkStoreCancellation open = () -> System.currentTimeMillis() >= deadline;
        return ZLinkObjectCreationDeadline.classify(
                lifecycle
                        .readActorDestroyAuthority(requested.actorId(), open)
                        .thenCompose(
                                read ->
                                        read instanceof ZLinkAuthoritySnapshot snapshot
                                                ? destroyFound(
                                                        requested,
                                                        snapshot,
                                                        node,
                                                        open,
                                                        localDestroy)
                                                : localDestroy.apply(requested)),
                deadline);
    }

    /**
     * Decides the result from the authority that was read before command 27 (spec
     * 03-spot-actor/04-actor-model §6.8). {@link #observeDestroy} decides it after the command.
     */
    private CompletionStage<Boolean> destroyFound(
            ActorRef requested,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkInternalMeshNode node,
            ZLinkStoreCancellation cancellation,
            Function<ActorRef, CompletionStage<Boolean>> localDestroy) {
        String actorId = requested.actorId();
        if (snapshot.objectGeneration() != requested.objectGeneration()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor destroy generation is stale: " + actorId);
        }
        var target = destroyFence(snapshot, destroyAuthority(actorId, snapshot));
        boolean ownNode = target.actor().nodeRid().equals(node.status().routingId());
        CompletionStage<Boolean> joined =
                ownNode ? localDestroy.apply(requested) : CompletableFuture.completedFuture(false);
        return joined.thenCompose(
                accepted -> {
                    if (accepted) return CompletableFuture.completedFuture(true);
                    if (snapshot.actorClosing()) {
                        // Already accepted. The release (Location runtime §6.1) removes the record
                        // of an ended owner and leaves the record of a live one. Its failure, the
                        // deadline of this call included, does not change the result (§6.8).
                        return ZLinkHandlerStages.fromStageSupplier(
                                        () ->
                                                lifecycle.releaseEndedActorClosing(
                                                        actorId, snapshot, cancellation))
                                .handle(
                                        (released, failure) -> {
                                            if (failure != null) {
                                                ZLinkTelemetryOwner.log(
                                                        null,
                                                        LOGGER,
                                                        Level.WARNING,
                                                        () ->
                                                                "Actor Closing record release failed: "
                                                                        + actorId,
                                                        failure);
                                            }
                                            return true;
                                        });
                    }
                    return lifecycle
                            .hasLiveOwner(snapshot)
                            .thenCompose(
                                    live -> {
                                        if (!live) {
                                            throw new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "Actor destroy owner lease is not valid: "
                                                            + actorId);
                                        }
                                        // This owner has ended the incarnation since the read.
                                        if (ownNode) {
                                            return CompletableFuture.completedFuture(false);
                                        }
                                        return beforeDeadline(
                                                cancellation,
                                                () ->
                                                        node.sendActorDestroy(target)
                                                                .thenCompose(
                                                                        sent ->
                                                                                observeDestroy(
                                                                                        requested,
                                                                                        cancellation)));
                                    });
                });
    }

    CompletionStage<Void> receiveDestroy(
            ActorRouteFence requested, Function<ActorRef, CompletionStage<Boolean>> localDestroy) {
        String actorId = requested.actor().actorId();
        return lifecycle
                .readActorDestroyAuthority(actorId, () -> false)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (requested.actor().generation() != snapshot.objectGeneration()) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                        "Actor destroy generation is stale: " + actorId);
                            }
                            var authority = destroyAuthority(actorId, snapshot);
                            if (!requested.equals(destroyFence(snapshot, authority))) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "Actor destroy owner fence changed: " + actorId);
                            }
                            return localDestroy
                                    .apply(
                                            new ActorRef(
                                                    actorId,
                                                    snapshot.objectGeneration(),
                                                    authority.meshName(),
                                                    authority.nodeRid()))
                                    .thenApply(ignored -> null);
                        });
    }

    /** Observes the owner's Closing CAS. The rest of the destroy is not awaited. */
    private CompletionStage<Boolean> observeDestroy(
            ActorRef requested, ZLinkStoreCancellation cancellation) {
        return beforeDeadline(
                        cancellation,
                        () ->
                                lifecycle.readActorDestroyAuthority(
                                        requested.actorId(), cancellation))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.objectGeneration() > requested.objectGeneration()
                                    || snapshot.actorClosing()) {
                                return CompletableFuture.completedFuture(true);
                            }
                            return ZLinkActorCreationCoordinator.awaitConflict()
                                    .thenCompose(
                                            ignored -> observeDestroy(requested, cancellation));
                        });
    }

    /** Starts the next step of a destroy call, or ends the call when its deadline has passed. */
    private static <T> CompletionStage<T> beforeDeadline(
            ZLinkStoreCancellation cancellation, Supplier<CompletionStage<T>> step) {
        return cancellation.isCancellationRequested()
                ? CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null))
                : step.get();
    }

    private static ZLinkActorAuthorityPayloadCodec.ActorAuthority destroyAuthority(
            String actorId, ZLinkAuthoritySnapshot snapshot) {
        if (snapshot.relocationInProgress()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor is sealed for relocation: " + actorId);
        }
        var authority = snapshot.requireActor(actorId);
        if (authority.state() == ZLinkActorAuthorityPayloadCodec.State.CREATING) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE, "Actor is still creating: " + actorId);
        }
        return authority;
    }

    private static ActorRouteFence destroyFence(
            ZLinkAuthoritySnapshot snapshot,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority authority) {
        return new ActorRouteFence(
                new ZLinkBackendActorRef(
                        authority.nodeRid(), authority.actorId(), snapshot.objectGeneration()),
                authority.nodeGeneration(),
                snapshot.authorityOwnerGeneration(),
                snapshot.ownerLeaseGeneration());
    }

    CompletionStage<Void> publishActorClosing(
            String actorType, ActorRef actor, long nodeGeneration) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle
                .publishActorClosing(actorType, actor, nodeGeneration)
                .exceptionallyCompose(
                        failure ->
                                lifecycle
                                        .readActorDestroyAuthority(actor.actorId(), () -> false)
                                        .exceptionallyCompose(
                                                readFailure ->
                                                        CompletableFuture.failedFuture(
                                                                new ZLinkRelocationClosingRace
                                                                        .UncertainCommitFailure(
                                                                        failure, readFailure)))
                                        .thenCompose(
                                                read -> {
                                                    if (isActorClosingAuthority(
                                                                    actor, nodeGeneration, read)
                                                            && read
                                                                    instanceof
                                                                    ZLinkAuthoritySnapshot) {
                                                        // Lost CAS response whose authority is
                                                        // already Closing for this incarnation.
                                                        return CompletableFuture.completedFuture(
                                                                null);
                                                    }
                                                    return CompletableFuture.failedFuture(failure);
                                                }));
    }

    CompletionStage<ZLinkRelocationClosingRace.UncertainClosingOutcome> resolveActorClosing(
            ActorRef actor, long nodeGeneration) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(
                    ZLinkRelocationClosingRace.UncertainClosingOutcome.STILL_UNCERTAIN);
        }
        return ZLinkRelocationClosingRace.resolveUncertainClosing(
                        () -> lifecycle.readActorDestroyAuthority(actor.actorId(), () -> false),
                        read -> isActorClosingAuthority(actor, nodeGeneration, read),
                        read ->
                                ZLinkRelocationClosingRace.isReadySameIncarnation(
                                        systems.zlink.framework.locations.ZLinkPlacementObjectKind
                                                .ACTOR,
                                        actor.actorId(),
                                        actor.objectGeneration(),
                                        actor.meshName(),
                                        actor.nodeRid(),
                                        nodeGeneration,
                                        snapshot ->
                                                snapshot.requireActor(actor.actorId())
                                                                .currentSpotKind()
                                                        == 1,
                                        read))
                .thenApply(ZLinkRelocationClosingRace.UncertainClosingResolution::outcome);
    }

    private static boolean isActorClosingAuthority(
            ActorRef actor,
            long nodeGeneration,
            systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult read) {
        return ZLinkRelocationClosingRace.isClosingOrMissing(
                systems.zlink.framework.locations.ZLinkPlacementObjectKind.ACTOR,
                actor.actorId(),
                actor.objectGeneration(),
                actor.meshName(),
                actor.nodeRid(),
                nodeGeneration,
                false,
                snapshot -> snapshot.requireActor(actor.actorId()).currentSpotKind() == 1,
                read);
    }

    CompletionStage<Void> releaseActorExact(String actorType, ActorRef actor) {
        if (lifecycle == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.releaseActorExact(actorType == null ? "" : actorType, actor);
    }

    void abandonActor(String actorId) {
        if (lifecycle != null) {
            lifecycle.abandonActor(actorId);
        }
    }

    CompletionStage<Void> bindSessionRoute(
            RoutingId routeSessionRid, String actorId, RoutingId sourceNodeRid) {
        if (lifecycle == null || routeSessionRid == null || sourceNodeRid == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.bindActorSessionRoute(routeSessionRid, actorId, sourceNodeRid);
    }

    CompletionStage<Void> removeSessionRoute(RoutingId routeSessionRid) {
        if (lifecycle == null || routeSessionRid == null) {
            return CompletableFuture.completedFuture(null);
        }
        return lifecycle.removeActorSessionRoute(routeSessionRid);
    }

    private String actorTypeFor(ZLinkActor actor) {
        String actorType = actorTypeResolver.apply(actor.context().actorId());
        return actorType == null || actorType.isBlank() ? null : actorType;
    }

    private static RuntimeException actorCreateLocationFailure(
            String actorId, ZLinkLocationWriteStatus status) {
        if (status == ZLinkLocationWriteStatus.REJECTED_CONFLICT) {
            return new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.REJECTED,
                    "Actor '" + actorId + "' location is owned by another runtime.");
        }
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                "Actor '"
                        + actorId
                        + "' location claim failed because the location store is unavailable.");
    }
}
