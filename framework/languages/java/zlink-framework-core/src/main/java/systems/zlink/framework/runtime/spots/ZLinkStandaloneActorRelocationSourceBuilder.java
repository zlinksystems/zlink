package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime.RelocationActorSnapshot;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableActorFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocationPolicy;
import systems.zlink.framework.runtime.internal.drain.AsyncDrainProbe;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkPendingRelocationBoundaries;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Builds the reversible source half of one Actor relocation from the live Actor and its exact
 * authority row.
 */
final class ZLinkStandaloneActorRelocationSourceBuilder {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkStandaloneActorRelocationSourceBuilder.class.getName());
    private static final int MAX_DESCRIPTORS = 65_536;

    private final String meshName;
    private final RoutingId localNodeRid;
    private final long localNodeGeneration;
    private final ZLinkLocationRepository locations;
    private final ZLinkStoreLocationResolvers locationResolvers;
    private final ZLinkAggregateRelocationCoordinator coordinator;
    private final ZLinkActorSessionCoordinator actors;
    private final ZLinkRelocationAdapterRegistry adapters;
    private final Map<String, RelocatableActorFactory<?>> factories;
    private final ZLinkSpotRuntime relocationReplies;
    private final ZLinkPendingRelocationBoundaries pendingBoundaries =
            new ZLinkPendingRelocationBoundaries();

    CompletionStage<Void> cancelPendingBoundaries() {
        return pendingBoundaries.cancelPending();
    }

    boolean cancelledByDirectClose() {
        return pendingBoundaries.cancelledByDirectClose();
    }

    //  Command 42 sender. A bound Session cannot relocate when the peer does
    //  not support the exact seal/high-water barrier.
    private final ZLinkSessionRelocationPeerClient sessionSealer;
    private final Duration sessionRelocationSealTimeout;

    ZLinkStandaloneActorRelocationSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableActorFactory<?>> factories,
            ZLinkSpotRuntime relocationReplies,
            ZLinkSessionRelocationPeerClient sessionSealer) {
        this(
                meshName,
                localNodeRid,
                localNodeGeneration,
                locations,
                locationResolvers,
                coordinator,
                actors,
                adapters,
                factories,
                relocationReplies,
                sessionSealer,
                Duration.ofSeconds(3));
    }

    ZLinkStandaloneActorRelocationSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableActorFactory<?>> factories,
            ZLinkSpotRuntime relocationReplies,
            ZLinkSessionRelocationPeerClient sessionSealer,
            Duration sessionRelocationSealTimeout) {
        this.sessionSealer = sessionSealer;
        if (sessionRelocationSealTimeout == null
                || sessionRelocationSealTimeout.isZero()
                || sessionRelocationSealTimeout.isNegative()) {
            throw new IllegalArgumentException("session relocation seal timeout must be positive");
        }
        this.sessionRelocationSealTimeout = sessionRelocationSealTimeout;
        this.meshName = requireText(meshName, "meshName");
        this.localNodeRid = Objects.requireNonNull(localNodeRid, "localNodeRid");
        // localNodeGeneration is a node lifecycle-generation opaque equality
        // token (.NET ulong, spec 01-glossary "Lifecycle generation"): full
        // range, only zero is unassigned. A signed `<= 0` sentinel wrongly
        // rejects a legitimate negative-as-long value.
        if (localNodeGeneration == 0) {
            throw new IllegalArgumentException("local node generation must be nonzero");
        }
        this.localNodeGeneration = localNodeGeneration;
        this.locations = Objects.requireNonNull(locations, "locations");
        this.locationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.actors = Objects.requireNonNull(actors, "actors");
        this.adapters = Objects.requireNonNull(adapters, "adapters");
        this.factories = Map.copyOf(Objects.requireNonNull(factories, "factories"));
        this.relocationReplies = Objects.requireNonNull(relocationReplies, "relocationReplies");
    }

    CompletionStage<Optional<PreparedSource>> prepare(
            String actorId,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(targetPolicy, "targetPolicy");
        Objects.requireNonNull(cancellation, "cancellation");
        var sourceOwner = actors.currentOwnerToken();
        var snapshot =
                cancellation.isCancellationRequested()
                        ? null
                        : actors.relocationActorSnapshot(actorId);
        if (snapshot == null) {
            if (cancellation.isCancellationRequested()) {
                return cancelled();
            }
            if (actors.wasDiscardedByExecutionRightLoss(actorId, 0L)) {
                return failed(discardedActorFailure(actorId, sourceOwner));
            }
            return settleCloseRace(
                    actorId,
                    null,
                    sourceOwner,
                    cancellation,
                    () ->
                            failed(
                                    new IllegalStateException(
                                            "Actor is not active locally: " + actorId)));
        }
        return settleCloseRace(
                actorId,
                snapshot,
                sourceOwner,
                cancellation,
                () ->
                        admit(actorId, targetPolicy, cancellation, true)
                                .thenCompose(
                                        admission ->
                                                sealAndCapture(
                                                        snapshot.actor(),
                                                        admission,
                                                        null,
                                                        cancellation)));
    }

    CompletionStage<PreparedSource> prepareDirectJoin(
            ZLinkActorJoinRelocationPort.Goal goal, ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(goal, "goal");
        Objects.requireNonNull(cancellation, "cancellation");
        String actorId = goal.sourceActor().actorId();
        ZLinkActor actor = activeActor(actorId, cancellation);
        if (actor == null) {
            return cancellation.isCancellationRequested()
                    ? cancelled()
                    : failed(new IllegalStateException("Actor is not active locally: " + actorId));
        }
        return readOwned(actorId, cancellation)
                .thenCompose(
                        owned ->
                                listDescriptors(cancellation)
                                        .thenApply(
                                                descriptors ->
                                                        new Admission(
                                                                validateDirectSourceAndTarget(
                                                                        owned, descriptors, goal),
                                                                directTarget(descriptors, goal),
                                                                sessionRoute(owned))))
                .thenCompose(
                        admission ->
                                (admission
                                                        .target()
                                                        .entrySpotId()
                                                        .filter(goal.targetSpotId()::equals)
                                                        .isPresent()
                                                ? CompletableFuture.<Void>completedFuture(null)
                                                : validateDirectTargetSpot(goal, cancellation))
                                        .thenCompose(
                                                ignored ->
                                                        sealAndCapture(
                                                                actor,
                                                                admission,
                                                                goal,
                                                                cancellation)));
    }

    CompletionStage<Void> preflight(
            String actorId,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(targetPolicy, "targetPolicy");
        Objects.requireNonNull(cancellation, "cancellation");
        var sourceOwner = actors.currentOwnerToken();
        var snapshot =
                cancellation.isCancellationRequested()
                        ? null
                        : actors.relocationActorSnapshot(actorId);
        if (snapshot == null) {
            if (cancellation.isCancellationRequested()) {
                return cancelled();
            }
            if (actors.wasDiscardedByExecutionRightLoss(actorId, 0L)) {
                return failed(discardedActorFailure(actorId, sourceOwner));
            }
            return settleCloseRace(
                            actorId,
                            null,
                            sourceOwner,
                            cancellation,
                            () ->
                                    failed(
                                            new IllegalStateException(
                                                    "Actor is not active locally: " + actorId)))
                    .thenApply(ignored -> null);
        }
        return settleCloseRace(
                        actorId,
                        snapshot,
                        sourceOwner,
                        cancellation,
                        () ->
                                admit(actorId, targetPolicy, cancellation, false)
                                        .thenApply(
                                                admission -> {
                                                    if (admission.sessionRoute().isPresent()
                                                            && sessionSealer == null) {
                                                        throw new ZLinkUserSpotRetireRuntime
                                                                .RelocationBlockedException(
                                                                systems.zlink.framework.runtime.host
                                                                        .ZLinkFrameworkRelocationReason
                                                                        .STATE_INCOMPATIBLE,
                                                                "Bound-Session relocation requires command 42/43 "
                                                                        + "seal support");
                                                    }
                                                    return null;
                                                }))
                .thenApply(ignored -> null);
    }

    private RuntimeException discardedActorFailure(
            String actorId,
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
                    sourceOwner) {
        String message =
                "Actor '"
                        + actorId
                        + "' was discarded after execution right loss during relocation";
        return actors.isSourceOwnerLeaseLost(sourceOwner)
                ? new ZLinkUserSpotRetireRuntime.RelocationAuthorityErrorException(message)
                : new ZLinkUserSpotRetireRuntime.RelocationDiscardedObjectException(message);
    }

    private <T> CompletionStage<Optional<T>> settleCloseRace(
            String actorId,
            RelocationActorSnapshot local,
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken sourceOwner,
            ZLinkStoreCancellation cancellation,
            Supplier<CompletionStage<T>> operation) {
        long expectedGeneration = local == null ? 0L : local.generation();
        return ZLinkRelocationClosingRace.settle(
                        () -> actors.destroyClosingDecision(actorId),
                        () -> locations.read(ZLinkAuthorityKeyCodec.actor(actorId), cancellation),
                        current -> {
                            // The location lane may still have the discard queued after abort.
                            // Check the original lease on that lane before reading the discard log.
                            if (expectedGeneration != 0
                                    && current instanceof ZLinkAuthorityMissing) {
                                if (!actors.isSourceOwnerLeaseLost(sourceOwner)) {
                                    if (actors.wasDiscardedByExecutionRightLoss(
                                            actorId, expectedGeneration)) {
                                        return false;
                                    }
                                    if (local.destroyed().getAsBoolean()) return true;
                                }
                                throw new ZLinkUserSpotRetireRuntime
                                        .RelocationAuthorityErrorException(
                                        "Missing source authority for Actor " + actorId);
                            }
                            if (actors.wasDiscardedByExecutionRightLoss(
                                    actorId, expectedGeneration)) {
                                return false;
                            }
                            return expectedGeneration == 0
                                    ? current instanceof ZLinkAuthorityMissing
                                            || (current instanceof ZLinkAuthoritySnapshot snapshot
                                                    && snapshot.allocation().objectKind()
                                                            == ZLinkPlacementObjectKind.ACTOR
                                                    && snapshot.allocation()
                                                            .descriptor()
                                                            .meshName()
                                                            .equals(meshName)
                                                    && snapshot.allocation()
                                                            .descriptor()
                                                            .rid()
                                                            .equals(localNodeRid)
                                                    && snapshot.allocation()
                                                                    .descriptorLifecycleGeneration()
                                                            == localNodeGeneration
                                                    && snapshot.actorClosing())
                                    : ZLinkRelocationClosingRace.isClosingOrMissingForRelocation(
                                            ZLinkPlacementObjectKind.ACTOR,
                                            actorId,
                                            expectedGeneration,
                                            meshName,
                                            localNodeRid,
                                            localNodeGeneration,
                                            false,
                                            snapshot -> true,
                                            current);
                        },
                        () ->
                                cancellation.isCancellationRequested()
                                        || pendingBoundaries.cancelledByDirectClose(),
                        operation)
                .handle(
                        (result, failure) -> {
                            if (actors.wasDiscardedByExecutionRightLoss(
                                    actorId, expectedGeneration)) {
                                throw discardedActorFailure(actorId, sourceOwner);
                            }
                            if (failure != null) {
                                if (failure instanceof RuntimeException runtime) {
                                    throw runtime;
                                }
                                throw new java.util.concurrent.CompletionException(failure);
                            }
                            return result;
                        });
    }

    private ZLinkActor activeActor(String actorId, ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return null;
        }
        return actors.localActor(actorId).orElse(null);
    }

    private CompletionStage<Admission> admit(
            String actorId,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation,
            boolean requireCommittedShell) {
        return ZLinkUserSpotRetireRuntime.readHostRelocationSource(
                        readOwned(actorId, cancellation), Owned::snapshot)
                .thenCompose(
                        owned ->
                                committedShell(owned, cancellation, requireCommittedShell)
                                        .thenCompose(
                                                shell ->
                                                        listDescriptors(cancellation)
                                                                .thenApply(
                                                                        descriptors ->
                                                                                new Admission(
                                                                                        owned,
                                                                                        selectTarget(
                                                                                                owned,
                                                                                                descriptors,
                                                                                                targetPolicy,
                                                                                                shell),
                                                                                        sessionRoute(
                                                                                                owned)))));
    }

    private CompletionStage<Optional<ZLinkAuthoritySnapshot>> committedShell(
            Owned actor, ZLinkStoreCancellation cancellation, boolean required) {
        if (!required || !actor.isUserSpotMember()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        String spotId = actor.authority().currentSpotId();
        return locations
                .read(ZLinkAuthorityKeyCodec.spot(spotId), cancellation)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot shell)
                                    || shell.objectGeneration()
                                            != actor.authority().currentSpotGeneration()
                                    || shell.allocation().state()
                                            != ZLinkPlacementAllocationState.ACTIVE
                                    || shell.allocation().objectKind()
                                            != ZLinkPlacementObjectKind.USER_SPOT
                                    || shell.allocation().descriptor().rid().equals(localNodeRid)) {
                                throw new ZLinkUserSpotRetireRuntime.RelocationBlockedException(
                                        ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE,
                                        "PerActor Spot shell has not committed on the target: "
                                                + spotId);
                            }
                            return Optional.of(shell);
                        });
    }

    private CompletionStage<PreparedSource> sealAndCapture(
            ZLinkActor actor,
            Admission admission,
            ZLinkActorJoinRelocationPort.Goal directJoin,
            ZLinkStoreCancellation cancellation) {
        UUID relocationId = directJoin == null ? UUID.randomUUID() : directJoin.relocationId();
        var fence = ZLinkAggregateFence.markerlessRelocation(relocationId);
        var target = admission.target();
        String targetSpotId =
                directJoin == null ? hostTargetSpotId(admission) : directJoin.targetSpotId();
        long targetSpotGeneration =
                directJoin != null
                        ? directJoin.targetSpotGeneration()
                        : admission.owned().isUserSpotMember()
                                ? admission.owned().authority().currentSpotGeneration()
                                : target.lifecycleGeneration();
        int targetSpotKind = target.entrySpotId().filter(targetSpotId::equals).isPresent() ? 1 : 2;
        var phaseParticipants =
                List.of(
                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                ZLinkAuthorityKeyCodec.actor(admission.owned().actorId()),
                                admission.owned().snapshot().objectGeneration(),
                                admission.owned().snapshot().authorityOwnerGeneration()));
        var metrics =
                new ZLinkRelocationMetricOperation(
                        meshName,
                        systems.zlink.framework.locations.ZLinkPlacementObjectKind.ACTOR,
                        admission.owned().snapshotPolicy(),
                        relocationReplies.relocationFlow(),
                        admission.owned().actorId());
        return sealAtTurnBoundary(
                        admission.owned().actorId(),
                        directJoin == null ? null : directJoin.activeTurnSeal(),
                        cancellation)
                .thenCompose(
                        sealedResult -> {
                            if (sealedResult.isEmpty()) {
                                boolean deadline = cancellation.isCancellationRequested();
                                boolean closing =
                                        !deadline
                                                && (pendingBoundaries.cancelledByDirectClose()
                                                        || relocationReplies.isClosing());
                                if (!deadline && !closing) {
                                    return failed(
                                            new IllegalStateException(
                                                    "Actor relocation queue cannot be sealed"));
                                }
                                String message =
                                        deadline
                                                ? "Actor relocation deadline elapsed before queue"
                                                        + " seal"
                                                : "Host is shutting down before Actor queue seal";
                                return failed(
                                        directJoin != null
                                                ? new systems.zlink.framework.errors
                                                        .ZLinkFrameworkException(
                                                        deadline
                                                                ? systems.zlink.framework.errors
                                                                        .ZLinkFrameworkErrorKind
                                                                        .DEADLINE_EXCEEDED
                                                                : systems.zlink.framework.errors
                                                                        .ZLinkFrameworkErrorKind
                                                                        .SHUTTING_DOWN,
                                                        message)
                                                : new ZLinkUserSpotRetireRuntime
                                                        .RelocationBlockedException(
                                                        deadline
                                                                ? ZLinkFrameworkRelocationReason
                                                                        .DEADLINE_EXCEEDED
                                                                : ZLinkFrameworkRelocationReason
                                                                        .SHUTDOWN_REQUESTED,
                                                        message));
                            }
                            long sealedNanos = System.nanoTime();
                            metrics.sealed(sealedNanos);
                            ZLinkQueuedWireRecord.Seal seal = sealedResult.orElseThrow();
                            byte[] timerEnvelope =
                                    relocationReplies.freezeActorTimerRelocationEnvelope(
                                            admission.owned().actorId());
                            ZLinkRelocationCancellation relocationCancellation =
                                    cancellation::isCancellationRequested;
                            CompletionStage<byte[]> captured =
                                    coordinator
                                            .prepareSource(
                                                    phaseParticipants,
                                                    ZLinkAuthorityKeyCodec.actor(
                                                            admission.owned().actorId()),
                                                    fence,
                                                    target.applicationVersion(),
                                                    ZLinkAggregateRelocationCoordinator
                                                            ::inventoryAuthorityPayload,
                                                    cancellation)
                                            .thenCompose(
                                                    ignored ->
                                                            admission.owned().snapshotPolicy()
                                                                    ? adapters.captureActor(
                                                                            admission
                                                                                    .owned()
                                                                                    .stableType(),
                                                                            actor,
                                                                            relocationCancellation)
                                                                    : CompletableFuture
                                                                            .completedFuture(
                                                                                    new byte[0]));
                            return captured.thenApply(
                                            state -> {
                                                long barrierStarted = System.nanoTime();
                                                byte[] applicationState =
                                                        Objects.requireNonNull(
                                                                        state,
                                                                        "Actor Capture returned"
                                                                                + " null")
                                                                .clone();

                                                ZLinkServiceFrozenRecordCodec.WireRecord
                                                        actorJoinRecovery = null;
                                                if (directJoin != null) {
                                                    String relocationContentType =
                                                            admission.owned().snapshotPolicy()
                                                                    ? ZLinkActorJoinRecoveryCodec
                                                                            .SNAPSHOT_CONTENT_TYPE
                                                                    : ZLinkActorJoinRecoveryCodec
                                                                            .RECREATE_CONTENT_TYPE;
                                                    actorJoinRecovery =
                                                            ZLinkActorJoinRecoveryCodec
                                                                    .encodeSavedWork(
                                                                            new ZLinkActorJoinRecoveryCodec
                                                                                    .Recovery(
                                                                                    admission
                                                                                            .owned()
                                                                                            .actorId(),
                                                                                    admission
                                                                                            .owned()
                                                                                            .stableType(),
                                                                                    relocationId,
                                                                                    // The durable
                                                                                    // Location
                                                                                    // snapshot owns
                                                                                    // the
                                                                                    // source
                                                                                    // membership
                                                                                    // identity.
                                                                                    // Never infer
                                                                                    // it from the
                                                                                    // live Actor
                                                                                    // context,
                                                                                    // which may
                                                                                    // already
                                                                                    // project an
                                                                                    // Entry
                                                                                    // fallback.
                                                                                    admission
                                                                                            .owned()
                                                                                            .authority()
                                                                                            .currentSpotId(),
                                                                                    localNodeRid,
                                                                                    admission
                                                                                            .owned()
                                                                                            .snapshot()
                                                                                            .objectGeneration(),
                                                                                    admission
                                                                                            .owned()
                                                                                            .snapshot()
                                                                                            .authorityOwnerGeneration(),
                                                                                    localNodeGeneration,
                                                                                    admission
                                                                                            .owned()
                                                                                            .snapshot()
                                                                                            .ownerLeaseGeneration(),
                                                                                    relocationContentType,
                                                                                    directJoin
                                                                                            .requestContentType(),
                                                                                    directJoin
                                                                                            .rawRequest(),
                                                                                    targetSpotId,
                                                                                    directJoin
                                                                                            .targetNodeRid(),
                                                                                    directJoin
                                                                                            .targetNodeGeneration(),
                                                                                    directJoin
                                                                                            .targetSpotGeneration(),
                                                                                    admission
                                                                                            .owned()
                                                                                            .snapshot()
                                                                                            .authorityOwnerGeneration(),
                                                                                    directJoin
                                                                                            .targetSpotAuthorityOwnerGeneration(),
                                                                                    new ZLinkActorJoinRecoveryCodec
                                                                                            .Coordinator(
                                                                                            admission
                                                                                                    .owned()
                                                                                                    .snapshot()
                                                                                                    .ownerId(),
                                                                                            admission
                                                                                                    .owned()
                                                                                                    .snapshot()
                                                                                                    .ownerLeaseGeneration(),
                                                                                            localNodeRid,
                                                                                            localNodeGeneration,
                                                                                            admission
                                                                                                    .owned()
                                                                                                    .snapshot()
                                                                                                    .storeVersion()),
                                                                                    directJoin
                                                                                            .operationId(),
                                                                                    directJoin
                                                                                            .replyContentType(),
                                                                                    directJoin
                                                                                            .rawReply(),
                                                                                    directJoin
                                                                                            .completionRequested()));
                                                }
                                                final ZLinkServiceFrozenRecordCodec.WireRecord
                                                        capturedActorJoinRecovery =
                                                                actorJoinRecovery;
                                                Optional<ZLinkSpotRetireControl.SessionRouteFence>
                                                        capturedRoute =
                                                                admission
                                                                        .sessionRoute()
                                                                        .or(
                                                                                () ->
                                                                                        capturedSessionRoute(
                                                                                                admission
                                                                                                        .owned(),
                                                                                                seal
                                                                                                        .captured()));
                                                //  The captured payload lives only in source memory
                                                // and
                                                //  travels directly with the stage request; nothing
                                                // is
                                                //  written to a store.
                                                long advertisedReceiveChunkLimitBytes =
                                                        directJoin == null
                                                                ? 0L
                                                                : directJoin
                                                                        .advertisedReceiveChunkLimitBytes();
                                                var sealedRoute =
                                                        sealSessionRoute(
                                                                admission.owned(),
                                                                relocationId,
                                                                capturedRoute,
                                                                admission.target());
                                                return sealedRoute
                                                        .thenCompose(
                                                                route ->
                                                                        confirmSubmission(
                                                                                route,
                                                                                barrierStarted))
                                                        .thenApply(
                                                                sessionRoute ->
                                                                        new PreparedSource(
                                                                                metrics,
                                                                                coordinator,
                                                                                locations,
                                                                                locationResolvers,
                                                                                actors,
                                                                                relocationReplies,
                                                                                sessionSealer,
                                                                                sessionRoute,
                                                                                seal,
                                                                                admission.owned(),
                                                                                admission.target(),
                                                                                relocationId,
                                                                                applicationState,
                                                                                timerEnvelope,
                                                                                stageRequest(
                                                                                        admission,
                                                                                        fence,
                                                                                        ZLinkCanonicalActorRelocationEnvelope
                                                                                                .encodePayload(
                                                                                                        relocationId,
                                                                                                        admission
                                                                                                                .owned()
                                                                                                                .actorId(),
                                                                                                        admission
                                                                                                                .owned()
                                                                                                                .snapshot()
                                                                                                                .objectGeneration(),
                                                                                                        admission
                                                                                                                .owned()
                                                                                                                .snapshot()
                                                                                                                .authorityOwnerGeneration(),
                                                                                                        admission
                                                                                                                .target()
                                                                                                                .applicationVersion(),
                                                                                                        admission
                                                                                                                .owned()
                                                                                                                .snapshotPolicy(),
                                                                                                        applicationState,
                                                                                                        seal
                                                                                                                .captured(),
                                                                                                        timerEnvelope,
                                                                                                        capturedActorJoinRecovery,
                                                                                                        sessionRoute
                                                                                                                .stream()
                                                                                                                .map(
                                                                                                                        sealedSession ->
                                                                                                                                sealedSession
                                                                                                                                        .route()
                                                                                                                                        .binding(
                                                                                                                                                ZLinkCanonicalActorRelocationEnvelope
                                                                                                                                                        .PARTICIPANT_ID))
                                                                                                                .toList()),
                                                                                        sessionRoute
                                                                                                .map(
                                                                                                        SealedSessionRoute
                                                                                                                ::route),
                                                                                        targetSpotId,
                                                                                        advertisedReceiveChunkLimitBytes),
                                                                                targetSpotId))
                                                        .exceptionallyCompose(
                                                                failure ->
                                                                        sealedRoute
                                                                                .handle(
                                                                                        (route,
                                                                                                sealFailure) ->
                                                                                                sealFailure
                                                                                                                == null
                                                                                                        ? route
                                                                                                        : Optional
                                                                                                                .<SealedSessionRoute>
                                                                                                                        empty())
                                                                                .thenCompose(
                                                                                        route ->
                                                                                                abortCapture(
                                                                                                        admission
                                                                                                                .owned(),
                                                                                                        phaseParticipants
                                                                                                                .getFirst(),
                                                                                                        relocationId,
                                                                                                        seal,
                                                                                                        route,
                                                                                                        failure)));
                                            })
                                    .exceptionally(
                                            failure ->
                                                    abortCapture(
                                                            admission.owned(),
                                                            phaseParticipants.getFirst(),
                                                            relocationId,
                                                            seal,
                                                            Optional.empty(),
                                                            failure))
                                    .thenCompose(stage -> stage);
                        })
                .whenComplete(
                        (prepared, failure) -> {
                            if (failure != null) metrics.complete(null, false);
                        });
    }

    private CompletionStage<PreparedSource> abortCapture(
            Owned owned,
            ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary,
            UUID relocationId,
            ZLinkQueuedWireRecord.Seal seal,
            Optional<SealedSessionRoute> sessionRoute,
            Throwable failure) {
        var source = owned.snapshot();
        return actors.abortActorRelocationAsync(owned.actorId(), seal)
                .thenCompose(
                        restored -> {
                            if (!restored) {
                                return ZLinkStandaloneActorRelocationSourceBuilder.<Void>failed(
                                        new IllegalStateException(
                                                "Source relocation queue was lost during abort"));
                            }
                            relocationReplies.resumeActorTimersAfterRelocationAbort(
                                    owned.actorId());
                            return abortSessionRoute(
                                    relocationReplies.telemetryHost(), sessionSealer, sessionRoute);
                        })
                .thenCompose(
                        ignored ->
                                ZLinkRelocationHandOff.removeRecordAfterResume(
                                        relocationReplies.telemetryHost(),
                                        owned.actorId(),
                                        () ->
                                                coordinator
                                                        .abortSourceProgress(
                                                                primary,
                                                                relocationId,
                                                                source.ownerId(),
                                                                source.ownerLeaseGeneration(),
                                                                () -> false)
                                                        .thenCompose(
                                                                aborted ->
                                                                        coordinator
                                                                                .clearStandaloneSourceProgress(
                                                                                        primary,
                                                                                        relocationId,
                                                                                        source
                                                                                                .ownerId(),
                                                                                        source
                                                                                                .ownerLeaseGeneration(),
                                                                                        () ->
                                                                                                false))))
                .thenCompose(ignored -> failed(unwrap(failure)));
    }

    private CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> sealAtTurnBoundary(
            String actorId,
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle activeTurnSeal,
            ZLinkStoreCancellation cancellation) {
        return actors.actorRelocationLaneAsync(actorId)
                .thenCompose(
                        queue -> sealAtTurnBoundaryOnQueue(queue, activeTurnSeal, cancellation));
    }

    private CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> sealAtTurnBoundaryOnQueue(
            ZLinkSerialExecutionQueue queue,
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle activeTurnSeal,
            ZLinkStoreCancellation cancellation) {
        if (activeTurnSeal != null) {
            //  A deferred Join holds this queue's active turn (its mailbox
            //  barrier). Reserving a lifecycle boundary here would queue it
            //  behind that turn and never reach it; seal the captured active
            //  turn directly instead (spec 28 §2 — the source finishes the
            //  current application turn and stops new dispatch; the barrier
            //  IS that current turn).
            return cancellation.isCancellationRequested()
                    ? CompletableFuture.completedFuture(Optional.empty())
                    : ZLinkSpotCloseCallAccess.trySealActiveRelocation(queue, activeTurnSeal);
        }
        return pendingBoundaries.reserveAndTrack(
                queue::reserveRelocationTurnBoundary,
                boundary ->
                        boundary.reached()
                                .thenCompose(
                                        ignored -> {
                                            CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>>
                                                    sealedResult =
                                                            cancellation.isCancellationRequested()
                                                                    ? CompletableFuture
                                                                            .completedFuture(
                                                                                    Optional
                                                                                            .empty())
                                                                    : ZLinkSpotCloseCallAccess
                                                                            .trySealRelocation(
                                                                                    queue,
                                                                                    boundary);
                                            return sealedResult
                                                    .whenComplete(
                                                            (result, failure) -> boundary.release())
                                                    .thenCompose(
                                                            result ->
                                                                    boundary.finished()
                                                                            .thenApply(
                                                                                    done ->
                                                                                            result));
                                        }));
    }

    private CompletionStage<Owned> readOwned(String actorId, ZLinkStoreCancellation cancellation) {
        String key = ZLinkAuthorityKeyCodec.actor(actorId);
        return locations
                .read(key, cancellation)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.allocation().state()
                                            != ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.allocation().objectKind()
                                            != ZLinkPlacementObjectKind.ACTOR
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .meshName()
                                            .equals(meshName)
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .rid()
                                            .equals(localNodeRid)
                                    || snapshot.allocation().descriptorLifecycleGeneration()
                                            != localNodeGeneration) {
                                return failed(
                                        new IllegalStateException(
                                                "Actor authority is not Ready on the source: "
                                                        + key));
                            }
                            var authority = snapshot.requireActor(actorId);
                            String stableType = actors.actorType(actorId);
                            var factory = factories.get(stableType);
                            if (factory == null) {
                                return failed(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                                                "Actor relocation factory is not registered: "
                                                        + stableType));
                            }
                            if (authority.state() != ZLinkActorAuthorityPayloadCodec.State.READY
                                    || !authority.actorId().equals(actorId)
                                    || !authority.stableType().equals(stableType)
                                    || !authority.nodeRid().equals(localNodeRid)
                                    || authority.nodeGeneration() != localNodeGeneration
                                    || actors.actorRef(actorId).generation()
                                            != snapshot.objectGeneration()) {
                                return failed(
                                        new IllegalStateException(
                                                "live Actor differs from Location" + " authority"));
                            }
                            return CompletableFuture.completedFuture(
                                    new Owned(
                                            key,
                                            actorId,
                                            stableType,
                                            snapshot,
                                            authority,
                                            factory.relocationPolicy()
                                                    instanceof RelocationPolicy.PreserveState));
                        });
    }

    private Owned validateDirectSourceAndTarget(
            Owned owned,
            List<ZLinkMeshNodeDescriptor> descriptors,
            ZLinkActorJoinRelocationPort.Goal goal) {
        if (!actors.actorRef(owned.actorId()).equals(goal.sourceActor())
                || !owned.stableType().equals(goal.actorType())) {
            throw new IllegalArgumentException(
                    "direct Join source identity differs from the live Actor");
        }
        directTarget(descriptors, goal);
        return owned;
    }

    private ZLinkMeshNodeDescriptor directTarget(
            List<ZLinkMeshNodeDescriptor> descriptors, ZLinkActorJoinRelocationPort.Goal goal) {
        return descriptors.stream()
                .filter(
                        value ->
                                value.meshName().equals(meshName)
                                        && value.rid().equals(goal.targetNodeRid())
                                        && value.lifecycleGeneration()
                                                == goal.targetNodeGeneration()
                                        && value.leaseGeneration()
                                                == goal.targetOwnerLeaseGeneration()
                                        && value.state() == ZLinkFrameworkRuntimeState.SERVING
                                        && value.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                                        && hasCapabilityForType(goal.actorType(), value)
                                        && hasCapacity(value))
                .findFirst()
                .orElseThrow(
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "direct Join target descriptor fence is stale"));
    }

    private CompletionStage<Void> validateDirectTargetSpot(
            ZLinkActorJoinRelocationPort.Goal goal, ZLinkStoreCancellation cancellation) {
        return locations
                .read(ZLinkAuthorityKeyCodec.spot(goal.targetSpotId()), cancellation)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.allocation().state()
                                            != ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.allocation().objectKind()
                                            != ZLinkPlacementObjectKind.USER_SPOT
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .equals(
                                                    new ZLinkMeshNodeDescriptorKey(
                                                            meshName, goal.targetNodeRid()))
                                    || snapshot.allocation().descriptorLifecycleGeneration()
                                            != goal.targetNodeGeneration()
                                    || snapshot.objectGeneration() != goal.targetSpotGeneration()
                                    || snapshot.authorityOwnerGeneration()
                                            != goal.targetSpotAuthorityOwnerGeneration()
                                    || snapshot.ownerLeaseGeneration()
                                            != goal.targetOwnerLeaseGeneration()) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "direct Join target Spot authority fence is stale");
                            }
                            return null;
                        });
    }

    private boolean hasCapabilityForType(String stableType, ZLinkMeshNodeDescriptor candidate) {
        var factory = factories.get(stableType);
        if (factory == null) {
            return false;
        }
        ZLinkObjectMaintenancePolicyKind policy =
                factory.relocationPolicy() instanceof RelocationPolicy.PreserveState
                        ? ZLinkObjectMaintenancePolicyKind.SNAPSHOT
                        : ZLinkObjectMaintenancePolicyKind.RECREATE;
        boolean snapshot = factory.relocationPolicy() instanceof RelocationPolicy.PreserveState;
        return candidate.objectCapabilities().stream()
                .anyMatch(
                        capability ->
                                capability.objectKind() == ZLinkPlacementObjectKind.ACTOR
                                        && capability.stableType().equals(stableType)
                                        && capability.policy() == policy
                                        && capability.hasSnapshotAdapter() == snapshot);
    }

    private CompletionStage<List<ZLinkMeshNodeDescriptor>> listDescriptors(
            ZLinkStoreCancellation cancellation) {
        return listDescriptors(locationResolvers, meshName, cancellation);
    }

    static CompletionStage<List<ZLinkMeshNodeDescriptor>> listDescriptors(
            ZLinkStoreLocationResolvers locationResolvers,
            String meshName,
            ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return cancelled();
        }
        return locationResolvers
                .listLiveMeshNodes(meshName)
                .thenCompose(
                        descriptors -> {
                            if (cancellation.isCancellationRequested()) {
                                return cancelled();
                            }
                            if (descriptors.size() > MAX_DESCRIPTORS) {
                                return failed(
                                        new IllegalStateException(
                                                "MeshNode descriptor inventory exceeds its bound"));
                            }
                            return CompletableFuture.completedFuture(descriptors);
                        });
    }

    private ZLinkMeshNodeDescriptor selectTarget(
            Owned actor,
            List<ZLinkMeshNodeDescriptor> descriptors,
            ZLinkRelocationTargetPolicy targetPolicy,
            Optional<ZLinkAuthoritySnapshot> shell) {
        return ZLinkRelocationTargetSelector.select(
                descriptors,
                targetPolicy,
                candidate -> baseEligible(candidate, actor, shell),
                candidate -> hasCapability(actor, candidate),
                this::hasCapacity,
                "No eligible Actor relocation target is Ready");
    }

    private boolean baseEligible(
            ZLinkMeshNodeDescriptor candidate,
            Owned actor,
            Optional<ZLinkAuthoritySnapshot> shell) {
        return candidate.meshName().equals(meshName)
                && !candidate.rid().equals(localNodeRid)
                && candidate.state() == ZLinkFrameworkRuntimeState.SERVING
                && candidate.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                && (actor.isUserSpotMember() || candidate.entrySpotId().isPresent())
                && shell.map(
                                owner ->
                                        candidate
                                                        .rid()
                                                        .equals(
                                                                owner.allocation()
                                                                        .descriptor()
                                                                        .rid())
                                                && candidate.lifecycleGeneration()
                                                        == owner.allocation()
                                                                .descriptorLifecycleGeneration()
                                                && candidate.ownerId().equals(owner.ownerId())
                                                && candidate.leaseGeneration()
                                                        == owner.ownerLeaseGeneration())
                        .orElse(true);
    }

    private static String hostTargetSpotId(Admission admission) {
        var authority = admission.owned().authority();
        return admission.owned().isUserSpotMember()
                ? authority.currentSpotId()
                : admission.target().entrySpotId().orElseThrow();
    }

    private boolean hasCapability(Owned actor, ZLinkMeshNodeDescriptor candidate) {
        var factory = factories.get(actor.stableType());
        ZLinkObjectMaintenancePolicyKind policy =
                factory.relocationPolicy() instanceof RelocationPolicy.PreserveState
                        ? ZLinkObjectMaintenancePolicyKind.SNAPSHOT
                        : ZLinkObjectMaintenancePolicyKind.RECREATE;
        return candidate.objectCapabilities().stream()
                .anyMatch(
                        capability ->
                                capability.objectKind() == ZLinkPlacementObjectKind.ACTOR
                                        && capability.stableType().equals(actor.stableType())
                                        && capability.policy() == policy
                                        && capability.hasSnapshotAdapter()
                                                == actor.snapshotPolicy());
    }

    private boolean hasCapacity(ZLinkMeshNodeDescriptor candidate) {
        return candidate.capacity().actors().hasRoomFor(1)
                && candidate.activationConcurrency().hasRoom();
    }

    private ZLinkSpotRetireControl.StageRequest stageRequest(
            Admission admission,
            ZLinkAggregateFence fence,
            StreamPayload relocationPayload,
            Optional<ZLinkSpotRetireControl.SessionRouteFence> sessionRoute,
            String targetSpotId,
            long advertisedReceiveChunkLimitBytes) {
        Owned actor = admission.owned();
        ZLinkMeshNodeDescriptor target = admission.target();
        return new ZLinkSpotRetireControl.StageRequest(
                new ZLinkSpotRetireControl.Fence(fence.aggregateId(), fence.aggregateGeneration()),
                localNodeRid,
                localNodeGeneration,
                actor.snapshot().ownerId(),
                actor.snapshot().ownerLeaseGeneration(),
                target.rid(),
                target.lifecycleGeneration(),
                target.ownerId(),
                target.leaseGeneration(),
                meshName,
                targetSpotId,
                actor.stableType(),
                false,
                actor.snapshotPolicy(),
                relocationPayload,
                List.of(
                        new ZLinkSpotRetireControl.ParticipantFence(
                                actor.authorityKey(),
                                1,
                                actor.actorId(),
                                actor.stableType(),
                                actor.snapshotPolicy(),
                                actor.snapshot().objectGeneration(),
                                actor.snapshot().authorityOwnerGeneration())),
                sessionRoute.stream().toList(),
                advertisedReceiveChunkLimitBytes);
    }

    /**
     * Spec 20 §5 step 1: once the Actor lane is sealedResult the relocation source asks each bound
     * Session owner to seal its ingress boundary (command 42) and answer with the accepted
     * high-water it recorded there (command 43). That number replaces the source's own captured
     * sequence in the Session route fence, so the value the target replays in command 44 is the one
     * the owner itself reported and the owner's step 7 check is an equality.
     *
     * <p>Command 43 must echo command 42 exactly. Session message ordering stays owned by the
     * Session runtime and is not copied into relocation state.
     */
    private CompletionStage<Optional<SealedSessionRoute>> sealSessionRoute(
            Owned actor,
            UUID relocationId,
            Optional<ZLinkSpotRetireControl.SessionRouteFence> captured,
            ZLinkMeshNodeDescriptor targetNode) {
        if (captured.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        if (sessionSealer == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkUserSpotRetireRuntime.RelocationBlockedException(
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason
                                    .STATE_INCOMPATIBLE,
                            "Bound-Session relocation peer does not support the "
                                    + "command 42/43 seal barrier"));
        }
        ZLinkSpotRetireControl.SessionRouteFence route = captured.orElseThrow();
        var seal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(
                                relocationId.getMostSignificantBits(),
                                relocationId.getLeastSignificantBits()),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                actor.snapshot().ownerId(),
                                actor.snapshot().ownerLeaseGeneration(),
                                localNodeRid,
                                localNodeGeneration,
                                route.sourceAuthorityStoreVersion()),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new systems.zlink.framework.runtime.internal.backend
                                        .ZLinkBackendActorRef(
                                        localNodeRid,
                                        route.actorId(),
                                        route.actorObjectGeneration()),
                                localNodeGeneration,
                                route.sourceAuthorityOwnerGeneration(),
                                actor.snapshot().ownerLeaseGeneration()),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                route.sessionOwnerNodeRid(),
                                route.sessionOwnerNodeGeneration(),
                                route.sessionOwnerId(),
                                route.sessionOwnerLeaseGeneration(),
                                route.sessionRid(),
                                route.bindingGeneration()),
                        targetNode.rid(),
                        targetNode.lifecycleGeneration());
        //  The command 43 ACK completes on the mesh transport dispatch thread;
        //  staging the relocation root must not run there.
        return sessionSealer
                .sealRouteUntilAck(seal, sessionRelocationSealTimeout)
                .<Optional<SealedSessionRoute>>thenApplyAsync(
                        //  §8.3: a bindingAbsent Actor moves without a Session binding.
                        sealedResult ->
                                sealedResult.sealed()
                                        ? Optional.of(new SealedSessionRoute(route, seal))
                                        : Optional.empty(),
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .exceptionallyCompose(
                        failure ->
                                CompletableFuture.failedFuture(
                                        new ZLinkUserSpotRetireRuntime.RelocationBlockedException(
                                                systems.zlink.framework.runtime.host
                                                        .ZLinkFrameworkRelocationReason
                                                        .RELOCATION_FAILED,
                                                "Bound-Session relocation seal did not complete")));
    }

    private CompletionStage<Optional<SealedSessionRoute>> confirmSubmission(
            Optional<SealedSessionRoute> installed, long started) {
        if (installed.isEmpty()) return CompletableFuture.completedFuture(installed);
        return sessionSealer
                .confirmSubmission(
                        installed.orElseThrow().seal(), sessionRelocationSealTimeout, started)
                .thenApplyAsync(
                        ignored -> installed, ZLinkExecutionSubmission.infrastructureExecutor());
    }

    private static CompletionStage<Void> abortSessionRoute(
            ZLinkTelemetryOwner.Host telemetryHost,
            ZLinkSessionRelocationPeerClient sessionSealer,
            Optional<SealedSessionRoute> context) {
        if (context.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        SealedSessionRoute sealedResult = context.orElseThrow();
        ZLinkServiceM6BWireCodec.SessionRelocationSeal command42 = sealedResult.seal();
        ZLinkServiceM6BWireCodec.SessionRelocationRoute abort =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        command42.relocation(),
                        command42.coordinator(),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                command42.actor().actor().actorId(),
                                command42.actor().actor().generation()),
                        command42.session(),
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.ABORT,
                        0,
                        command42.actor().authorityOwnerGeneration(),
                        null,
                        0,
                        0);
        return sessionSealer
                .sendRoute(abort)
                .handle(
                        (ignored, failure) -> {
                            if (failure != null) {
                                ZLinkTelemetryOwner.log(
                                        telemetryHost,
                                        LOGGER,
                                        Level.WARNING,
                                        () ->
                                                "session-route-abort-submit-failed actor="
                                                        + sealedResult.route().actorId(),
                                        unwrap(failure));
                            }
                            return null;
                        });
    }

    private Optional<ZLinkSpotRetireControl.SessionRouteFence> capturedSessionRoute(
            Owned actor, List<ZLinkQueuedWireRecord> captured) {
        for (ZLinkQueuedWireRecord queued : captured) {
            ZLinkActorAcceptedJournal.Record record;
            try {
                record = ZLinkActorAcceptedJournal.decode(queued.payload());
            } catch (IllegalArgumentException notActorRecord) {
                continue;
            }
            if (!record.actorId().equals(actor.actorId()) || record.sourceSessionRid() == null) {
                continue;
            }
            return Optional.of(
                    new ZLinkSpotRetireControl.SessionRouteFence(
                            actor.actorId(),
                            actor.snapshot().objectGeneration(),
                            actor.snapshot().authorityOwnerGeneration(),
                            actor.snapshot().storeVersion(),
                            record.sourceNodeRid(),
                            record.sourceNodeGeneration(),
                            record.sourceOwnerId(),
                            record.sourceOwnerLeaseGeneration(),
                            record.sourceSessionRid(),
                            record.sourceBindingGeneration()));
        }
        return Optional.empty();
    }

    // Session-Actor binding §4: command 42 carries the Session owner identity stored with the
    // binding at bind; the relocation does not read the descriptor again.
    private Optional<ZLinkSpotRetireControl.SessionRouteFence> sessionRoute(Owned actor) {
        return actors.boundSessionRoute(actor.actorId())
                .map(
                        route ->
                                new ZLinkSpotRetireControl.SessionRouteFence(
                                        actor.actorId(),
                                        actor.snapshot().objectGeneration(),
                                        actor.snapshot().authorityOwnerGeneration(),
                                        actor.snapshot().storeVersion(),
                                        route.sessionOwnerNodeRid(),
                                        route.sessionOwnerNodeGeneration(),
                                        route.sessionOwnerId(),
                                        route.sessionOwnerLeaseGeneration(),
                                        route.sessionRid(),
                                        route.bindingGeneration()));
    }

    static final class PreparedSource {
        final ZLinkRelocationMetricOperation metrics;
        private final ZLinkAggregateRelocationCoordinator coordinator;
        private final ZLinkLocationRepository locations;
        private final ZLinkStoreLocationResolvers locationResolvers;
        private final ZLinkActorSessionCoordinator actors;
        private final ZLinkSpotRuntime relocationReplies;
        private final ZLinkSessionRelocationPeerClient sessionSealer;
        private final Optional<SealedSessionRoute> sealedSessionRoute;
        private final ZLinkQueuedWireRecord.Seal seal;
        private final Owned owned;
        private final ZLinkMeshNodeDescriptor target;
        private final UUID relocationId;
        private final byte[] state;
        private final byte[] timerEnvelope;
        private final ZLinkSpotRetireControl.StageRequest stageRequest;
        private final String targetSpotId;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private AsyncDrainProbe debugProbe;
        private CompletableFuture<List<ZLinkQueuedWireRecord>> captureCompletion;
        private CompletionStage<
                        systems.zlink.framework.runtime.internal.relocation
                                .ZLinkRetainedSerialQueueCommit.Commit>
                relocationCommit;
        private CompletableFuture<Void> relayCompletion;
        private boolean committed;
        private boolean terminal;

        private record RelayClaim(
                CompletableFuture<Void> completion,
                CompletionStage<
                                systems.zlink.framework.runtime.internal.relocation
                                        .ZLinkRetainedSerialQueueCommit.Commit>
                        retained) {}

        private PreparedSource(
                ZLinkRelocationMetricOperation metrics,
                ZLinkAggregateRelocationCoordinator coordinator,
                ZLinkLocationRepository locations,
                ZLinkStoreLocationResolvers locationResolvers,
                ZLinkActorSessionCoordinator actors,
                ZLinkSpotRuntime relocationReplies,
                ZLinkSessionRelocationPeerClient sessionSealer,
                Optional<SealedSessionRoute> sealedSessionRoute,
                ZLinkQueuedWireRecord.Seal seal,
                Owned owned,
                ZLinkMeshNodeDescriptor target,
                UUID relocationId,
                byte[] state,
                byte[] timerEnvelope,
                ZLinkSpotRetireControl.StageRequest stageRequest,
                String targetSpotId) {
            this.metrics = metrics;
            this.coordinator = coordinator;
            this.locations = locations;
            this.locationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
            this.actors = actors;
            this.relocationReplies = relocationReplies;
            this.sessionSealer = sessionSealer;
            this.sealedSessionRoute =
                    Objects.requireNonNull(sealedSessionRoute, "sealedSessionRoute");
            this.seal = seal;
            this.owned = owned;
            this.target = target;
            this.relocationId = relocationId;
            this.state = state.clone();
            this.timerEnvelope = timerEnvelope.clone();
            this.stageRequest = stageRequest;
            this.targetSpotId = targetSpotId;
            assert (debugProbe = new AsyncDrainProbe()) != null;
        }

        List<AsyncDrainProbe.Pending> pendingDrainWork() {
            return inStateLane(debugProbe::pending);
        }

        ZLinkStandaloneActorRelocationStagingOwner.Request targetRequest() {
            return new ZLinkStandaloneActorRelocationStagingOwner.Request(
                    relocationId,
                    owned.actorId(),
                    owned.stableType(),
                    owned.snapshot().objectGeneration(),
                    owned.snapshot().authorityOwnerGeneration(),
                    owned.snapshotPolicy(),
                    targetSpotId);
        }

        ZLinkSpotRetireControl.StageRequest stageRequest() {
            return stageRequest;
        }

        ZLinkActor actor() {
            return actors.localActor(owned.actorId()).orElse(null);
        }

        String sourceSpotId() {
            return owned.authority().currentSpotId();
        }

        long sourceSpotGeneration() {
            return owned.authority().currentSpotGeneration();
        }

        long sourceAuthorityOwnerGeneration() {
            return owned.snapshot().authorityOwnerGeneration();
        }

        private boolean isTargetOwner(ZLinkAuthoritySnapshot snapshot) {
            return snapshot.authorityOwnerGeneration() > sourceAuthorityOwnerGeneration()
                    && snapshot.allocation()
                            .descriptor()
                            .equals(new ZLinkMeshNodeDescriptorKey(target.meshName(), target.rid()))
                    && snapshot.allocation().descriptorLifecycleGeneration()
                            == target.lifecycleGeneration();
        }

        CompletionStage<Void> relayCapturedIngress(
                ZLinkRelocationTransitionClient client,
                Duration timeout,
                CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement> settlement) {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(timeout, "timeout");
            try {
                return stateLane
                        .runNowOrQueue(
                                () -> {
                                    if (terminal || committed) {
                                        throw new IllegalStateException(
                                                "Actor relocation relay boundary is terminal");
                                    }
                                    if (relayCompletion != null) {
                                        return new RelayClaim(relayCompletion, null);
                                    }
                                    CompletionStage<
                                                    systems.zlink.framework.runtime.internal
                                                            .relocation
                                                            .ZLinkRetainedSerialQueueCommit.Commit>
                                            retained = retainCommitOnLane();
                                    CompletableFuture<Void> completion = new CompletableFuture<>();
                                    relayCompletion = completion;
                                    return new RelayClaim(completion, retained);
                                })
                        .thenCompose(
                                claim -> {
                                    if (claim.retained() != null) {
                                        claim.retained()
                                                .thenCompose(
                                                        retained ->
                                                                relayRetained(
                                                                        retained,
                                                                        client,
                                                                        timeout,
                                                                        settlement))
                                                .whenComplete(
                                                        (ignored, failure) -> {
                                                            if (failure == null) {
                                                                claim.completion().complete(null);
                                                            } else {
                                                                claim.completion()
                                                                        .completeExceptionally(
                                                                                failure);
                                                            }
                                                        });
                                    }
                                    return claim.completion();
                                });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
        }

        private CompletionStage<
                        systems.zlink.framework.runtime.internal.relocation
                                .ZLinkRetainedSerialQueueCommit.Commit>
                retainCommitOnLane() {
            if (relocationCommit == null) {
                relocationCommit =
                        actors.retainActorRelocationCommitAsync(owned.actorId(), seal)
                                .thenApply(
                                        retained ->
                                                retained.orElseThrow(
                                                        () ->
                                                                new IllegalStateException(
                                                                        "Actor relocation source"
                                                                                + " queue was lost")));
            }
            return relocationCommit;
        }

        private CompletionStage<Void> relayRetained(
                systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit
                                .Commit
                        retained,
                ZLinkRelocationTransitionClient client,
                Duration timeout,
                CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement> settlement) {
            return stateLane
                    .runNowOrQueue(
                            () -> {
                                if (terminal || committed)
                                    throw new IllegalStateException(
                                            "Actor relocation relay boundary is terminal");
                                return null;
                            })
                    .thenCompose(ignored -> finishCapture(retained))
                    .thenCompose(
                            relayed ->
                                    installRelocationForward(settlement)
                                            .thenApply(ignored -> relayed))
                    .thenCompose(
                            relayed ->
                                    stateLane.runNowOrQueue(
                                            () -> {
                                                if (terminal || committed)
                                                    throw new IllegalStateException(
                                                            "Actor relocation relay boundary is"
                                                                    + " terminal");
                                                return relayed;
                                            }))
                    .thenCompose(relayed -> relayJournal(relayed, client, timeout));
        }

        private CompletionStage<List<ZLinkQueuedWireRecord>> finishCapture(
                systems.zlink.framework.runtime.internal.relocation.ZLinkRetainedSerialQueueCommit
                                .Commit
                        retained) {
            return stateLane
                    .runNowOrQueue(
                            () -> {
                                if (captureCompletion != null)
                                    return (CompletableFuture<List<ZLinkQueuedWireRecord>>) null;
                                captureCompletion = new CompletableFuture<>();
                                return captureCompletion;
                            })
                    .thenCompose(
                            created -> {
                                if (created == null)
                                    return stateLane
                                            .runNowOrQueue(() -> captureCompletion)
                                            .thenCompose(stage -> stage);
                                retained.capture()
                                        .whenComplete(
                                                (cut, failure) -> {
                                                    if (failure != null)
                                                        created.completeExceptionally(failure);
                                                    else
                                                        created.complete(
                                                                cut.records().stream()
                                                                        .sorted(
                                                                                (left, right) ->
                                                                                        Long
                                                                                                .compareUnsigned(
                                                                                                        left
                                                                                                                .sequence(),
                                                                                                        right
                                                                                                                .sequence()))
                                                                        .toList());
                                                });
                                return created;
                            });
        }

        private CompletionStage<Void> relayJournal(
                List<ZLinkQueuedWireRecord> relayed,
                ZLinkRelocationTransitionClient client,
                Duration timeout) {
            CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
            for (ZLinkQueuedWireRecord record : relayed) {
                CompletableFuture<Void> obligation = null;
                assert (obligation =
                                inStateLane(
                                        () ->
                                                debugProbe.expect(
                                                        "relay:actor:" + record.sequence(),
                                                        owned.actorId())))
                        != null;
                final CompletableFuture<Void> relayObligation = obligation;
                chain =
                        chain.thenCompose(
                                ignored -> {
                                    CompletionStage<Void> sent =
                                            client.relay(
                                                    stageRequest.targetNodeRid(),
                                                    stageRequest.fence(),
                                                    record.payload(),
                                                    timeout);
                                    CompletionStage<Void> observed = sent;
                                    assert (observed = debugProbe.completeOn(sent, relayObligation))
                                            != null;
                                    return observed;
                                });
            }
            CompletionStage<Void> result = chain;
            assert (result = debugProbe.assertDrainedOnSuccess(chain)) != null;
            return result;
        }

        private CompletionStage<Void> installRelocationForward(
                CompletionStage<ZLinkRelocationTransitionClient.AuthoritySettlement> settlement) {
            var targetFence =
                    settlement.thenApply(
                            result -> {
                                if (result.outcome()
                                        != ZLinkRelocationTransitionClient.Settlement
                                                .TARGET_COMMITTED) {
                                    throw new IllegalStateException(
                                            "Actor relocation target did not commit");
                                }
                                var snapshot = result.target();
                                if (snapshot == null) return null;
                                if (snapshot.objectGeneration()
                                                != owned.snapshot().objectGeneration()
                                        || !isTargetOwner(snapshot)
                                        || snapshot.ownerLeaseGeneration()
                                                != stageRequest.targetOwnerLeaseGeneration()) {
                                    throw new IllegalStateException(
                                            "committed Actor relocation target fence differs");
                                }
                                return targetRoute(snapshot.authorityOwnerGeneration());
                            });
            return actors.stageRelocationMessageFollowAsync(
                            stageRequest.meshName(),
                            sourceRoute(),
                            new systems.zlink.framework.runtime.internal.backend
                                    .ZLinkBackendActorRef(
                                    stageRequest.targetNodeRid(),
                                    owned.actorId(),
                                    owned.snapshot().objectGeneration()),
                            targetFence)
                    .thenCompose(ignored -> bindCommittedReplies());
        }

        private ZLinkServiceM6BWireCodec.ActorRouteFence sourceRoute() {
            return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                    new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                            stageRequest.sourceNodeRid(),
                            owned.actorId(),
                            owned.snapshot().objectGeneration()),
                    stageRequest.sourceNodeGeneration(),
                    owned.snapshot().authorityOwnerGeneration(),
                    owned.snapshot().ownerLeaseGeneration());
        }

        private ZLinkServiceM6BWireCodec.ActorRouteFence targetRoute(
                long targetAuthorityGeneration) {
            return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                    new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                            stageRequest.targetNodeRid(),
                            owned.actorId(),
                            owned.snapshot().objectGeneration()),
                    stageRequest.targetNodeGeneration(),
                    targetAuthorityGeneration,
                    stageRequest.targetOwnerLeaseGeneration());
        }

        private CompletionStage<Void> bindCommittedReplies() {
            return captureCompletion.thenCompose(
                    journal ->
                            relocationReplies.bindRelocationRepliesAsync(
                                    Map.of(
                                            "actor:" + owned.actorId(),
                                            java.util.stream.Stream.concat(
                                                            seal.captured().stream(),
                                                            journal.stream())
                                                    .toList()),
                                    stageRequest.targetNodeRid(),
                                    stageRequest.targetNodeGeneration(),
                                    stageRequest.fence().aggregateGeneration()));
        }

        CompletionStage<Void> completeSourceQueueCommit() {
            return stateLane
                    .runNowOrQueue(
                            () -> {
                                if (relocationCommit == null
                                        || !committed
                                                && (captureCompletion == null
                                                        || !captureCompletion.isDone()
                                                        || captureCompletion
                                                                .isCompletedExceptionally())) {
                                    throw new IllegalStateException(
                                            "Actor relocation source queue is not durably"
                                                    + " committed");
                                }
                                committed = true;
                                return relocationCommit;
                            })
                    .thenCompose(stage -> stage)
                    .thenCompose(
                            retained ->
                                    actors.commitRelocationMessageFollowAsync(sourceRoute())
                                            .thenRun(
                                                    () ->
                                                            ZLinkRelocationHandOff
                                                                    .invalidateRelocatedRoutes(
                                                                            locationResolvers,
                                                                            stageRequest))
                                            .thenApply(ignored -> retained))
                    .thenCompose(
                            systems.zlink.framework.runtime.internal.relocation
                                            .ZLinkRetainedSerialQueueCommit.Commit
                                    ::complete);
        }

        boolean relayBoundaryCommitted() {
            return inStateLane(() -> committed);
        }

        CompletionStage<Void> discardInitialAfterCommit() {
            try {
                inStateLane(
                        () -> {
                            if (!committed || terminal) {
                                throw new IllegalStateException(
                                        "Actor relocation source is not committed");
                            }
                            return null;
                        });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
            finish();
            return CompletableFuture.completedFuture(null);
        }

        CompletionStage<Void> cleanupLocal() {
            return cleanupLocal(false);
        }

        CompletionStage<Void> cleanupHostLocal() {
            return cleanupLocal(owned.isUserSpotMember());
        }

        private CompletionStage<Void> cleanupLocal(boolean awaitTeardown) {
            try {
                inStateLane(
                        () -> {
                            if (!committed || terminal) {
                                throw new IllegalStateException(
                                        "Actor relocation source is not committed");
                            }
                            return null;
                        });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
            return ZLinkHandlerStages.completeAll(
                    List.of(
                            () ->
                                    ZLinkHandlerStages.fromRunnable(
                                            () ->
                                                    relocationReplies.closeActorTimers(
                                                            owned.actorId())),
                            () ->
                                    awaitTeardown
                                            ? actors.completeRelocationSource(
                                                    List.of(owned.actorId()))
                                            : actors.retireCommittedRelocationSource(
                                                    owned.actorId())));
        }

        /**
         * Expired-owner terminal (spec 28 §4.4): the source owner lease expired before its {@code
         * Preserve} fence, so the Actor permanently stops dispatch and Store changes, keeps no
         * Message Follow and discards its retained work.
         */
        CompletionStage<Void> discardAfterSourceLeaseExpiry() {
            try {
                return stateLane
                        .runNowOrQueue(
                                () -> {
                                    if (terminal || committed) {
                                        throw new IllegalStateException(
                                                "Actor relocation source is already settled");
                                    }
                                    committed = true;
                                    return retainCommitOnLane();
                                })
                        .thenCompose(stage -> stage)
                        .thenCompose(
                                retained ->
                                        actors.abortRelocationMessageFollowAsync(sourceRoute())
                                                .thenCompose(
                                                        routeFinished -> {
                                                            return retained.discard()
                                                                    .thenCompose(
                                                                            queueCompleted ->
                                                                                    relocationReplies
                                                                                            .failRelocationRepliesUnavailable(
                                                                                                    true,
                                                                                                    owned
                                                                                                            .actorId(),
                                                                                                    owned.snapshot()
                                                                                                            .objectGeneration())
                                                                                            .thenCompose(
                                                                                                    repliesFailed ->
                                                                                                            cleanupLocal())
                                                                                            .thenCompose(
                                                                                                    cleaned ->
                                                                                                            discardInitialAfterCommit()));
                                                        }));
            } catch (RuntimeException failure) {
                return failed(failure);
            }
        }

        /**
         * Frees the retained copies of a unit whose authority stayed undecided (host relocation
         * §14). The queue stays closed, no caller is answered and the Store is not called.
         */
        CompletionStage<Void> releaseUnsettled() {
            return stateLane
                    .runNowOrQueue(
                            () -> {
                                if (terminal || committed) {
                                    throw new IllegalStateException(
                                            "Actor relocation source is already settled");
                                }
                                terminal = true;
                                return retainCommitOnLane();
                            })
                    .thenCompose(stage -> stage)
                    .thenCompose(
                            retained ->
                                    actors.abortRelocationMessageFollowAsync(sourceRoute())
                                            .thenCompose(ignored -> retained.discard()));
        }

        /** Ends a unit before relay readiness: the Aborted record precedes source restoration. */
        CompletionStage<Void> abort() {
            return checkUnsettled()
                    .thenCompose(ignored -> abortRecord())
                    .thenCompose(ignored -> restoreSource())
                    .thenCompose(ignored -> clearRecord());
        }

        /**
         * Resumes the source whose {@code Preserve} fence won (spec 28 §4.4). The fence already
         * decided the owner, so removing the record follows and cannot stop the source.
         */
        CompletionStage<Void> resumePreserved() {
            return resumeSource(this::clearRecord);
        }

        CompletionStage<Void> resumeRejected() {
            return resumeSource(() -> abortRecord().thenCompose(ignored -> clearRecord()));
        }

        private CompletionStage<Void> resumeSource(
                java.util.function.Supplier<CompletionStage<Void>> cleanup) {
            return checkUnsettled()
                    .thenCompose(ignored -> restoreSource())
                    .thenCompose(
                            ignored ->
                                    ZLinkRelocationHandOff.removeRecordAfterResume(
                                            metrics.telemetryHost(), owned.actorId(), cleanup));
        }

        private CompletionStage<Void> checkUnsettled() {
            return stateLane.runNowOrQueue(
                    () -> {
                        if (terminal || committed) {
                            throw new IllegalStateException(
                                    "Actor relocation source is already settled");
                        }
                        return null;
                    });
        }

        private ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary() {
            return new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                    ZLinkAuthorityKeyCodec.actor(owned.actorId()),
                    owned.snapshot().objectGeneration(),
                    owned.snapshot().authorityOwnerGeneration());
        }

        private CompletionStage<Void> abortRecord() {
            return coordinator.abortSourceProgress(
                    primary(),
                    stageRequest.fence().aggregateId(),
                    owned.snapshot().ownerId(),
                    owned.snapshot().ownerLeaseGeneration(),
                    () -> false);
        }

        private CompletionStage<Void> clearRecord() {
            return coordinator.clearStandaloneSourceProgress(
                    primary(),
                    relocationId,
                    owned.snapshot().ownerId(),
                    owned.snapshot().ownerLeaseGeneration(),
                    () -> false);
        }

        /** Returns the sealed work to the source, then sends command 44 (Location Runtime §9.4). */
        private CompletionStage<Void> restoreSource() {
            return actors.abortRelocationMessageFollowAsync(sourceRoute())
                    .thenCompose(ignored -> stateLane.runNowOrQueue(() -> relocationCommit))
                    .thenCompose(
                            retained ->
                                    retained == null
                                            ? actors.abortActorRelocationAsync(
                                                    owned.actorId(), seal)
                                            : retained.handle(
                                                            (commit, failure) ->
                                                                    failure == null
                                                                            ? commit.abort()
                                                                            : actors
                                                                                    .abortActorRelocationAsync(
                                                                                            owned
                                                                                                    .actorId(),
                                                                                            seal))
                                                    .thenCompose(stage -> stage))
                    .thenCompose(
                            restored -> {
                                if (!restored) {
                                    throw new IllegalStateException(
                                            "Actor relocation source queue was lost");
                                }
                                relocationReplies.resumeActorTimersAfterRelocationAbort(
                                        owned.actorId());
                                return abortSessionRoute(
                                        relocationReplies.telemetryHost(),
                                        sessionSealer,
                                        sealedSessionRoute);
                            })
                    .thenCompose(
                            ignored ->
                                    stateLane.runNowOrQueue(
                                            () -> {
                                                terminal = true;
                                                return null;
                                            }));
        }

        private void finish() {
            inStateLane(
                    () -> {
                        if (!terminal) {
                            terminal = true;
                        }
                        return null;
                    });
        }

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }
    }

    private record Admission(
            Owned owned,
            ZLinkMeshNodeDescriptor target,
            Optional<ZLinkSpotRetireControl.SessionRouteFence> sessionRoute) {
        private Admission {
            sessionRoute = Objects.requireNonNull(sessionRoute, "sessionRoute");
        }
    }

    private record SealedSessionRoute(
            ZLinkSpotRetireControl.SessionRouteFence route,
            ZLinkServiceM6BWireCodec.SessionRelocationSeal seal) {
        private SealedSessionRoute {
            Objects.requireNonNull(route, "route");
            Objects.requireNonNull(seal, "seal");
        }
    }

    private record Owned(
            String authorityKey,
            String actorId,
            String stableType,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkActorAuthorityPayloadCodec.ActorAuthority authority,
            boolean snapshotPolicy) {
        boolean isUserSpotMember() {
            return authority.currentSpotKind() == 2;
        }
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank() || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(name + " is invalid");
        }
        return value;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static <T> CompletionStage<T> cancelled() {
        return failed(new CancellationException());
    }

    private static <T> CompletionStage<T> failed(Throwable failure) {
        return CompletableFuture.failedFuture(failure);
    }

    private static long targetOwnerGeneration(Map<String, Long> generations, String authorityKey) {
        Long generation = generations.get(authorityKey);
        if (generation == null || generation <= 0) {
            throw new IllegalArgumentException(
                    "committed owner generation is absent: " + authorityKey);
        }
        return generation;
    }
}
