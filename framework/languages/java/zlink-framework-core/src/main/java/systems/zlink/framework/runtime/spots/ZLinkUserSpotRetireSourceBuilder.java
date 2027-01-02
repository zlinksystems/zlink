package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.spots.SpotActivationBase.unwrapCompletion;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableActorFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableSpotFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocationPolicy;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.relocation.ZLinkPendingRelocationBoundaries;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec.StreamPayload;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.stream.Stream;

/**
 * Builds the reversible source half of one User Spot Retire transaction from live runtime objects
 * and exact Location authority snapshots.
 */
final class ZLinkUserSpotRetireSourceBuilder {
    private static final java.util.logging.Logger LOGGER =
            java.util.logging.Logger.getLogger(ZLinkUserSpotRetireSourceBuilder.class.getName());
    private static final int MAX_DESCRIPTORS = 65_536;
    private final String meshName;
    private final RoutingId localNodeRid;
    private final long localNodeGeneration;
    private final ZLinkLocationRepository locations;
    private final ZLinkStoreLocationResolvers locationResolvers;
    private final ZLinkAggregateRelocationCoordinator coordinator;
    private final ZLinkSpotLifecycle spots;
    private final ZLinkSpotRuntime relocationReplies;
    private final ZLinkSessionRelocationPeerClient sessionSealer;
    private final Duration sessionRelocationSealTimeout;
    private final ZLinkActorSessionCoordinator actors;
    private final ZLinkRelocationAdapterRegistry adapters;
    private final Map<String, RelocatableSpotFactory<?>> spotFactories;
    private final Map<String, RelocatableActorFactory<?>> actorFactories;
    private final ZLinkServiceAuthorityPayloadCodec spotAuthorities =
            new ZLinkServiceAuthorityPayloadCodec();
    private final UnresolvedPreparations unresolved = new UnresolvedPreparations();
    private final ZLinkPendingRelocationBoundaries pendingBoundaries =
            new ZLinkPendingRelocationBoundaries();

    CompletionStage<Void> cancelPendingBoundaries() {
        return pendingBoundaries.cancelPending();
    }

    boolean cancelledByDirectClose() {
        return pendingBoundaries.cancelledByDirectClose();
    }

    boolean hasPendingBoundary() {
        return pendingBoundaries.hasPendingReservation();
    }

    ZLinkUserSpotRetireSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotLifecycle spots,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableSpotFactory<?>> spotFactories,
            Map<String, RelocatableActorFactory<?>> actorFactories) {
        this(
                meshName,
                localNodeRid,
                localNodeGeneration,
                locations,
                locationResolvers,
                coordinator,
                spots,
                actors,
                adapters,
                spotFactories,
                actorFactories,
                null);
    }

    ZLinkUserSpotRetireSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotLifecycle spots,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableSpotFactory<?>> spotFactories,
            Map<String, RelocatableActorFactory<?>> actorFactories,
            ZLinkSpotRuntime relocationReplies) {
        this(
                meshName,
                localNodeRid,
                localNodeGeneration,
                locations,
                locationResolvers,
                coordinator,
                spots,
                actors,
                adapters,
                spotFactories,
                actorFactories,
                relocationReplies,
                null,
                Duration.ofSeconds(3));
    }

    ZLinkUserSpotRetireSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotLifecycle spots,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableSpotFactory<?>> spotFactories,
            Map<String, RelocatableActorFactory<?>> actorFactories,
            ZLinkSpotRuntime relocationReplies,
            ZLinkSessionRelocationPeerClient sessionSealer) {
        this(
                meshName,
                localNodeRid,
                localNodeGeneration,
                locations,
                locationResolvers,
                coordinator,
                spots,
                actors,
                adapters,
                spotFactories,
                actorFactories,
                relocationReplies,
                sessionSealer,
                Duration.ofSeconds(3));
    }

    ZLinkUserSpotRetireSourceBuilder(
            String meshName,
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkSpotLifecycle spots,
            ZLinkActorSessionCoordinator actors,
            ZLinkRelocationAdapterRegistry adapters,
            Map<String, RelocatableSpotFactory<?>> spotFactories,
            Map<String, RelocatableActorFactory<?>> actorFactories,
            ZLinkSpotRuntime relocationReplies,
            ZLinkSessionRelocationPeerClient sessionSealer,
            Duration sessionRelocationSealTimeout) {
        if (meshName == null || meshName.isBlank()) {
            throw new IllegalArgumentException("meshName is required");
        }
        if (localNodeGeneration == 0) {
            throw new IllegalArgumentException("local node generation must be positive");
        }
        this.meshName = meshName;
        this.localNodeRid = Objects.requireNonNull(localNodeRid, "localNodeRid");
        this.localNodeGeneration = localNodeGeneration;
        this.locations = Objects.requireNonNull(locations, "locations");
        this.locationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.spots = Objects.requireNonNull(spots, "spots");
        this.relocationReplies = relocationReplies;
        this.sessionSealer = sessionSealer;
        if (sessionRelocationSealTimeout == null
                || sessionRelocationSealTimeout.isZero()
                || sessionRelocationSealTimeout.isNegative()) {
            throw new IllegalArgumentException("session relocation seal timeout must be positive");
        }
        this.sessionRelocationSealTimeout = sessionRelocationSealTimeout;
        this.actors = Objects.requireNonNull(actors, "actors");
        this.adapters = Objects.requireNonNull(adapters, "adapters");
        this.spotFactories = Map.copyOf(Objects.requireNonNull(spotFactories, "spotFactories"));
        this.actorFactories = Map.copyOf(Objects.requireNonNull(actorFactories, "actorFactories"));
    }

    CompletionStage<PreparedSource> prepare(
            String spotId,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation,
            CompletionStage<?> cancellationSignal) {
        var activation = spots.spotActivationFor(spotId);
        if (activation == null) {
            return failed(new IllegalStateException("Spot is not active locally: " + spotId));
        }
        var spot = activation.spot();
        var factory =
                spotFactories.values().stream()
                        .filter(value -> value.spotType().equals(spot.getClass()))
                        .findFirst()
                        .orElseThrow();
        return prepare(
                        new ZLinkSpotRelocationUnit(
                                spotId,
                                meshName,
                                ZLinkPlacementObjectKind.USER_SPOT,
                                factory.stableType(),
                                factory.spotType(),
                                factory.relocationPolicy(),
                                activation),
                        targetPolicy,
                        cancellation,
                        cancellationSignal)
                .thenApply(Optional::orElseThrow);
    }

    CompletionStage<Optional<PreparedSource>> prepare(
            ZLinkSpotRelocationUnit unit,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation,
            CompletionStage<?> cancellationSignal) {
        return reconcileUnresolvedPreparations()
                .thenCompose(
                        ignored ->
                                settleCloseRace(
                                        unit,
                                        cancellation,
                                        () ->
                                                admit(unit, targetPolicy, cancellation)
                                                        .thenCompose(
                                                                admission ->
                                                                        sealAndCapture(
                                                                                unit,
                                                                                admission,
                                                                                cancellation,
                                                                                cancellationSignal))))
                .thenApply(outer -> outer.flatMap(Function.identity()));
    }

    CompletionStage<Void> preflight(
            ZLinkSpotRelocationUnit unit,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation) {
        return reconcileUnresolvedPreparations()
                .thenCompose(
                        ignored ->
                                settleCloseRace(
                                        unit,
                                        cancellation,
                                        () -> admit(unit, targetPolicy, cancellation)))
                .thenApply(ignored -> null);
    }

    private <T> CompletionStage<Optional<T>> settleCloseRace(
            ZLinkSpotRelocationUnit unit,
            ZLinkStoreCancellation cancellation,
            CompletionStage<T> operation) {
        return settleCloseRace(unit, cancellation, () -> operation);
    }

    private <T> CompletionStage<Optional<T>> settleCloseRace(
            ZLinkSpotRelocationUnit unit,
            ZLinkStoreCancellation cancellation,
            Supplier<CompletionStage<T>> operation) {
        return ZLinkRelocationClosingRace.settle(
                () -> unit.activation().resolveClosingDecision(),
                () -> locations.read(ZLinkAuthorityKeyCodec.spot(unit.id()), cancellation),
                current ->
                        ZLinkRelocationClosingRace.isClosingOrMissingForRelocation(
                                unit.kind(),
                                unit.id(),
                                unit.generation(),
                                unit.mesh(),
                                localNodeRid,
                                localNodeGeneration,
                                unit.kind() == ZLinkPlacementObjectKind.INSTANCE_SPOT
                                        || unit.activation().hasCommittedClose()
                                        || spots.spotActivationFor(unit.id()) == null,
                                unit.source()::matchesAuthorityFence,
                                current),
                () ->
                        cancellation.isCancellationRequested()
                                || pendingBoundaries.cancelledByDirectClose(),
                operation);
    }

    private CompletionStage<Admission> admit(
            ZLinkSpotRelocationUnit unit,
            ZLinkRelocationTargetPolicy targetPolicy,
            ZLinkStoreCancellation cancellation) {
        var barrier = unit.source().relocationBarrier(actors);
        List<String> shellActorTypes =
                unit.kind() == ZLinkPlacementObjectKind.USER_SPOT
                                && !barrier.relocatesActorMembers()
                        ? actors.actorIdsInSpot(unit.id()).stream().map(actors::actorType).toList()
                        : List.of();
        return readInventory(unit, barrier.participantActorIds(), cancellation)
                .thenCompose(
                        inventory ->
                                listDescriptors(cancellation)
                                        .thenApply(
                                                descriptors -> {
                                                    var ids = barrier.participantActorIds();
                                                    var current = inventory.forMembers(ids);
                                                    validateLiveInventory(
                                                            unit.activation().spotSurface, current);
                                                    var target =
                                                            selectTarget(
                                                                    current,
                                                                    descriptors,
                                                                    targetPolicy,
                                                                    shellActorTypes);
                                                    return new Admission(current, target, barrier);
                                                }));
    }

    int unresolvedPreparationCount() {
        return unresolved.count();
    }

    CompletionStage<Void> reconcileUnresolvedPreparations() {
        return unresolved.reconcile(this::restorePreparations);
    }

    private CompletionStage<Void> restorePreparations(List<UnresolvedPreparation> pending) {
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (UnresolvedPreparation context : pending) {
            chain =
                    chain.thenCompose(
                            ignored -> {
                                //  §8.1: restore the source before command 44 abort.
                                return context.barrier()
                                        .reconcileAbort(context.seal())
                                        .thenCompose(
                                                aborted ->
                                                        aborted
                                                                ? abortSessionRoutes(
                                                                                context.barrier()
                                                                                        .telemetryHost(),
                                                                                sessionSealer,
                                                                                context
                                                                                        .sealedSessionRoutes())
                                                                        .thenApply(sent -> true)
                                                                : CompletableFuture.completedFuture(
                                                                        false))
                                        .thenCompose(
                                                aborted -> {
                                                    if (!aborted) {
                                                        throw new IllegalStateException(
                                                                "source relocation barrier was lost"
                                                                        + " during Session abort"
                                                                        + " recovery");
                                                    }
                                                    if (relocationReplies != null) {
                                                        context.seal()
                                                                .participantActorIds()
                                                                .forEach(
                                                                        relocationReplies
                                                                                ::resumeActorTimersAfterRelocationAbort);
                                                    }
                                                    unresolved.remove(context);
                                                    return removePreparationRecord(
                                                            context.barrier(),
                                                            context.objectId(),
                                                            context.primary(),
                                                            context.fence(),
                                                            context.source());
                                                });
                            });
        }
        return chain;
    }

    private CompletionStage<Optional<PreparedSource>> sealAndCapture(
            ZLinkSpotRelocationUnit unit,
            Admission admission,
            ZLinkStoreCancellation cancellation,
            CompletionStage<?> cancellationSignal) {
        Object spot = unit.activation().spotSurface;
        var metrics =
                new ZLinkRelocationMetricOperation(
                        meshName,
                        admission.inventory().unit().kind(),
                        isSnapshot(admission.inventory().spot().policy()),
                        relocationReplies == null ? null : relocationReplies.relocationFlow());
        ZLinkUserSpotRelocationBarrier barrier = admission.barrier();
        CompletionStage<Boolean> closingCommitted =
                unit.activation().closingCommitted().thenApply(ignored -> true);
        return ZLinkRelocationClosingRace.raceWithClosing(
                        closingCommitted,
                        () ->
                                barrier.sealForRelocation(
                                        preview -> {
                                            var ids = preview.participantActorIds();
                                            return admission.inventory().includes(ids)
                                                    && !cancellation.isCancellationRequested();
                                        },
                                        () ->
                                                cancellation.isCancellationRequested()
                                                        || unit.activation()
                                                                .closingCommitted()
                                                                .isDone(),
                                        cancellationSignal,
                                        pendingBoundaries))
                .thenCompose(
                        raced -> {
                            if (raced.isEmpty()) {
                                return CompletableFuture.completedFuture(
                                        Optional.<PreparedSource>empty());
                            }
                            var sealedResult = raced.orElseThrow();
                            if (sealedResult.isEmpty()) {
                                if (unit.activation().closingCommitted().isDone()) {
                                    return CompletableFuture.completedFuture(
                                            Optional.<PreparedSource>empty());
                                }
                                //  A deadline that elapses while draining toward the seal
                                //  is a Blocked outcome, not a store failure. Diagnostics
                                //  only; nothing here reaches the wire.
                                boolean deadline = cancellation.isCancellationRequested();
                                boolean closing =
                                        !deadline
                                                && (pendingBoundaries.cancelledByDirectClose()
                                                        || (relocationReplies != null
                                                                && relocationReplies.isClosing()));
                                if (!deadline && !closing) {
                                    return failed(
                                            new IllegalStateException(
                                                    "User Spot relocation seal was unavailable"));
                                }
                                return failed(
                                        new ZLinkUserSpotRetireRuntime.RelocationBlockedException(
                                                deadline
                                                        ? systems.zlink.framework.runtime.host
                                                                .ZLinkFrameworkRelocationReason
                                                                .DEADLINE_EXCEEDED
                                                        : systems.zlink.framework.runtime.host
                                                                .ZLinkFrameworkRelocationReason
                                                                .SHUTDOWN_REQUESTED,
                                                deadline
                                                        ? "User Spot drain and seal deadline"
                                                                + " elapsed before Capture"
                                                        : "Host is shutting down before User Spot"
                                                                + " queue seal"));
                            }
                            return captureSealed(
                                            spot,
                                            admission,
                                            cancellation,
                                            barrier,
                                            sealedResult.orElseThrow(),
                                            metrics)
                                    .thenApply(Optional::of);
                        })
                .whenComplete(
                        (prepared, failure) -> {
                            if (failure != null) metrics.complete(null, false);
                        });
    }

    private CompletionStage<PreparedSource> captureSealed(
            Object spot,
            Admission admission,
            ZLinkStoreCancellation cancellation,
            ZLinkUserSpotRelocationBarrier barrier,
            ZLinkUserSpotRelocationBarrier.Seal seal,
            ZLinkRelocationMetricOperation metrics) {
        UUID aggregateId = UUID.randomUUID();
        var sourceInventory = admission.inventory().forMembers(seal.participantActorIds());
        var fence = ZLinkAggregateFence.markerlessRelocation(aggregateId);
        var target = admission.target();
        var phaseParticipants =
                Stream.concat(Stream.of(sourceInventory.spot()), sourceInventory.actors().stream())
                        .map(
                                owned ->
                                        new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                                                owned.key(),
                                                owned.snapshot().objectGeneration(),
                                                owned.snapshot().authorityOwnerGeneration(),
                                                owned.snapshot().storeVersion()))
                        .toList();
        metrics.sealed(System.nanoTime());
        AtomicReference<List<SealedSessionRoute>> sealedSessions = new AtomicReference<>(List.of());
        return coordinator
                .prepareSource(
                        phaseParticipants,
                        sourceInventory.spot().key(),
                        fence,
                        target.applicationVersion(),
                        ZLinkAuthoritySnapshot::payload,
                        cancellation)
                .thenCompose(
                        ignored ->
                                barrier.runCapture(
                                        seal,
                                        () ->
                                                capture(
                                                        spot,
                                                        sourceInventory,
                                                        seal,
                                                        admission.target(),
                                                        cancellation)))
                .thenCompose(
                        captured -> {
                            return sealSessionRoutes(
                                            captured,
                                            aggregateId,
                                            sealedSessions,
                                            admission.target())
                                    .thenCompose(
                                            sealedResult -> {
                                                Captured exact =
                                                        captured.withSessionRoutes(
                                                                sealedResult.stream()
                                                                        .map(
                                                                                SealedSessionRoute
                                                                                        ::route)
                                                                        .toList());
                                                List<ZLinkSpotRetireControl.ParticipantFence>
                                                        inventory = participantFences(exact);
                                                var bindings =
                                                        new ArrayList<
                                                                ServiceWireV1
                                                                        .RelocationSessionBinding>();
                                                for (int index = 0;
                                                        index < inventory.size();
                                                        index++) {
                                                    var participant = inventory.get(index);
                                                    for (var route : exact.sessionRoutes()) {
                                                        if (participant.objectKind()
                                                                        == ZLinkPlacementObjectKind
                                                                                .ACTOR
                                                                                .value()
                                                                && participant
                                                                        .objectId()
                                                                        .equals(route.actorId()))
                                                            bindings.add(route.binding(index + 1L));
                                                    }
                                                }
                                                var root =
                                                        ZLinkCanonicalUserSpotRelocationEnvelope
                                                                .encodePayload(
                                                                        exact.staging(),
                                                                        aggregateId,
                                                                        exact.inventory()
                                                                                .spot()
                                                                                .snapshot()
                                                                                .authorityOwnerGeneration(),
                                                                        target.applicationVersion(),
                                                                        inventory,
                                                                        bindings);
                                                //  The aggregate payload lives only in source
                                                //  memory and travels directly with the stage
                                                //  request (spec 28 §4.2).
                                                if (cancellation.isCancellationRequested()) {
                                                    return cancelled();
                                                }
                                                return CompletableFuture.completedFuture(
                                                        new PreparedSource(
                                                                metrics,
                                                                coordinator,
                                                                locationResolvers,
                                                                barrier,
                                                                seal,
                                                                exact,
                                                                spots,
                                                                actors,
                                                                relocationReplies,
                                                                sessionSealer,
                                                                sealedResult,
                                                                unresolved,
                                                                stageRequest(
                                                                        exact,
                                                                        fence,
                                                                        root,
                                                                        admission.target())));
                                            });
                        })
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrapCompletion(failure);
                            var primary = phaseParticipants.getFirst();
                            var source = sourceInventory.spot().snapshot();
                            return barrier.abortAsync(seal)
                                    .thenAccept(
                                            aborted -> {
                                                if (!aborted) {
                                                    throw new IllegalStateException(
                                                            "source relocation barrier was lost"
                                                                    + " during abort");
                                                }
                                            })
                                    .exceptionallyCompose(
                                            releaseFailure -> {
                                                cause.addSuppressed(
                                                        unwrapCompletion(releaseFailure));
                                                rememberUnresolved(
                                                        unresolved,
                                                        new UnresolvedPreparation(
                                                                barrier,
                                                                seal,
                                                                sealedSessions.get(),
                                                                sourceInventory.spot().id(),
                                                                primary,
                                                                fence,
                                                                source));
                                                return failed(new SourceReleaseFailure(cause));
                                            })
                                    .thenCompose(
                                            ignored -> {
                                                if (relocationReplies != null) {
                                                    sourceInventory
                                                            .actorIds()
                                                            .forEach(
                                                                    relocationReplies
                                                                            ::resumeActorTimersAfterRelocationAbort);
                                                }
                                                return abortSessionRoutes(
                                                                barrier.telemetryHost(),
                                                                sessionSealer,
                                                                sealedSessions.get())
                                                        .thenCompose(
                                                                sent ->
                                                                        removePreparationRecord(
                                                                                barrier,
                                                                                sourceInventory
                                                                                        .spot()
                                                                                        .id(),
                                                                                primary,
                                                                                fence,
                                                                                source))
                                                        .exceptionallyCompose(
                                                                cleanupFailure -> {
                                                                    cause.addSuppressed(
                                                                            unwrapCompletion(
                                                                                    cleanupFailure));
                                                                    return failed(
                                                                            new SourceReleaseFailure(
                                                                                    cause));
                                                                });
                                            })
                                    .thenCompose(ignored -> failed(cause));
                        });
    }

    private CompletionStage<Captured> capture(
            Object spot,
            Inventory inventory,
            ZLinkUserSpotRelocationBarrier.Seal seal,
            ZLinkMeshNodeDescriptor target,
            ZLinkStoreCancellation cancellation) {
        ZLinkRelocationCancellation relocationCancellation = cancellation::isCancellationRequested;
        CompletionStage<byte[]> spotState =
                captureState(
                        inventory.spot().stableType(),
                        inventory.spot().policy(),
                        () ->
                                adapters.captureSpot(
                                        inventory.spot().stableType(),
                                        spot,
                                        relocationCancellation));
        return spotState.thenCompose(
                state -> {
                    List<ZLinkUserSpotAggregateStagingOwner.ActorParticipant> participants =
                            new ArrayList<>();
                    CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
                    for (Owned actor : inventory.actors()) {
                        chain =
                                chain.thenCompose(
                                        ignored -> {
                                            ZLinkActor live =
                                                    actors.localActor(actor.id())
                                                            .orElseThrow(
                                                                    () ->
                                                                            new IllegalStateException(
                                                                                    "Actor"
                                                                                            + " disappeared"
                                                                                            + " during"
                                                                                            + " Capture:"
                                                                                            + " "
                                                                                            + actor
                                                                                                    .id()));
                                            return captureState(
                                                            actor.stableType(),
                                                            actor.policy(),
                                                            () ->
                                                                    adapters.captureActor(
                                                                            actor.stableType(),
                                                                            live,
                                                                            relocationCancellation))
                                                    .thenAccept(
                                                            actorState ->
                                                                    participants.add(
                                                                            new ZLinkUserSpotAggregateStagingOwner
                                                                                    .ActorParticipant(
                                                                                    actor.id(),
                                                                                    actor
                                                                                            .stableType(),
                                                                                    actorState,
                                                                                    isSnapshot(
                                                                                            actor
                                                                                                    .policy()),
                                                                                    actors.actorRef(
                                                                                            actor
                                                                                                    .id()),
                                                                                    relocationReplies
                                                                                                    == null
                                                                                            ? ZLinkSpotTimerRelocationEnvelope
                                                                                                    .encodeCanonical(
                                                                                                            List
                                                                                                                    .of())
                                                                                            : relocationReplies
                                                                                                    .freezeActorTimerRelocationEnvelope(
                                                                                                            actor
                                                                                                                    .id()))));
                                        });
                    }
                    return chain.thenApply(
                            ignored -> {
                                long barrierStarted = System.nanoTime();
                                return new Captured(
                                        inventory,
                                        new ZLinkUserSpotAggregateStagingOwner.Request(
                                                inventory.unit().kind(),
                                                inventory.unit().spotType(),
                                                inventory.spot().stableType(),
                                                inventory.spot().id(),
                                                inventory.spot().snapshot().objectGeneration(),
                                                state,
                                                isSnapshot(inventory.spot().policy()),
                                                seal.timerEnvelope(),
                                                participants,
                                                seal.capturedRecords()),
                                        sessionRoutes(inventory, seal.capturedRecords()),
                                        barrierStarted);
                            });
                });
    }

    private List<ZLinkSpotRetireControl.SessionRouteFence> sessionRoutes(
            Inventory inventory, Map<String, List<ZLinkQueuedWireRecord>> acceptedRecords) {
        List<ZLinkSpotRetireControl.SessionRouteFence> routes = new ArrayList<>();
        for (Owned actor : inventory.actors()) {
            // Session-Actor binding §4: command 42 carries the Session owner identity stored
            // with the binding at bind; the retire does not read the descriptor again.
            actors.boundSessionRoute(actor.id())
                    .ifPresent(
                            route ->
                                    routes.add(
                                            new ZLinkSpotRetireControl.SessionRouteFence(
                                                    actor.id(),
                                                    actor.snapshot().objectGeneration(),
                                                    actor.snapshot().authorityOwnerGeneration(),
                                                    actor.snapshot().storeVersion(),
                                                    route.sessionOwnerNodeRid(),
                                                    route.sessionOwnerNodeGeneration(),
                                                    route.sessionOwnerId(),
                                                    route.sessionOwnerLeaseGeneration(),
                                                    route.sessionRid(),
                                                    route.bindingGeneration())));
        }
        for (WireRecord encoded :
                acceptedRecords.values().stream()
                        .flatMap(List::stream)
                        .map(ZLinkQueuedWireRecord::payload)
                        .toList()) {
            if (!systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec
                    .isActorRecord(encoded)) {
                continue;
            }
            var record = ZLinkActorAcceptedJournal.decode(encoded);
            if (record.sourceSessionRid() == null
                    || routes.stream()
                            .anyMatch(route -> route.actorId().equals(record.actorId()))) {
                continue;
            }
            Owned actor =
                    inventory.actors().stream()
                            .filter(value -> value.id().equals(record.actorId()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "bound Session record is outside Actor"
                                                            + " inventory: "
                                                            + record.actorId()));
            routes.add(
                    new ZLinkSpotRetireControl.SessionRouteFence(
                            actor.id(),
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
        return List.copyOf(routes);
    }

    private CompletionStage<List<SealedSessionRoute>> sealSessionRoutes(
            Captured captured,
            UUID aggregateId,
            AtomicReference<List<SealedSessionRoute>> observed,
            ZLinkMeshNodeDescriptor targetNode) {
        if (captured.sessionRoutes().isEmpty()) {
            return CompletableFuture.completedFuture(List.of());
        }
        if (sessionSealer == null) {
            return failed(
                    new ZLinkUserSpotRetireRuntime.RelocationBlockedException(
                            systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason
                                    .STATE_INCOMPATIBLE,
                            "Bound-Session User Spot relocation requires the "
                                    + "command 42/43 seal barrier"));
        }
        long barrierStarted = captured.barrierStartedNanos();
        List<SealedSessionRoute> sealedResult = new ArrayList<>();
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (ZLinkSpotRetireControl.SessionRouteFence route : captured.sessionRoutes()) {
            Owned actor =
                    captured.inventory().actors().stream()
                            .filter(candidate -> candidate.id().equals(route.actorId()))
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "bound Session route Actor is outside the"
                                                            + " inventory: "
                                                            + route.actorId()));
            chain =
                    chain.thenCompose(
                            ignored -> {
                                ZLinkServiceM6BWireCodec.SessionRelocationSeal command =
                                        sessionSeal(
                                                captured, actor, route, aggregateId, targetNode);
                                //  §8.3: a bindingAbsent participant moves without a
                                //  Session binding: no envelope binding and no command 44.
                                return sessionSealer
                                        .sealRouteUntilAck(command, sessionRelocationSealTimeout)
                                        .thenAcceptAsync(
                                                acknowledgement -> {
                                                    if (!acknowledgement.sealed()) {
                                                        return;
                                                    }
                                                    sealedResult.add(
                                                            new SealedSessionRoute(route, command));
                                                    observed.set(List.copyOf(sealedResult));
                                                },
                                                ZLinkExecutionSubmission.infrastructureExecutor());
                            });
        }
        return chain.thenCompose(
                ignored -> {
                    var confirmations =
                            sealedResult.stream()
                                    .map(
                                            installed ->
                                                    sessionSealer
                                                            .confirmSubmission(
                                                                    installed.seal(),
                                                                    sessionRelocationSealTimeout,
                                                                    barrierStarted)
                                                            .toCompletableFuture())
                                    .toArray(CompletableFuture<?>[]::new);
                    return CompletableFuture.allOf(confirmations)
                            .thenApplyAsync(
                                    done -> List.copyOf(sealedResult),
                                    ZLinkExecutionSubmission.infrastructureExecutor());
                });
    }

    private ZLinkServiceM6BWireCodec.SessionRelocationSeal sessionSeal(
            Captured captured,
            Owned actor,
            ZLinkSpotRetireControl.SessionRouteFence route,
            UUID aggregateId,
            ZLinkMeshNodeDescriptor targetNode) {
        ZLinkAuthoritySnapshot source = captured.inventory().spot().snapshot();
        return new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(
                        aggregateId.getMostSignificantBits(),
                        aggregateId.getLeastSignificantBits()),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        source.ownerId(),
                        source.ownerLeaseGeneration(),
                        localNodeRid,
                        localNodeGeneration,
                        route.sourceAuthorityStoreVersion()),
                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                                localNodeRid, route.actorId(), route.actorObjectGeneration()),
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
    }

    /**
     * Submits command 44 abort once per sealed participant after the source restore. Command 44 is
     * one-way and never retransmitted; a Session owner that does not receive it closes the binding
     * at its seal timeout (Session-Actor binding §8.1·§8.2), so a submit failure is recorded and
     * does not change the relocation result.
     */
    private static CompletionStage<Void> abortSessionRoutes(
            ZLinkTelemetryOwner.Host telemetryHost,
            ZLinkSessionRelocationPeerClient sessionSealer,
            List<SealedSessionRoute> contexts) {
        if (contexts.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (sessionSealer == null) {
            return failed(
                    new IllegalStateException("Session relocation abort sender is unavailable"));
        }
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (SealedSessionRoute context : List.copyOf(contexts)) {
            chain =
                    chain.thenCompose(
                            ignored ->
                                    abortSessionRoute(sessionSealer, context)
                                            .handle(
                                                    (aborted, failure) -> {
                                                        if (failure != null) {
                                                            ZLinkTelemetryOwner.log(
                                                                    telemetryHost,
                                                                    LOGGER,
                                                                    Level.WARNING,
                                                                    () ->
                                                                            "session-route-abort-submit-failed"
                                                                                    + " actor="
                                                                                    + context.route()
                                                                                            .actorId(),
                                                                    unwrapCompletion(failure));
                                                        }
                                                        return null;
                                                    }));
        }
        return chain;
    }

    private static CompletionStage<Void> abortSessionRoute(
            ZLinkSessionRelocationPeerClient sessionSealer, SealedSessionRoute context) {
        ZLinkServiceM6BWireCodec.SessionRelocationSeal command42 = context.seal();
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
        return sessionSealer.sendRoute(abort);
    }

    private static CompletionStage<byte[]> captureState(
            String stableType, RelocationPolicy policy, Supplier<CompletionStage<byte[]>> capture) {
        if (policy instanceof RelocationPolicy.Recreate) {
            return CompletableFuture.completedFuture(new byte[0]);
        }
        if (policy instanceof RelocationPolicy.PreserveState) {
            return Objects.requireNonNull(capture.get(), "Capture returned null")
                    .thenApply(
                            value ->
                                    Objects.requireNonNull(value, "Capture returned null state")
                                            .clone());
        }
        return failed(
                new IllegalStateException("relocation is disabled for stable type: " + stableType));
    }

    private CompletionStage<Inventory> readInventory(
            ZLinkSpotRelocationUnit unit,
            List<String> actorIds,
            ZLinkStoreCancellation cancellation) {
        Map<String, Optional<Long>> generations = new LinkedHashMap<>();
        for (String actorId : actorIds) {
            generations.put(actorId, actors.localActorRef(actorId).map(ref -> ref.generation()));
        }
        return readOwned(
                        ZLinkAuthorityKeyCodec.spot(unit.id()),
                        unit.id(),
                        unit.kind(),
                        cancellation)
                .thenCompose(
                        spot -> {
                            if (spot.snapshot().objectGeneration() != unit.generation()) {
                                return failed(
                                        new IllegalStateException(
                                                "Spot generation changed: " + unit.id()));
                            }
                            List<Owned> rows = new ArrayList<>();
                            CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
                            for (var member : generations.entrySet()) {
                                chain =
                                        chain.thenCompose(
                                                ignored -> {
                                                    var row =
                                                            readMember(
                                                                    unit.id(),
                                                                    member.getKey(),
                                                                    member.getValue(),
                                                                    cancellation);
                                                    return row.thenAccept(
                                                            actor -> actor.ifPresent(rows::add));
                                                });
                            }
                            return chain.thenApply(
                                    ignored ->
                                            new Inventory(
                                                    unit,
                                                    new Owned(
                                                            spot.key(),
                                                            spot.id(),
                                                            spot.stableType(),
                                                            spot.snapshot(),
                                                            unit.policy()),
                                                    rows.stream().map(this::withPolicy).toList()));
                        });
    }

    private CompletionStage<Optional<Owned>> readMember(
            String spotId,
            String id,
            Optional<Long> expectedGeneration,
            ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return cancelled();
        }
        String key = ZLinkAuthorityKeyCodec.actor(id);
        return locations
                .read(key, cancellation)
                .thenCompose(
                        read -> {
                            boolean departed = !actors.isActorMember(spotId, id);
                            var local = actors.localActorRef(id);
                            if (expectedGeneration.isEmpty()) {
                                if (departed
                                        && local.isEmpty()
                                        && read instanceof ZLinkAuthorityMissing) {
                                    return CompletableFuture.completedFuture(Optional.empty());
                                }
                                return failed(
                                        new IllegalStateException(
                                                "Actor generation unavailable: " + id));
                            }
                            long generation = expectedGeneration.orElseThrow();
                            if ((read instanceof ZLinkAuthoritySnapshot snapshot
                                            && snapshot.objectGeneration() != generation)
                                    || (local.isPresent()
                                            && local.orElseThrow().generation() != generation)) {
                                return failed(
                                        new IllegalStateException(
                                                "Actor generation changed: " + id));
                            }
                            if (read instanceof ZLinkAuthoritySnapshot authority
                                    && authority.actorClosing()
                                    && !memberClosed(spotId, id, generation, read)) {
                                return failed(
                                        new IllegalStateException(
                                                "Actor authority changed: " + id));
                            }
                            if (departed
                                    && local.isPresent()
                                    && actors.destroyClosingDecision(id) == null) {
                                return CompletableFuture.completedFuture(Optional.empty());
                            }
                            return ZLinkRelocationClosingRace.settle(
                                    () -> actors.destroyClosingDecision(id),
                                    () -> locations.read(key, cancellation),
                                    current -> memberClosed(spotId, id, generation, current),
                                    cancellation,
                                    () ->
                                            ownedSnapshot(
                                                    key, id, ZLinkPlacementObjectKind.ACTOR, read));
                        });
    }

    private boolean memberClosed(
            String spotId, String id, long generation, ZLinkAuthorityReadResult current) {
        return ZLinkRelocationClosingRace.isClosingOrMissing(
                ZLinkPlacementObjectKind.ACTOR,
                id,
                generation,
                meshName,
                localNodeRid,
                localNodeGeneration,
                actors.localActor(id).isEmpty(),
                snapshot -> !actors.isActorMember(spotId, id),
                current);
    }

    private CompletionStage<Owned> readOwned(
            String key,
            String id,
            ZLinkPlacementObjectKind kind,
            ZLinkStoreCancellation cancellation) {
        if (cancellation.isCancellationRequested()) {
            return cancelled();
        }
        return locations
                .read(key, cancellation)
                .thenCompose(read -> ownedSnapshot(key, id, kind, read));
    }

    private CompletionStage<Owned> ownedSnapshot(
            String key, String id, ZLinkPlacementObjectKind kind, ZLinkAuthorityReadResult read) {
        if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                || snapshot.allocation().state() != ZLinkPlacementAllocationState.ACTIVE
                || snapshot.allocation().objectKind() != kind
                || !snapshot.allocation().descriptor().meshName().equals(meshName)
                || !snapshot.allocation().descriptor().rid().equals(localNodeRid)
                || snapshot.allocation().descriptorLifecycleGeneration() != localNodeGeneration) {
            return failed(
                    new IllegalStateException(
                            "relocation authority is not Ready on the source: " + key));
        }
        var owned = new Owned(key, id, snapshot.allocation().stableType(), snapshot, null);
        return ZLinkUserSpotRetireRuntime.readHostRelocationSource(
                CompletableFuture.completedFuture(owned), Owned::snapshot);
    }

    private Owned withPolicy(Owned owned) {
        var factory = actorFactories.get(owned.stableType());
        RelocationPolicy policy = factory == null ? null : factory.relocationPolicy();
        if (policy == null || policy instanceof RelocationPolicy.Disabled) {
            throw new IllegalStateException(
                    "relocation policy is unavailable: " + owned.stableType());
        }
        return new Owned(owned.key(), owned.id(), owned.stableType(), owned.snapshot(), policy);
    }

    private void validateLiveInventory(Object spot, Inventory inventory) {
        var authority =
                spotAuthorities
                        .decode(inventory.spot().snapshot().payload())
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "User Spot authority payload is invalid"));
        var unit = inventory.unit();
        if (!inventory.spot().snapshot().steadyReady()
                || (unit.kind() == ZLinkPlacementObjectKind.INSTANCE_SPOT
                        ? authority.instance().isEmpty()
                        : authority.user().isEmpty())
                || !authority.spotId().equals(unit.id())
                || !authority.stableType().equals(inventory.spot().stableType())
                || !unit.stableType().equals(inventory.spot().stableType())
                || !authority.meshName().equals(meshName)
                || !authority.nodeRid().equals(localNodeRid)
                || authority.nodeGeneration() != localNodeGeneration
                || !unit.spotType().isInstance(spot)) {
            throw new IllegalStateException("live Spot does not match Location authority");
        }
        for (Owned actor : inventory.actors()) {
            if (!actor.snapshot().steadyReady()
                    || !actors.actorType(actor.id()).equals(actor.stableType())
                    || actors.actorRef(actor.id()).generation()
                            != actor.snapshot().objectGeneration()
                    || !actor.snapshot().ownerId().equals(inventory.spot().snapshot().ownerId())
                    || actor.snapshot().ownerLeaseGeneration()
                            != inventory.spot().snapshot().ownerLeaseGeneration()) {
                throw new IllegalStateException(
                        "live Actor does not match aggregate authority: " + actor.id());
            }
        }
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
            Inventory inventory,
            List<ZLinkMeshNodeDescriptor> descriptors,
            ZLinkRelocationTargetPolicy targetPolicy,
            List<String> shellActorTypes) {
        return ZLinkRelocationTargetSelector.select(
                descriptors,
                targetPolicy,
                this::baseEligible,
                candidate ->
                        hasCapabilities(inventory, candidate)
                                && shellActorTypes.stream()
                                        .allMatch(
                                                type -> {
                                                    var factory = actorFactories.get(type);
                                                    return factory != null
                                                            && hasCapability(
                                                                    candidate,
                                                                    ZLinkPlacementObjectKind.ACTOR,
                                                                    type,
                                                                    factory.relocationPolicy());
                                                }),
                candidate ->
                        hasCapacity(inventory, candidate)
                                && candidate.capacity().actors().hasRoomFor(shellActorTypes.size()),
                "No eligible User Spot relocation target is Ready");
    }

    private boolean baseEligible(ZLinkMeshNodeDescriptor candidate) {
        if (!candidate.meshName().equals(meshName)
                || candidate.rid().equals(localNodeRid)
                || candidate.state() != ZLinkFrameworkRuntimeState.SERVING
                || candidate.objectRole() != ZLinkMeshNodeObjectRole.SERVER) {
            return false;
        }
        return true;
    }

    private boolean hasCapabilities(Inventory inventory, ZLinkMeshNodeDescriptor candidate) {
        if (!hasCapability(candidate, inventory.spot())) {
            return false;
        }
        for (Owned actor : inventory.actors()) {
            if (!hasCapability(candidate, actor)) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasCapacity(Inventory inventory, ZLinkMeshNodeDescriptor candidate) {
        return candidate.capacity().spots().hasRoomFor(1)
                && candidate.capacity().actors().hasRoomFor(inventory.actors().size())
                && hasTypeCapacity(
                        candidate, inventory.unit().kind(), inventory.spot().stableType(), 1)
                && candidate.activationConcurrency().hasRoom();
    }

    private static boolean hasCapability(ZLinkMeshNodeDescriptor target, Owned participant) {
        return hasCapability(
                target,
                participant.snapshot().allocation().objectKind(),
                participant.stableType(),
                participant.policy());
    }

    private static boolean hasCapability(
            ZLinkMeshNodeDescriptor target,
            ZLinkPlacementObjectKind kind,
            String stableType,
            RelocationPolicy relocationPolicy) {
        ZLinkObjectMaintenancePolicyKind policy = policyKind(relocationPolicy);
        return target.objectCapabilities().stream()
                .anyMatch(
                        capability ->
                                capability.objectKind() == kind
                                        && capability.stableType().equals(stableType)
                                        && capability.policy() == policy
                                        && capability.hasSnapshotAdapter()
                                                == isSnapshot(relocationPolicy));
    }

    private static boolean hasTypeCapacity(
            ZLinkMeshNodeDescriptor target,
            ZLinkPlacementObjectKind kind,
            String stableType,
            int required) {
        return target.capacity().spotTypes().stream()
                .filter(type -> type.objectKind() == kind && type.stableType().equals(stableType))
                .findFirst()
                .map(type -> type.usage().hasRoomFor(required))
                .orElse(true);
    }

    private static ZLinkObjectMaintenancePolicyKind policyKind(RelocationPolicy policy) {
        if (policy instanceof RelocationPolicy.PreserveState) {
            return ZLinkObjectMaintenancePolicyKind.SNAPSHOT;
        }
        if (policy instanceof RelocationPolicy.Recreate) {
            return ZLinkObjectMaintenancePolicyKind.RECREATE;
        }
        return ZLinkObjectMaintenancePolicyKind.DISABLED;
    }

    private static boolean isSnapshot(RelocationPolicy policy) {
        return policy instanceof RelocationPolicy.PreserveState;
    }

    private static List<ZLinkSpotRetireControl.ParticipantFence> participantFences(
            Captured captured) {
        return Stream.concat(
                        Stream.of(captured.inventory().spot()),
                        captured.inventory().actors().stream())
                .map(
                        owned ->
                                new ZLinkSpotRetireControl.ParticipantFence(
                                        owned.key(),
                                        owned.snapshot().allocation().objectKind().value(),
                                        owned.id(),
                                        owned.stableType(),
                                        isSnapshot(owned.policy()),
                                        owned.snapshot().objectGeneration(),
                                        owned.snapshot().authorityOwnerGeneration()))
                .sorted(
                        (left, right) ->
                                Arrays.compareUnsigned(
                                        left.authorityKey().getBytes(StandardCharsets.UTF_8),
                                        right.authorityKey().getBytes(StandardCharsets.UTF_8)))
                .toList();
    }

    private ZLinkSpotRetireControl.StageRequest stageRequest(
            Captured captured,
            ZLinkAggregateFence fence,
            StreamPayload relocationPayload,
            ZLinkMeshNodeDescriptor target) {
        ZLinkAuthoritySnapshot source = captured.inventory().spot().snapshot();
        var inventory = participantFences(captured);
        return new ZLinkSpotRetireControl.StageRequest(
                new ZLinkSpotRetireControl.Fence(fence.aggregateId(), fence.aggregateGeneration()),
                localNodeRid,
                localNodeGeneration,
                source.ownerId(),
                source.ownerLeaseGeneration(),
                target.rid(),
                target.lifecycleGeneration(),
                target.ownerId(),
                target.leaseGeneration(),
                meshName,
                captured.inventory().spot().id(),
                captured.inventory().spot().stableType(),
                captured.inventory().unit().kind() == ZLinkPlacementObjectKind.INSTANCE_SPOT,
                captured.staging().restoreSpotSnapshot(),
                relocationPayload,
                participantFences(captured),
                captured.sessionRoutes());
    }

    static final class PreparedSource {
        final ZLinkRelocationMetricOperation metrics;
        private final ZLinkAggregateRelocationCoordinator coordinator;
        private final ZLinkStoreLocationResolvers locationResolvers;
        private final ZLinkUserSpotRelocationBarrier barrier;
        private final ZLinkUserSpotRelocationBarrier.Seal seal;
        private final Captured captured;
        private final ZLinkSpotLifecycle spots;
        private final ZLinkActorSessionCoordinator actors;
        private final ZLinkSpotRuntime relocationReplies;
        private final ZLinkSessionRelocationPeerClient sessionSealer;
        private final List<SealedSessionRoute> sealedSessionRoutes;
        private final UnresolvedPreparations unresolved;
        private final ZLinkSpotRetireControl.StageRequest stageRequest;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private ZLinkUserSpotRelocationBarrier.RelocationCommit relocationCommit;
        private CompletableFuture<ZLinkUserSpotRelocationBarrier.RelocationCommit>
                relocationCommitClaim;
        private ZLinkSpotRelocationReplyRoutes.TargetFence capturedReplyFence;
        private boolean sourceCommitted;
        private boolean terminal;

        private record RetainClaim(
                ZLinkUserSpotRelocationBarrier.RelocationCommit retained,
                CompletableFuture<ZLinkUserSpotRelocationBarrier.RelocationCommit> completion,
                boolean owner) {}

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }

        private PreparedSource(
                ZLinkRelocationMetricOperation metrics,
                ZLinkAggregateRelocationCoordinator coordinator,
                ZLinkStoreLocationResolvers locationResolvers,
                ZLinkUserSpotRelocationBarrier barrier,
                ZLinkUserSpotRelocationBarrier.Seal seal,
                Captured captured,
                ZLinkSpotLifecycle spots,
                ZLinkActorSessionCoordinator actors,
                ZLinkSpotRuntime relocationReplies,
                ZLinkSessionRelocationPeerClient sessionSealer,
                List<SealedSessionRoute> sealedSessionRoutes,
                UnresolvedPreparations unresolved,
                ZLinkSpotRetireControl.StageRequest stageRequest) {
            this.metrics = metrics;
            this.coordinator = coordinator;
            this.locationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
            this.barrier = barrier;
            this.seal = seal;
            this.captured = captured;
            this.spots = Objects.requireNonNull(spots, "spots");
            this.actors = Objects.requireNonNull(actors, "actors");
            this.relocationReplies = relocationReplies;
            this.sessionSealer = sessionSealer;
            this.sealedSessionRoutes = List.copyOf(sealedSessionRoutes);
            this.unresolved = Objects.requireNonNull(unresolved, "unresolved");
            this.stageRequest = stageRequest;
        }

        ZLinkSpotRetireControl.StageRequest stageRequest() {
            return stageRequest;
        }

        ZLinkUserSpotAggregateStagingOwner.Request stagingRequest() {
            return captured.staging();
        }

        CompletionStage<Void> relayCapturedIngress(
                ZLinkRelocationTransitionClient client, Duration timeout) {
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(timeout, "timeout");
            RetainClaim claim;
            try {
                claim =
                        inStateLane(
                                () -> {
                                    if (terminal || sourceCommitted) {
                                        throw new IllegalStateException(
                                                "source relocation relay boundary is terminal");
                                    }
                                    if (relocationCommit != null) {
                                        return new RetainClaim(relocationCommit, null, false);
                                    }
                                    if (relocationCommitClaim != null) {
                                        return new RetainClaim(null, relocationCommitClaim, false);
                                    }
                                    var completion =
                                            new CompletableFuture<
                                                    ZLinkUserSpotRelocationBarrier
                                                            .RelocationCommit>();
                                    relocationCommitClaim = completion;
                                    return new RetainClaim(null, completion, true);
                                });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
            if (claim.retained() == null && !claim.owner()) {
                return claim.completion()
                        .thenCompose(ignored -> relayCapturedIngress(client, timeout));
            }
            if (claim.owner()) {
                return barrier.retainCommit(seal)
                        .thenCompose(
                                retained -> {
                                    var established =
                                            retained.orElseThrow(
                                                    () ->
                                                            new IllegalStateException(
                                                                    "source relocation barrier was"
                                                                            + " lost"));
                                    return stateLane
                                            .runAsync(
                                                    () -> {
                                                        relocationCommit = established;
                                                        return established;
                                                    })
                                            .thenCompose(
                                                    published -> {
                                                        installExpectedRelocationForwards();
                                                        claim.completion()
                                                                .completeAsync(
                                                                        () -> published,
                                                                        ZLinkExecutionSubmission
                                                                                .infrastructureExecutor());
                                                        return relayRetained(
                                                                client, timeout, published);
                                                    });
                                })
                        .handle(
                                (ignored, failure) ->
                                        failure == null
                                                ? CompletableFuture.<Void>completedFuture(null)
                                                : stateLane
                                                        .runAsync(
                                                                () -> {
                                                                    if (relocationCommitClaim
                                                                            == claim.completion()) {
                                                                        relocationCommitClaim =
                                                                                null;
                                                                    }
                                                                })
                                                        .thenCompose(
                                                                cleaned -> {
                                                                    claim.completion()
                                                                            .completeExceptionally(
                                                                                    failure);
                                                                    return CompletableFuture
                                                                            .<Void>failedFuture(
                                                                                    failure);
                                                                }))
                        .thenCompose(result -> result);
            }
            return relayRetained(client, timeout, claim.retained());
        }

        private CompletionStage<Void> relayRetained(
                ZLinkRelocationTransitionClient client,
                Duration timeout,
                ZLinkUserSpotRelocationBarrier.RelocationCommit retained) {
            return retained.capture()
                    .thenCompose(
                            cut -> {
                                Map<String, List<ZLinkQueuedWireRecord>> relayed =
                                        cut.committed().heldIngress();
                                Map<String, List<ZLinkQueuedWireRecord>> requests =
                                        new LinkedHashMap<>(captured.staging().acceptedJournal());
                                relayed.forEach(
                                        (lane, records) ->
                                                requests.merge(
                                                        lane,
                                                        records,
                                                        (saved, held) ->
                                                                Stream.concat(
                                                                                saved.stream(),
                                                                                held.stream())
                                                                        .toList()));
                                var target =
                                        new ZLinkSpotRelocationReplyRoutes.TargetFence(
                                                stageRequest.targetNodeRid(),
                                                stageRequest.targetNodeGeneration(),
                                                stageRequest.fence().aggregateGeneration());
                                CompletionStage<Void> chain =
                                        bindCommittedReplies(requests, target)
                                                .thenCompose(
                                                        ignored -> recordBoundReplyFence(target));
                                for (List<ZLinkQueuedWireRecord> lane : relayed.values()) {
                                    for (ZLinkQueuedWireRecord record : lane) {
                                        chain =
                                                chain.thenCompose(
                                                        ignored ->
                                                                client.relay(
                                                                        stageRequest
                                                                                .targetNodeRid(),
                                                                        stageRequest.fence(),
                                                                        record.payload(),
                                                                        timeout));
                                    }
                                }
                                return chain;
                            });
        }

        private CompletionStage<Void> recordBoundReplyFence(
                ZLinkSpotRelocationReplyRoutes.TargetFence target) {
            return stateLane
                    .runAsync(
                            () -> {
                                if (terminal) {
                                    return false;
                                }
                                capturedReplyFence = target;
                                return true;
                            })
                    .thenCompose(
                            recorded ->
                                    recorded
                                            ? CompletableFuture.completedFuture(null)
                                            : relocationReplies
                                                    .clearRelocationRepliesAsync(target)
                                                    .thenCompose(
                                                            ignored ->
                                                                    failed(
                                                                            new IllegalStateException(
                                                                                    "source relocation relay boundary is terminal"))));
        }

        private void installExpectedRelocationForwards() {
            if (relocationReplies == null) {
                throw new IllegalStateException("relocation reply runtime is unavailable");
            }
            Map<String, Long> targetOwnerGenerations = new LinkedHashMap<>();
            for (var participant : stageRequest.participants()) {
                targetOwnerGenerations.put(
                        participant.authorityKey(), participant.sourceAuthorityOwnerGeneration());
            }
            installRelocationForwards(targetOwnerGenerations);
        }

        private void installRelocationForwards(Map<String, Long> targetOwnerGenerations) {
            ZLinkServiceM6BWireCodec.SpotRouteFence stagedSpotSource = null;
            ZLinkServiceM6BWireCodec.SpotRouteFence stagedSpotTarget = null;
            var stagedActors =
                    new ArrayList<
                            Map.Entry<
                                    ZLinkServiceM6BWireCodec.ActorRouteFence,
                                    ZLinkServiceM6BWireCodec.ActorRouteFence>>();
            try {
                var node =
                        relocationReplies.nodeByRid(
                                stageRequest.meshName(), stageRequest.sourceNodeRid());
                Owned spot = captured.inventory().spot();
                var spotSource = spotRoute(spot, false, targetOwnerGenerations);
                var spotTarget = spotRoute(spot, true, targetOwnerGenerations);
                node.stageRelocationSpotForward(spotSource, spotTarget);
                stagedSpotSource = spotSource;
                stagedSpotTarget = spotTarget;
                for (Owned actor : captured.inventory().actors()) {
                    var actorSource = actorRoute(actor, false, targetOwnerGenerations);
                    var actorTarget = actorRoute(actor, true, targetOwnerGenerations);
                    actors.stageRelocationMessageFollow(
                            stageRequest.meshName(), actorSource, actorTarget);
                    stagedActors.add(Map.entry(actorSource, actorTarget));
                }
            } catch (RuntimeException | Error failure) {
                if (stagedSpotSource != null) {
                    relocationReplies
                            .nodeByRid(stageRequest.meshName(), stageRequest.sourceNodeRid())
                            .clearStagedRelocationSpotForward(stagedSpotSource, stagedSpotTarget);
                }
                for (var entry : stagedActors) {
                    actors.abortRelocationMessageFollow(entry.getKey(), entry.getValue());
                }
                throw failure;
            }
        }

        private Map<String, Long> expectedTargetOwnerGenerations() {
            Map<String, Long> targetOwnerGenerations = new LinkedHashMap<>();
            for (var participant : stageRequest.participants()) {
                targetOwnerGenerations.put(
                        participant.authorityKey(), participant.sourceAuthorityOwnerGeneration());
            }
            return targetOwnerGenerations;
        }

        private void clearStagedSpotRelocationForward() {
            if (relocationReplies == null) {
                return;
            }
            Map<String, Long> targetOwnerGenerations = expectedTargetOwnerGenerations();
            Owned spot = captured.inventory().spot();
            relocationReplies
                    .nodeByRid(stageRequest.meshName(), stageRequest.sourceNodeRid())
                    .clearStagedRelocationSpotForward(
                            spotRoute(spot, false, targetOwnerGenerations),
                            spotRoute(spot, true, targetOwnerGenerations));
        }

        private void clearStagedActorRelocationForwards() {
            Map<String, Long> targetOwnerGenerations = expectedTargetOwnerGenerations();
            for (Owned actor : captured.inventory().actors()) {
                actors.abortRelocationMessageFollow(
                        actorRoute(actor, false, targetOwnerGenerations),
                        actorRoute(actor, true, targetOwnerGenerations));
            }
        }

        private ZLinkServiceM6BWireCodec.SpotRouteFence spotRoute(
                Owned spot, boolean target, Map<String, Long> targetOwnerGenerations) {
            return new ZLinkServiceM6BWireCodec.SpotRouteFence(
                    spot.id(),
                    spot.snapshot().objectGeneration(),
                    target ? stageRequest.targetNodeRid() : stageRequest.sourceNodeRid(),
                    target
                            ? stageRequest.targetNodeGeneration()
                            : stageRequest.sourceNodeGeneration(),
                    target
                            ? targetOwnerGeneration(targetOwnerGenerations, spot.key())
                            : spot.snapshot().authorityOwnerGeneration(),
                    target
                            ? stageRequest.targetOwnerLeaseGeneration()
                            : spot.snapshot().ownerLeaseGeneration());
        }

        private ZLinkServiceM6BWireCodec.ActorRouteFence actorRoute(
                Owned actor, boolean target, Map<String, Long> targetOwnerGenerations) {
            RoutingId nodeRid =
                    target ? stageRequest.targetNodeRid() : stageRequest.sourceNodeRid();
            return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                    new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                            nodeRid, actor.id(), actor.snapshot().objectGeneration()),
                    target
                            ? stageRequest.targetNodeGeneration()
                            : stageRequest.sourceNodeGeneration(),
                    target
                            ? targetOwnerGeneration(targetOwnerGenerations, actor.key())
                            : actor.snapshot().authorityOwnerGeneration(),
                    target
                            ? stageRequest.targetOwnerLeaseGeneration()
                            : actor.snapshot().ownerLeaseGeneration());
        }

        private CompletionStage<Void> bindCommittedReplies(
                Map<String, List<ZLinkQueuedWireRecord>> journal,
                ZLinkSpotRelocationReplyRoutes.TargetFence target) {
            if (relocationReplies == null) {
                throw new IllegalStateException("relocation reply runtime is unavailable");
            }
            return relocationReplies.bindRelocationRepliesAsync(journal, target);
        }

        CompletionStage<Void> completeSourceBarrierCommit(ZLinkAuthoritySnapshot targetSnapshot) {
            ZLinkUserSpotRelocationBarrier.RelocationCommit retained =
                    inStateLane(
                            () -> {
                                if (relocationCommit == null
                                        || !sourceCommitted && capturedReplyFence == null) {
                                    throw new IllegalStateException(
                                            "source relocation barrier is not durably committed");
                                }
                                sourceCommitted = true;
                                return relocationCommit;
                            });
            boolean spotForwardInstalled = false;
            if (targetSnapshot != null) {
                Owned spot = captured.inventory().spot();
                var committedGeneration =
                        Map.of(spot.key(), targetSnapshot.authorityOwnerGeneration());
                relocationReplies
                        .nodeByRid(stageRequest.meshName(), stageRequest.sourceNodeRid())
                        .installRelocationSpotForward(
                                spotRoute(spot, false, committedGeneration),
                                spotRoute(spot, true, committedGeneration),
                                relocationReplies.relocationForwardRetention());
                spotForwardInstalled = true;
            }
            // CompletableFuture dependents may run inline, so complete only
            // after the lane turn has released its ownership marker.
            CompletionStage<Void> confirmed = CompletableFuture.completedFuture(null);
            for (Owned actor : captured.inventory().actors()) {
                confirmed =
                        confirmed.thenCompose(
                                ignored ->
                                        actors.confirmRelocationMessageFollow(
                                                actorRoute(actor, false, Map.of())));
            }
            if (spotForwardInstalled) {
                confirmed =
                        confirmed.thenRun(
                                () ->
                                        ZLinkRelocationHandOff.invalidateRelocatedRoutes(
                                                locationResolvers, stageRequest));
            }
            return confirmed.thenCompose(ignored -> retained.complete());
        }

        boolean relayBoundaryCommitted() {
            return inStateLane(() -> sourceCommitted);
        }

        /**
         * Frees the retained copies of a unit whose authority stayed undecided (host relocation
         * §14). The queue stays closed, no caller is answered and the Store is not called.
         */
        CompletionStage<Void> releaseUnsettled() {
            return stateLane
                    .runNowOrQueue(
                            () -> {
                                requireUnsettled();
                                terminal = true;
                                return null;
                            })
                    .thenRun(
                            () -> {
                                clearStagedSpotRelocationForward();
                                clearStagedActorRelocationForwards();
                            })
                    .thenCompose(ignored -> discardRetained());
        }

        /** The commit the relay retained, or null when the relay ended before it retained one. */
        private CompletionStage<ZLinkUserSpotRelocationBarrier.RelocationCommit> retained() {
            return stateLane
                    .runNowOrQueue(
                            () ->
                                    relocationCommitClaim == null
                                            ? CompletableFuture.<Void>completedFuture(null)
                                            : relocationCommitClaim.<Void>handle(
                                                    (commit, failure) -> null))
                    .thenCompose(claimEnded -> claimEnded)
                    .thenCompose(ignored -> stateLane.runNowOrQueue(() -> relocationCommit));
        }

        private CompletionStage<Void> discardRetained() {
            return retained()
                    .thenCompose(
                            retained ->
                                    retained != null ? retained.discard() : barrier.discard(seal));
        }

        private void requireUnsettled() {
            if (terminal || sourceCommitted) {
                throw new IllegalStateException("source relocation is already settled");
            }
        }

        /** Ends a unit before relay readiness: the Aborted record precedes source restoration. */
        CompletionStage<Void> abortPrecommit() {
            return checkUnsettled()
                    .thenCompose(ignored -> abortRecord())
                    .thenCompose(ignored -> restoreSource())
                    .thenCompose(ignored -> clearRecord());
        }

        /**
         * Resumes a source that is known to keep its unit: its {@code Preserve} fence won, or the
         * unit failed explicitly before relay readiness (spec 28 §4.3, §4.4). Removing the record
         * follows and cannot stop the source.
         */
        CompletionStage<Void> resumePreserved() {
            return checkUnsettled()
                    .thenCompose(ignored -> restoreSource())
                    .thenCompose(
                            ignored ->
                                    ZLinkRelocationHandOff.removeRecordAfterResume(
                                            metrics.telemetryHost(),
                                            captured.inventory().spot().id(),
                                            () ->
                                                    abortRecord()
                                                            .thenCompose(
                                                                    aborted -> clearRecord())));
        }

        private CompletionStage<Void> checkUnsettled() {
            return stateLane.runNowOrQueue(
                    () -> {
                        requireUnsettled();
                        return null;
                    });
        }

        private ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary() {
            var spot = captured.inventory().spot();
            return new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                    spot.key(),
                    spot.snapshot().objectGeneration(),
                    spot.snapshot().authorityOwnerGeneration());
        }

        private CompletionStage<Void> abortRecord() {
            var source = captured.inventory().spot().snapshot();
            return coordinator.abortSource(
                    primary(),
                    ZLinkAggregateFence.markerlessRelocation(stageRequest.fence().aggregateId()),
                    source.ownerId(),
                    source.ownerLeaseGeneration(),
                    () -> false);
        }

        private CompletionStage<Void> clearRecord() {
            var source = captured.inventory().spot().snapshot();
            return coordinator.clearSourceProgress(
                    primary(),
                    ZLinkAggregateFence.markerlessRelocation(stageRequest.fence().aggregateId()),
                    source.ownerId(),
                    source.ownerLeaseGeneration(),
                    () -> false);
        }

        /**
         * Clears staged Actor routes, restores the sealed work, then clears the staged Spot route
         * before sending command 44 (Location Runtime §9.4).
         */
        private CompletionStage<Void> restoreSource() {
            return retained()
                    .thenCompose(
                            retained -> {
                                clearStagedActorRelocationForwards();
                                return ZLinkHandlerStages.fromStageSupplier(
                                                () -> restoreQueues(retained))
                                        .whenComplete(
                                                (ignored, failure) ->
                                                        clearStagedSpotRelocationForward());
                            })
                    .thenRun(
                            () -> {
                                forgetUnresolved(unresolved, seal);
                                if (relocationReplies != null) {
                                    captured.inventory()
                                            .actorIds()
                                            .forEach(
                                                    relocationReplies
                                                            ::resumeActorTimersAfterRelocationAbort);
                                }
                            })
                    .thenCompose(
                            ignored ->
                                    abortSessionRoutes(
                                            metrics.telemetryHost(),
                                            sessionSealer,
                                            sealedSessionRoutes));
        }

        private CompletionStage<Void> restoreQueues(
                ZLinkUserSpotRelocationBarrier.RelocationCommit retained) {
            if (retained == null) {
                return barrier.abortAsync(
                                seal,
                                () -> {
                                    inStateLane(
                                            () -> {
                                                terminal = true;
                                                return null;
                                            });
                                    forgetUnresolved(unresolved, seal);
                                })
                        .thenAccept(
                                aborted -> {
                                    if (!aborted) {
                                        throw new IllegalStateException(
                                                "source relocation barrier was lost during abort");
                                    }
                                });
            }
            return retained.abort()
                    .thenCompose(
                            restored -> {
                                if (!restored) {
                                    return failed(
                                            new IllegalStateException(
                                                    "source relocation retained queue cannot be"
                                                            + " restored"));
                                }
                                var target =
                                        inStateLane(
                                                () -> {
                                                    terminal = true;
                                                    var bound = capturedReplyFence;
                                                    capturedReplyFence = null;
                                                    return bound;
                                                });
                                return target == null
                                        ? CompletableFuture.<Void>completedFuture(null)
                                        : relocationReplies.clearRelocationRepliesAsync(target);
                            });
        }

        CompletionStage<Void> discardInitialAfterCommit() {
            try {
                inStateLane(
                        () -> {
                            if (!sourceCommitted || terminal) {
                                throw new IllegalStateException(
                                        "source relocation is not committed");
                            }
                            terminal = true;
                            return null;
                        });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
            return CompletableFuture.completedFuture(null);
        }

        /**
         * Expired-owner terminal (spec 28 §4.4): the source owner lease expired before its {@code
         * Preserve} fence, so the unit permanently stops dispatch and Store changes, keeps no
         * Message Follow and discards its retained work.
         */
        CompletionStage<Void> discardAfterSourceLeaseExpiry(
                ZLinkUserSpotRetireScheduler.SourceCleanup cleanup) {
            try {
                inStateLane(
                        () -> {
                            requireUnsettled();
                            sourceCommitted = true;
                            return null;
                        });
            } catch (RuntimeException failure) {
                return failed(failure);
            }
            clearStagedSpotRelocationForward();
            clearStagedActorRelocationForwards();
            CompletionStage<Void> unavailable = discardRetained();
            if (relocationReplies != null) {
                Owned spot = captured.inventory().spot();
                unavailable =
                        unavailable.thenCompose(
                                ignored ->
                                        relocationReplies.failRelocationRepliesUnavailable(
                                                false,
                                                spot.id(),
                                                spot.snapshot().objectGeneration()));
                for (Owned actor : captured.inventory().actors()) {
                    unavailable =
                            unavailable.thenCompose(
                                    ignored ->
                                            relocationReplies.failRelocationRepliesUnavailable(
                                                    true,
                                                    actor.id(),
                                                    actor.snapshot().objectGeneration()));
                }
            }
            return unavailable
                    .thenCompose(ignored -> cleanup.cleanup())
                    .thenCompose(ignored -> discardInitialAfterCommit());
        }

        CompletionStage<Void> cleanupLocal(Instant deadline) {
            Objects.requireNonNull(deadline, "deadline");
            List<String> actorIds = captured.inventory().actorIds();
            long generation = captured.inventory().spot().snapshot().objectGeneration();
            List<Supplier<? extends CompletionStage<Void>>> cleanups = new ArrayList<>();
            if (relocationReplies != null) {
                for (String actorId : actorIds)
                    cleanups.add(
                            () ->
                                    ZLinkHandlerStages.fromRunnable(
                                            () -> relocationReplies.closeActorTimers(actorId)));
            }
            cleanups.add(() -> actors.completeRelocationSource(actorIds));
            cleanups.add(
                    () ->
                            captured.inventory()
                                    .unit()
                                    .source()
                                    .cleanupRelocationSource(spots, barrier, generation, deadline));
            return ZLinkHandlerStages.completeAll(cleanups);
        }
    }

    private record Admission(
            Inventory inventory,
            ZLinkMeshNodeDescriptor target,
            ZLinkUserSpotRelocationBarrier barrier) {}

    private record Inventory(ZLinkSpotRelocationUnit unit, Owned spot, List<Owned> actors) {
        private Inventory {
            actors = List.copyOf(actors);
        }

        boolean includes(List<String> ids) {
            var admitted = actorIds();
            return admitted.equals(ids) || new HashSet<>(admitted).containsAll(ids);
        }

        Inventory forMembers(List<String> ids) {
            if (actorIds().equals(ids)) {
                return this;
            }
            var members = new HashSet<>(ids);
            var retained = actors.stream().filter(actor -> members.contains(actor.id())).toList();
            if (retained.size() != ids.size()) {
                throw new IllegalStateException("Spot membership changed: " + unit.id());
            }
            return new Inventory(unit, spot, retained);
        }

        List<String> actorIds() {
            return actors.stream().map(Owned::id).toList();
        }
    }

    private record Owned(
            String key,
            String id,
            String stableType,
            ZLinkAuthoritySnapshot snapshot,
            RelocationPolicy policy) {}

    private record Captured(
            Inventory inventory,
            ZLinkUserSpotAggregateStagingOwner.Request staging,
            List<ZLinkSpotRetireControl.SessionRouteFence> sessionRoutes,
            long barrierStartedNanos) {
        private Captured {
            sessionRoutes = List.copyOf(sessionRoutes);
        }

        private Captured withSessionRoutes(List<ZLinkSpotRetireControl.SessionRouteFence> exact) {
            return new Captured(inventory, staging, exact, barrierStartedNanos);
        }
    }

    private static final class SourceReleaseFailure
            extends ZLinkRelocationClosingRace.SourceReleaseFailure {
        private SourceReleaseFailure(Throwable cause) {
            super(cause);
        }
    }

    private CompletionStage<Void> removePreparationRecord(
            ZLinkUserSpotRelocationBarrier barrier,
            String objectId,
            ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary,
            ZLinkAggregateFence fence,
            ZLinkAuthoritySnapshot source) {
        return ZLinkRelocationHandOff.removeRecordAfterResume(
                barrier.telemetryHost(),
                objectId,
                () ->
                        coordinator
                                .abortSourceProgress(
                                        primary,
                                        fence.aggregateId(),
                                        source.ownerId(),
                                        source.ownerLeaseGeneration(),
                                        () -> false)
                                .thenCompose(
                                        ignored ->
                                                coordinator.clearSourceProgress(
                                                        primary,
                                                        fence,
                                                        source.ownerId(),
                                                        source.ownerLeaseGeneration(),
                                                        () -> false)));
    }

    private record UnresolvedPreparation(
            ZLinkUserSpotRelocationBarrier barrier,
            ZLinkUserSpotRelocationBarrier.Seal seal,
            List<SealedSessionRoute> sealedSessionRoutes,
            String objectId,
            ZLinkAggregateRelocationCoordinator.ExpectedParticipant primary,
            ZLinkAggregateFence fence,
            ZLinkAuthoritySnapshot source) {
        private UnresolvedPreparation {
            sealedSessionRoutes = List.copyOf(sealedSessionRoutes);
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

    private static void rememberUnresolved(
            UnresolvedPreparations unresolved, UnresolvedPreparation context) {
        unresolved.remember(context);
    }

    private static void forgetUnresolved(
            UnresolvedPreparations unresolved, ZLinkUserSpotRelocationBarrier.Seal seal) {
        unresolved.forget(seal);
    }

    private static final class UnresolvedPreparations {
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private final List<UnresolvedPreparation> entries = new ArrayList<>();
        private CompletableFuture<Void> recovery;

        private record RecoveryTurn(
                CompletableFuture<Void> stage, List<UnresolvedPreparation> pending) {}

        int count() {
            return inStateLane(entries::size);
        }

        CompletionStage<Void> reconcile(
                Function<List<UnresolvedPreparation>, CompletionStage<Void>> restore) {
            var created = new CompletableFuture<Void>();
            var turn =
                    inStateLane(
                            () -> {
                                if (recovery != null) {
                                    return new RecoveryTurn(recovery, List.of());
                                }
                                if (entries.isEmpty()) {
                                    return null;
                                }
                                recovery = created;
                                return new RecoveryTurn(created, List.copyOf(entries));
                            });
            if (turn == null) {
                return CompletableFuture.completedFuture(null);
            }
            if (turn.stage() != created) {
                return turn.stage().thenCompose(ignored -> reconcile(restore));
            }
            ZLinkHandlerStages.fromStageSupplier(() -> restore.apply(turn.pending()))
                    .whenComplete(
                            (ignored, failure) -> {
                                inStateLane(
                                        () -> {
                                            recovery = null;
                                            return null;
                                        });
                                if (failure == null) created.complete(null);
                                else created.completeExceptionally(failure);
                            });
            return created;
        }

        void remove(UnresolvedPreparation context) {
            inStateLane(
                    () -> {
                        entries.remove(context);
                        return null;
                    });
        }

        void remember(UnresolvedPreparation context) {
            inStateLane(
                    () -> {
                        boolean known =
                                entries.stream()
                                        .anyMatch(
                                                candidate ->
                                                        candidate.seal().equals(context.seal()));
                        if (!known) {
                            entries.add(context);
                        }
                        return null;
                    });
        }

        void forget(ZLinkUserSpotRelocationBarrier.Seal seal) {
            inStateLane(
                    () -> {
                        entries.removeIf(candidate -> candidate.seal().equals(seal));
                        return null;
                    });
        }

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }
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
