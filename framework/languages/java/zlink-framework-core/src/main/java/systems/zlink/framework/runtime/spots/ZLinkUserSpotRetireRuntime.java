package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.spots.SpotActivationBase.unwrapCompletion;

import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime.RelocationActor;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime.RelocationActorState;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationMode;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRelocationReason;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableActorFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableSpotFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocationPolicy;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Process-wide production bridge from host Retire to per-Mesh Spot units. */
public final class ZLinkUserSpotRetireRuntime {
    private static final Duration CONTROL_TIMEOUT = Duration.ofSeconds(5);

    private final ZLinkSpotRuntime spots;
    private final ZLinkActorRuntime actors;
    private final long applicationVersion;
    private final Optional<String> maintenanceWave;
    private final Duration sessionRelocationSealTimeout;
    private final List<MeshNodeRegistration> registrations;
    private final Map<String, Lane> lanes;
    private final Map<String, ActorLane> actorLanes;
    private final ZLinkActorJoinCanonicalAdapter actorJoin;
    final List<ZLinkCanonicalRelocationStateMachine> stateMachines;

    public static class RelocationBlockedException extends IllegalStateException {
        private final ZLinkFrameworkRelocationReason reason;

        public RelocationBlockedException(ZLinkFrameworkRelocationReason reason, String message) {
            super(message);
            this.reason = Objects.requireNonNull(reason, "reason");
        }

        public ZLinkFrameworkRelocationReason reason() {
            return reason;
        }
    }

    static <T> CompletionStage<T> readHostRelocationSource(
            CompletionStage<T> owned, Function<T, ZLinkAuthoritySnapshot> authority) {
        return owned.thenApply(
                source -> {
                    var relocation = authority.apply(source).relocation();
                    if (relocation != null && relocation.targetPublicationPending()) {
                        throw new RelocationBlockedException(
                                ZLinkFrameworkRelocationReason.OPERATION_IN_PROGRESS,
                                "Authority has an in-progress relocation publication: "
                                        + relocation.relocationId());
                    }
                    return source;
                });
    }

    /**
     * A relocation whose settled unit authority leaves the host split — some units committed on the
     * target while others stayed on the source — or whose source owner lease expired before the
     * {@code Preserve} fence. The host enters {@code Error} with {@code Blocked/RelocationFailed}
     * (spec 30 §13).
     */
    public static final class RelocationAuthorityErrorException extends RelocationBlockedException {
        public RelocationAuthorityErrorException(String message) {
            super(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, message);
        }
    }

    public static final class RelocationDiscardedObjectException
            extends RelocationBlockedException {
        public RelocationDiscardedObjectException(String message) {
            super(ZLinkFrameworkRelocationReason.RELOCATION_FAILED, message);
        }
    }

    public ZLinkUserSpotRetireRuntime(
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            List<MeshNodeRegistration> registrations,
            Map<String, ZLinkInternalMeshNode> nodes,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkLocationRepository authorities,
            ZLinkLocationOptions options,
            ZLinkRelocationAdapterRegistry adapters,
            long applicationVersion,
            Optional<String> maintenanceWave,
            Duration sessionRelocationSealTimeout,
            java.util.function.Predicate<String> targetAdmissionSealed) {
        this(
                spots,
                actors,
                registrations,
                nodes,
                locations,
                locationResolvers,
                authorities,
                options,
                adapters,
                applicationVersion,
                maintenanceWave,
                sessionRelocationSealTimeout,
                targetAdmissionSealed,
                null,
                null,
                null);
    }

    ZLinkUserSpotRetireRuntime(
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            List<MeshNodeRegistration> registrations,
            Map<String, ZLinkInternalMeshNode> nodes,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkLocationRepository authorities,
            ZLinkLocationOptions options,
            ZLinkRelocationAdapterRegistry adapters,
            long applicationVersion,
            Optional<String> maintenanceWave,
            Duration sessionRelocationSealTimeout,
            java.util.function.Predicate<String> targetAdmissionSealed,
            List<?> injectedStateMachines,
            java.util.function.UnaryOperator<ZLinkLocationRepository>
                    aggregateRelocationAuthorityStoreDecorator,
            java.util.function.UnaryOperator<
                            java.util.function.BiFunction<
                                    Object, ZLinkStoreCancellation, CompletionStage<Void>>>
                    targetNormalizerDecorator) {
        this(
                spots,
                actors,
                registrations,
                nodes,
                locations,
                locationResolvers,
                authorities,
                options,
                adapters,
                applicationVersion,
                maintenanceWave,
                sessionRelocationSealTimeout,
                targetAdmissionSealed,
                injectedStateMachines,
                aggregateRelocationAuthorityStoreDecorator,
                targetNormalizerDecorator,
                System::nanoTime,
                java.time.InstantSource.system(),
                null);
    }

    public ZLinkUserSpotRetireRuntime(
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            List<MeshNodeRegistration> registrations,
            Map<String, ZLinkInternalMeshNode> nodes,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkLocationRepository authorities,
            ZLinkLocationOptions options,
            ZLinkRelocationAdapterRegistry adapters,
            long applicationVersion,
            Optional<String> maintenanceWave,
            Duration sessionRelocationSealTimeout,
            java.util.function.Predicate<String> targetAdmissionSealed,
            List<?> injectedStateMachines,
            java.util.function.UnaryOperator<ZLinkLocationRepository>
                    aggregateRelocationAuthorityStoreDecorator,
            java.util.function.UnaryOperator<
                            java.util.function.BiFunction<
                                    Object, ZLinkStoreCancellation, CompletionStage<Void>>>
                    targetNormalizerDecorator,
            java.util.function.LongSupplier monotonicNanos,
            java.time.InstantSource sourceClock,
            java.util.function.BiConsumer<Duration, Runnable> delayScheduler) {
        this.spots = Objects.requireNonNull(spots, "spots");
        Objects.requireNonNull(targetAdmissionSealed, "targetAdmissionSealed");
        this.actors = Objects.requireNonNull(actors, "actors");
        Objects.requireNonNull(locationResolvers, "locationResolvers");
        if (applicationVersion < 0) {
            throw new IllegalArgumentException("applicationVersion must not be negative");
        }
        this.applicationVersion = applicationVersion;
        this.maintenanceWave = Objects.requireNonNull(maintenanceWave, "maintenanceWave");
        if (sessionRelocationSealTimeout == null
                || sessionRelocationSealTimeout.isZero()
                || sessionRelocationSealTimeout.isNegative()) {
            throw new IllegalArgumentException("session relocation seal timeout must be positive");
        }
        this.sessionRelocationSealTimeout = sessionRelocationSealTimeout;
        this.registrations = List.copyOf(registrations);
        Objects.requireNonNull(nodes, "nodes");
        var coordinator =
                new ZLinkAggregateRelocationCoordinator(
                        aggregateRelocationAuthorityStoreDecorator == null
                                ? Objects.requireNonNull(authorities, "authorities")
                                : Objects.requireNonNull(
                                        aggregateRelocationAuthorityStoreDecorator.apply(
                                                Objects.requireNonNull(authorities, "authorities")),
                                        "decorated authorities"),
                        spots::isOwnerLeaseValid,
                        spots::recordAuthorityWrite,
                        spots::cleanCommitted);
        Objects.requireNonNull(options, "options");
        var transferOptions =
                new ZLinkRelocationPayloadTransfer.Options(
                        options.relocationPayloadChunkLimitBytes(),
                        options.relocationInFlightPayloadBudgetBytes(),
                        options.relocationNodeInFlightPayloadBudgetBytes(),
                        options.relocationCutoverWaitTimeout(),
                        options.messageFollowDuration());
        var machines = new ArrayList<ZLinkCanonicalRelocationStateMachine>();
        LinkedHashMap<String, Lane> configured = new LinkedHashMap<>();
        LinkedHashMap<String, ActorLane> configuredActors = new LinkedHashMap<>();
        this.actorJoin = new ZLinkActorJoinCanonicalAdapter(actors, spots);
        for (MeshNodeRegistration registration : this.registrations) {
            ZLinkInternalMeshNode node = nodes.get(registration.meshName());
            Map<String, RelocatableSpotFactory<?>> relocatableSpots =
                    registration.relocatableSpotFactories().entrySet().stream()
                            .filter(
                                    entry ->
                                            !(entry.getValue().relocationPolicy()
                                                    instanceof RelocationPolicy.Disabled))
                            .collect(
                                    Collectors.toUnmodifiableMap(
                                            Map.Entry::getKey, Map.Entry::getValue));
            Map<String, RelocatableActorFactory<?>> relocatableActors =
                    registration.relocatableActorFactories().entrySet().stream()
                            .filter(
                                    entry ->
                                            !(entry.getValue().relocationPolicy()
                                                    instanceof RelocationPolicy.Disabled))
                            .collect(
                                    Collectors.toUnmodifiableMap(
                                            Map.Entry::getKey, Map.Entry::getValue));
            var instanceFactories =
                    registration.relocatableInstanceSpotFactories().entrySet().stream()
                            .filter(
                                    entry ->
                                            !(entry.getValue().relocationPolicy()
                                                    instanceof RelocationPolicy.Disabled))
                            .collect(
                                    Collectors.toUnmodifiableMap(
                                            Map.Entry::getKey, Map.Entry::getValue));
            boolean relocatesSpots = !relocatableSpots.isEmpty() || !instanceFactories.isEmpty();
            if (node == null || !relocatesSpots && relocatableActors.isEmpty()) {
                continue;
            }
            var staging =
                    new ZLinkUserSpotAggregateStagingOwner(
                            spots, adapters, registration.meshName());
            var peerClient = new ZLinkSessionRelocationPeerClient(node);
            var relocationReplyClient = ZLinkSpotRetireControl.client(node);
            ZLinkUserSpotRetireTargetEndpoint.SteadyNormalizer baseNormalizer =
                    coordinator::normalizePublished;
            java.util.function.BiFunction<Object, ZLinkStoreCancellation, CompletionStage<Void>>
                    decoratedNormalizer =
                            targetNormalizerDecorator == null
                                    ? null
                                    : targetNormalizerDecorator.apply(
                                            (value, cancellation) ->
                                                    baseNormalizer.normalize(
                                                            (ZLinkAggregateRelocationCoordinator
                                                                            .Prepared)
                                                                    value,
                                                            cancellation));
            ZLinkUserSpotRetireTargetEndpoint.SteadyNormalizer steadyNormalizer =
                    decoratedNormalizer == null ? baseNormalizer : decoratedNormalizer::apply;
            var target =
                    new ZLinkUserSpotRetireTargetEndpoint(
                            node.status().routingId(),
                            node.status().lifecycleGeneration(),
                            coordinator,
                            staging,
                            (kind, stableType) ->
                                    kind == ZLinkPlacementObjectKind.INSTANCE_SPOT
                                            ? Optional.ofNullable(instanceFactories.get(stableType))
                                                    .map(factory -> factory.spotType())
                                                    .orElse(null)
                                            : relocatableSpots.containsKey(stableType)
                                                    ? relocatableSpots.get(stableType).spotType()
                                                    : null,
                            null,
                            peerClient,
                            CONTROL_TIMEOUT,
                            steadyNormalizer,
                            spots,
                            relocationReplyClient,
                            locations,
                            new ZLinkStandaloneActorRelocationStagingOwner(
                                    node.spotNode(),
                                    spots.actorSessions(),
                                    adapters,
                                    spots,
                                    registration.meshName()),
                            actorJoin,
                            request -> new ZLinkMovingSessions(node.spotNode(), request));
            var relocationClient =
                    new ZLinkCanonicalRelocationStateMachine(
                            node,
                            registration.meshName(),
                            registration.entrySpotId(),
                            locations,
                            coordinator,
                            target,
                            spots::scheduleRelocationCleanup,
                            transferOptions,
                            monotonicNanos,
                            delayScheduler == null
                                    ? ZLinkCanonicalRelocationStateMachine::scheduleAfter
                                    : delayScheduler::accept,
                            () -> targetAdmissionSealed.test(registration.meshName()),
                            spots.dispatchErrors,
                            sourceClock);
            machines.add(relocationClient);
            new ZLinkCanonicalRelocationTransitionOwner(relocationClient).install(node);
            node.spotNode().setRelocationStagingIngressHandler(target);
            if (relocatesSpots) {
                configured.put(
                        registration.meshName(),
                        new Lane(
                                new ZLinkUserSpotRetireSourceBuilder(
                                        registration.meshName(),
                                        node.status().routingId(),
                                        node.status().lifecycleGeneration(),
                                        locations,
                                        locationResolvers,
                                        coordinator,
                                        spots.spotLifecycle(),
                                        spots.actorSessions(),
                                        adapters,
                                        relocatableSpots,
                                        relocatableActors,
                                        spots,
                                        peerClient,
                                        sessionRelocationSealTimeout),
                                new ZLinkUserSpotRetireScheduler(),
                                relocationClient,
                                node));
            }
            if (!relocatableActors.isEmpty()) {
                var actorSource =
                        new ZLinkStandaloneActorRelocationSourceBuilder(
                                registration.meshName(),
                                node.status().routingId(),
                                node.status().lifecycleGeneration(),
                                locations,
                                locationResolvers,
                                coordinator,
                                spots.actorSessions(),
                                adapters,
                                relocatableActors,
                                spots,
                                peerClient,
                                sessionRelocationSealTimeout);
                configuredActors.put(
                        registration.meshName(),
                        new ActorLane(
                                actorSource,
                                new ZLinkStandaloneActorRelocationScheduler(),
                                relocationClient,
                                node));
                actorJoin.register(
                        registration.meshName(),
                        node,
                        actorSource,
                        relocationClient,
                        relocationClient.sourceClock(),
                        monotonicNanos);
            }
        }
        lanes = Map.copyOf(configured);
        actorLanes = Map.copyOf(configuredActors);
        stateMachines =
                injectedStateMachines == null
                        ? List.copyOf(machines)
                        : injectedStateMachines.stream()
                                .map(ZLinkCanonicalRelocationStateMachine.class::cast)
                                .toList();
        if (!actorLanes.isEmpty()) {
            actors.setActorJoinRelocationPort(actorJoin);
        }
    }

    public CompletionStage<Void> renewReplyRows(Instant storeNow) {
        return CompletableFuture.allOf(
                stateMachines.stream()
                        .map(machine -> machine.renewReplyRows(storeNow).toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    /**
     * True when every source-side relocation unit has passed its Message Follow route removal point
     * (S4) and its cutover retransmission window — the source-local SafeToShutdown condition (spec
     * 30 §11).
     */
    public boolean relocationSourceQuiescent() {
        return stateMachines.stream()
                .allMatch(ZLinkCanonicalRelocationStateMachine::sourceQuiescent);
    }

    public void onSourceQuiescenceChanged(Runnable listener) {
        stateMachines.forEach(machine -> machine.onSourceQuiescenceChanged(listener));
    }

    /** Host stop deadline: units still unsettled then end with Unavailable, no Store retry. */
    public void onStopDeadline(ZLinkDrainDeadline deadline) {
        stateMachines.forEach(machine -> machine.stopAt(deadline));
    }

    public CompletionStage<Void> cancelPendingBoundaries() {
        List<CompletableFuture<Void>> withdrawals =
                new ArrayList<>(actorLanes.size() + lanes.size());
        actorLanes
                .values()
                .forEach(
                        lane ->
                                withdrawals.add(
                                        lane.source()
                                                .cancelPendingBoundaries()
                                                .toCompletableFuture()));
        lanes.values()
                .forEach(
                        lane ->
                                withdrawals.add(
                                        lane.source()
                                                .cancelPendingBoundaries()
                                                .toCompletableFuture()));
        return withdrawals.isEmpty()
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.allOf(withdrawals.toArray(CompletableFuture[]::new));
    }

    public boolean hasCancelledBoundary() {
        return actorLanes.values().stream().anyMatch(lane -> lane.source().cancelledByDirectClose())
                || lanes.values().stream().anyMatch(lane -> lane.source().cancelledByDirectClose());
    }

    public CompletionStage<Void> closeSourceSettlements() {
        return CompletableFuture.allOf(
                stateMachines.stream()
                        .map(ZLinkCanonicalRelocationStateMachine::closeSourceSettlements)
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new));
    }

    public CompletionStage<Void> sealAcceptedTargetRelocations() {
        return CompletableFuture.allOf(
                stateMachines.stream()
                        .map(ZLinkCanonicalRelocationStateMachine::sealAcceptedTargetRelocations)
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new));
    }

    public CompletionStage<Void> closeAcceptedTargetRelocations() {
        var targets = sealAcceptedTargetRelocations();
        return ZLinkHandlerStages.completeAll(
                List.of(() -> targets, actorJoin::discardUnclaimedForShutdown));
    }

    public CompletionStage<Void> drainAcceptedTargetRelocations(
            CompletionStage<Void> meshAdmissionsDrained) {
        var targets = sealAcceptedTargetRelocations();
        return meshAdmissionsDrained.thenCompose(
                ignored ->
                        ZLinkHandlerStages.completeAll(
                                List.of(() -> targets, actorJoin::discardUnclaimedForShutdown)));
    }

    public CompletionStage<Void> startup() {
        return CompletableFuture.completedFuture(null);
    }

    public boolean requiresStartupRecovery() {
        return false;
    }

    public CompletionStage<Void> relocateAll(
            Instant deadline,
            BooleanSupplier stopBeforeNextUnit,
            ZLinkFrameworkRelocationMode mode,
            long targetApplicationVersion,
            Function<List<Consumer<List<ZLinkMeshNodeDescriptor>>>, CompletionStage<Void>>
                    targetPopulationPreflight,
            Supplier<CompletionStage<Void>> closePlacement,
            Supplier<CompletionStage<Void>> onPreflightPassed,
            CompletionStage<?> cancellationSignal) {
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(cancellationSignal, "cancellationSignal");
        Objects.requireNonNull(stopBeforeNextUnit, "stopBeforeNextUnit");
        Objects.requireNonNull(onPreflightPassed, "onPreflightPassed");
        var targetPolicy =
                new ZLinkRelocationTargetPolicy(
                        mode,
                        applicationVersion,
                        maintenanceWave,
                        targetApplicationVersion,
                        candidate -> {
                            var node = spots.routeMeshNodesByName.get(candidate.meshName());
                            return node != null
                                    && node.isCanonicalRelocationTargetAdmitted(
                                            candidate.rid(), candidate.lifecycleGeneration());
                        });
        ZLinkStoreCancellation cancellation = () -> !Instant.now().isBefore(deadline);
        var sourceOwner = actors == null ? null : actors.currentOwnerToken();
        var discardedSpots = spots.beginSpotDiscardTracking();
        var discardTracking = actors == null ? null : actors.beginRelocationDiscardTracking();
        var checks = new HashMap<RelocationUnit, Consumer<List<ZLinkMeshNodeDescriptor>>>();
        CompletionStage<Void> stage =
                new ZLinkRelocationPreflight<>(
                                new HostWorkload(spots, actors, registrations, closePlacement),
                                units ->
                                        targetPopulationPreflight.apply(
                                                ZLinkRelocationPreflight.targetChecks(
                                                        units, checks)),
                                unit -> {
                                    var policy =
                                            targetPolicy.recording(
                                                    check -> checks.put(unit, check));
                                    return unit.spot() == null
                                            ? preflightActor(
                                                    unit.actors().getFirst(), cancellation, policy)
                                            : preflightSpot(unit.spot(), cancellation, policy);
                                },
                                cancellationSignal,
                                ZLinkExecutionSubmission.infrastructureExecutor())
                        .run()
                        .thenCompose(
                                units -> {
                                    if (!discardedSpots.isEmpty()) {
                                        return CompletableFuture.failedFuture(
                                                discardedSpotFailure(sourceOwner));
                                    }
                                    if (actors != null) {
                                        var discarded = actors.snapshotDiscardedDuringRelocation();
                                        if (!discarded.isEmpty()) {
                                            return CompletableFuture.failedFuture(
                                                    discardedActorFailure(
                                                            discarded.getFirst(), sourceOwner));
                                        }
                                    }
                                    Map<String, String> actorMeshes =
                                            units.stream()
                                                    .filter(unit -> unit.spot() == null)
                                                    .map(unit -> unit.actors().getFirst())
                                                    .collect(
                                                            Collectors.toMap(
                                                                    RelocationActor::actorId,
                                                                    RelocationActor::meshName));
                                    var plan = RelocationUnit.plan(units);
                                    return onPreflightPassed
                                            .get()
                                            .thenCompose(
                                                    ignored ->
                                                            executePlan(
                                                                    plan,
                                                                    stopBeforeNextUnit,
                                                                    spot ->
                                                                            discardedSpots.contains(
                                                                                            spot
                                                                                                    .activation())
                                                                                    ? CompletableFuture
                                                                                            .failedFuture(
                                                                                                    discardedSpotFailure(
                                                                                                            sourceOwner))
                                                                                    : relocateOne(
                                                                                            spot,
                                                                                            deadline,
                                                                                            cancellation,
                                                                                            targetPolicy,
                                                                                            cancellationSignal),
                                                                    actorId ->
                                                                            relocateActor(
                                                                                    actorId,
                                                                                    actorMeshes.get(
                                                                                            actorId),
                                                                                    deadline,
                                                                                    cancellation,
                                                                                    targetPolicy),
                                                                    () ->
                                                                            closeSourceShells(
                                                                                    plan
                                                                                            .shellSpotIds(),
                                                                                    deadline),
                                                                    discardedSpots));
                                })
                        .handle(
                                (ignored, failure) -> {
                                    if (failure == null && !discardedSpots.isEmpty()) {
                                        throw discardedSpotFailure(sourceOwner);
                                    }
                                    if (failure == null && actors != null) {
                                        var discarded = actors.snapshotDiscardedDuringRelocation();
                                        if (!discarded.isEmpty()) {
                                            throw discardedActorFailure(
                                                    discarded.getFirst(), sourceOwner);
                                        }
                                        return (Void) null;
                                    }
                                    if (failure == null) {
                                        return (Void) null;
                                    }
                                    Throwable cause = unwrapCompletion(failure);
                                    if (cause instanceof RelocationDiscardedObjectException
                                            && actors != null
                                            && actors.isSourceOwnerLeaseLost(sourceOwner)) {
                                        var escalated =
                                                new RelocationAuthorityErrorException(
                                                        cause.getMessage());
                                        escalated.initCause(cause);
                                        throw escalated;
                                    }
                                    if (failure instanceof RuntimeException runtime) {
                                        throw runtime;
                                    }
                                    throw new java.util.concurrent.CompletionException(failure);
                                });
        return stage.whenComplete(
                (ignored, failure) -> {
                    spots.endSpotDiscardTracking(discardedSpots);
                    if (discardTracking != null) {
                        try {
                            discardTracking.close();
                        } catch (Exception ignoredClose) {
                        }
                    }
                });
    }

    /** Lets only a host without a workload relocate, because nothing here can move a unit. */
    public static CompletionStage<Void> preflightWithoutRelocationRuntime(
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            List<MeshNodeRegistration> registrations,
            Supplier<CompletionStage<Void>> closePlacement,
            CompletionStage<?> cancellationSignal) {
        return new ZLinkRelocationPreflight<>(
                        new HostWorkload(spots, actors, registrations, closePlacement),
                        units -> CompletableFuture.completedFuture(null),
                        unit ->
                                CompletableFuture.failedFuture(
                                        new RelocationBlockedException(
                                                ZLinkFrameworkRelocationReason.STATE_INCOMPATIBLE,
                                                "Host relocation runtime is unavailable for the"
                                                        + " active workload")),
                        cancellationSignal,
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .run()
                .thenApply(ignored -> null);
    }

    /**
     * One relocation unit of the host inventory (Host relocation §7).
     *
     * @param spot the Spot of a shell or an aggregate, or {@code null} for one Actor
     * @param shell a {@code PerActor} Spot, whose members move as their own units
     * @param actors the members of the Spot, or the Actor
     */
    private record RelocationUnit(
            ZLinkSpotRelocationUnit spot, boolean shell, List<RelocationActor> actors) {
        static RelocationPlan<ZLinkSpotRelocationUnit> plan(List<RelocationUnit> units) {
            return new RelocationPlan<>(
                    units.stream().filter(RelocationUnit::shell).map(RelocationUnit::spot).toList(),
                    units.stream()
                            .filter(unit -> unit.spot() == null)
                            .map(unit -> unit.actors().getFirst().actorId())
                            .toList(),
                    units.stream()
                            .filter(unit -> unit.spot() != null && !unit.shell())
                            .map(RelocationUnit::spot)
                            .toList());
        }
    }

    boolean isPrewarmEmpty() {
        return actorJoin == null || actorJoin.isPrewarmEmpty();
    }

    /** The units that the Spot and Actor runtimes of this host own. */
    private static final class HostWorkload
            implements ZLinkRelocationPreflight.Workload<RelocationUnit> {
        private final ZLinkSpotRuntime spots;
        private final ZLinkActorRuntime actors;
        private final List<MeshNodeRegistration> registrations;
        private final Supplier<CompletionStage<Void>> closePlacement;
        private CompletionStage<Void> admitted = CompletableFuture.completedFuture(null);

        HostWorkload(
                ZLinkSpotRuntime spots,
                ZLinkActorRuntime actors,
                List<MeshNodeRegistration> registrations,
                Supplier<CompletionStage<Void>> closePlacement) {
            this.spots = spots;
            this.actors = actors;
            this.registrations = registrations;
            this.closePlacement = Objects.requireNonNull(closePlacement, "closePlacement");
        }

        @Override
        public void closePlacement() {
            admitted = closePlacement.get();
        }

        // Each step reads on a lane that the end of the step before can run on.
        @Override
        public CompletionStage<Void> awaitAccepted() {
            var executor = ZLinkExecutionSubmission.infrastructureExecutor();
            return admitted.thenComposeAsync(
                            ignored ->
                                    actors == null
                                            ? CompletableFuture.completedFuture(null)
                                            : actors.awaitMembershipSettled(),
                            executor)
                    .thenComposeAsync(
                            ignored ->
                                    spots == null
                                            ? CompletableFuture.completedFuture(null)
                                            : spots.awaitUserSpotClosesSettled(),
                            executor);
        }

        @Override
        public boolean hasInFlightPlacement() {
            return actors != null && actors.hasInFlightPlacement()
                    || spots != null && spots.hasInFlightPlacement();
        }

        @Override
        public List<RelocationUnit> read(boolean settledOnly) {
            if (!settledOnly && spots != null) {
                spots.notifyFinalInventoryReadForTest();
            }
            // Actors first: the Spot that an Actor names is then in the Spots read after it.
            List<RelocationActorState> members =
                    actors == null ? List.of() : actors.relocationActors();
            var membersBySpot = new HashMap<String, List<RelocationActorState>>();
            for (var state : members)
                membersBySpot
                        .computeIfAbsent(state.actor().spotId(), ignored -> new ArrayList<>())
                        .add(state);
            var shells = new ArrayList<RelocationUnit>();
            var aggregates = new ArrayList<RelocationUnit>();
            var aggregateSpotIds = new HashSet<String>();
            if (spots != null) {
                for (SpotActivation activation : spots.spotLifecycle().userSpotActivations()) {
                    String spotId = activation.context.spotId();
                    boolean shell =
                            activation.context.executionMode()
                                    == ZLinkUserSpotExecutionMode.PER_ACTOR;
                    var inSpot = membersBySpot.getOrDefault(spotId, List.of());
                    if (activation.hasCommittedClose()) {
                        continue;
                    }
                    if (!shell) aggregateSpotIds.add(spotId);
                    var closingDecision = activation.closingDecision();
                    if (settledOnly
                            && (closingDecision != null
                                            && !closingDecision.toCompletableFuture().isDone()
                                    || !shell
                                            && !inSpot.stream()
                                                    .allMatch(RelocationActorState::settled))) {
                        continue;
                    }
                    (shell ? shells : aggregates)
                            .add(
                                    new RelocationUnit(
                                            userSpotUnit(activation),
                                            shell,
                                            inSpot.stream()
                                                    .map(RelocationActorState::actor)
                                                    .toList()));
                }
                // Close owns settlement once its Closing CAS commits (Host relocation §12).
                for (var activation : spots.instanceSpotActivations.values()) {
                    if (activation.hasCommittedClose() || !activation.hasExpectedNodeGeneration()) {
                        continue;
                    }
                    var closingDecision = activation.closingDecision();
                    if (settledOnly
                            && closingDecision != null
                            && !closingDecision.toCompletableFuture().isDone()) {
                        continue;
                    }
                    aggregates.add(
                            new RelocationUnit(instanceSpotUnit(activation), false, List.of()));
                }
            }
            Comparator<RelocationUnit> bySpot = Comparator.comparing(unit -> unit.spot().id());
            shells.sort(bySpot);
            aggregates.sort(bySpot);
            var units = new ArrayList<RelocationUnit>(shells);
            units.addAll(aggregates);
            for (var state : members) {
                if (settledOnly && !state.settled()) continue;
                RelocationActor actor = state.actor();
                requireActorPolicy(actor);
                if (!aggregateSpotIds.contains(actor.spotId())) {
                    units.add(new RelocationUnit(null, false, List.of(actor)));
                }
            }
            return units;
        }

        private ZLinkSpotRelocationUnit userSpotUnit(SpotActivation activation) {
            String spotId = activation.context.spotId();
            var factory =
                    registrations.stream()
                            .filter(
                                    registration ->
                                            registration.meshName().equals(activation.meshName()))
                            .flatMap(
                                    registration ->
                                            registration
                                                    .relocatableSpotFactories()
                                                    .values()
                                                    .stream())
                            .filter(value -> value.spotType().equals(activation.spot().getClass()))
                            .findFirst();
            requireRelocationPolicy(
                    spotId, factory.map(RelocatableSpotFactory::relocationPolicy), registrations);
            var registration = factory.orElseThrow();
            return new ZLinkSpotRelocationUnit(
                    spotId,
                    activation.meshName(),
                    ZLinkPlacementObjectKind.USER_SPOT,
                    registration.stableType(),
                    registration.spotType(),
                    registration.relocationPolicy(),
                    activation);
        }

        private ZLinkSpotRelocationUnit instanceSpotUnit(ZLinkInstanceSpotActivation activation) {
            var context = activation.context;
            var factory =
                    registrations.stream()
                            .filter(
                                    registration ->
                                            registration.meshName().equals(context.meshName()))
                            .flatMap(
                                    registration ->
                                            registration
                                                    .relocatableInstanceSpotFactories()
                                                    .values()
                                                    .stream())
                            .filter(
                                    value ->
                                            value.spotType()
                                                    .equals(activation.spotSurface.getClass()))
                            .findFirst();
            requireRelocationPolicy(
                    context.spotId(),
                    factory.map(value -> value.relocationPolicy()),
                    registrations);
            var registration = factory.orElseThrow();
            return new ZLinkSpotRelocationUnit(
                    context.spotId(),
                    context.meshName(),
                    ZLinkPlacementObjectKind.INSTANCE_SPOT,
                    registration.stableType(),
                    registration.spotType(),
                    registration.relocationPolicy(),
                    activation);
        }

        private void requireActorPolicy(RelocationActor actor) {
            requireRelocationPolicy(
                    actor.actorId(),
                    registrations.stream()
                            .filter(
                                    registration ->
                                            registration.meshName().equals(actor.meshName()))
                            .map(
                                    registration ->
                                            registration
                                                    .relocatableActorFactories()
                                                    .get(actor.actorType()))
                            .filter(Objects::nonNull)
                            .map(RelocatableActorFactory::relocationPolicy)
                            .findFirst(),
                    registrations);
        }
    }

    private static void requireRelocationPolicy(
            String objectId,
            Optional<RelocationPolicy> policy,
            List<MeshNodeRegistration> registrations) {
        if (policy.isEmpty()) {
            boolean hasRelocatableFactories =
                    registrations.stream().anyMatch(MeshNodeRegistration::hasRelocatableFactories);
            throw new RelocationBlockedException(
                    hasRelocatableFactories
                            ? ZLinkFrameworkRelocationReason.STATE_INCOMPATIBLE
                            : ZLinkFrameworkRelocationReason.RELOCATION_DISABLED,
                    "No relocation policy is registered for " + objectId);
        }
        checkDisabledRelocation(objectId, policy.orElseThrow());
    }

    private static void checkDisabledRelocation(String objectId, RelocationPolicy policy) {
        if (policy instanceof RelocationPolicy.Disabled) {
            throw new RelocationBlockedException(
                    ZLinkFrameworkRelocationReason.RELOCATION_DISABLED,
                    "Relocation is disabled for " + objectId);
        }
    }

    private CompletionStage<Void> closeSourceShells(
            List<ZLinkSpotRelocationUnit> shellSpotIds, Instant deadline) {
        return ZLinkRelocationHandOff.completeSourceCleanup(
                spots.telemetryHost(),
                shellSpotIds.stream()
                        .<Supplier<? extends CompletionStage<Void>>>map(
                                spotId ->
                                        () ->
                                                spots.spotLifecycle()
                                                        .completeRelocatedShellSource(
                                                                spotId.id(), deadline))
                        .toList());
    }

    static <S> CompletionStage<Void> executePlan(
            RelocationPlan<S> plan,
            BooleanSupplier stopBeforeNextUnit,
            RelocationOperation<S> spotRelocation,
            RelocationOperation<String> actorRelocation,
            Supplier<CompletionStage<Void>> onActorBatchComplete) {
        return executePlan(
                plan,
                stopBeforeNextUnit,
                spotRelocation,
                actorRelocation,
                onActorBatchComplete,
                null);
    }

    private static <S> CompletionStage<Void> executePlan(
            RelocationPlan<S> plan,
            BooleanSupplier stopBeforeNextUnit,
            RelocationOperation<S> spotRelocation,
            RelocationOperation<String> actorRelocation,
            Supplier<CompletionStage<Void>> onActorBatchComplete,
            Set<SpotActivationBase<?>> discardedSpots) {
        Objects.requireNonNull(plan, "plan");
        Objects.requireNonNull(stopBeforeNextUnit, "stopBeforeNextUnit");
        CompletionStage<Void> completion = CompletableFuture.completedFuture(null);
        var committed = new AtomicInteger();
        // Host relocation §7 orders the shell, Actor and aggregate batches.
        for (var batch :
                List.of(
                        new RelocationBatch<>(plan.shellSpotIds(), spotRelocation),
                        new RelocationBatch<>(
                                plan.actorIds(), actorRelocation, onActorBatchComplete),
                        new RelocationBatch<>(plan.aggregateSpotIds(), spotRelocation))) {
            completion =
                    completion.thenCompose(ignored -> batch.execute(stopBeforeNextUnit, committed));
        }
        if (discardedSpots == null) return completion;
        return completion.thenRun(
                () -> {
                    if (!discardedSpots.isEmpty() && committed.get() > 0) {
                        throw new RelocationAuthorityErrorException(
                                "Spot discarded after another unit committed");
                    }
                });
    }

    //  Shutdown is re-checked as the unit starts, not when the plan was built.
    private static CompletionStage<Boolean> startUnit(
            BooleanSupplier stopBeforeNextUnit, Supplier<CompletionStage<Boolean>> relocation) {
        if (stopBeforeNextUnit.getAsBoolean()) {
            return shutdownRequested();
        }
        try {
            return Objects.requireNonNull(relocation.get(), "relocation action result");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    // Each batch settles before reporting its first failure. Later failures are
    // attached to it. A successful unit confirms target authority, so commits
    // from every batch count when classifying split authority (Host relocation §13).
    private static CompletionStage<Void> awaitAllUnits(
            List<CompletionStage<Boolean>> units, AtomicInteger committed) {
        if (units.isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        CompletableFuture<?>[] settled =
                units.stream()
                        .map(
                                unit ->
                                        unit.toCompletableFuture()
                                                .handle(
                                                        (moved, failure) -> {
                                                            if (Boolean.TRUE.equals(moved)) {
                                                                committed.incrementAndGet();
                                                            }
                                                            if (failure != null
                                                                    && !firstFailure.compareAndSet(
                                                                            null, failure)) {
                                                                Throwable first =
                                                                        firstFailure.get();
                                                                if (first != failure) {
                                                                    first.addSuppressed(failure);
                                                                }
                                                            }
                                                            return null;
                                                        }))
                        .toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(settled)
                .thenCompose(
                        ignored -> {
                            Throwable failure = firstFailure.get();
                            if (failure == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            Throwable cause = unwrapCompletion(failure);
                            if (committed.get() == 0
                                    || cause instanceof RelocationAuthorityErrorException) {
                                return CompletableFuture.<Void>failedFuture(failure);
                            }
                            var split =
                                    new RelocationAuthorityErrorException(
                                            "Relocation units committed on different sides"
                                                    + " (some on source, some on target)");
                            split.initCause(cause);
                            return CompletableFuture.<Void>failedFuture(split);
                        });
    }

    private static <T> CompletionStage<T> shutdownRequested() {
        return CompletableFuture.failedFuture(shutdownRequestedFailure());
    }

    static RelocationBlockedException shutdownRequestedFailure() {
        return new RelocationBlockedException(
                ZLinkFrameworkRelocationReason.SHUTDOWN_REQUESTED,
                "Shutdown was requested during relocation");
    }

    private RuntimeException discardedSpotFailure(
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
                    sourceOwner) {
        String message = "Spot lost its execution right during relocation";
        return actors != null && actors.isSourceOwnerLeaseLost(sourceOwner)
                ? new RelocationAuthorityErrorException(message)
                : new RelocationDiscardedObjectException(message);
    }

    private RuntimeException discardedActorFailure(
            String actorId,
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
                    sourceOwner) {
        String message =
                "Actor " + actorId + " was discarded after execution right loss during relocation";
        return actors != null && actors.isSourceOwnerLeaseLost(sourceOwner)
                ? new RelocationAuthorityErrorException(message)
                : new RelocationDiscardedObjectException(message);
    }

    private CompletionStage<Void> preflightSpot(
            ZLinkSpotRelocationUnit spot,
            ZLinkStoreCancellation cancellation,
            ZLinkRelocationTargetPolicy targetPolicy) {
        String meshName = spot.mesh();
        Lane lane = lanes.get(meshName);
        if (lane == null) {
            return CompletableFuture.failedFuture(
                    new RelocationBlockedException(
                            ZLinkFrameworkRelocationReason.STATE_INCOMPATIBLE,
                            "User Spot Retire lane is unavailable: " + meshName));
        }
        return lane.source().preflight(spot, targetPolicy, cancellation);
    }

    private CompletionStage<Void> preflightActor(
            RelocationActor actor,
            ZLinkStoreCancellation cancellation,
            ZLinkRelocationTargetPolicy targetPolicy) {
        String meshName = actor.meshName();
        ActorLane lane = actorLanes.get(meshName);
        if (lane == null) {
            return CompletableFuture.failedFuture(
                    new RelocationBlockedException(
                            ZLinkFrameworkRelocationReason.STATE_INCOMPATIBLE,
                            "Entry Spot Actor relocation lane is unavailable: " + meshName));
        }
        return lane.source().preflight(actor.actorId(), targetPolicy, cancellation);
    }

    private CompletionStage<Boolean> relocateOne(
            ZLinkSpotRelocationUnit spot,
            Instant deadline,
            ZLinkStoreCancellation cancellation,
            ZLinkRelocationTargetPolicy targetPolicy,
            CompletionStage<?> cancellationSignal) {
        String meshName = spot.mesh();
        Lane lane = lanes.get(meshName);
        if (lane == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("User Spot Retire lane is unavailable: " + meshName));
        }
        Duration timeout = Duration.between(Instant.now(), deadline);
        if (timeout.isZero() || timeout.isNegative()) {
            return CompletableFuture.failedFuture(
                    new TimeoutException("User Spot Retire deadline elapsed"));
        }
        return lane.awaitUnitAdmission()
                .thenCompose(
                        admitted ->
                                lane.source()
                                        .prepare(
                                                spot,
                                                targetPolicy,
                                                cancellation,
                                                cancellationSignal))
                .thenCompose(
                        prepared -> {
                            if (prepared.isEmpty()) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var source = prepared.orElseThrow();
                            var blocked = targetUnavailable(lane.node(), source.stageRequest());
                            if (blocked.isPresent()) {
                                return ZLinkRelocationHandOff.failAfter(
                                        source.resumePreserved(), blocked.get());
                            }
                            return lane.scheduler()
                                    .executeRemote(
                                            new ZLinkUserSpotRetireScheduler.RemoteRequest(
                                                    source,
                                                    lane.client(),
                                                    timeout.compareTo(CONTROL_TIMEOUT) < 0
                                                            ? timeout
                                                            : CONTROL_TIMEOUT,
                                                    deadline,
                                                    () -> source.cleanupLocal(deadline)),
                                            cancellation)
                                    .thenApply(ignored -> true);
                        });
    }

    private CompletionStage<Boolean> relocateActor(
            String actorId,
            String meshName,
            Instant deadline,
            ZLinkStoreCancellation cancellation,
            ZLinkRelocationTargetPolicy targetPolicy) {
        ActorLane lane = actorLanes.get(meshName);
        if (lane == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "Entry Spot Actor relocation lane is unavailable: " + meshName));
        }
        Duration timeout = Duration.between(Instant.now(), deadline);
        if (timeout.isZero() || timeout.isNegative()) {
            return CompletableFuture.failedFuture(
                    new TimeoutException("Actor relocation deadline elapsed"));
        }
        return lane.awaitUnitAdmission()
                .thenCompose(admitted -> lane.source().prepare(actorId, targetPolicy, cancellation))
                .thenCompose(
                        prepared -> {
                            if (prepared.isEmpty()) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var source = prepared.orElseThrow();
                            var blocked = targetUnavailable(lane.node(), source.stageRequest());
                            if (blocked.isPresent()) {
                                return ZLinkRelocationHandOff.failAfter(
                                        source.resumeRejected(), blocked.get());
                            }
                            return lane.scheduler()
                                    .executeRemote(
                                            source,
                                            lane.client(),
                                            timeout.compareTo(CONTROL_TIMEOUT) < 0
                                                    ? timeout
                                                    : CONTROL_TIMEOUT,
                                            deadline,
                                            cancellation)
                                    .thenApply(ignored -> true);
                        });
    }

    private record Lane(
            ZLinkUserSpotRetireSourceBuilder source,
            ZLinkUserSpotRetireScheduler scheduler,
            ZLinkRelocationTransitionClient client,
            ZLinkInternalMeshNode node) {
        CompletionStage<Void> awaitUnitAdmission() {
            return client instanceof ZLinkCanonicalRelocationStateMachine machine
                    ? machine.awaitUnitAdmission()
                    : CompletableFuture.completedFuture(null);
        }
    }

    private record ActorLane(
            ZLinkStandaloneActorRelocationSourceBuilder source,
            ZLinkStandaloneActorRelocationScheduler scheduler,
            ZLinkRelocationTransitionClient client,
            ZLinkInternalMeshNode node) {
        CompletionStage<Void> awaitUnitAdmission() {
            return client instanceof ZLinkCanonicalRelocationStateMachine machine
                    ? machine.awaitUnitAdmission()
                    : CompletableFuture.completedFuture(null);
        }
    }

    private static Optional<RelocationBlockedException> targetUnavailable(
            ZLinkInternalMeshNode node, ZLinkSpotRetireControl.StageRequest request) {
        return node.isCanonicalRelocationTargetAdmitted(
                        request.targetNodeRid(), request.targetNodeGeneration())
                ? Optional.empty()
                : Optional.of(
                        new RelocationBlockedException(
                                ZLinkFrameworkRelocationReason.TARGET_UNAVAILABLE,
                                "Relocation target is not Core-ready: " + request.targetNodeRid()));
    }

    record RelocationPlan<S>(
            List<S> shellSpotIds, List<String> actorIds, List<S> aggregateSpotIds) {
        RelocationPlan {
            shellSpotIds = List.copyOf(shellSpotIds);
            actorIds = List.copyOf(actorIds);
            aggregateSpotIds = List.copyOf(aggregateSpotIds);
        }
    }

    private record RelocationBatch<T>(
            List<T> ids,
            RelocationOperation<T> operation,
            Supplier<CompletionStage<Void>> onComplete) {
        private RelocationBatch(List<T> ids, RelocationOperation<T> operation) {
            this(ids, operation, () -> CompletableFuture.completedFuture(null));
        }

        CompletionStage<Void> execute(BooleanSupplier stopBeforeNextUnit, AtomicInteger committed) {
            var started = new ArrayList<CompletionStage<Boolean>>(ids.size());
            for (T id : ids) {
                started.add(startUnit(stopBeforeNextUnit, () -> operation.execute(id)));
            }
            return awaitAllUnits(started, committed).thenCompose(done -> onComplete.get());
        }
    }

    @FunctionalInterface
    interface RelocationOperation<T> {
        CompletionStage<Boolean> execute(T objectId);
    }
}
