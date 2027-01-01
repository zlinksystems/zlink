package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.spots.ZLinkSpotIdValidator;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.spots.ZLinkActorCreateResponse;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkSpotLifecycle {

    @FunctionalInterface
    interface ActorOccupancy {
        boolean hasActorsInSpot(String spotId);
    }

    private final Function<String, ZLinkInternalSpotNode> meshSpotNodes;
    private final Executor backendExecutor;
    private final ZLinkSpotLocationCoordinator locations;
    private final ZLinkSpotActivationFactory activationFactory;
    private final ActorOccupancy actorOccupancy;
    private final Map<Class<?>, Class<? extends ZLinkSpot<?>>> registeredSpotTypes;
    private final List<EntrySpotActivation> entrySpots;
    private final Map<String, SpotActivation> spots = new ConcurrentHashMap<>();

    private volatile Runnable countChanged = () -> {};

    void setCountChanged(Runnable callback) {
        countChanged = Objects.requireNonNull(callback, "callback");
    }

    /**
     * @param meshSpotNodes the Spot node of each MeshNode by mesh name; a User Spot is activated on
     *     the MeshNode that admitted it (Location runtime §7)
     */
    ZLinkSpotLifecycle(
            Function<String, ZLinkInternalSpotNode> meshSpotNodes,
            Executor backendExecutor,
            ZLinkSpotLocationCoordinator locations,
            Collection<Class<? extends ZLinkSpot<?>>> registeredSpotTypes,
            ZLinkSpotActivationFactory activationFactory,
            ActorOccupancy actorOccupancy) {
        this.meshSpotNodes = meshSpotNodes;
        this.backendExecutor = backendExecutor;
        this.locations = locations;
        Map<Class<?>, Class<? extends ZLinkSpot<?>>> types = new HashMap<>();
        for (var type : registeredSpotTypes) {
            types.put(Objects.requireNonNull(type, "spot type"), type);
        }
        this.registeredSpotTypes = Map.copyOf(types);
        this.entrySpots = new ArrayList<>();
        this.activationFactory = activationFactory;
        this.actorOccupancy = actorOccupancy;
    }

    private final Map<
                    Map<String, String>,
                    systems.zlink.framework.runtime.internal.metrics.ZLinkPopulationMetrics>
            populationMetrics = new ConcurrentHashMap<>();

    void recordSpotCount(String meshName, ZLinkRuntimeMetrics.SpotKind kind, long delta) {
        var tags =
                Map.of(
                        ZLinkRuntimeMetrics.Tag.MESH_NAME.wire(),
                        meshName,
                        ZLinkRuntimeMetrics.Tag.SPOT_KIND.wire(),
                        kind.wire());
        populationMetrics
                .computeIfAbsent(
                        tags,
                        values ->
                                new systems.zlink.framework.runtime.internal.metrics
                                        .ZLinkPopulationMetrics(
                                        ZLinkRuntimeMetrics.Metric.SPOT_COUNT, values))
                .add(delta);
    }

    void closePopulationMetrics() {
        populationMetrics
                .values()
                .forEach(
                        systems.zlink.framework.runtime.internal.metrics.ZLinkPopulationMetrics
                                ::close);
        populationMetrics.clear();
    }

    void addEntrySpot(String meshName, EntrySpotActivation activation) {
        activation.metricMeshName = meshName;
        entrySpots.add(activation);
        recordSpotCount(meshName, ZLinkRuntimeMetrics.SpotKind.ENTRY, 1);
    }

    CompletionStage<Void> registerEntryExecutions(ZLinkLocationRuntime locations) {
        if (locations == null) return CompletableFuture.completedFuture(null);
        return CompletableFuture.allOf(
                entrySpots.stream()
                        .map(
                                entry ->
                                        entry.context
                                                .registerExecution(locations)
                                                .toCompletableFuture())
                        .toArray(CompletableFuture[]::new));
    }

    List<String> userSpotIds() {
        return spots.keySet().stream().sorted().toList();
    }

    List<SpotActivation> userSpotActivations() {
        return List.copyOf(spots.values());
    }

    CompletionStage<Boolean> close(String spotId) {
        requireSpotId(spotId);
        if (actorOccupancy.hasActorsInSpot(spotId)) {
            return CompletableFuture.completedFuture(false);
        }
        SpotActivation removed = spots.remove(spotId);
        if (removed == null) {
            return CompletableFuture.completedFuture(false);
        }
        recordSpotCount(removed.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
        countChanged.run();
        return removed.closeAsync()
                .thenCompose(ignored -> locations.releaseUserSpotAsync(removed.meshName(), spotId))
                .thenApply(ignored -> true);
    }

    CompletionStage<PreparedUserSpot> prepareReserved(
            String admittingMeshName,
            Class<? extends ZLinkSpot<?>> spotType,
            String spotId,
            long objectGeneration,
            ZLinkMessage request) {
        return prepareReserved(
                admittingMeshName, spotType, spotId, objectGeneration, request, Long.MAX_VALUE);
    }

    CompletionStage<PreparedUserSpot> prepareReserved(
            String admittingMeshName,
            Class<? extends ZLinkSpot<?>> spotType,
            String spotId,
            long objectGeneration,
            ZLinkMessage request,
            long deadlineUnixMs) {
        requireRegistered(spotType);
        requireSpotId(spotId);
        // objectGeneration (Spot ObjectGeneration) is spec-bounded to
        // `1..long.MaxValue` (01-glossary "ObjectGeneration": provider
        // global counter, fails with GenerationExhausted instead of
        // wrapping), so `<= 0` never misclassifies valid traffic. Aligned to
        // `== 0` for consistency with the equivalent check already fixed at
        // ZLinkJavaRawSpotNode.createSpot (commit b7443ed9b4).
        if (objectGeneration == 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("objectGeneration must be non-zero"));
        }
        if (spots.containsKey(spotId)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("User Spot already has a local activation"));
        }
        ZLinkInternalSpotNode node = spotNode(admittingMeshName);
        return CompletableFuture.supplyAsync(
                        () -> node.createSpot(spotId, objectGeneration), backendExecutor)
                .thenCompose(
                        backendSpot ->
                                activationFactory
                                        .activate(
                                                admittingMeshName,
                                                spotType,
                                                backendSpot,
                                                request,
                                                node.routingId(),
                                                deadlineUnixMs)
                                        .thenApply(
                                                created ->
                                                        new PreparedUserSpot(
                                                                spotId,
                                                                objectGeneration,
                                                                admittingMeshName,
                                                                created)));
    }

    CompletionStage<PreparedUserSpot> prepareRelocationReserved(
            String admittingMeshName,
            Class<?> spotType,
            String spotId,
            long objectGeneration,
            byte[] timerEnvelope) {
        var registeredType = requireRegistered(spotType);
        requireSpotId(spotId);
        if (objectGeneration == 0) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("objectGeneration must be non-zero"));
        }
        if (spots.containsKey(spotId)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("User Spot relocation target already exists"));
        }
        ZLinkInternalSpotNode node = spotNode(admittingMeshName);
        return CompletableFuture.supplyAsync(
                        () -> node.createSpot(spotId, objectGeneration), backendExecutor)
                .thenCompose(
                        backendSpot ->
                                activationFactory
                                        .activateRelocation(
                                                admittingMeshName,
                                                registeredType,
                                                backendSpot,
                                                node.routingId(),
                                                timerEnvelope)
                                        .thenApply(
                                                created ->
                                                        new PreparedUserSpot(
                                                                spotId,
                                                                objectGeneration,
                                                                admittingMeshName,
                                                                created)));
    }

    CompletionStage<Void> publishReserved(
            PreparedUserSpot prepared, ZLinkAuthoritySnapshot committed) {
        if (!prepared.created().response().accepted()) {
            throw new IllegalStateException("Rejected User Spot cannot cross the Ready barrier");
        }
        SpotActivation activation = prepared.created().activation();
        activation.admittedBy(prepared.meshName());
        SpotActivation current = spots.putIfAbsent(prepared.spotId(), activation);
        if (current != null && current != activation) {
            return SpotActivationBase.finishCleanup(
                    new IllegalStateException("User Spot Ready publication lost local admission"),
                    activation.context.closeResourcesAsync());
        }
        if (current == null) {
            recordSpotCount(activation.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, 1);
            countChanged.run();
        }

        return (activation.context.execution == null
                        ? CompletableFuture.<Void>completedFuture(null)
                        : activation.context.execution.ready(committed))
                .handle(
                        (ignored, lost) ->
                                lost == null
                                        ? activation.context.finishActivationPreparation()
                                        // The discard that ready started waits for this item.
                                        : SpotActivationBase.finishCleanup(
                                                lost,
                                                activation.context.discardActivationPreparation()))
                .thenCompose(stage -> stage);
    }

    /** Ties one User Spot creation to the owner lease that admits it now. */
    ZLinkLocationRuntime.Creation startCreation() {
        return locations.startCreation();
    }

    CompletionStage<Void> discardReserved(PreparedUserSpot prepared) {
        if (prepared.created().activation() != null) {
            SpotActivation activation = prepared.created().activation();
            if (spots.remove(prepared.spotId(), activation)) {
                recordSpotCount(activation.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
                countChanged.run();
            }
            activation.discardCloseCoordinator();
            return activation
                    .context
                    .discardActivationPreparation()
                    .handle(
                            (ignored, failure) ->
                                    SpotActivationBase.finishCleanup(
                                            failure,
                                            activation.context.releaseRelocationPreparation()))
                    .thenCompose(stage -> stage)
                    .handle(
                            (ignored, failure) ->
                                    SpotActivationBase.finishCleanup(
                                            failure, activation.closeResourcesAsync()))
                    .thenCompose(stage -> stage);
        }
        return CompletableFuture.completedFuture(null);
    }

    ZLinkSpot<?> preparedSpot(PreparedUserSpot prepared) {
        requireNewPrepared(prepared);
        return prepared.created().activation().spot();
    }

    CompletionStage<Void> completeRelocationReady(PreparedUserSpot prepared) {
        requireNewPrepared(prepared);
        return activationFactory.initializeRelocation(prepared.created().activation());
    }

    CompletionStage<ZLinkQueuedWireRecord.Seal> beginReservedIngressHold(
            PreparedUserSpot prepared) {
        requireNewPrepared(prepared);
        return prepared.created().activation().context.relocationPreparationSeal();
    }

    CompletionStage<Void> resumeReservedIngress(
            PreparedUserSpot prepared, ZLinkQueuedWireRecord.Seal ingressHold) {
        return resumeReservedIngress(prepared, ingressHold, () -> {});
    }

    CompletionStage<Void> resumeReservedIngress(
            PreparedUserSpot prepared,
            ZLinkQueuedWireRecord.Seal ingressHold,
            Runnable beforeDispatch) {
        requireNewPrepared(prepared);
        if (ingressHold == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("reserved relocation target ingress hold was lost"));
        }
        return prepared.created()
                .activation()
                .context
                .abortRelocation(ingressHold, beforeDispatch)
                .thenAccept(ZLinkSpotLifecycle::requireResumed);
    }

    static void requireResumed(boolean restored) {
        if (!restored) {
            throw new java.util.concurrent.CancellationException("Target ingress was discarded");
        }
    }

    CompletionStage<List<byte[]>> replayReserved(
            PreparedUserSpot prepared, ZLinkSpotAcceptedJournal.Record record) {
        requireNewPrepared(prepared);
        return prepared.created().activation().replayAccepted(record);
    }

    void publishReservedTimers(PreparedUserSpot prepared) {
        requireNewPrepared(prepared);
        prepared.created().activation().context.publishStagedTimerRelocation();
    }

    void stageReservedActorTimers(PreparedUserSpot prepared, String actorId, byte[] timerEnvelope) {
        requireNewPrepared(prepared);
        prepared.created()
                .activation()
                .context
                .stageActorTimerRelocationEnvelope(actorId, timerEnvelope);
    }

    void publishReservedActorTimers(PreparedUserSpot prepared, String actorId) {
        requireNewPrepared(prepared);
        prepared.created().activation().context.publishStagedActorTimerRelocation(actorId);
    }

    private static void requireNewPrepared(PreparedUserSpot prepared) {
        if (prepared == null) {
            throw new IllegalStateException("relocation staging requires a new prepared User Spot");
        }
    }

    void retireClosed(SpotActivation current) {
        String spotId = current.backendSpot.spotId();
        if (!spots.remove(spotId, current)) {
            throw new IllegalStateException("User Spot changed during Close cleanup");
        }
        recordSpotCount(current.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
        countChanged.run();
    }

    CompletionStage<Void> completeRelocatedShellSource(String spotId, Instant deadline) {
        SpotActivation activation = spots.get(spotId);
        if (activation == null) {
            return CompletableFuture.completedFuture(null);
        }
        return completeRelocationSource(
                spotId, activation.backendSpot.lifecycleGeneration(), deadline);
    }

    CompletionStage<Void> completeRelocationSource(
            String spotId, long objectGeneration, Instant deadline) {
        requireSpotId(spotId);
        Objects.requireNonNull(deadline, "deadline");
        SpotActivation current = spots.get(spotId);
        if (current == null) {
            return CompletableFuture.completedFuture(null);
        }
        if (current.backendSpot.lifecycleGeneration() != objectGeneration) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "User Spot generation changed before relocation cleanup"));
        }
        if (actorOccupancy.hasActorsInSpot(spotId)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("User Spot still has source Actor participants"));
        }
        if (!spots.remove(spotId, current)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "User Spot relocation source changed during cleanup"));
        }
        recordSpotCount(current.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
        countChanged.run();
        return current.context
                .closeTimersAsync()
                .whenComplete(
                        (ignored, failure) ->
                                current.host.trackDetachedRelocationCleanup(
                                        () ->
                                                current.closeAsync(
                                                        ZLinkSpotCloseReason.RELOCATION_OUT,
                                                        null)));
    }

    CloseReadiness closeReadiness(String spotId, long objectGeneration) {
        requireSpotId(spotId);
        SpotActivation current = spots.get(spotId);
        if (current == null) {
            return CloseReadiness.LOCAL_MISSING;
        }
        if (current.backendSpot.lifecycleGeneration() != objectGeneration) {
            return CloseReadiness.GENERATION_STALE;
        }
        if (actorOccupancy.hasActorsInSpot(spotId)) {
            return CloseReadiness.HAS_ACTORS;
        }
        return CloseReadiness.READY;
    }

    enum CloseReadiness {
        READY,
        HAS_ACTORS,
        LOCAL_MISSING,
        GENERATION_STALE
    }

    void drainRoutedDispatchQueues() {
        for (EntrySpotActivation activation : entrySpots) {
            activation.drainPolledDispatchQueues();
        }
        for (SpotActivation activation : spots.values()) {
            activation.drainPolledDispatchQueues();
        }
    }

    void sealApplicationAdmission() {
        for (EntrySpotActivation activation : entrySpots) {
            activation.context.sealTimerAdmission();
        }
        for (SpotActivation activation : spots.values()) {
            activation.context.sealTimerAdmission();
        }
    }

    void collectRunning(List<String> items) {
        entrySpots.forEach(entry -> entry.context.collectRunning(items));
        spots.values().forEach(spot -> spot.context.collectRunning(items));
    }

    CompletionStage<Void> awaitApplicationTurns() {
        List<CompletableFuture<Void>> barriers = new ArrayList<>();
        for (EntrySpotActivation activation : entrySpots) {
            barriers.add(
                    activation
                            .context
                            .awaitAllLanes(ZLinkSerialExecutionQueue.Quiescence.ALL)
                            .toCompletableFuture());
        }
        for (SpotActivation activation : spots.values()) {
            barriers.add(
                    activation
                            .context
                            .awaitAllLanes(ZLinkSerialExecutionQueue.Quiescence.ALL)
                            .toCompletableFuture());
        }
        return CompletableFuture.allOf(barriers.toArray(CompletableFuture[]::new));
    }

    CompletionStage<ZLinkActorCreateResponse> notifyEntrySpotActorCreated(
            RoutingId nodeRid,
            ZLinkActor actor,
            ZLinkMessage createRequest,
            Object createContext,
            long deadlineUnixMs) {
        for (EntrySpotActivation activation : entrySpots) {
            if (activation.context.nodeRid().equals(nodeRid)) {
                return activation.notifyActorCreated(
                        actor, createRequest, createContext, deadlineUnixMs);
            }
        }
        return CompletableFuture.completedFuture(ZLinkActorCreateResponse.accept());
    }

    CompletionStage<Void> detachExecution(DefaultSpotContext context) {
        SpotActivation activation = spots.get(context.spotId());
        if (activation == null
                || activation.context != context
                || !spots.remove(context.spotId(), activation))
            return CompletableFuture.completedFuture(null);
        recordSpotCount(activation.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
        countChanged.run();
        activation.discardCloseCoordinator();
        return context.detachResourcesAsync();
    }

    CompletionStage<Void> discardExecution(DefaultSpotContext context) {
        return detachExecution(context)
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(
                                        failure, context.closeSerialsAsync()))
                .thenCompose(stage -> stage);
    }

    ZLinkSpot<?> spotFor(String spotId) {
        SpotActivation activation = spots.get(spotId);
        return activation == null ? null : activation.spot();
    }

    SpotActivationBase<?> actorJoinTarget(String spotId) {
        SpotActivationBase<?> activation = spotActivationFor(spotId);
        if (activation == null) activation = entrySpotActivationFor(spotId);
        if (activation == null)
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor Join target is not active: " + spotId);
        return activation;
    }

    SpotActivation spotActivationFor(String spotId) {
        return spots.get(spotId);
    }

    ZLinkUserSpotRelocationBarrier relocationBarrier(
            String spotId, ZLinkActorSessionCoordinator actors) {
        SpotActivation activation = spots.get(spotId);
        if (activation == null) {
            throw new ZLinkConfigurationException("User Spot is not active locally: " + spotId);
        }
        return activation.context.relocationBarrier(actors);
    }

    boolean hasUserSpot(String spotId) {
        return spots.containsKey(spotId);
    }

    Object spotSurfaceFor(String spotId) {
        SpotActivation activation = spots.get(spotId);
        if (activation != null) {
            return activation.spot();
        }
        EntrySpotActivation entry = entrySpotActivationFor(spotId);
        return entry == null ? null : entry.entrySpot();
    }

    EntrySpotActivation entrySpotActivationFor(String spotId) {
        for (EntrySpotActivation activation : entrySpots) {
            if (activation.backendSpot.spotId().equals(spotId)) {
                return activation;
            }
        }
        return null;
    }

    Object firstEntrySpot() {
        return entrySpots.isEmpty() ? null : entrySpots.get(0).entrySpot();
    }

    void closeAll() {
        closeAllAsync();
    }

    CompletionStage<Void> closeAllAsync() {
        return closeAllAsync(Instant.now());
    }

    CompletionStage<Void> closeAllAsync(Instant deadline) {
        AtomicReference<RuntimeException> firstFailure = new AtomicReference<>();
        List<EntrySpotActivation> closingEntrySpots = List.copyOf(entrySpots);
        List<SpotActivation> closingSpots = List.copyOf(spots.values());
        List<CompletableFuture<Void>> closedEntries = new ArrayList<>();
        for (EntrySpotActivation entrySpot : closingEntrySpots) {
            closedEntries.add(
                    entrySpot
                            .closeAsync(deadline)
                            .handle(
                                    (ignored, error) -> {
                                        recordCloseFailure(firstFailure, error);
                                        return (Void) null;
                                    })
                            .toCompletableFuture());
        }
        for (SpotActivation spot : closingSpots) {
            closedEntries.add(
                    spot.closeAsync(ZLinkSpotCloseReason.HOST_SHUTDOWN, deadline)
                            .handle(
                                    (ignored, error) -> {
                                        recordCloseFailure(firstFailure, error);
                                        return (Void) null;
                                    })
                            .toCompletableFuture());
        }
        if (!entrySpots.isEmpty()) {
            for (var entry : entrySpots)
                recordSpotCount(entry.metricMeshName, ZLinkRuntimeMetrics.SpotKind.ENTRY, -1);
        }
        entrySpots.clear();
        if (!spots.isEmpty()) {
            for (var activation : spots.values())
                recordSpotCount(activation.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
        }
        spots.clear();
        if (!closingSpots.isEmpty()) countChanged.run();
        return CompletableFuture.allOf(closedEntries.toArray(CompletableFuture[]::new))
                .thenCompose(
                        closed -> {
                            List<CompletableFuture<Void>> cleanups = new ArrayList<>();
                            for (EntrySpotActivation entrySpot : closingEntrySpots) {
                                cleanups.add(
                                        locations
                                                .releaseEntrySpotAsync(entrySpot.meshName())
                                                .handle(
                                                        (ignored, error) -> {
                                                            recordCloseFailure(firstFailure, error);
                                                            return (Void) null;
                                                        })
                                                .toCompletableFuture());
                            }
                            for (SpotActivation spot : closingSpots) {
                                cleanups.add(
                                        locations
                                                .releaseUserSpotAsync(
                                                        spot.meshName(), spot.backendSpot.spotId())
                                                .handle(
                                                        (ignored, error) -> {
                                                            recordCloseFailure(firstFailure, error);
                                                            return (Void) null;
                                                        })
                                                .toCompletableFuture());
                            }
                            return CompletableFuture.allOf(
                                            cleanups.toArray(CompletableFuture[]::new))
                                    .thenCompose(
                                            ignored ->
                                                    firstFailure.get() == null
                                                            ? CompletableFuture.completedFuture(
                                                                    null)
                                                            : CompletableFuture.failedFuture(
                                                                    firstFailure.get()));
                        });
    }

    private static void recordCloseFailure(
            AtomicReference<RuntimeException> target, Throwable error) {
        if (error == null) {
            return;
        }
        Throwable value = error;
        while (value instanceof CompletionException && value.getCause() != null) {
            value = value.getCause();
        }
        RuntimeException failure =
                value instanceof RuntimeException runtime ? runtime : new RuntimeException(value);
        RuntimeException first = target.get();
        if (first == null) {
            target.compareAndSet(null, failure);
        } else {
            first.addSuppressed(failure);
        }
    }

    CompletionStage<Void> releaseRecreatableSpots() {
        return releaseRecreatableSpots(ZLinkSpotCloseReason.HOST_SHUTDOWN, Instant.now());
    }

    CompletionStage<Void> notifyClosing(ZLinkSpotCloseReason reason, Instant deadline) {
        List<CompletableFuture<Void>> closing = new ArrayList<>();
        for (EntrySpotActivation activation : List.copyOf(entrySpots)) {
            closing.add(activation.closingStage(deadline).toCompletableFuture());
        }
        for (SpotActivation activation : List.copyOf(spots.values())) {
            // Lease loss owns member disposal. Wait for it before the host closes Actors (§5.1).
            var execution = activation.context.execution;
            var stage =
                    execution != null && execution.discarded()
                            ? execution.discardAsync()
                            : activation.closingStage(reason, deadline);
            closing.add(stage.toCompletableFuture());
        }
        return CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new));
    }

    CompletionStage<Void> releaseRecreatableSpots(ZLinkSpotCloseReason reason, Instant deadline) {
        List<String> spotIds = List.copyOf(spots.keySet());
        for (String spotId : spotIds) {
            if (actorOccupancy.hasActorsInSpot(spotId)) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("recreatable spot still has actors: " + spotId));
            }
        }
        List<SpotActivation> released = new ArrayList<>(spotIds.size());
        for (String spotId : spotIds) {
            SpotActivation activation = spots.remove(spotId);
            if (activation != null) {
                recordSpotCount(activation.meshName(), ZLinkRuntimeMetrics.SpotKind.USER, -1);
                released.add(activation);
                countChanged.run();
            }
        }
        AtomicReference<RuntimeException> firstFailure = new AtomicReference<>();
        List<CompletableFuture<Void>> cleanups = new ArrayList<>(released.size());
        for (SpotActivation activation : released) {
            cleanups.add(
                    activation
                            .closeAsync(reason, deadline)
                            .handle(
                                    (ignored, error) -> {
                                        recordCloseFailure(firstFailure, error);
                                        return (Void) null;
                                    })
                            .thenCompose(
                                    ignored ->
                                            locations.releaseUserSpotAsync(
                                                    activation.meshName(),
                                                    activation.backendSpot.spotId()))
                            .handle(
                                    (ignored, error) -> {
                                        recordCloseFailure(firstFailure, error);

                                        return (Void) null;
                                    })
                            .toCompletableFuture());
        }
        return CompletableFuture.allOf(cleanups.toArray(CompletableFuture[]::new))
                .thenCompose(
                        ignored ->
                                firstFailure.get() == null
                                        ? CompletableFuture.completedFuture(null)
                                        : CompletableFuture.failedFuture(firstFailure.get()));
    }

    boolean userSpotsDrained() {
        return spots.isEmpty();
    }

    int userSpotCount() {
        return spots.size();
    }

    /** User Spots whose activation the named MeshNode admitted. */
    int userSpotCount(String meshName) {
        return (int)
                spots.values().stream()
                        .filter(activation -> meshName.equals(activation.meshName()))
                        .count();
    }

    private Class<? extends ZLinkSpot<?>> requireRegistered(Class<?> spotType) {
        if (spotType == null) {
            throw new ZLinkConfigurationException("spot type is required");
        }
        var registered = registeredSpotTypes.get(spotType);
        if (registered == null) {
            throw new ZLinkConfigurationException(
                    "spot type is not registered: " + spotType.getName());
        }
        return registered;
    }

    private static void requireSpotId(String spotId) {
        try {
            ZLinkSpotIdValidator.requireValid(spotId);
        } catch (IllegalArgumentException error) {
            throw new ZLinkConfigurationException(error.getMessage(), error);
        }
    }

    private ZLinkInternalSpotNode spotNode(String meshName) {
        ZLinkInternalSpotNode node = meshSpotNodes.apply(meshName);
        if (node == null) {
            throw new ZLinkConfigurationException("RouteMesh is not configured: " + meshName);
        }
        return node;
    }

    record PreparedUserSpot(
            String spotId,
            long objectGeneration,
            String meshName,
            SpotActivationCreateResult created) {}
}
