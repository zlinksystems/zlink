package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;
import static systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.BINARY_CONTENT_TYPE;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.*;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.actors.ZLinkSessionRelocationPeerClient;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.diagnostics.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator.TargetIngressAuthority;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.Source;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationEnvelopeCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec.ReplyRelayAck;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.spots.ZLinkSpot;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.logging.Logger;

/**
 * Target-side owner for relocation stage, authority-gated publication and pre-commit discard. A
 * staged aggregate stays outside live registries until the Location Store exposes the exact root
 * and target-owner fence.
 */
final class ZLinkUserSpotRetireTargetEndpoint
        implements ZLinkSpotRetireControl.TargetEndpoint,
                ZLinkInternalSpotNode.RelocationStagingIngressHandler {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkUserSpotRetireTargetEndpoint.class.getName());
    static final ZLinkStoreCancellation OPEN = () -> false;
    private static final ZLinkRelocationCancellation NOT_CANCELLED = () -> false;

    private final RoutingId localNodeRid;
    private final long localNodeGeneration;
    final ZLinkAggregateRelocationCoordinator coordinator;
    private final ZLinkUserSpotAggregateStagingOwner staging;
    private final BiFunction<ZLinkPlacementObjectKind, String, Class<?>> spotTypes;
    private final ZLinkUserSpotAggregateStagingOwner.JournalReplayer fallbackReplayer;
    private final ZLinkSessionRelocationPeerClient sessionRoutes;
    private final Duration routeTimeout;
    final SteadyNormalizer normalizer;
    private final Function<ZLinkSpotRetireControl.StageRequest, ZLinkMovingSessions> movingSessions;
    private final ZLinkSpotRuntime sourceReplies;
    private final ZLinkTelemetryOwner.Host telemetryHost;
    private final ZLinkSpotRetireControl.Client relocationClient;
    private final ZLinkLocationRepository locations;
    private final ZLinkStandaloneActorRelocationStagingOwner actorStaging;
    private final ZLinkActorJoinCanonicalAdapter actorJoin;
    private final ZLinkServiceRelocationWireCodec relocationWire =
            new ZLinkServiceRelocationWireCodec();
    private final ZLinkServiceM6BWireCodec serviceWire = new ZLinkServiceM6BWireCodec();
    private final ConcurrentHashMap<ZLinkSpotRetireControl.Fence, TargetStage> stages =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ZLinkSpotRetireControl.Fence, ActorTargetStage> actorStages =
            new ConcurrentHashMap<>();
    private final ZLinkRelocationOrigins origins = new ZLinkRelocationOrigins();
    private volatile BooleanSupplier stopDeadlineReached = () -> false;

    @Override
    public boolean isTargetClosing() {
        return sourceReplies != null && sourceReplies.isClosing();
    }

    @Override
    public void checkAdmissionAfterPublication() {
        if (sourceReplies != null && sourceReplies.isDraining()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                    "Relocation admission closed during publication.");
        }
    }

    @Override
    public void bindStopDeadline(BooleanSupplier stopDeadlineReached) {
        this.stopDeadlineReached =
                Objects.requireNonNull(stopDeadlineReached, "stopDeadlineReached");
    }

    ZLinkUserSpotRetireTargetEndpoint(
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkUserSpotAggregateStagingOwner staging,
            Function<String, Class<? extends ZLinkSpot<?>>> spotTypes,
            ZLinkUserSpotAggregateStagingOwner.JournalReplayer replayer,
            ZLinkSessionRelocationPeerClient sessionRoutes,
            Duration routeTimeout,
            SteadyNormalizer normalizer) {
        this(
                localNodeRid,
                localNodeGeneration,
                coordinator,
                staging,
                (kind, stableType) -> spotTypes.apply(stableType),
                replayer,
                sessionRoutes,
                routeTimeout,
                normalizer,
                null,
                null,
                null,
                null,
                null,
                ignored -> ZLinkMovingSessions.NONE);
    }

    ZLinkUserSpotRetireTargetEndpoint(
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkUserSpotAggregateStagingOwner staging,
            Function<String, Class<? extends ZLinkSpot<?>>> spotTypes,
            ZLinkUserSpotAggregateStagingOwner.JournalReplayer replayer,
            ZLinkSessionRelocationPeerClient sessionRoutes,
            Duration routeTimeout,
            SteadyNormalizer normalizer,
            ZLinkSpotRuntime sourceReplies,
            ZLinkSpotRetireControl.Client relocationClient,
            ZLinkLocationRepository locations,
            ZLinkStandaloneActorRelocationStagingOwner actorStaging) {
        this(
                localNodeRid,
                localNodeGeneration,
                coordinator,
                staging,
                (kind, stableType) -> spotTypes.apply(stableType),
                replayer,
                sessionRoutes,
                routeTimeout,
                normalizer,
                sourceReplies,
                relocationClient,
                locations,
                actorStaging,
                null,
                ignored -> ZLinkMovingSessions.NONE);
    }

    ZLinkUserSpotRetireTargetEndpoint(
            RoutingId localNodeRid,
            long localNodeGeneration,
            ZLinkAggregateRelocationCoordinator coordinator,
            ZLinkUserSpotAggregateStagingOwner staging,
            BiFunction<ZLinkPlacementObjectKind, String, Class<?>> spotTypes,
            ZLinkUserSpotAggregateStagingOwner.JournalReplayer replayer,
            ZLinkSessionRelocationPeerClient sessionRoutes,
            Duration routeTimeout,
            SteadyNormalizer normalizer,
            ZLinkSpotRuntime sourceReplies,
            ZLinkSpotRetireControl.Client relocationClient,
            ZLinkLocationRepository locations,
            ZLinkStandaloneActorRelocationStagingOwner actorStaging,
            ZLinkActorJoinCanonicalAdapter actorJoin,
            Function<ZLinkSpotRetireControl.StageRequest, ZLinkMovingSessions> movingSessions) {
        this.localNodeRid = Objects.requireNonNull(localNodeRid, "localNodeRid");
        // localNodeGeneration is a node lifecycle-generation opaque equality
        // token (.NET ulong, spec 01-glossary "Lifecycle generation"): full
        // range, only zero is unassigned. A signed `<= 0` sentinel wrongly
        // rejects a legitimate negative-as-long value.
        if (localNodeGeneration == 0) {
            throw new IllegalArgumentException("local node generation must be nonzero");
        }
        this.localNodeGeneration = localNodeGeneration;
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.staging = Objects.requireNonNull(staging, "staging");
        this.spotTypes = Objects.requireNonNull(spotTypes, "spotTypes");
        fallbackReplayer =
                relocationClient == null ? Objects.requireNonNull(replayer, "replayer") : replayer;
        this.sessionRoutes = sessionRoutes;
        this.routeTimeout = Objects.requireNonNull(routeTimeout, "routeTimeout");
        this.normalizer = Objects.requireNonNull(normalizer, "normalizer");
        this.movingSessions = Objects.requireNonNull(movingSessions, "movingSessions");
        this.sourceReplies = sourceReplies;
        this.telemetryHost = sourceReplies == null ? null : sourceReplies.telemetryHost();
        this.relocationClient = relocationClient;
        this.locations = locations;
        this.actorStaging = actorStaging;
        this.actorJoin = actorJoin;
    }

    @Override
    public ZLinkActorJoinCanonicalAdapter actorJoin() {
        return actorJoin;
    }

    @Override
    public CompletionStage<Boolean> beginPrepare(
            UUID relocationId,
            Instant arrivedAt,
            CompletionStage<Void> terminal,
            Runnable superseded) {
        return actorJoin == null
                ? CompletableFuture.completedFuture(false)
                : actorJoin.beginTarget(relocationId, arrivedAt, terminal, superseded);
    }

    @Override
    public boolean hasHiddenStage(ZLinkSpotRetireControl.Fence fence) {
        var actor = actorStages.get(fence);
        var spot = stages.get(fence);
        return (actor != null && !actor.staged().isPublished())
                || (spot != null && !spot.staged().isPublished());
    }

    @Override
    public CompletionStage<Void> endPrepare(UUID relocationId, CompletionStage<Void> terminal) {
        return actorJoin == null
                ? CompletableFuture.completedFuture(null)
                : actorJoin.endTarget(relocationId, terminal);
    }

    @Override
    public CompletionStage<Void> releaseUnpublishedTarget(ZLinkSpotRetireControl.Fence fence) {
        ActorTargetStage actorStage = actorStages.remove(fence);
        CompletionStage<Void> actorCleanup = CompletableFuture.completedFuture(null);
        if (actorStage != null) {
            actorStage
                    .publishRequested()
                    .completeExceptionally(
                            new IllegalStateException(
                                    "committed relocation target publication failed"));
            if (!actorStage.staged().isPublished()) {
                actorCleanup =
                        discardUnpublished(
                                () -> actorStaging.discard(actorStage.staged()), "actor", fence);
            }
        }
        TargetStage spotStage = stages.remove(fence);
        CompletionStage<Void> spotCleanup = CompletableFuture.completedFuture(null);
        if (spotStage != null && !spotStage.staged().isPublished()) {
            spotCleanup =
                    discardUnpublished(
                            () -> staging.discard(spotStage.staged()), "aggregate", fence);
        }
        return CompletableFuture.allOf(
                actorCleanup.toCompletableFuture(), spotCleanup.toCompletableFuture());
    }

    private CompletionStage<Void> discardUnpublished(
            Supplier<CompletionStage<Void>> discard,
            String kind,
            ZLinkSpotRetireControl.Fence fence) {
        return systems.zlink.framework.runtime.handlers.ZLinkHandlerStages.fromStageSupplier(
                        discard)
                .exceptionally(
                        failure -> {
                            ZLinkTelemetryOwner.log(
                                    telemetryHost,
                                    LOGGER,
                                    java.util.logging.Level.WARNING,
                                    () ->
                                            "Unpublished committed relocation target cleanup"
                                                    + " failed ("
                                                    + kind
                                                    + ", "
                                                    + fence
                                                    + "): "
                                                    + failure,
                                    null);
                            return null;
                        });
    }

    @Override
    public CompletionStage<ZLinkSpotRetireControl.TargetProfile> applyTargetProfile(
            ZLinkSpotRetireControl.TargetProfile profile,
            Supplier<CompletionStage<Void>> awaitShellPublication) {
        var request = profile.request();
        if (!isStandaloneActor(request)) return CompletableFuture.completedFuture(profile);

        if (actorJoin != null) {
            actorJoin.claimRecovery(request);
            var admittedJoin = actorJoin.admittedTargetProfile(request);
            if (admittedJoin.isPresent()) {
                return CompletableFuture.completedFuture(admittedJoin.orElseThrow());
            }
        }
        if (profile.actorSpotKind() != 2) return CompletableFuture.completedFuture(profile);

        return awaitShellPublication
                .get()
                .thenApply(
                        ignored -> {
                            SpotActivation shell =
                                    sourceReplies == null
                                            ? null
                                            : sourceReplies
                                                    .spotLifecycle()
                                                    .spotActivationFor(request.spotId());
                            if (shell == null
                                    || shell.context.executionMode()
                                            != ZLinkUserSpotExecutionMode.PER_ACTOR
                                    || shell.backendSpot.lifecycleGeneration()
                                            != profile.actorSpotGeneration()
                                    || !shell.context.nodeRid().equals(localNodeRid)) {
                                throw new IllegalStateException(
                                        "Actor relocation target shell differs");
                            }
                            return profile;
                        });
    }

    @Override
    public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
        return stage(request, null);
    }

    @Override
    public CompletionStage<Void> stage(
            ZLinkSpotRetireControl.StageRequest request, TargetIngressAuthority authority) {
        validateTarget(request);
        if (isStandaloneActor(request)) {
            return stageActor(request, authority);
        }
        // The stage request carries the verified records from command 52 (spec 28 §4.3).
        var decoded =
                ZLinkCanonicalUserSpotRelocationEnvelope.decode(
                        request.payload().envelope(), localNodeRid, spotTypes, request);
        if (!decoded.spotId().equals(request.spotId())
                || !decoded.spotStableType().equals(request.stableType())) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "relocation payload does not match the target Spot"));
        }
        decoded.acceptedJournal()
                .forEach(
                        (lane, records) ->
                                records.forEach(
                                        record ->
                                                ZLinkAcceptedJournalReplayer.requireReplayable(
                                                        lane, record.payload())));
        return stageAggregate(request, decoded, authority);
    }

    @Override
    public ZLinkTargetRelocationReplies prepareCompletions(
            ZLinkSpotRetireControl.StageRequest request,
            List<WireRecord> verifiedBatch,
            Consumer<Runnable> resubmit) {
        List<ZLinkRelocationReplyRow> accepted = new ArrayList<>();
        var envelope = request.payload().envelope();
        envelope.journal().forEach(work -> captureRequest(request, work.frozenRecord(), accepted));
        for (WireRecord record : verifiedBatch) {
            captureRequest(request, record, accepted);
        }
        return new ZLinkTargetRelocationReplies(
                request, coordinator, locations, resubmit, accepted);
    }

    private void captureRequest(
            ZLinkSpotRetireControl.StageRequest request,
            WireRecord frozen,
            List<ZLinkRelocationReplyRow> accepted) {
        if (!ZLinkServiceFrozenRecordCodec.mayHaveReplyRoute(frozen)) return;
        if (ZLinkServiceFrozenRecordCodec.isActorRecord(frozen)) {
            var record = ZLinkActorAcceptedJournal.decode(frozen);
            record.replyRouteId()
                    .ifPresent(
                            route ->
                                    accepted.add(
                                            acceptedRow(
                                                    request,
                                                    participant(
                                                            request, record.actorId(), true, route),
                                                    record.operationHigh(),
                                                    record.operationLow(),
                                                    record.sourceOwnerId(),
                                                    record.sourceOwnerLeaseGeneration(),
                                                    record.sourceNodeRid(),
                                                    record.sourceNodeGeneration())));
        } else {
            var record = ZLinkSpotAcceptedJournal.decode(frozen);
            record.requestSequence()
                    .ifPresent(
                            route ->
                                    accepted.add(
                                            acceptedRow(
                                                    request,
                                                    participant(
                                                            request,
                                                            request.spotId(),
                                                            false,
                                                            route),
                                                    record.operationHigh(),
                                                    record.operationLow(),
                                                    record.sourceOwnerId(),
                                                    record.sourceOwnerLeaseGeneration(),
                                                    record.routingId().orElseThrow(),
                                                    record.sourceNodeGeneration())));
        }
    }

    private ZLinkRelocationReplyRow acceptedRow(
            ZLinkSpotRetireControl.StageRequest request,
            ParticipantSlot participant,
            long operationHigh,
            long operationLow,
            String sourceOwner,
            long sourceLease,
            RoutingId sourceNode,
            long sourceGeneration) {
        return replyRow(
                request,
                participant,
                operationHigh,
                operationLow,
                sourceOwner,
                sourceLease,
                sourceNode,
                sourceGeneration,
                State.ACCEPTED,
                null);
    }

    @Override
    public CompletionStage<Void> publish(
            ZLinkSpotRetireControl.StageRequest request, ZLinkTargetRelocationReplies completions) {
        if (isStandaloneActor(request)) {
            return publishActor(request, completions);
        }
        TargetStage target = requireStage(request);
        var prepared = target.authority().prepared().get();
        return readTargetAuthoritiesAfterCommit(prepared)
                .thenCompose(
                        snapshots -> {
                            Map<String, Long> generations = ownerGenerations(snapshots);
                            var finalRequest =
                                    ZLinkCanonicalUserSpotRelocationEnvelope.decode(
                                            request.payload().envelope(),
                                            localNodeRid,
                                            spotTypes,
                                            request);
                            if (!finalRequest.spotId().equals(request.spotId())
                                    || !finalRequest
                                            .spotStableType()
                                            .equals(request.stableType())) {
                                return CompletableFuture.failedFuture(
                                        new IllegalArgumentException(
                                                "published relocation payload does not match the"
                                                        + " target Spot"));
                            }
                            origins.remember(request, generations);
                            staging.setCommittedAuthorities(target.staged(), snapshots);
                            var sessions = movingSessions.apply(request);
                            staging.setMovingSessions(target.staged(), sessions);
                            Map<String, Long> actorOwnerGenerations = new HashMap<>();
                            for (var participant : request.participants()) {
                                if (participant.objectKind()
                                        == ZLinkPlacementObjectKind.ACTOR.value()) {
                                    actorOwnerGenerations.put(
                                            participant.objectId(),
                                            requireGeneration(
                                                    generations, participant.authorityKey()));
                                }
                            }
                            return staging.closeDurableBacklog(
                                            target.staged(),
                                            finalRequest,
                                            productionReplayer(target, request, completions))
                                    .thenCompose(
                                            backlog -> {
                                                return staging.publishHidden(
                                                                backlog, actorOwnerGenerations)
                                                        .thenRun(
                                                                () -> {
                                                                    if (sourceReplies == null)
                                                                        return;
                                                                    for (var participant :
                                                                            request
                                                                                    .participants()) {
                                                                        if (participant.objectKind()
                                                                                != ZLinkPlacementObjectKind
                                                                                        .ACTOR
                                                                                        .value()) {
                                                                            sourceReplies
                                                                                    .rememberRecoveredSpot(
                                                                                            snapshots
                                                                                                    .get(
                                                                                                            participant
                                                                                                                    .authorityKey()),
                                                                                            participant
                                                                                                    .objectId());
                                                                        }
                                                                    }
                                                                })
                                                        .thenCompose(
                                                                ignored ->
                                                                        sessions.install(
                                                                                actorOwnerGenerations))
                                                        .thenCompose(
                                                                ignored ->
                                                                        publishSpot(
                                                                                target,
                                                                                request,
                                                                                backlog,
                                                                                generations,
                                                                                prepared));
                                            });
                        });
    }

    private CompletionStage<Void> publishSpot(
            TargetStage target,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkUserSpotAggregateStagingOwner.DurableBacklog backlog,
            Map<String, Long> generations,
            ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        return openAndNormalize(
                prepared,
                null,
                target.staged()::requireExecution,
                () ->
                        staging.drainDurableBacklog(backlog)
                                .thenCompose(ignored -> switchSessionRoutes(request, generations))
                                .thenCompose(
                                        ignored ->
                                                staging.openAdmission(
                                                        target.staged(),
                                                        () -> requireDispatchLease(prepared)))
                                .thenRun(() -> releasePublishedTarget(request, target)));
    }

    @Override
    public void requireReplayable(
            ZLinkCanonicalRelocationProtocol.ObjectFence unit, WireRecord frozenRecord) {
        ZLinkAcceptedJournalReplayer.requireRelayReplayable(unit, frozenRecord);
    }

    @Override
    public CompletionStage<Void> stageRelayedRecord(
            ZLinkSpotRetireControl.StageRequest request, WireRecord frozenRecord) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(frozenRecord, "frozenRecord");
        if (isStandaloneActor(request)) {
            ActorTargetStage target = requireActorStage(request);
            return actorStaging.stageRelayedRecord(target.staged(), frozenRecord);
        }
        boolean actor = ZLinkServiceFrozenRecordCodec.isActorRecord(frozenRecord);
        String objectId =
                actor ? ZLinkActorAcceptedJournal.decode(frozenRecord).actorId() : request.spotId();
        return staging.stageRelayedRecord(
                requireStage(request).staged(), objectId, actor, frozenRecord);
    }

    @Override
    public void openSubscriptions(ZLinkSpotRetireControl.StageRequest request) {
        if (!isStandaloneActor(request)) staging.openSubscriptions(requireStage(request).staged());
    }

    @Override
    public boolean handlePublish(
            String spotId, RoutingId publisher, Supplier<WireRecord> acceptedPublishRecord) {
        for (TargetStage target : stages.values()) {
            if (target.request().spotId().equals(spotId)) {
                return staging.acceptPublish(target.staged(), publisher, acceptedPublishRecord);
            }
        }
        return false;
    }

    boolean hasTemporarySpotIngress(String spotId) {
        return stages.values().stream()
                .anyMatch(stage -> stage.staged().hasTemporarySpotIngress(spotId));
    }

    @Override
    public boolean handleReadyInstanceSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
            Supplier<WireRecord> acceptedJournalRecord,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable release,
            Runnable admitted) {
        return handleSpotIngress(
                instanceIngress(route.spotFence()),
                source,
                acceptedJournalRecord,
                reply,
                failure,
                release,
                admitted);
    }

    @Override
    public boolean handleInstanceSpotFollow(
            Supplier<CompletionStage<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                    sourceAuthority,
            ZLinkServiceM6BWireCodec.InstanceSpotFollow follow,
            MetadataFrame metadata,
            ZLinkServiceM6AWireCodec.ApplicationPayload payload,
            Consumer<Throwable> failure) {
        var ingress = instanceIngress(follow.target());
        for (TargetStage target : stages.values()) {
            var participant =
                    ingress.participant(target.request(), null, target.authority() != null);
            if (participant == null) continue;
            var confirmation = ingress.confirmation(participant);
            // Resolve the original sender without waiting. The gate holds this queue position
            // until both the sender and the committed target have been confirmed.
            // Follow record bytes are built only after ingress confirmation succeeds, which
            // requires a completed, non-empty sender authority result, so getNow cannot be empty.
            var source = sourceAuthority.get().toCompletableFuture();
            if (!staging.acceptSpotIngress(
                    target.staged(),
                    ready ->
                            ZLinkServiceFrozenRecordCodec.encodeInstanceSpot(
                                    source.getNow(Optional.empty()).orElseThrow(),
                                    follow.readyMessage(ready),
                                    ready,
                                    metadata,
                                    payload),
                    (long) metadata.getSerializedSize()
                            + payload.payloadForCodec().remaining()
                            + ZLinkServiceFrozenRecordCodec.ACCEPTED_RECORD_OVERHEAD_BYTES,
                    null,
                    failure,
                    confirmation)) {
                return false;
            }
            confirmIngress(
                    ingress,
                    follow.sourceNodeRid(),
                    confirmation,
                    failure,
                    null,
                    source.thenCompose(
                            resolved ->
                                    resolved.isPresent()
                                            ? confirmTargetIngress(
                                                    target.authority(),
                                                    target.request(),
                                                    participant,
                                                    ingress)
                                            : CompletableFuture.completedFuture(false)));
            return true;
        }
        return false;
    }

    private static IngressRoute instanceIngress(ZLinkServiceM6BWireCodec.SpotRouteFence route) {
        return new IngressRoute(
                ZLinkPlacementObjectKind.INSTANCE_SPOT,
                route.spotId(),
                route.spotGeneration(),
                route.targetNodeRid(),
                route.targetNodeGeneration(),
                route.authorityOwnerGeneration(),
                route.ownerLeaseGeneration(),
                null);
    }

    @Override
    public boolean handleSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return handleSpot(
                source,
                header,
                metadata,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                parts,
                contentType,
                reply,
                failure,
                null);
    }

    @Override
    public boolean handleSpot(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.SpotMessage header,
            MetadataFrame metadata,
            Supplier<WireRecord> acceptedJournalRecord,
            int acceptedJournalRecordSizeHint,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable admitted) {
        var route = header.target();
        var ingress =
                new IngressRoute(
                        ZLinkPlacementObjectKind.USER_SPOT,
                        route.spotId(),
                        route.spotGeneration(),
                        route.targetNodeRid(),
                        route.targetNodeGeneration(),
                        route.authorityOwnerGeneration(),
                        route.ownerLeaseGeneration(),
                        null);
        return handleSpotIngress(
                ingress,
                source,
                acceptedJournalRecord,
                reply,
                failure,
                () -> parts.forEach(Message::close),
                admitted);
    }

    private boolean handleSpotIngress(
            IngressRoute ingress,
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            Supplier<WireRecord> acceptedJournalRecord,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable release,
            Runnable admitted) {
        for (TargetStage target : stages.values()) {
            var participant =
                    ingress.participant(target.request(), source, target.authority() != null);
            if (participant == null) continue;
            var confirmation = ingress.confirmation(participant);
            if (!staging.acceptSpotIngress(
                    target.staged(), acceptedJournalRecord, reply, failure, confirmation)) {
                return false;
            }
            release.run();
            confirmIngress(
                    target.authority(),
                    target.request(),
                    participant,
                    ingress,
                    source,
                    confirmation,
                    failure,
                    admitted);
            return true;
        }
        return false;
    }

    @Override
    public boolean handleActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return handleActor(
                source, header, acceptedJournalRecord, parts, contentType, reply, failure, null);
    }

    @Override
    public boolean handleActor(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            String contentType,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable admitted) {
        var route = header.target();
        var ingress =
                new IngressRoute(
                        ZLinkPlacementObjectKind.ACTOR,
                        route.actor().actorId(),
                        route.actor().generation(),
                        route.actor().nodeRid(),
                        route.targetNodeGeneration(),
                        route.authorityOwnerGeneration(),
                        route.ownerLeaseGeneration(),
                        header);
        for (ActorTargetStage target : actorStages.values()) {
            var participant =
                    ingress.participant(
                            target.request(),
                            source,
                            target.authority() != null && target.directAdmission() == null);
            if (participant == null) continue;
            var confirmation = ingress.confirmation(participant);
            if (!actorStaging.acceptIngress(
                    target.staged(), acceptedJournalRecord, reply, failure, confirmation)) {
                return false;
            }
            parts.forEach(Message::close);
            confirmIngress(
                    target.authority(),
                    target.request(),
                    participant,
                    ingress,
                    source,
                    confirmation,
                    failure,
                    admitted);
            return true;
        }
        for (TargetStage target : stages.values()) {
            var participant =
                    ingress.participant(target.request(), source, target.authority() != null);
            if (participant == null) continue;
            var confirmation = ingress.confirmation(participant);
            if (confirmation == null
                    && acceptJoinIngress(
                            header, acceptedJournalRecord, parts, reply, failure, admitted)) {
                return true;
            }
            if (!staging.acceptActorIngress(
                    target.staged(),
                    ingress.objectId(),
                    acceptedJournalRecord,
                    reply,
                    failure,
                    confirmation)) {
                return false;
            }
            parts.forEach(Message::close);
            confirmIngress(
                    target.authority(),
                    target.request(),
                    participant,
                    ingress,
                    source,
                    confirmation,
                    failure,
                    admitted);
            return true;
        }
        return acceptJoinIngress(header, acceptedJournalRecord, parts, reply, failure, admitted);
    }

    private boolean acceptJoinIngress(
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            List<Message> parts,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            Runnable admitted) {
        if (actorJoin == null
                || !tryRouteActorIngressToPrewarm(header, acceptedJournalRecord, reply, failure)) {
            return false;
        }
        parts.forEach(Message::close);
        if (admitted != null) admitted.run();
        return true;
    }

    /**
     * Routes one Actor ingress arrival through the canonical Actor Join prewarm registry (spec 15
     * §4.2) when no real stage is installed in {@link #actorStages} yet. Delivers straight into the
     * real stage if PREPARE raced ahead and installed one between the caller's {@code actorStages}
     * lookup and this call, parks the arrival in the relocation temporary queue if only the
     * admission-time placeholder exists, or returns {@code false} if no attempt exists for the
     * object at all. Only ActorId + ObjectGeneration are known at admission time — the full
     * source/authority fence is not verified against a parked or racing-delivery arrival, matching
     * what the spec's prewarm phase itself has available.
     */
    private boolean tryRouteActorIngressToPrewarm(
            ZLinkServiceM6BWireCodec.ActorMessage header,
            Supplier<WireRecord> acceptedJournalRecord,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        var actor = header.target().actor();
        var route =
                actorJoin.routeIngress(
                        actor.actorId(),
                        actor.generation(),
                        () ->
                                new ZLinkActorJoinPrewarmRegistry.ParkedMessage(
                                        acceptedJournalRecord.get(), reply, failure));
        return route != ZLinkActorJoinPrewarmRegistry.IngressRoute.NOT_FOUND;
    }

    private void confirmIngress(
            TargetIngressAuthority authority,
            ZLinkSpotRetireControl.StageRequest stage,
            ZLinkSpotRetireControl.ParticipantFence participant,
            IngressRoute ingress,
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            CompletableFuture<Boolean> confirmation,
            Consumer<Throwable> failure,
            Runnable admitted) {
        if (confirmation == null) {
            if (admitted != null) admitted.run();
            return;
        }
        confirmIngress(
                ingress,
                source.sourceNodeRid(),
                confirmation,
                failure,
                admitted,
                confirmTargetIngress(authority, stage, participant, ingress));
    }

    private static void confirmIngress(
            IngressRoute ingress,
            RoutingId sourceNodeRid,
            CompletableFuture<Boolean> confirmation,
            Consumer<Throwable> failure,
            Runnable admitted,
            CompletionStage<Boolean> read) {
        read.whenComplete(
                (confirmed, readFailure) -> {
                    if (readFailure != null || !Boolean.TRUE.equals(confirmed)) {
                        try {
                            if (failure != null)
                                failure.accept(ingress.rejection(sourceNodeRid, readFailure));
                        } finally {
                            confirmation.complete(false);
                        }
                    } else {
                        try {
                            if (admitted != null) admitted.run();
                        } finally {
                            confirmation.complete(true);
                        }
                    }
                });
    }

    private CompletionStage<Boolean> confirmTargetIngress(
            TargetIngressAuthority authority,
            ZLinkSpotRetireControl.StageRequest stage,
            ZLinkSpotRetireControl.ParticipantFence participant,
            IngressRoute ingress) {
        try {
            return coordinator.confirmTargetIngress(
                    authority,
                    new ZLinkAggregateFence(
                            stage.fence().aggregateId(), stage.fence().aggregateGeneration()),
                    new ZLinkLocationOwnerToken(
                            stage.targetOwnerId(), stage.targetOwnerLeaseGeneration()),
                    new ZLinkLocationOwnerToken(
                            stage.sourceOwnerId(), stage.sourceOwnerLeaseGeneration()),
                    new ZLinkMeshNodeDescriptorKey(stage.meshName(), stage.targetNodeRid()),
                    stage.targetNodeGeneration(),
                    stage.sourceNodeRid(),
                    stage.sourceNodeGeneration(),
                    new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                            participant.authorityKey(),
                            participant.objectGeneration(),
                            participant.sourceAuthorityOwnerGeneration()),
                    ingress.authorityGeneration(),
                    OPEN);
        } catch (RuntimeException rejected) {
            return CompletableFuture.failedFuture(rejected);
        }
    }

    private record IngressRoute(
            ZLinkPlacementObjectKind kind,
            String objectId,
            long objectGeneration,
            RoutingId nodeRid,
            long nodeGeneration,
            long authorityGeneration,
            long ownerLeaseGeneration,
            ZLinkServiceM6BWireCodec.ActorMessage actorMessage) {
        ZLinkSpotRetireControl.ParticipantFence participant(
                ZLinkSpotRetireControl.StageRequest stage,
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                boolean acceptDirect) {
            if (!stage.targetNodeRid().equals(nodeRid)
                    || stage.targetNodeGeneration() != nodeGeneration
                    || stage.targetOwnerLeaseGeneration() != ownerLeaseGeneration) return null;
            for (var member : stage.participants()) {
                if (matchesKind(member.objectKind())
                        && member.objectId().equals(objectId)
                        && member.objectGeneration() == objectGeneration
                        && (acceptDirect
                                        && authorityGeneration
                                                > member.sourceAuthorityOwnerGeneration()
                                        && movesBoundSession(stage, source)
                                || source != null
                                        && authorityGeneration
                                                == member.sourceAuthorityOwnerGeneration()
                                        && stage.sourceNodeRid().equals(source.sourceNodeRid())
                                        && stage.sourceNodeGeneration()
                                                == source.sourceNodeGeneration()
                                        && stage.sourceOwnerId().equals(source.ownerId())
                                        && stage.sourceOwnerLeaseGeneration()
                                                == source.ownerLeaseGeneration())) {
                    return member;
                }
            }
            return null;
        }

        /**
         * The replay does not look at the Session again, so a message with the committed generation
         * must belong to the binding that moves with its Actor.
         */
        private boolean movesBoundSession(
                ZLinkSpotRetireControl.StageRequest stage,
                ZLinkInternalMeshNode.PeerAuthorityFence source) {
            if (actorMessage == null || actorMessage.boundSession() == null) return true;
            var tail = actorMessage.boundSession();
            var route =
                    ZLinkMovingSessions.find(
                            stage.sessionRoutes(),
                            objectId,
                            tail.sourceSessionRid(),
                            tail.sourceBindingGeneration());
            // Only the Session owner sends the first hop.
            return route != null
                    && (actorMessage.messageFollowHopCount() != 0
                            || route.sessionOwnerNodeRid().equals(source.sourceNodeRid())
                                    && route.sessionOwnerNodeGeneration()
                                            == source.sourceNodeGeneration());
        }

        private boolean matchesKind(int objectKind) {
            return kind == ZLinkPlacementObjectKind.USER_SPOT
                    ? objectKind != ZLinkPlacementObjectKind.ACTOR.value()
                    : objectKind == kind.value();
        }

        CompletableFuture<Boolean> confirmation(
                ZLinkSpotRetireControl.ParticipantFence participant) {
            return authorityGeneration == participant.sourceAuthorityOwnerGeneration()
                    ? null
                    : new CompletableFuture<>();
        }

        Throwable rejection(RoutingId sourceNodeRid, Throwable cause) {
            boolean local = nodeRid.equals(sourceNodeRid);
            var failureKind =
                    local
                            ? ZLinkFrameworkErrorKind.NOT_FOUND
                            : kind == ZLinkPlacementObjectKind.ACTOR
                                    ? ZLinkFrameworkErrorKind.UNAVAILABLE
                                    : ZLinkFrameworkErrorKind.INVALID_OPERATION;
            int code =
                    (int)
                            (kind == ZLinkPlacementObjectKind.ACTOR
                                    ? local
                                            ? FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE
                                            : FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE
                                    : local
                                            ? FRAMEWORK_ERROR_CODE_SPOT_ROUTE_NOT_FOUND_VALUE
                                            : FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE);
            return ZLinkRequestFailureMapping.receivedFailure(
                    failureKind,
                    "target relocation authority does not match the request",
                    code,
                    ZLinkFrameworkErrorOrigin.frameworkMetadata(),
                    cause);
        }
    }

    private ZLinkUserSpotAggregateStagingOwner.JournalReplayer productionReplayer(
            TargetStage target,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkTargetRelocationReplies completions) {
        if (relocationClient == null) {
            return fallbackReplayer;
        }
        return new ZLinkAcceptedJournalReplayer(
                record -> staging.replaySpot(target.staged(), record),
                record -> staging.replayActor(target.staged(), record),
                productionReplyRelay(request, completions));
    }

    ZLinkAcceptedJournalReplayer.ReplyRelay productionReplyRelay(
            ZLinkSpotRetireControl.StageRequest request, ZLinkTargetRelocationReplies completions) {
        return new ZLinkAcceptedJournalReplayer.ReplyRelay() {
            @Override
            public ZLinkBindingSubmissions.Relay reserveActorReply(
                    ZLinkActorAcceptedJournal.Record record) {
                var binding = actorReplyBinding(request, record);
                return binding == null ? null : relocationClient.reserveReply(binding);
            }

            @Override
            public CompletionStage<Void> completeSpot(
                    ZLinkSpotAcceptedJournal.Record record,
                    long acceptedSequence,
                    List<byte[]> reply,
                    Throwable failure) {
                RoutingId sourceNode =
                        record.routingId()
                                .orElseThrow(
                                        () ->
                                                new IllegalStateException(
                                                        "accepted request source node is"
                                                                + " unavailable"));
                var participant =
                        participant(
                                request,
                                request.spotId(),
                                false,
                                record.requestSequence().orElse(0L));
                CanonicalReplyPayload payload = null;
                if (failure == null && record.requestSequence().isPresent()) {
                    if (reply.isEmpty() || record.parts().isEmpty()) {
                        return CompletableFuture.failedFuture(
                                new IllegalStateException(
                                        "canonical Spot request must produce a reply"));
                    }
                    if (reply.size() == 1) {
                        payload =
                                new CanonicalReplyPayload(
                                        new String(
                                                record.parts().getFirst(), StandardCharsets.UTF_8),
                                        LEGACY_JSON_CONTENT_TYPE,
                                        reply.getFirst());
                    } else {
                        var parts = reply.stream().map(Message::from).toList();
                        try {
                            var multipart =
                                    ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(parts);
                            payload =
                                    new CanonicalReplyPayload(
                                            multipart.packetName(),
                                            multipart.contentType(),
                                            multipart.payload());
                        } finally {
                            parts.forEach(Message::close);
                        }
                    }
                }
                var canonicalPayload = payload;
                return completeCanonicalReplay(
                        request,
                        completions,
                        participant,
                        acceptedSequence,
                        record.operationHigh(),
                        record.operationLow(),
                        record.requestSequence().orElse(0L),
                        record.sourceOwnerId(),
                        record.sourceOwnerLeaseGeneration(),
                        sourceNode,
                        record.sourceNodeGeneration(),
                        () -> canonicalPayload,
                        failure,
                        sourceReplies == null
                                        || !sourceReplies.dispatchErrorsEnabled()
                                        || record.parts().isEmpty()
                                ? null
                                : new String(record.parts().getFirst(), StandardCharsets.UTF_8),
                        null,
                        null);
            }

            @Override
            public CompletionStage<Void> completeActor(
                    ZLinkActorAcceptedJournal.Record record,
                    long acceptedSequence,
                    Optional<byte[]> reply,
                    Throwable failure) {
                return completeActor(
                        record, acceptedSequence, reply, failure, reserveActorReply(record));
            }

            @Override
            public CompletionStage<Void> completeActor(
                    ZLinkActorAcceptedJournal.Record record,
                    long acceptedSequence,
                    Optional<byte[]> reply,
                    Throwable failure,
                    ZLinkBindingSubmissions.Relay reservation) {
                return completeCanonicalReplay(
                        request,
                        completions,
                        participant(
                                request, record.actorId(), true, record.replyRouteId().orElse(0L)),
                        acceptedSequence,
                        record.operationHigh(),
                        record.operationLow(),
                        record.replyRouteId().orElse(0L),
                        record.sourceOwnerId(),
                        record.sourceOwnerLeaseGeneration(),
                        record.sourceNodeRid(),
                        record.sourceNodeGeneration(),
                        () ->
                                (reply == null ? Optional.<byte[]>empty() : reply)
                                        .map(bytes -> canonicalActorReply(record, bytes))
                                        .orElse(null),
                        failure,
                        record.header().name(),
                        actorReplyBinding(request, record),
                        reservation);
            }
        };
    }

    private static ZLinkSpotRetireControl.SessionRouteFence actorReplyBinding(
            ZLinkSpotRetireControl.StageRequest request, ZLinkActorAcceptedJournal.Record record) {
        return record.sourceSessionRid() == null || record.replyRouteId().isEmpty()
                ? null
                : ZLinkMovingSessions.find(
                        request.sessionRoutes(),
                        record.actorId(),
                        record.sourceSessionRid(),
                        record.sourceBindingGeneration());
    }

    private static CanonicalReplyPayload canonicalActorReply(
            ZLinkActorAcceptedJournal.Record record, byte[] bytes) {
        var request = record.header();
        return new CanonicalReplyPayload(
                request.name(),
                BINARY_CONTENT_TYPE,
                ActorPacketFrames.encodeReplayedReply(request, bytes));
    }

    private CompletionStage<Void> completeCanonicalReplay(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkTargetRelocationReplies completions,
            ParticipantSlot participant,
            long acceptedSequence,
            long operationHigh,
            long operationLow,
            long replyRouteId,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            Supplier<CanonicalReplyPayload> payload,
            Throwable failure,
            String packetName,
            ZLinkSpotRetireControl.SessionRouteFence binding,
            ZLinkBindingSubmissions.Relay reservation) {
        boolean actor = participant.fence().objectKind() == ZLinkPlacementObjectKind.ACTOR.value();
        var place =
                reservation != null || binding == null
                        ? reservation
                        : relocationClient.reserveReply(binding);
        try {
            CanonicalReplyPayload canonicalPayload = payload.get();
            if (replyRouteId != 0 && canonicalPayload == null && failure == null) {
                throw new IllegalStateException(
                        "canonical request replay produced no terminal payload");
            }
            if (failure != null && sourceReplies != null && sourceReplies.dispatchErrorsEnabled()) {
                sourceReplies.reportDispatchError(
                        DispatchFailureReport.of(
                                        actor
                                                ? ZLinkDispatchErrorSurface.SPOT_ACTOR
                                                : ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                        actor
                                                ? (replyRouteId == 0
                                                        ? ZLinkDispatchMessageKind.ACTOR_SEND
                                                        : ZLinkDispatchMessageKind.ACTOR_REQUEST)
                                                : (replyRouteId == 0
                                                        ? ZLinkDispatchMessageKind.SEND
                                                        : ZLinkDispatchMessageKind.REQUEST),
                                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                        replyRouteId == 0
                                                ? ZLinkDispatchErrorAction.DROP
                                                : ZLinkDispatchErrorAction.REPLY_ERROR)
                                .packetName(packetName)
                                .spotId(request.spotId())
                                .actorId(actor ? participant.fence().objectId() : null)
                                .sourceRid(sourceNodeRid)
                                .correlationId(
                                        replyRouteId == 0 ? null : Long.toString(replyRouteId))
                                .error(failure));
            }
            if (replyRouteId == 0) {
                if (place != null) place.discard();
                return CompletableFuture.completedFuture(null);
            }
            int[] terminal =
                    failure == null
                            ? null
                            : ZLinkRequestFailureMapping.outgoing(
                                    failure instanceof ZLinkFrameworkException framework
                                            ? framework.kind()
                                            : ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                                    ZLinkRequestFailureMapping.causeCode(failure));
            var completion =
                    new CanonicalReply(
                            operationHigh,
                            operationLow,
                            sourceOwnerId,
                            sourceOwnerLeaseGeneration,
                            sourceNodeRid,
                            sourceNodeGeneration,
                            acceptedSequence,
                            terminal == null ? RequestResult.OK.value() : terminal[0],
                            terminal == null ? FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE : terminal[1],
                            failure == null ? canonicalPayload : null);
            var delivery =
                    completions.complete(
                            entry(request, participant, completion),
                            () ->
                                    entry(
                                            request,
                                            participant,
                                            new CanonicalReply(
                                                    operationHigh,
                                                    operationLow,
                                                    sourceOwnerId,
                                                    sourceOwnerLeaseGeneration,
                                                    sourceNodeRid,
                                                    sourceNodeGeneration,
                                                    acceptedSequence,
                                                    RequestResult.INTERNAL_ERROR.value(),
                                                    FRAMEWORK_ERROR_CODE_REQUEST_FAILED_VALUE,
                                                    null)),
                            row -> sendStored(row, place));
            return delivery.whenComplete(
                    (ignored, relayFailure) -> {
                        if (place != null) place.discard();
                        if (relayFailure != null
                                && sourceReplies != null
                                && sourceReplies.dispatchErrorsEnabled()) {
                            sourceReplies.reportDispatchError(
                                    DispatchFailureReport.of(
                                                    ZLinkDispatchErrorSurface.SPOT_ROUTE,
                                                            ZLinkDispatchMessageKind.RESPONSE,
                                                    ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                                                            ZLinkDispatchErrorAction.FAIL_CALLER)
                                            .packetName(packetName)
                                            .spotId(request.spotId())
                                            .actorId(actor ? participant.fence().objectId() : null)
                                            .sourceRid(sourceNodeRid)
                                            .correlationId(Long.toString(replyRouteId))
                                            .error(relayFailure));
                        }
                    });
        } catch (RuntimeException | Error replayFailure) {
            if (place != null) place.discard();
            return CompletableFuture.failedFuture(replayFailure);
        }
    }

    private ZLinkServiceRelocationWireCodec.ReplyRelay canonicalRelay(
            ZLinkSpotRetireControl.StageRequest request,
            ParticipantSlot participant,
            CanonicalReply completion) {
        var coordinatorFence =
                new ZLinkServiceRelocationWireCodec.CoordinatorFence(
                        request.targetOwnerId(),
                        request.targetOwnerLeaseGeneration(),
                        localNodeRid,
                        localNodeGeneration,
                        request.fence().aggregateId().toString());
        return new ZLinkServiceRelocationWireCodec.ReplyRelay(
                new ZLinkServiceRelocationWireCodec.Operation(
                        completion.operationHigh(), completion.operationLow()),
                participant.replyRouteId(),
                new ZLinkServiceRelocationWireCodec.RelocationId(
                        request.fence().aggregateId().getMostSignificantBits(),
                        request.fence().aggregateId().getLeastSignificantBits()),
                request.fence().aggregateGeneration(),
                coordinatorFence,
                participant.id(),
                completion.sequence(),
                completion.terminalResult(),
                completion.failureCode());
    }

    private ZLinkRelocationReplyRow entry(
            ZLinkSpotRetireControl.StageRequest request,
            ParticipantSlot participant,
            CanonicalReply result) {
        var payload = result.payload();
        var descriptor =
                payload == null
                        ? null
                        : zlink.framework.service.v1.ServiceWireV1.PayloadDescriptor.newBuilder()
                                .setPacketName(payload.packetName())
                                .setContentType(payload.contentType())
                                .build();
        return replyRow(
                request,
                participant,
                result.operationHigh(),
                result.operationLow(),
                result.sourceOwnerId(),
                result.sourceOwnerLeaseGeneration(),
                result.sourceNodeRid(),
                result.sourceNodeGeneration(),
                State.PENDING,
                relocationWire.encodeStoredReply(
                        new ZLinkServiceRelocationWireCodec.StoredReply(
                                canonicalRelay(request, participant, result),
                                descriptor,
                                payload == null ? null : payload.bytes())));
    }

    private static ZLinkRelocationReplyRow replyRow(
            ZLinkSpotRetireControl.StageRequest request,
            ParticipantSlot participant,
            long operationHigh,
            long operationLow,
            String sourceOwner,
            long sourceLease,
            RoutingId sourceNode,
            long sourceGeneration,
            State state,
            byte[] reply) {
        return new ZLinkRelocationReplyRow(
                request.fence().aggregateId(),
                participant.fence().authorityKey(),
                new Source(sourceOwner, sourceLease, sourceNode.toHex(), sourceGeneration),
                HexFormat.of().toHexDigits(operationHigh)
                        + HexFormat.of().toHexDigits(operationLow),
                Long.toUnsignedString(participant.replyRouteId()),
                new ZLinkLocationOwnerToken(
                        request.targetOwnerId(), request.targetOwnerLeaseGeneration()),
                state,
                reply);
    }

    CompletionStage<State> sendStored(ZLinkRelocationReplyRow entry) {
        return sendStored(entry, null);
    }

    private CompletionStage<State> sendStored(
            ZLinkRelocationReplyRow entry, ZLinkBindingSubmissions.Relay place) {
        var stored = relocationWire.decodeStoredReply(entry.reply());
        var source = entry.source();
        var expectedSource =
                new ZLinkServiceRelocationWireCodec.RequestSourceFence(
                        source.ownerId(),
                        source.leaseGeneration(),
                        RoutingId.fromHex(source.nodeRid()),
                        source.nodeGeneration());
        return ZLinkBindingSubmissions.submitRelay(
                        place,
                        (submitted, currentAttempt) ->
                                relocationClient.relayCanonicalReply(
                                        expectedSource.nodeRid(),
                                        expectedSource,
                                        stored,
                                        routeTimeout,
                                        submitted,
                                        currentAttempt))
                .thenApply(
                        ack ->
                                ack.status() == ReplyRelayAck.TERMINAL_RECEIVED
                                        ? State.TERMINAL_RECEIVED
                                        : State.ALREADY_TERMINAL);
    }

    private static ParticipantSlot participant(
            ZLinkSpotRetireControl.StageRequest request,
            String objectId,
            boolean actor,
            long replyRouteId) {
        for (int index = 0; index < request.participants().size(); index++) {
            var candidate = request.participants().get(index);
            if (candidate.objectId().equals(objectId)
                    && (candidate.objectKind() == ZLinkPlacementObjectKind.ACTOR.value())
                            == actor) {
                return new ParticipantSlot(index + 1L, candidate, replyRouteId);
            }
        }
        throw new IllegalStateException("relocation participant is absent: " + objectId);
    }

    private record ParticipantSlot(
            long id, ZLinkSpotRetireControl.ParticipantFence fence, long replyRouteId) {}

    private CompletionStage<Void> switchSessionRoutes(
            ZLinkSpotRetireControl.StageRequest request, Map<String, Long> generations) {
        if (request.sessionRoutes().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        if (sessionRoutes == null || routeTimeout.isZero() || routeTimeout.isNegative()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("bound Session route switch runtime is unavailable"));
        }
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (ZLinkSpotRetireControl.SessionRouteFence route : request.sessionRoutes()) {
            String authorityKey =
                    request.participants().stream()
                            .filter(participant -> participant.objectId().equals(route.actorId()))
                            .map(ZLinkSpotRetireControl.ParticipantFence::authorityKey)
                            .findFirst()
                            .orElseThrow(
                                    () ->
                                            new IllegalStateException(
                                                    "session route participant"
                                                            + " is absent: "
                                                            + route.actorId()));
            long targetOwnerGeneration = generations.getOrDefault(authorityKey, 0L);
            var command = routeCommand(request, route, targetOwnerGeneration);
            chain =
                    chain.thenCompose(
                            ignored -> sendSessionRouteBestEffort(route.actorId(), command));
        }
        return chain;
    }

    private CompletionStage<Void> sendSessionRouteBestEffort(
            String actorId, ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        // Post-commit Session route delivery does not roll back committed ownership or block
        // target publication (spec 02-session-actor-binding §8.1, 05-host-relocation-flow §9,
        // 05-spot-actor-membership): if the Session host never receives command 44, it settles
        // the connection on seal timeout while the target remains owner and opens dispatch.
        CompletionStage<Void> sent;
        try {
            sent = sessionRoutes.sendRoute(command);
        } catch (RuntimeException failure) {
            logSessionRouteFailure(actorId, failure);
            return CompletableFuture.completedFuture(null);
        }
        return sent.exceptionally(
                failure -> {
                    logSessionRouteFailure(actorId, failure);
                    return null;
                });
    }

    private void logSessionRouteFailure(String actorId, Throwable failure) {
        ZLinkTelemetryOwner.log(
                telemetryHost,
                LOGGER,
                java.util.logging.Level.WARNING,
                () ->
                        "Post-commit Session route switch failed for Actor "
                                + actorId
                                + "; continuing target publication while Session owner settles on"
                                + " seal timeout: "
                                + failure,
                null);
    }

    private static ZLinkServiceM6BWireCodec.SessionRelocationRoute routeCommand(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkSpotRetireControl.SessionRouteFence route,
            long targetOwnerGeneration) {
        if (targetOwnerGeneration <= 0) {
            throw new IllegalArgumentException("session route target owner generation is invalid");
        }
        return new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                new ZLinkServiceM6BWireCodec.RelocationIdentity(
                        request.fence().aggregateId().getMostSignificantBits(),
                        request.fence().aggregateId().getLeastSignificantBits()),
                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                        request.sourceOwnerId(),
                        request.sourceOwnerLeaseGeneration(),
                        request.sourceNodeRid(),
                        request.sourceNodeGeneration(),
                        route.sourceAuthorityStoreVersion()),
                ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                new ZLinkServiceM6BWireCodec.ActorIdentity(
                        route.actorId(), route.actorObjectGeneration()),
                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                        route.sessionOwnerNodeRid(),
                        route.sessionOwnerNodeGeneration(),
                        route.sessionOwnerId(),
                        route.sessionOwnerLeaseGeneration(),
                        route.sessionRid(),
                        route.bindingGeneration()),
                ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                route.sourceAuthorityOwnerGeneration(),
                targetOwnerGeneration,
                request.targetNodeRid(),
                request.targetNodeGeneration(),
                request.targetOwnerLeaseGeneration());
    }

    @Override
    public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
        if (isStandaloneActor(request)) {
            return abortActor(request);
        }
        TargetStage target = requireStage(request);
        return staging.discard(target.staged())
                .thenRun(
                        () -> {
                            stages.remove(request.fence(), target);
                        });
    }

    @Override
    public long currentOwnerGeneration(
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            boolean actor,
            String objectId,
            long objectGeneration,
            long ownerGeneration) {
        return origins.ownerGeneration(source, actor, objectId, objectGeneration, ownerGeneration);
    }

    @Override
    public void objectEnded(boolean actor, String objectId, long objectGeneration) {
        origins.forgetObject(actor, objectId, objectGeneration);
    }

    @Override
    public void messageFollowEnded(UUID relocationId) {
        origins.forgetRelocation(relocationId);
    }

    private void validateTarget(ZLinkSpotRetireControl.StageRequest request) {
        if (!request.targetNodeRid().equals(localNodeRid)
                || request.targetNodeGeneration() != localNodeGeneration) {
            throw new IllegalArgumentException("relocation target node fence is stale");
        }
    }

    private CompletionStage<Void> stageActor(
            ZLinkSpotRetireControl.StageRequest request, TargetIngressAuthority authority) {
        if (actorStaging == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("standalone Actor relocation target is unavailable"));
        }
        var participant = request.participants().getFirst();
        request.payload()
                .envelope()
                .journal()
                .forEach(
                        work ->
                                ZLinkAcceptedJournalReplayer.requireReplayable(
                                        "actor:" + participant.objectId(), work.frozenRecord()));
        var targetRequest =
                new ZLinkStandaloneActorRelocationStagingOwner.Request(
                        request.fence().aggregateId(),
                        participant.objectId(),
                        participant.stableType(),
                        participant.objectGeneration(),
                        participant.sourceAuthorityOwnerGeneration(),
                        participant.restoreSnapshot(),
                        request.spotId());
        ZLinkActorJoinRelocationPort.Admission directAdmission =
                actorJoin == null ? null : actorJoin.findAdmission(request).orElse(null);
        CompletionStage<ZLinkActorJoinCanonicalAdapter.PreviousMembership> previous =
                directAdmission == null
                        ? CompletableFuture.completedFuture(null)
                        : readPreviousMembership(request, participant);
        return previous.thenCompose(
                previousMembership ->
                        stageStandaloneActor(
                                request,
                                targetRequest,
                                request.payload().envelope(),
                                authority,
                                directAdmission,
                                previousMembership));
    }

    private CompletionStage<Void> publishActor(
            ZLinkSpotRetireControl.StageRequest request, ZLinkTargetRelocationReplies completions) {
        ActorTargetStage target = requireActorStage(request);
        if (target.directAdmission() != null) {
            target.publishRequested().complete(completions);
            return target.joinPublished();
        }
        var participant = request.participants().getFirst();
        var prepared = target.authority().prepared().get();
        return readTargetAuthoritiesAfterCommit(prepared)
                .thenCompose(
                        snapshots -> {
                            Map<String, Long> generations = ownerGenerations(snapshots);
                            origins.remember(request, generations);
                            actorStaging.setCommittedAuthority(
                                    target.staged(), snapshots.get(participant.authorityKey()));
                            var sessions = movingSessions.apply(request);
                            actorStaging.setMovingSessions(target.staged(), sessions);
                            long targetOwnerGeneration =
                                    requireGeneration(generations, participant.authorityKey());
                            var backlog =
                                    actorStaging.closeDurableBacklog(
                                            target.staged(),
                                            request.payload().envelope(),
                                            productionActorReplayer(target, request, completions));
                            return actorStaging
                                    .drainAndPublish(backlog, targetOwnerGeneration)
                                    .thenCompose(
                                            ignored ->
                                                    sessions.install(
                                                            Map.of(
                                                                    participant.objectId(),
                                                                    targetOwnerGeneration)))
                                    .thenCompose(
                                            ignored ->
                                                    switchSessionRoutes(
                                                            target.request(), generations))
                                    .thenCompose(
                                            ignored ->
                                                    openPublishedActor(prepared, request, target));
                        });
    }

    private CompletionStage<Void> publishDirectJoinActor(
            ZLinkSpotRetireControl.StageRequest request,
            ActorTargetStage target,
            ZLinkTargetRelocationReplies completions) {
        var participant = request.participants().getFirst();
        var preparedAuthority = target.authority().prepared().get();
        var targetOwner = preparedAuthority.request().targetOwner();
        var targetOwnerGeneration = new AtomicLong();
        return ZLinkSerialExecutionQueue.yieldCurrent(
                        ZLinkHandlerStages.fromStageSupplier(
                                () -> readTargetAuthoritiesAfterCommit(preparedAuthority)))
                .thenCompose(
                        snapshots -> {
                            Map<String, Long> ownerGenerations = ownerGenerations(snapshots);
                            origins.remember(request, ownerGenerations);
                            actorStaging.setCommittedAuthority(
                                    target.staged(), snapshots.get(participant.authorityKey()));
                            actorStaging.setMovingSessions(
                                    target.staged(), movingSessions.apply(target.request()));
                            long ownerGeneration =
                                    requireGeneration(ownerGenerations, participant.authorityKey());
                            targetOwnerGeneration.set(ownerGeneration);
                            var replay =
                                    actorStaging.closeDirectJoinIngress(
                                            target.staged(), request.payload().envelope());
                            //  Spec 08-routing §3 step 5: closing the temporary queue is the switch
                            //  to existing Actor dispatch, so the admission-time registration that
                            //  routed arrivals into that queue ends here — before command 44 (spec
                            //  05 §4.2 step 8) lets the Session owner relay again. Otherwise the
                            //  first relay after the route switch is handed to the closed queue and
                            //  lost.
                            // Prefix admission may post to this gate after Actor preparation.
                            return ZLinkSerialExecutionQueue.yieldCurrent(
                                            actorStaging.replayDirectJoin(
                                                    replay,
                                                    productionActorReplayer(
                                                            target, request, completions)))
                                    .thenCompose(
                                            terminal -> {
                                                actorJoin.releasePrewarm(
                                                        request.fence().aggregateId());
                                                return ZLinkSerialExecutionQueue.yieldCurrent(
                                                                actorStaging
                                                                        .publishDirectJoinHidden(
                                                                                replay,
                                                                                ownerGeneration))
                                                        .thenCompose(
                                                                ignored ->
                                                                        ZLinkSerialExecutionQueue
                                                                                .yieldCurrent(
                                                                                        actorStaging
                                                                                                .prepareDirectJoinBoundSession(
                                                                                                        replay,
                                                                                                        target
                                                                                                                .request(),
                                                                                                        ownerGeneration)))
                                                        .thenCompose(
                                                                prepared ->
                                                                        ZLinkSerialExecutionQueue
                                                                                .yieldCurrent(
                                                                                        switchSessionRoutes(
                                                                                                target
                                                                                                        .request(),
                                                                                                ownerGenerations)))
                                                        .thenCompose(
                                                                switched ->
                                                                        ZLinkSerialExecutionQueue
                                                                                .manageCurrent(
                                                                                        actorJoin
                                                                                                .notifyTargetJoined(
                                                                                                        target
                                                                                                                .directAdmission(),
                                                                                                        target
                                                                                                                .staged())));
                                            });
                        })
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure -> {
                            if (failure != null) {
                                actorJoin.releasePrewarm(request.fence().aggregateId());
                                // Spec 05 §4 / §4.2: when stopping or lease is lost, an
                                // unpublished Actor cannot run its completion callback.
                                if (ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                                        stopDeadlineReached,
                                        this::isTargetClosing,
                                        coordinator,
                                        targetOwner)) {
                                    return CompletableFuture.failedFuture(failure);
                                }
                            }
                            if (failure != null) {
                                return finishDirectJoinPublication(target, failure);
                            }
                            actorJoin.submitSourceLeave(
                                    request,
                                    target.previousMembership(),
                                    targetOwnerGeneration.get());
                            boolean empty = completions.acceptedRows().isEmpty();
                            var dispatch = dispatchGate(preparedAuthority, empty);
                            var cleanup = startNormalization(preparedAuthority);
                            var first =
                                    empty
                                            ? preparedAuthority.firstAuthority()
                                            : preparedAuthority.firstMarker();
                            var attempt = firstAttempt(preparedAuthority, first, cleanup);
                            // A discarded Spot can reject resumption after the lease loss
                            // already stopped cleanup. Join reports the original failure (§4).
                            return ZLinkSerialExecutionQueue.yieldCurrent(attempt)
                                    .exceptionallyCompose(
                                            rejection ->
                                                    attempt.thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            rejection)))
                                    .handle((ignored, error) -> error)
                                    .thenCompose(
                                            error -> {
                                                if (error != null && isTargetClosing()) {
                                                    return CompletableFuture.failedFuture(error);
                                                }
                                                return finishDirectJoinPublication(
                                                        target, cleanupFailure(error));
                                            })
                                    .thenRun(
                                            () -> {
                                                requireDispatchLease(preparedAuthority);
                                                openActorAdmission(request, target);
                                            })
                                    .whenComplete((ignored, error) -> dispatch.complete(null))
                                    .thenCompose(
                                            ignored ->
                                                    ZLinkSerialExecutionQueue.yieldCurrent(cleanup))
                                    .exceptionallyCompose(
                                            error ->
                                                    CompletableFuture.failedFuture(
                                                            cleanupFailure(error)));
                        });
    }

    private Throwable cleanupFailure(Throwable error) {
        if (error == null) return null;
        if (!(ZLinkCanonicalRelocationStateMachine.unwrap(error)
                instanceof java.util.concurrent.CancellationException)) {
            return error;
        }
        var kind =
                sourceReplies != null && sourceReplies.isDraining()
                        ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                        : ZLinkFrameworkErrorKind.UNAVAILABLE;
        return new ZLinkFrameworkException(kind, "Actor Join cleanup stopped", error);
    }

    private CompletionStage<Void> finishDirectJoinPublication(
            ActorTargetStage target, Throwable joinedFailure) {
        var cause = ZLinkCanonicalRelocationStateMachine.unwrap(joinedFailure);
        var notification =
                ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actorJoin.notifyTargetCompletion(
                                        target.directAdmission(), target.staged(), cause));
        if (cause == null) return notification;
        return notification.handle(
                (ignored, failure) -> {
                    var callbackFailure = ZLinkCanonicalRelocationStateMachine.unwrap(failure);
                    if (callbackFailure != null && callbackFailure != cause) {
                        cause.addSuppressed(callbackFailure);
                    }
                    throw new CompletionException(cause);
                });
    }

    private CompletionStage<ZLinkActorJoinCanonicalAdapter.PreviousMembership>
            readPreviousMembership(
                    ZLinkSpotRetireControl.StageRequest request,
                    ZLinkSpotRetireControl.ParticipantFence participant) {
        if (locations == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "direct Join source authority reader is unavailable"));
        }
        return locations
                .read(participant.authorityKey(), OPEN)
                .thenApply(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.objectGeneration() != participant.objectGeneration()
                                    || snapshot.authorityOwnerGeneration()
                                            != participant.sourceAuthorityOwnerGeneration()
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .rid()
                                            .equals(request.sourceNodeRid())
                                    || snapshot.allocation().descriptorLifecycleGeneration()
                                            != request.sourceNodeGeneration()) {
                                throw new IllegalStateException(
                                        "direct Join source membership fence is stale");
                            }
                            var authority = snapshot.requireActor(participant.objectId());
                            return new ZLinkActorJoinCanonicalAdapter.PreviousMembership(
                                    authority.currentSpotId(), authority.currentSpotGeneration());
                        });
    }

    private ZLinkUserSpotAggregateStagingOwner.JournalReplayer productionActorReplayer(
            ActorTargetStage target,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkTargetRelocationReplies completions) {
        if (relocationClient == null) {
            return fallbackReplayer;
        }
        return new ZLinkAcceptedJournalReplayer(
                record ->
                        CompletableFuture.failedFuture(
                                new IllegalArgumentException(
                                        "standalone Actor root contains a Spot journal")),
                record ->
                        actorStaging
                                .replayActor(target.staged(), record)
                                .thenApply(ZLinkSpotRuntime::takeReplayPayloadBytes),
                productionReplyRelay(request, completions));
    }

    private CompletionStage<Void> openPublishedActor(
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            ZLinkSpotRetireControl.StageRequest request,
            ActorTargetStage target) {
        return openAndNormalize(
                prepared,
                null,
                target.staged()::requireExecution,
                () -> {
                    openActorAdmission(request, target);
                    return CompletableFuture.completedFuture(null);
                });
    }

    private void openActorAdmission(
            ZLinkSpotRetireControl.StageRequest request, ActorTargetStage target) {
        actorStaging.openAdmission(target.staged());
        releasePublishedActor(request, target);
    }

    CompletionStage<Void> openAndNormalize(
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            ZLinkTargetRelocationReplies directJoinReplies,
            Runnable requireExecution,
            Supplier<CompletionStage<Void>> openDispatch) {
        boolean empty = directJoinReplies != null && directJoinReplies.acceptedRows().isEmpty();
        var dispatch = dispatchGate(prepared, empty);
        var cleanup = startNormalization(prepared);
        var first = empty ? prepared.firstAuthority() : prepared.firstMarker();
        // Location runtime §8.3, committed participant cleanup, and Host relocation §14.
        var attempt = firstAttempt(prepared, first, cleanup).handle((ignored, failure) -> null);
        return ZLinkSerialExecutionQueue.yieldCurrent(attempt)
                .thenCompose(
                        ignored -> {
                            requireDispatchLease(prepared);
                            requireExecution.run();
                            return openDispatch.get();
                        })
                .whenComplete((ignored, failure) -> dispatch.complete(null))
                .thenCompose(ignored -> cleanup);
    }

    private void requireDispatchLease(ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        if (!coordinator.holdsOwnerLease(prepared.request().targetOwner())) {
            throw new java.util.concurrent.CancellationException("Target owner lease ended");
        }
    }

    private CompletableFuture<Void> dispatchGate(
            ZLinkAggregateRelocationCoordinator.Prepared prepared, boolean waitForAuthority) {
        return waitForAuthority
                ? CompletableFuture.completedFuture(null)
                : prepared.publication().deferAuthorityCleanup();
    }

    private CompletionStage<Void> startNormalization(
            ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        var owner = prepared.request().targetOwner();
        return retryAfterCommit(
                        "normalization",
                        owner,
                        cancellation -> normalizer.normalize(prepared, cancellation))
                .exceptionallyCompose(
                        failure -> {
                            var cause = ZLinkCanonicalRelocationStateMachine.unwrap(failure);
                            if (cause instanceof java.util.concurrent.CancellationException
                                    && sourceReplies != null
                                    && sourceReplies.isDraining()
                                    && !postCommitStopped(owner)) {
                                return CompletableFuture.completedFuture(null);
                            }
                            return CompletableFuture.failedFuture(cause);
                        });
    }

    private CompletionStage<Void> firstAttempt(
            ZLinkAggregateRelocationCoordinator.Prepared prepared,
            CompletableFuture<Void> first,
            CompletionStage<Void> cleanup) {
        cleanup.whenComplete(
                (ignored, failure) -> {
                    if (failure == null) first.complete(null);
                    else first.completeExceptionally(failure);
                });
        if (sourceReplies == null) return first;
        return sourceReplies
                .withinRenewTimeout(first)
                .exceptionallyCompose(
                        failure -> {
                            var cause = ZLinkCanonicalRelocationStateMachine.unwrap(failure);
                            if (!(cause instanceof java.util.concurrent.TimeoutException)) {
                                return CompletableFuture.failedFuture(cause);
                            }
                            prepared.warnOnce(cause);
                            return CompletableFuture.completedFuture(null);
                        });
    }

    private CompletionStage<Map<String, ZLinkAuthoritySnapshot>> readTargetAuthoritiesAfterCommit(
            ZLinkAggregateRelocationCoordinator.Prepared prepared) {
        return retryAfterCommit(
                "authority read",
                prepared.request().targetOwner(),
                cancellation -> coordinator.readTargetAuthorities(prepared, cancellation));
    }

    private <T> CompletionStage<T> retryAfterCommit(
            String step,
            ZLinkLocationOwnerToken targetOwner,
            java.util.function.Function<ZLinkStoreCancellation, CompletionStage<T>> operation) {
        return ZLinkCanonicalRelocationStateMachine.retryAfterCommit(
                step,
                operation,
                () -> postCommitStopped(targetOwner),
                ZLinkCanonicalRelocationStateMachine::scheduleAfter,
                telemetryHost,
                LOGGER);
    }

    private boolean postCommitStopped(ZLinkLocationOwnerToken owner) {
        return ZLinkCanonicalRelocationStateMachine.isPostCommitRetryStopped(
                stopDeadlineReached, this::isTargetClosing, coordinator, owner);
    }

    private void releasePublishedTarget(
            ZLinkSpotRetireControl.StageRequest request, TargetStage target) {
        if (!stages.remove(request.fence(), target)) {
            throw new IllegalStateException("published relocation target was already released");
        }
    }

    private void releasePublishedActor(
            ZLinkSpotRetireControl.StageRequest request, ActorTargetStage target) {
        if (!actorStages.remove(request.fence(), target)) {
            throw new IllegalStateException(
                    "published standalone Actor target was already released");
        }
    }

    private CompletionStage<Void> abortActor(ZLinkSpotRetireControl.StageRequest request) {
        ActorTargetStage target = requireActorStage(request);
        if (target.directAdmission() != null) {
            target.publishRequested()
                    .completeExceptionally(
                            new IllegalStateException("canonical Actor Join target was aborted"));
        }
        return actorStaging
                .discard(target.staged())
                .thenRun(
                        () -> {
                            actorStages.remove(request.fence(), target);
                            if (target.directAdmission() != null) {
                                //  Release the registry attempt so a later admission
                                //  for the same object does not try to abort an
                                //  already-discarded stage, and so its parked queue
                                //  (empty by now — migration already drained it) is
                                //  not left registered forever.
                                actorJoin.releasePrewarm(request.fence().aggregateId());
                            }
                        });
    }

    private ActorTargetStage requireActorStage(ZLinkSpotRetireControl.StageRequest request) {
        validateTarget(request);
        ActorTargetStage target = actorStages.get(request.fence());
        if (target == null || !target.request().equals(request)) {
            throw new IllegalStateException("standalone Actor target stage is unavailable");
        }
        return target;
    }

    private static Map<String, Long> ownerGenerations(
            Map<String, ZLinkAuthoritySnapshot> snapshots) {
        Map<String, Long> generations = new HashMap<>();
        snapshots.forEach(
                (key, snapshot) -> generations.put(key, snapshot.authorityOwnerGeneration()));
        return generations;
    }

    private static long requireGeneration(Map<String, Long> generations, String authorityKey) {
        Long generation = generations.get(authorityKey);
        if (generation == null) {
            throw new IllegalStateException(
                    "target owner generation is absent for authority key: " + authorityKey);
        }
        return generation;
    }

    private static boolean isStandaloneActor(ZLinkSpotRetireControl.StageRequest request) {
        return request.participants().size() == 1
                && request.participants().getFirst().objectKind() == 1;
    }

    private TargetStage requireStage(ZLinkSpotRetireControl.StageRequest request) {
        validateTarget(request);
        TargetStage target = stages.get(request.fence());
        if (target == null || !target.request().equals(request)) {
            throw new IllegalStateException("relocation target stage is unavailable");
        }
        return target;
    }

    private CompletionStage<Void> stageAggregate(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkUserSpotAggregateStagingOwner.Request decoded,
            TargetIngressAuthority authority) {
        return staging.stage(decoded, NOT_CANCELLED)
                .thenCompose(
                        value -> {
                            TargetStage target = new TargetStage(request, value, authority);
                            if (stages.putIfAbsent(request.fence(), target) == null) {
                                return CompletableFuture.<Void>completedFuture(null);
                            }
                            return staging.discard(value)
                                    .thenCompose(
                                            ignored ->
                                                    CompletableFuture.<Void>failedFuture(
                                                            new IllegalStateException(
                                                                    "relocation target stage"
                                                                            + " already exists")));
                        });
    }

    private CompletionStage<Void> stageStandaloneActor(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkStandaloneActorRelocationStagingOwner.Request targetRequest,
            ZLinkServiceRelocationEnvelopeCodec.Envelope payload,
            TargetIngressAuthority authority,
            ZLinkActorJoinRelocationPort.Admission directAdmission,
            ZLinkActorJoinCanonicalAdapter.PreviousMembership previousMembership) {
        boolean admittedJoin =
                directAdmission != null
                        && actorJoin != null
                        && actorJoin.hasAdmissionPermit(request.fence().aggregateId());
        return actorStaging
                .stage(targetRequest, payload, admittedJoin)
                .thenCompose(
                        staged -> {
                            ActorTargetStage target =
                                    new ActorTargetStage(
                                            request,
                                            targetRequest,
                                            staged,
                                            authority,
                                            directAdmission,
                                            previousMembership,
                                            new CompletableFuture<>(),
                                            new CompletableFuture<>());
                            if (directAdmission == null) {
                                if (actorStages.putIfAbsent(request.fence(), target) == null) {
                                    return CompletableFuture.<Void>completedFuture(null);
                                }
                                return actorStaging
                                        .discard(staged)
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.<Void>failedFuture(
                                                                new IllegalStateException(
                                                                        "standalone Actor target"
                                                                                + " stage already "
                                                                                + "exists")));
                            }
                            //  Atomic transition (spec 15 §4.2): install the real
                            //  stage, migrate every arrival parked since Accepted
                            //  into it in order, then the placeholder attempt is
                            //  live — all under the prewarm registry's monitor, so
                            //  ingress never observes a window where the object is
                            //  neither parkable nor deliverable. Throws if a newer
                            //  exact identity for the same object already evicted
                            //  this attempt (spec 15 §4.2 "이전 identity의 늦은 chunk와
                            //  Restore는 조립에 연결하지 않고 폐기한다").
                            UUID relocationId = request.fence().aggregateId();
                            SpotDispatchLine context =
                                    Objects.requireNonNull(
                                            SpotDispatchLine.from(directAdmission.targetSpot()));
                            context.postLifecycle(
                                            () ->
                                                    ZLinkSerialExecutionQueue.yieldCurrent(
                                                                    target.publishRequested())
                                                            .thenCompose(
                                                                    completions ->
                                                                            publishDirectJoinActor(
                                                                                    request,
                                                                                    target,
                                                                                    completions)))
                                    .whenComplete(
                                            (ignored, failure) -> {
                                                if (failure == null) {
                                                    target.joinPublished().complete(null);
                                                } else {
                                                    var cause =
                                                            ZLinkCanonicalRelocationStateMachine
                                                                    .unwrap(failure);
                                                    target.joinPublished()
                                                            .completeExceptionally(cause);
                                                }
                                            });
                            try {
                                actorJoin.completeMigration(
                                        relocationId,
                                        parked ->
                                                actorStaging.acceptIngress(
                                                        target.staged(),
                                                        parked.record(),
                                                        parked.reply(),
                                                        parked.failure()),
                                        () -> {
                                            if (actorStages.putIfAbsent(request.fence(), target)
                                                    != null) {
                                                throw new IllegalStateException(
                                                        "standalone Actor target stage already "
                                                                + "exists");
                                            }
                                        },
                                        () -> {
                                            //  Newer exact identity evicted this attempt
                                            //  before publish committed: tear the
                                            //  installed (not yet published) stage down.
                                            //  Never block on the discard here — the
                                            //  registry monitor must stay non-blocking.
                                            if (actorStages.remove(request.fence(), target)) {
                                                target.publishRequested()
                                                        .completeExceptionally(
                                                                new IllegalStateException(
                                                                        "canonical Actor Join"
                                                                                + " target was"
                                                                                + " superseded"));
                                                actorStaging
                                                        .discard(target.staged())
                                                        .exceptionally(
                                                                failure -> {
                                                                    ZLinkTelemetryOwner.log(
                                                                            telemetryHost,
                                                                            LOGGER,
                                                                            java.util.logging.Level
                                                                                    .WARNING,
                                                                            () ->
                                                                                    "Actor Join newest-wins"
                                                                                            + " eviction failed"
                                                                                            + " to discard the"
                                                                                            + " displaced"
                                                                                            + " stage: "
                                                                                            + failure,
                                                                            null);
                                                                    return null;
                                                                });
                                            }
                                        });
                            } catch (
                                    ZLinkActorJoinPrewarmRegistry.SupersededAttemptException
                                            superseded) {
                                target.publishRequested().completeExceptionally(superseded);
                                actorJoin.releasePrewarm(relocationId);
                                return actorStaging
                                        .discard(staged)
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.<Void>failedFuture(
                                                                ZLinkFrameworkErrorOrigin.framework(
                                                                        ZLinkFrameworkErrorKind
                                                                                .UNAVAILABLE,
                                                                        "canonical Actor Join"
                                                                                + " PREPARE was"
                                                                                + " superseded by a"
                                                                                + " newer relocation"
                                                                                + " identity",
                                                                        superseded)));
                            } catch (RuntimeException failure) {
                                target.publishRequested().completeExceptionally(failure);
                                throw failure;
                            }
                            return CompletableFuture.completedFuture(null);
                        });
    }

    @FunctionalInterface
    interface SteadyNormalizer {
        CompletionStage<Void> normalize(
                ZLinkAggregateRelocationCoordinator.Prepared prepared,
                ZLinkStoreCancellation cancellation);
    }

    private record TargetStage(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkUserSpotAggregateStagingOwner.Staged staged,
            TargetIngressAuthority authority) {}

    private record ActorTargetStage(
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkStandaloneActorRelocationStagingOwner.Request targetRequest,
            ZLinkStandaloneActorRelocationStagingOwner.Staged staged,
            TargetIngressAuthority authority,
            ZLinkActorJoinRelocationPort.Admission directAdmission,
            ZLinkActorJoinCanonicalAdapter.PreviousMembership previousMembership,
            CompletableFuture<ZLinkTargetRelocationReplies> publishRequested,
            CompletableFuture<Void> joinPublished) {}

    private record CanonicalReply(
            long operationHigh,
            long operationLow,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long sequence,
            int terminalResult,
            int failureCode,
            CanonicalReplyPayload payload) {}

    private record CanonicalReplyPayload(String packetName, String contentType, byte[] bytes) {
        private CanonicalReplyPayload {
            Objects.requireNonNull(packetName, "packetName");
            Objects.requireNonNull(contentType, "contentType");
            bytes = Objects.requireNonNull(bytes, "bytes").clone();
        }

        @Override
        public byte[] bytes() {
            return bytes.clone();
        }
    }
}
