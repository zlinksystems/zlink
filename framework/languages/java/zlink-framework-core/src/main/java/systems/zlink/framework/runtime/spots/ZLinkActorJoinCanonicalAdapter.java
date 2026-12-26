package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkStoreCancellation;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkAuthorityUnsettledAtStopException;
import systems.zlink.framework.runtime.internal.relocation.ZLinkSourcePreservedException;
import systems.zlink.framework.runtime.internal.service.ZLinkActorJoinRecoveryCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;

import java.time.Duration;
import java.time.Instant;
import java.time.InstantSource;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Direct-Join goal/profile adapter owned by the canonical relocation host. */
final class ZLinkActorJoinCanonicalAdapter implements ZLinkActorJoinRelocationPort {
    private static final Logger LOGGER =
            Logger.getLogger(ZLinkActorJoinCanonicalAdapter.class.getName());

    private static final class AdmissionEntry<T> {
        final T admission;
        final Object token;

        AdmissionEntry(T admission) {
            this(admission, new Object());
        }

        AdmissionEntry(T admission, Object token) {
            this.admission = admission;
            this.token = token;
        }
    }

    private final ZLinkActorRuntime actors;
    private final ZLinkSpotRuntime spots;
    private final ConcurrentMap<RoutingId, Lane> lanes = new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, AdmissionEntry<Admission>> admissions =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<UUID, AdmissionEntry<CanonicalAdmission>> canonicalAdmissions =
            new ConcurrentHashMap<>();
    private final ConcurrentMap<String, SourceAttempt> sources = new ConcurrentHashMap<>();
    private final ZLinkActorJoinPrewarmRegistry prewarm =
            new ZLinkActorJoinPrewarmRegistry(
                    attempt -> {
                        canonicalAdmissions.computeIfPresent(
                                attempt.relocationId(),
                                (id, entry) -> entry.token == attempt.owner() ? null : entry);
                        admissions.computeIfPresent(
                                attempt.relocationId(),
                                (id, entry) -> entry.token == attempt.owner() ? null : entry);
                    });

    ZLinkActorJoinCanonicalAdapter(ZLinkActorRuntime actors, ZLinkSpotRuntime spots) {
        this.actors = Objects.requireNonNull(actors, "actors");
        this.spots = Objects.requireNonNull(spots, "spots");
    }

    int sourceAttemptCountForTest() {
        return sources.size();
    }

    int canonicalAdmissionCountForTest() {
        return canonicalAdmissions.size();
    }

    int admissionCountForTest() {
        return admissions.size();
    }

    boolean isPrewarmEmpty() {
        return prewarm.isEmpty();
    }

    void register(
            RoutingId localNodeRid,
            ZLinkInternalMeshNode node,
            ZLinkStandaloneActorRelocationSourceBuilder source,
            ZLinkRelocationTransitionClient client,
            InstantSource sourceClock) {
        register(localNodeRid, node, source, client, sourceClock, System::nanoTime);
    }

    void register(
            RoutingId localNodeRid,
            ZLinkInternalMeshNode node,
            ZLinkStandaloneActorRelocationSourceBuilder source,
            ZLinkRelocationTransitionClient client,
            InstantSource sourceClock,
            java.util.function.LongSupplier nanoTime) {
        Lane lane = new Lane(node, source, client, sourceClock, nanoTime);
        if (lanes.putIfAbsent(localNodeRid, lane) != null) {
            throw new IllegalStateException(
                    "canonical Actor Join lane is already registered: " + localNodeRid);
        }
        node.setActorLeftHandler(this::handleActorLeft);
    }

    @Override
    public CompletionStage<Submission> relocate(Goal goal, Duration timeout) {
        Objects.requireNonNull(goal, "goal");
        Objects.requireNonNull(timeout, "timeout");
        Lane lane = lanes.get(goal.sourceActor().nodeRid());
        if (lane == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("canonical Actor Join source lane is unavailable"));
        }
        long deadline = deadline(timeout, lane.nanoTime());
        ZLinkStoreCancellation cancellation = () -> lane.nanoTime().getAsLong() - deadline >= 0;
        //  The Join deadline is also the Restore absolute deadline of its unit. Once relay
        //  readiness is accepted only authority settlement ends the Join (spec 28 §4.4).
        Instant restoreDeadline = lane.sourceClock().instant().plus(timeout);
        return lane.source()
                .prepareDirectJoin(goal, cancellation)
                .thenCompose(
                        prepared -> executeSource(lane, goal, timeout, restoreDeadline, prepared));
    }

    @Override
    public CompletionStage<Void> awaitTargetPublication(
            ZLinkBackendActorRef actor, long deadlineNanos) {
        Lane lane = lanes.get(actor.nodeRid());
        return lane == null
                ? CompletableFuture.completedFuture(null)
                : awaitTargetPublication(lane, actor, deadlineNanos, null);
    }

    private CompletionStage<Void> awaitTargetPublication(
            Lane lane, ZLinkBackendActorRef actor, long deadlineNanos, UUID missingAttempt) {
        long remaining = deadlineNanos - lane.nanoTime().getAsLong();
        if (remaining <= 0) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Prior relocation publication did not settle before the Join deadline."));
        }
        return lane.source()
                .readActorAuthority(
                        actor.actorId(), () -> lane.nanoTime().getAsLong() - deadlineNanos >= 0)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)
                                    || snapshot.objectGeneration() != actor.generation()
                                    || !snapshot.allocation()
                                            .descriptor()
                                            .rid()
                                            .equals(actor.nodeRid())
                                    || snapshot.relocation() == null
                                    || !snapshot.relocation().targetPublicationPending()) {
                                return CompletableFuture.completedFuture(null);
                            }
                            var relocationId = snapshot.relocation().relocationId();
                            if (relocationId.equals(missingAttempt)) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Prior relocation has no local publication attempt."));
                            }
                            var terminal = lane.client().targetPublication(relocationId);
                            CompletionStage<Void> wait =
                                    terminal.map(
                                                    signal ->
                                                            waitForPublication(
                                                                    signal,
                                                                    deadlineNanos,
                                                                    lane.nanoTime()))
                                            .orElseGet(
                                                    () -> CompletableFuture.completedFuture(null));
                            return wait.thenCompose(
                                    ignored ->
                                            awaitTargetPublication(
                                                    lane, actor, deadlineNanos, relocationId));
                        });
    }

    private static CompletableFuture<Void> waitForPublication(
            CompletableFuture<Void> signal, long deadlineNanos, LongSupplier nanoTime) {
        return ZLinkExecutionSubmission.orTimeout(
                        signal.copy(),
                        Math.max(0L, deadlineNanos - nanoTime.getAsLong()),
                        java.util.concurrent.TimeUnit.NANOSECONDS)
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrap(failure);
                            if (cause instanceof java.util.concurrent.TimeoutException) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                                "Prior relocation publication did not settle before the Join deadline.",
                                                cause));
                            }
                            return CompletableFuture.failedFuture(cause);
                        });
    }

    private CompletionStage<Submission> executeSource(
            Lane lane,
            Goal goal,
            Duration timeout,
            Instant restoreDeadline,
            ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource prepared) {
        var request = prepared.stageRequest();
        var owner =
                new ZLinkLocationOwnerToken(
                        request.sourceOwnerId(), request.sourceOwnerLeaseGeneration());
        var receipt =
                new SourceLeaveReceipt(
                        preparationLane(),
                        lane.sourceClock(),
                        () -> spots.ownerAdmissionDeadline(owner));
        SourceAttempt attempt = new SourceAttempt(goal, prepared, receipt);
        SourceAttempt claimed =
                sources.compute(
                        goal.sourceActor().actorId(),
                        (actorId, current) ->
                                current == null || current.committed().isDone()
                                        ? attempt
                                        : current);
        if (claimed != attempt) {
            return prepared.resumeRejected()
                    .whenComplete((ignored, failure) -> prepared.metrics.complete(null, false))
                    .thenCompose(
                            ignored ->
                                    CompletableFuture.failedFuture(
                                            new IllegalStateException(
                                                    "canonical Actor Join source is already"
                                                            + " active")));
        }
        return ZLinkRelocationHandOff.run(
                lane.client(),
                request,
                settlement -> prepared.relayCapturedIngress(lane.client(), timeout, settlement),
                timeout,
                restoreDeadline,
                prepared.metrics,
                failure -> reportStopDeadline(goal, request, failure),
                receipt,
                prepared::resumeRejected,
                prepared::abort,
                (restore, cause) ->
                        this.<Submission>restoreSource(attempt, restore, cause, null)
                                .exceptionallyCompose(
                                        failure ->
                                                releaseFailedSettlement(attempt, unwrap(failure))),
                prepared::releaseUnsettled,
                settlement -> settleSource(attempt, settlement.outcome(), lane.sourceClock()),
                settled -> {
                    CompletionStage<Void> cleanup =
                            settled.exceptionallyCompose(
                                    cause -> releaseFailedSettlement(attempt, unwrap(cause)));
                    return CompletableFuture.completedFuture(
                            new Submission(
                                    new ZLinkBackendActorRef(
                                            goal.targetNodeRid(),
                                            goal.sourceActor().actorId(),
                                            goal.sourceActor().generation()),
                                    cleanup));
                });
    }

    private void reportStopDeadline(
            Goal goal,
            ZLinkSpotRetireControl.StageRequest request,
            ZLinkAuthorityUnsettledAtStopException failure) {
        var trace = spots.dispatchErrors.flow().beginDispatchError();
        if (trace == null) return;
        var fence = request.fence();
        trace.trace(
                ZLinkMessageFlowEvent.dispatchError(
                        ZLinkDispatchErrorSurface.SPOT_ACTOR,
                        ZLinkDispatchMessageKind.ACTOR_REQUEST,
                        "JoinSpot",
                        null,
                        null,
                        fence.aggregateId() + "/attempt/" + fence.aggregateGeneration(),
                        request.sourceNodeRid().toString(),
                        goal.targetSpotId().toString(),
                        goal.sourceActor().actorId(),
                        request.meshName(),
                        request.targetNodeRid().toString(),
                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                        ZLinkDispatchErrorAction.REPLY_ERROR,
                        failure.kind().name(),
                        failure.getMessage()));
    }

    @Override
    public CompletionStage<Void> awaitSourceCleanup(String actorId, long objectGeneration) {
        SourceAttempt source = sources.get(actorId);
        return source == null || source.goal().sourceActor().generation() != objectGeneration
                ? CompletableFuture.completedFuture(null)
                : source.committed().thenApply(ignored -> null);
    }

    /** Applies the settled authority of the Join unit (spec 28 §4.4). */
    private CompletionStage<Void> settleSource(
            SourceAttempt attempt,
            ZLinkRelocationTransitionClient.Settlement settlement,
            InstantSource sourceClock) {
        var prepared = attempt.prepared();
        return switch (settlement) {
            case TARGET_COMMITTED ->
                    leaveSourceMembership(attempt)
                            .thenCompose(
                                    leave ->
                                            attempt.receipt()
                                                    .close()
                                                    .thenRun(
                                                            () -> {
                                                                attempt.committed().complete(leave);
                                                                armAuthorityLossCleanup(
                                                                        attempt, sourceClock);
                                                            }));
            //  The source Preserve fence won at the Join deadline: the Actor stays on
            //  the source and the location change missed its deadline (spec 15).
            case SOURCE_PRESERVED ->
                    restoreSource(
                            attempt,
                            prepared::resumePreserved,
                            new ZLinkSourcePreservedException(),
                            settlement);
            case SOURCE_LEASE_EXPIRED -> {
                var expired =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                "Actor Join source owner lease expired or authority is Missing");
                yield prepared.discardAfterSourceLeaseExpiry()
                        .handle(
                                (ignored, discardFailure) -> {
                                    if (discardFailure != null) {
                                        expired.addSuppressed(unwrap(discardFailure));
                                    }
                                    throw new CompletionException(expired);
                                });
            }
        };
    }

    /**
     * The confirmed target commit ends the source membership (spec 30 §7, spec 15 §4.1): the
     * committed Actor leaves the source registry and inventory here, as host relocation does. Only
     * the one-way source OnLeaveActor still waits for ActorLeft or the retention cleanup, so it
     * keeps the Spot surface resolved while the Actor was a member.
     */
    private CompletionStage<SourceLeave> leaveSourceMembership(SourceAttempt attempt) {
        ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource prepared = attempt.prepared();
        ZLinkActor actor = prepared.actor();
        SourceLeave leave =
                new SourceLeave(actor, actor == null ? null : spots.localActorSpotSurface(actor));
        return ZLinkRelocationHandOff.completeSourceCleanup(
                        prepared.metrics.telemetryHost(),
                        List.of(
                                prepared::completeSourceQueueCommit,
                                prepared::cleanupLocal,
                                prepared::discardInitialAfterCommit))
                .thenApply(ignored -> leave);
    }

    /**
     * Releases the ledger of a unit whose settlement failed. It does not abort: the abort path may
     * call the Store, which a unit past the host stop deadline must not do (host relocation flow
     * section 14).
     */
    private <T> CompletionStage<T> releaseFailedSettlement(SourceAttempt attempt, Throwable cause) {
        return ZLinkHandlerStages.fromStageSupplier(attempt.receipt()::close)
                .handle(
                        (ignored, closeFailure) -> {
                            if (closeFailure != null && unwrap(closeFailure) != cause) {
                                cause.addSuppressed(unwrap(closeFailure));
                            }
                            sources.remove(attempt.goal().sourceActor().actorId(), attempt);
                            attempt.committed().completeExceptionally(cause);
                            throw new CompletionException(cause);
                        });
    }

    /** Restores the source: a failure before relay readiness or a won Preserve fence. */
    private <T> CompletionStage<T> restoreSource(
            SourceAttempt attempt,
            Supplier<CompletionStage<Void>> restore,
            Throwable cause,
            ZLinkRelocationTransitionClient.Settlement settlement) {
        return restore.get()
                .handle(
                        (ignored, abortFailure) -> {
                            if (abortFailure != null) {
                                cause.addSuppressed(unwrap(abortFailure));
                            }
                            if (settlement != null)
                                attempt.prepared()
                                        .metrics
                                        .complete(abortFailure == null ? settlement : null, false);
                            throw new CompletionException(cause);
                        });
    }

    private void armAuthorityLossCleanup(SourceAttempt attempt, InstantSource sourceClock) {
        Instant now = sourceClock.instant();
        spots.scheduleRelocationCleanup(
                now.plus(spots.relocationForwardRetention()),
                now,
                () -> {
                    sources.remove(attempt.goal().sourceActor().actorId(), attempt);
                    attempt.committed()
                            .thenCompose(leave -> notifySourceLeft(attempt, leave))
                            .exceptionally(
                                    failure -> {
                                        ZLinkTelemetryOwner.log(
                                                spots.telemetryHost(),
                                                LOGGER,
                                                Level.WARNING,
                                                () -> "Actor Join authority-loss cleanup failed:",
                                                unwrap(failure));
                                        return null;
                                    });
                });
    }

    @Override
    public void admit(Admission admission) {
        Objects.requireNonNull(admission, "admission");
        var entry = new AdmissionEntry<>(admission);
        AdmissionEntry<Admission> previousEntry =
                admissions.putIfAbsent(admission.relocationId(), entry);
        Admission previous = previousEntry == null ? null : previousEntry.admission;
        if (previous != null
                && (!previous.operationId().equals(admission.operationId())
                        || !previous.actorId().equals(admission.actorId())
                        || !previous.targetSpotId().equals(admission.targetSpotId()))) {
            throw new IllegalStateException("canonical Actor Join admission fence conflicts");
        }
        if (previous == null) {
            //  Register the relocation temporary queue and validate the
            //  factory for this object before Accepted returns to the
            //  source (spec 15 §4.2). A different RelocationId already
            //  attempted the same object is evicted first — newest
            //  attempt wins (spec 15 §4.2 "같은 object의 relocation
            //  temporary queue는 하나만 존재한다").
            ZLinkActorJoinPrewarmRegistry.Attempt registered;
            try {
                actors.resolveActorFactoryType(admission.actorType());
                registered =
                        prewarm.register(
                                admission.relocationId(),
                                admission.actorId(),
                                admission.objectGeneration(),
                                () -> requireTargetExecution(admission.targetSpot()),
                                entry.token,
                                evicted -> {});
            } catch (RuntimeException | Error failure) {
                admissions.remove(admission.relocationId(), entry);
                throw failure;
            }
            if (registered == null) {
                admissions.remove(admission.relocationId(), entry);
                return;
            }
            try {
                spots.scheduleActorJoinPreparationExpiry(
                        admission.preparationDeadline(), () -> prewarm.expire(registered));
            } catch (RuntimeException | Error failure) {
                prewarm.expireNow(registered);
                throw failure;
            }
        }
    }

    @Override
    public void admitCanonical(
            CanonicalAdmission admission, ZLinkActivationAdmission.Permit admissionPermit) {
        Objects.requireNonNull(admission, "admission");
        Objects.requireNonNull(admissionPermit, "admissionPermit");
        var entry = new AdmissionEntry<>(admission);
        AdmissionEntry<CanonicalAdmission> previous =
                canonicalAdmissions.putIfAbsent(admission.relocationId(), entry);
        if (previous != null) {
            if (!sameCanonicalAdmission(previous.admission, admission)) {
                throw new IllegalStateException(
                        "canonical Actor Join recovery admission fence conflicts");
            }
            return;
        }
        ZLinkActorJoinPrewarmRegistry.Attempt registered;
        try {
            actors.resolveActorFactoryType(admission.actorType());
            registered =
                    prewarm.register(
                            admission.relocationId(),
                            admission.actorId(),
                            admission.objectGeneration(),
                            () -> requireTargetExecution(admission.targetSpot()),
                            admissionPermit,
                            entry.token,
                            evicted -> {});
        } catch (RuntimeException | Error failure) {
            canonicalAdmissions.remove(admission.relocationId(), entry);
            throw failure;
        }
        if (registered == null) {
            canonicalAdmissions.remove(admission.relocationId(), entry);
            return;
        }
        try {
            spots.scheduleActorJoinPreparationExpiry(
                    admission.preparationDeadline(), () -> prewarm.expire(registered));
        } catch (RuntimeException | Error failure) {
            prewarm.expireNow(registered);
            throw failure;
        }
    }

    boolean hasAdmissionPermit(UUID relocationId) {
        return prewarm.hasAdmissionPermit(relocationId);
    }

    private static void requireTargetExecution(Object targetSpot) {
        Objects.requireNonNull(SpotDispatchLine.from(targetSpot), "target Spot context")
                .requireExecution();
    }

    @Override
    public CompletionStage<Void> discardTargetJoins(Object targetSpot) {
        return CompletableFuture.allOf(
                java.util.stream.Stream.concat(
                                canonicalAdmissions.values().stream()
                                        .map(entry -> entry.admission)
                                        .filter(admission -> admission.targetSpot() == targetSpot)
                                        .map(CanonicalAdmission::relocationId),
                                admissions.values().stream()
                                        .map(entry -> entry.admission)
                                        .filter(admission -> admission.targetSpot() == targetSpot)
                                        .map(Admission::relocationId))
                        .distinct()
                        .map(prewarm::discard)
                        .map(CompletionStage::toCompletableFuture)
                        .toArray(CompletableFuture[]::new));
    }

    CompletionStage<Void> discardUnclaimedForShutdown() {
        return prewarm.discardUnclaimedForShutdown();
    }

    ZLinkStateLane preparationLane() {
        return prewarm.stateLane();
    }

    Instant preparationTime() {
        return spots.actorJoinPreparationTime();
    }

    CompletionStage<Boolean> beginTarget(
            UUID relocationId,
            Instant arrivedAt,
            CompletionStage<Void> terminal,
            Runnable superseded) {
        return prewarm.begin(
                relocationId,
                arrivedAt,
                () -> {
                    AdmissionEntry<CanonicalAdmission> canonical =
                            canonicalAdmissions.get(relocationId);
                    if (canonical != null) return canonical.admission.preparationDeadline();
                    AdmissionEntry<Admission> admission = admissions.get(relocationId);
                    return admission == null ? null : admission.admission.preparationDeadline();
                },
                terminal,
                superseded);
    }

    CompletionStage<Void> endTarget(UUID relocationId, CompletionStage<Void> terminal) {
        return prewarm.releaseAsync(relocationId, terminal);
    }

    /**
     * Claims the approval-only command-28 admission with the case 15 identity carried by command
     * 40. Returns false only for ordinary Actor relocation, where neither side of that identity
     * exists.
     */
    boolean claimRecovery(ZLinkSpotRetireControl.StageRequest request) {
        return claimRecovery(request, null);
    }

    boolean claimRecovery(ZLinkSpotRetireControl.StageRequest request, Runnable beforeClaim) {
        UUID relocationId = request.fence().aggregateId();
        AdmissionEntry<CanonicalAdmission> candidateEntry = canonicalAdmissions.get(relocationId);
        CanonicalAdmission candidate = candidateEntry == null ? null : candidateEntry.admission;
        Optional<ZLinkActorJoinRecoveryCodec.Recovery> decoded;
        try {
            decoded = ZLinkActorJoinRecoveryCodec.decodeFromEnvelope(request.payload().envelope());
        } catch (RuntimeException malformed) {
            throw recoveryRejected("canonical Actor Join recovery payload is malformed", malformed);
        }
        if (decoded.isEmpty()) {
            if (candidate != null) {
                throw recoveryRejected(
                        "canonical Actor Join relocation is missing Join saved work", null);
            }
            return false;
        }
        ZLinkActorJoinRecoveryCodec.Recovery recovery = decoded.orElseThrow();
        if (candidate == null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "canonical Actor Join preparation admission is no longer available");
        }
        var participant = request.participants().getFirst();
        requireRecoveryFence(recovery.relocationId().equals(relocationId), "handoff id");
        requireRecoveryFence(recovery.actorId().equals(candidate.actorId()), "actor id");
        requireRecoveryFence(recovery.actorType().equals(candidate.actorType()), "actor type");
        if (recovery.actorGeneration() != candidate.objectGeneration()) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "canonical Actor Join recovery actor generation conflicts");
        }
        requireRecoveryFence(
                recovery.sourceNodeRid().equals(candidate.sourceNodeRid()),
                "source node routing id");
        requireRecoveryFence(
                recovery.actorNodeGeneration() == candidate.sourceNodeGeneration(),
                "source node generation");
        requireRecoveryFence(
                recovery.actorAuthorityOwnerGeneration()
                        == candidate.sourceAuthorityOwnerGeneration(),
                "source authority owner generation");
        requireRecoveryFence(
                recovery.expectedOwnerLeaseGeneration() == candidate.sourceOwnerLeaseGeneration(),
                "source owner lease generation");
        requireRecoveryFence(
                recovery.targetSpotId().equals(candidate.targetSpotId()), "target Spot id");
        requireRecoveryFence(
                recovery.targetSpotGeneration() == candidate.targetSpotGeneration(),
                "target Spot generation");
        requireRecoveryFence(
                recovery.targetNodeRid().equals(candidate.targetNodeRid()),
                "target node routing id");
        requireRecoveryFence(
                recovery.targetNodeGeneration() == candidate.targetNodeGeneration(),
                "target node generation");
        requireRecoveryFence(
                recovery.targetSpotAuthorityOwnerGeneration()
                        == candidate.targetSpotAuthorityOwnerGeneration(),
                "target Spot authority owner generation");
        requireRecoveryFence(
                recovery.requestContentType().equals(candidate.requestContentType()),
                "request content type");
        requireRecoveryFence(
                Arrays.equals(recovery.request(), candidate.rawRequest()), "request body");
        requireRecoveryFence(
                recovery.sourceNodeRid().equals(request.sourceNodeRid()),
                "stage source node routing id");
        requireRecoveryFence(
                recovery.actorNodeGeneration() == request.sourceNodeGeneration(),
                "stage source node generation");
        requireRecoveryFence(
                recovery.expectedOwnerLeaseGeneration() == request.sourceOwnerLeaseGeneration(),
                "stage source owner lease generation");
        requireRecoveryFence(
                recovery.coordinator().ownerId().equals(request.sourceOwnerId()),
                "stage source owner id");
        requireRecoveryFence(
                recovery.targetNodeRid().equals(request.targetNodeRid()),
                "stage target node routing id");
        requireRecoveryFence(
                recovery.targetNodeGeneration() == request.targetNodeGeneration(),
                "stage target node generation");
        requireRecoveryFence(
                candidate.targetOwnerLeaseGeneration() == request.targetOwnerLeaseGeneration(),
                "stage target owner lease generation");
        requireRecoveryFence(
                participant.objectId().equals(recovery.actorId()), "participant actor id");
        requireRecoveryFence(
                participant.objectGeneration() == recovery.actorGeneration(),
                "participant actor generation");
        requireRecoveryFence(
                participant.sourceAuthorityOwnerGeneration()
                        == recovery.actorAuthorityOwnerGeneration(),
                "participant authority owner generation");
        requireRecoveryFence(
                recovery.targetAuthorityOwnerGeneration()
                        == participant.sourceAuthorityOwnerGeneration(),
                "target authority owner generation");
        // The recorded content type names the multipart reply, not the codec of this part (§9).
        ZLinkMessage reply =
                recovery.replyContentType() == null
                        ? ZLinkMessage.empty()
                        : ZLinkMessage.fromEncoded(
                                ZLinkEncodedPayload.from(recovery.reply()),
                                spots.serializerForSpot());
        Admission claimed =
                new Admission(
                        relocationId,
                        recovery.operationId(),
                        candidate.actorId(),
                        candidate.actorType(),
                        candidate.objectGeneration(),
                        candidate.targetSpotId(),
                        candidate.targetSpot(),
                        candidate.joined(),
                        reply,
                        candidate.preparationDeadline(),
                        recovery.completionRequested());
        var claimedEntry = new AdmissionEntry<>(claimed, candidateEntry.token);
        if (beforeClaim != null) {
            beforeClaim.run();
        }
        var previousRef = new AtomicReference<AdmissionEntry<Admission>>();
        AdmissionEntry<CanonicalAdmission> active =
                canonicalAdmissions.computeIfPresent(
                        relocationId,
                        (id, current) -> {
                            if (current != candidateEntry) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "canonical Actor Join preparation admission is no longer"
                                                + " available");
                            }
                            previousRef.set(admissions.putIfAbsent(relocationId, claimedEntry));
                            return current;
                        });
        if (active == null) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "canonical Actor Join preparation admission is no longer available");
        }
        AdmissionEntry<Admission> previousEntry = previousRef.get();
        Admission previous = previousEntry == null ? null : previousEntry.admission;
        if (previous != null
                && (!previous.operationId().equals(claimed.operationId())
                        || !previous.actorId().equals(claimed.actorId())
                        || !previous.targetSpotId().equals(claimed.targetSpotId())
                        || previous.completionRequested() != claimed.completionRequested())) {
            throw recoveryRejected("canonical Actor Join recovery claim conflicts", null);
        }
        return true;
    }

    /** Returns the reservation still owned by the canonical target attempt. */
    Optional<ZLinkActorJoinPrewarmRegistry.Attempt> findPrewarm(UUID relocationId) {
        return prewarm.find(relocationId);
    }

    /**
     * Production ingress lookup (spec 15 §4.2): delivers straight into the real stage if PREPARE
     * already installed one for this object, parks the arrival if only the admission-time
     * placeholder exists, or reports not-found so the caller can fall through to other ingress
     * handling.
     */
    ZLinkActorJoinPrewarmRegistry.IngressRoute routeIngress(
            String actorId,
            long objectGeneration,
            Supplier<ZLinkActorJoinPrewarmRegistry.ParkedMessage> message) {
        return prewarm.parkOrDeliver(actorId, objectGeneration, message);
    }

    /**
     * Installs the real stage PREPARE produced and atomically migrates every arrival parked since
     * admission into it, in order (spec 15 §4.2). {@code liveAbort} tears the installed stage down
     * if a newer exact identity for the same object evicts this attempt before publish commits.
     *
     * @throws IllegalStateException if this identity was evicted before PREPARE reached this call —
     *     the late PREPARE for a dead identity must be discarded, not installed.
     */
    void completeMigration(
            UUID relocationId,
            Consumer<ZLinkActorJoinPrewarmRegistry.ParkedMessage> deliver,
            Runnable installed,
            Runnable liveAbort) {
        prewarm.completeMigration(relocationId, deliver, installed, liveAbort);
    }

    /** Ends ingress forwarding when the stage closes; the target terminal releases admission. */
    void releasePrewarm(UUID relocationId) {
        prewarm.detachIngress(relocationId);
    }

    Optional<Admission> findAdmission(ZLinkSpotRetireControl.StageRequest request) {
        AdmissionEntry<Admission> entry = admissions.get(request.fence().aggregateId());
        Admission admission = entry == null ? null : entry.admission;
        if (admission == null) {
            return Optional.empty();
        }
        if (!admission.actorId().equals(request.participants().getFirst().objectId())
                || admission.objectGeneration()
                        != request.participants().getFirst().objectGeneration()
                || !admission.targetSpotId().equals(request.spotId())) {
            throw new IllegalStateException(
                    "canonical Actor Join target admission fence conflicts");
        }
        return Optional.of(admission);
    }

    Optional<ZLinkSpotRetireControl.TargetProfile> admittedTargetProfile(
            ZLinkSpotRetireControl.StageRequest request) {
        AdmissionEntry<Admission> entry = admissions.get(request.fence().aggregateId());
        Admission admission = entry == null ? null : entry.admission;
        if (admission == null) return Optional.empty();
        if (!admission.actorId().equals(request.participants().getFirst().objectId())) {
            throw new IllegalStateException(
                    "canonical Actor Join target admission fence conflicts");
        }
        var profiled =
                new ZLinkSpotRetireControl.StageRequest(
                        request.fence(),
                        request.sourceNodeRid(),
                        request.sourceNodeGeneration(),
                        request.sourceOwnerId(),
                        request.sourceOwnerLeaseGeneration(),
                        request.targetNodeRid(),
                        request.targetNodeGeneration(),
                        request.targetOwnerId(),
                        request.targetOwnerLeaseGeneration(),
                        request.meshName(),
                        admission.targetSpotId(),
                        request.stableType(),
                        request.instanceSpot(),
                        request.restoreSpotSnapshot(),
                        request.payload(),
                        request.participants(),
                        request.sessionRoutes());
        SpotDispatchLine target =
                Objects.requireNonNull(SpotDispatchLine.from(admission.targetSpot()));
        return Optional.of(
                new ZLinkSpotRetireControl.TargetProfile(
                        profiled, target.objectGeneration(), target.spotKind()));
    }

    CompletionStage<Void> notifyTargetJoined(
            Admission admission, ZLinkStandaloneActorRelocationStagingOwner.Staged staged) {
        ZLinkActorRuntime.PreparedTransferredActor prepared = prepared(staged);
        ZLinkActor actor = prepared.actor();
        try {
            SpotDispatchLine target =
                    Objects.requireNonNull(SpotDispatchLine.from(admission.targetSpot()));
            if (target.spotKind() == 1)
                actors.markJoinedEntrySpot(actor, prepared.actorRef(), target.nodeRid());
            else
                actors.markRelocatedActorJoined(
                        actor,
                        prepared.actorRef(),
                        admission.targetSpotId(),
                        (systems.zlink.framework.spots.ZLinkSpot<?>) admission.targetSpot());
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        CompletionStage<Void> joined;
        try {
            joined =
                    Objects.requireNonNull(
                            admission.joined().apply(actor),
                            "target OnJoined callback returned null");
        } catch (RuntimeException | Error failure) {
            reportTargetJoinedFailure(actor, failure);
            return CompletableFuture.completedFuture(null);
        }
        return joined.handle(
                (ignored, failure) -> {
                    if (failure != null) reportTargetJoinedFailure(actor, unwrap(failure));
                    return null;
                });
    }

    private void reportTargetJoinedFailure(ZLinkActor actor, Throwable failure) {
        if (spots.dispatchErrorsEnabled()) {
            spots.reportDispatchError(
                    DispatchFailureReport.of(
                                    ZLinkDispatchErrorSurface.ACTOR_RELOCATION,
                                    ZLinkDispatchMessageKind.CONTROL,
                                    ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                    ZLinkDispatchErrorAction.DROP)
                            .packetName("OnJoinedActor")
                            .actorId(actor.context().actorId())
                            .error(failure));
        }
    }

    CompletionStage<Void> submitSourceLeave(
            ZLinkSpotRetireControl.StageRequest request,
            PreviousMembership previous,
            long targetAuthorityOwnerGeneration) {
        Lane lane = lanes.get(request.targetNodeRid());
        if (lane == null) {
            ZLinkTelemetryOwner.log(
                    spots.telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () -> "Actor Join source leave submission has no target lane",
                    null);
            return CompletableFuture.completedFuture(null);
        }
        var left =
                new ZLinkServiceM6BWireCodec.ActorLeft(
                        new ZLinkServiceM6BWireCodec.ActorIdentity(
                                request.participants().getFirst().objectId(),
                                request.participants().getFirst().objectGeneration()),
                        previous.spotId(),
                        previous.spotGeneration(),
                        targetAuthorityOwnerGeneration);
        try {
            return lane.node()
                    .sendActorLeft(request.sourceNodeRid(), left)
                    .handle(
                            (ignored, failure) -> {
                                if (failure != null) {
                                    ZLinkTelemetryOwner.log(
                                            spots.telemetryHost(),
                                            LOGGER,
                                            Level.WARNING,
                                            () ->
                                                    "Actor Join source leave submission failed: "
                                                            + unwrap(failure),
                                            null);
                                }
                                return null;
                            });
        } catch (RuntimeException failure) {
            ZLinkTelemetryOwner.log(
                    spots.telemetryHost(),
                    LOGGER,
                    Level.WARNING,
                    () -> "Actor Join source leave submission failed: " + failure,
                    null);
            return CompletableFuture.completedFuture(null);
        }
    }

    CompletionStage<Void> notifyTargetCompletion(
            Admission admission,
            ZLinkStandaloneActorRelocationStagingOwner.Staged staged,
            Throwable lifecycleFailure) {
        if (!admission.completionRequested()) return CompletableFuture.completedFuture(null);
        ZLinkActorRuntime.PreparedTransferredActor prepared = prepared(staged);
        ZLinkActor actor = prepared.actor();
        ZLinkActorJoinCompletion completion;
        if (lifecycleFailure == null) {
            ActorRef actorRef =
                    new ActorRef(
                            prepared.actorRef().actorId(),
                            prepared.actorRef().generation(),
                            actor.context().meshName(),
                            prepared.actorRef().nodeRid());
            completion =
                    new ZLinkActorJoinCompletion.Accepted(
                            admission.operationId(), actorRef, admission.reply());
        } else {
            Throwable cause = unwrap(lifecycleFailure);
            if (spots.dispatchErrorsEnabled()) {
                spots.reportDispatchError(
                        DispatchFailureReport.of(
                                        ZLinkDispatchErrorSurface.ACTOR_RELOCATION,
                                        ZLinkDispatchMessageKind.CONTROL,
                                        ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                                        ZLinkDispatchErrorAction.FAIL_CALLER)
                                .packetName("OnJoinedActor")
                                .actorId(actor.context().actorId())
                                .error(cause));
            }
            ZLinkFrameworkErrorKind kind =
                    cause instanceof ZLinkFrameworkException framework
                            ? framework.kind()
                            : ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
            completion = new ZLinkActorJoinCompletion.Failed(admission.operationId(), kind);
        }
        return actors.deliverActorJoinCompletion(prepared, completion);
    }

    private static boolean sameCanonicalAdmission(
            CanonicalAdmission left, CanonicalAdmission right) {
        return left.relocationId().equals(right.relocationId())
                && left.actorId().equals(right.actorId())
                && left.actorType().equals(right.actorType())
                && left.objectGeneration() == right.objectGeneration()
                && left.sourceNodeRid().equals(right.sourceNodeRid())
                && left.sourceNodeGeneration() == right.sourceNodeGeneration()
                && left.sourceAuthorityOwnerGeneration() == right.sourceAuthorityOwnerGeneration()
                && left.sourceOwnerLeaseGeneration() == right.sourceOwnerLeaseGeneration()
                && left.targetSpotId().equals(right.targetSpotId())
                && left.targetSpotGeneration() == right.targetSpotGeneration()
                && left.targetNodeRid().equals(right.targetNodeRid())
                && left.targetNodeGeneration() == right.targetNodeGeneration()
                && left.targetSpotAuthorityOwnerGeneration()
                        == right.targetSpotAuthorityOwnerGeneration()
                && left.targetOwnerLeaseGeneration() == right.targetOwnerLeaseGeneration()
                && left.requestContentType().equals(right.requestContentType())
                && Arrays.equals(left.rawRequest(), right.rawRequest());
    }

    private static ZLinkFrameworkException recoveryRejected(String message, Throwable failure) {
        return failure == null
                ? new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DATA_LOST, message)
                : new ZLinkFrameworkException(ZLinkFrameworkErrorKind.DATA_LOST, message, failure);
    }

    private static void requireRecoveryFence(boolean condition, String field) {
        if (!condition) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "canonical Actor Join recovery " + field + " conflicts");
        }
    }

    private CompletionStage<Void> handleActorLeft(
            RoutingId senderRid, long senderGeneration, ZLinkServiceM6BWireCodec.ActorLeft left) {
        SourceAttempt attempt = sources.get(left.actor().actorId());
        if (attempt == null) return CompletableFuture.completedFuture(null);
        var request = attempt.prepared().stageRequest();
        if (!senderRid.equals(request.targetNodeRid())
                || senderGeneration != request.targetNodeGeneration()
                || left.actor().generation() != attempt.goal().sourceActor().generation()
                || !left.previousSpotId().equals(attempt.prepared().sourceSpotId())
                || left.previousSpotGeneration() != attempt.prepared().sourceSpotGeneration()
                || left.currentAuthorityOwnerGeneration()
                        <= attempt.prepared().sourceAuthorityOwnerGeneration()) {
            return CompletableFuture.completedFuture(null);
        }
        return attempt.receipt()
                .receive()
                .thenCompose(ignored -> attempt.committed())
                .thenCompose(leave -> notifySourceLeft(attempt, leave));
    }

    /** Delivers the one-way source OnLeaveActor; membership already ended at the commit. */
    private CompletionStage<Void> notifySourceLeft(SourceAttempt attempt, SourceLeave leave) {
        var inProgress = attempt.leaveCompletion().get();
        if (inProgress != null) return inProgress.handle((ignored, failure) -> null);
        var completion = new CompletableFuture<Void>();
        inProgress = attempt.leaveCompletion().compareAndExchange(null, completion);
        if (inProgress != null) return inProgress.handle((ignored, failure) -> null);
        ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                leave.actor() == null
                                        ? CompletableFuture.completedFuture(null)
                                        : spots.notifySourceActorLeft(
                                                leave.spotSurface(), leave.actor()))
                .whenComplete(
                        (ignored, failure) -> {
                            sources.remove(attempt.goal().sourceActor().actorId(), attempt);
                            if (failure == null) completion.complete(null);
                            else completion.completeExceptionally(unwrap(failure));
                        });
        return completion;
    }

    private static ZLinkActorRuntime.PreparedTransferredActor prepared(
            ZLinkStandaloneActorRelocationStagingOwner.Staged staged) {
        return (ZLinkActorRuntime.PreparedTransferredActor) staged.actor();
    }

    private static long deadline(Duration timeout, java.util.function.LongSupplier nanoTime) {
        long nanos = timeout.toNanos();
        long now = nanoTime.getAsLong();
        return nanos > 0 && now > Long.MAX_VALUE - nanos ? Long.MAX_VALUE : now + nanos;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    record PreviousMembership(String spotId, long spotGeneration) {
        PreviousMembership {
            if (spotId == null || spotId.isBlank() || spotGeneration == 0) {
                throw new IllegalArgumentException("previous Actor membership is invalid");
            }
        }
    }

    private record Lane(
            ZLinkInternalMeshNode node,
            ZLinkStandaloneActorRelocationSourceBuilder source,
            ZLinkRelocationTransitionClient client,
            InstantSource sourceClock,
            java.util.function.LongSupplier nanoTime) {
        private Lane {
            Objects.requireNonNull(node, "node");
            Objects.requireNonNull(source, "source");
            Objects.requireNonNull(client, "client");
            Objects.requireNonNull(sourceClock, "sourceClock");
            Objects.requireNonNull(nanoTime, "nanoTime");
        }
    }

    /** The source member that the committed Join left, kept for its one-way OnLeaveActor. */
    private record SourceLeave(ZLinkActor actor, Object spotSurface) {}

    /** The membership ledger records arrival on its lane and wakes settlement outside that turn. */
    static final class SourceLeaveReceipt {
        record Observation(Instant arrivedAt, CompletableFuture<Void> wake) {}

        private final ZLinkStateLane lane;
        private final InstantSource clock;
        private final Supplier<Optional<Instant>> ownerAdmissionDeadline;
        private CompletableFuture<Void> wake = new CompletableFuture<>();
        private Instant arrivedAt;

        SourceLeaveReceipt(
                ZLinkStateLane lane,
                InstantSource clock,
                Supplier<Optional<Instant>> ownerAdmissionDeadline) {
            this.lane = lane;
            this.clock = Objects.requireNonNull(clock, "clock");
            this.ownerAdmissionDeadline = ownerAdmissionDeadline;
        }

        Optional<Instant> ownerAdmissionDeadline() {
            return ownerAdmissionDeadline.get();
        }

        CompletionStage<Observation> observe() {
            return lane.runNowOrQueue(() -> new Observation(arrivedAt, wake));
        }

        CompletionStage<Void> receive() {
            return lane.runNowOrQueue(
                            () -> {
                                if (wake == null || arrivedAt != null) return null;
                                arrivedAt = clock.instant();
                                return wake;
                            })
                    .thenAccept(SourceLeaveReceipt::signal);
        }

        CompletionStage<Void> close() {
            return lane.runNowOrQueue(
                            () -> {
                                var pending = wake;
                                wake = null;
                                arrivedAt = null;
                                return pending;
                            })
                    .thenAccept(SourceLeaveReceipt::signal);
        }

        private static void signal(CompletableFuture<Void> pending) {
            if (pending != null) pending.complete(null);
        }
    }

    private record SourceAttempt(
            Goal goal,
            ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource prepared,
            SourceLeaveReceipt receipt,
            CompletableFuture<SourceLeave> committed,
            AtomicReference<CompletableFuture<Void>> leaveCompletion) {
        private SourceAttempt(
                Goal goal,
                ZLinkStandaloneActorRelocationSourceBuilder.PreparedSource prepared,
                SourceLeaveReceipt receipt) {
            this(goal, prepared, receipt, new CompletableFuture<>(), new AtomicReference<>());
        }
    }
}
