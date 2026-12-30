package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.spots.SpotActivationBase.unwrapCompletion;
import static systems.zlink.framework.runtime.spots.ZLinkSpotSerialExecutor.SPOT_LANE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget.QueuedTurn;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.drain.AsyncDrainProbe;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRouteFence;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkSpot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Owns target factory and Restore staging for one User Spot aggregate. Prepared objects stay
 * outside live registries until every participant, timer and accepted-journal record has been
 * validated.
 */
final class ZLinkUserSpotAggregateStagingOwner {
    private final StagingBackend backend;
    private final ZLinkActivationAdmission activationAdmission;

    ZLinkUserSpotAggregateStagingOwner(
            ZLinkSpotRuntime spots, ZLinkRelocationAdapterRegistry adapters, String meshName) {
        Objects.requireNonNull(spots, "spots");
        backend =
                new ProductionBackend(
                        spots.spotLifecycle(),
                        spots.actorSessions().runtime(),
                        Objects.requireNonNull(adapters, "adapters"),
                        spots,
                        Objects.requireNonNull(meshName, "meshName"));
        activationAdmission = spots.activationAdmission(meshName);
    }

    /** A staging owner over a test backend, bounded by {@code activationAdmission}. */
    ZLinkUserSpotAggregateStagingOwner(
            StagingBackend backend, ZLinkActivationAdmission activationAdmission) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.activationAdmission =
                Objects.requireNonNull(activationAdmission, "activationAdmission");
    }

    /** A staging owner over a test backend whose MeshNode limit is never reached. */
    ZLinkUserSpotAggregateStagingOwner(StagingBackend backend) {
        this(backend, new ZLinkActivationAdmission(Integer.MAX_VALUE));
    }

    /**
     * Restores the aggregate as this MeshNode's relocation target. The Restore holds one activation
     * admission until the aggregate is published (target commit) or discarded (MeshNode §5.1).
     */
    CompletionStage<Staged> stage(Request request, ZLinkRelocationCancellation cancellation) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellation, "cancellation");
        ZLinkActivationAdmission.Permit permit;
        try {
            permit =
                    activationAdmission.acquire(
                            "User Spot relocation target '" + request.spotId() + "'");
        } catch (ZLinkFrameworkException full) {
            return CompletableFuture.failedFuture(full);
        }
        List<Object> preparedActors = new ArrayList<>();
        return prepareAndRestoreSpot(request, cancellation)
                .thenCompose(
                        preparedSpot ->
                                prepareActors(preparedSpot, request, cancellation, preparedActors)
                                        .thenCompose(
                                                ignored -> backend.beginIngressHold(preparedSpot))
                                        .thenApply(
                                                ingressHold ->
                                                        new Staged(
                                                                this,
                                                                request,
                                                                preparedSpot,
                                                                preparedActors,
                                                                ingressHold,
                                                                permit))
                                        .exceptionallyCompose(
                                                failure ->
                                                        discardPartial(preparedSpot, preparedActors)
                                                                .thenCompose(
                                                                        ignored ->
                                                                                CompletableFuture
                                                                                        .failedFuture(
                                                                                                unwrapCompletion(
                                                                                                        failure)))))
                .whenComplete(
                        (staged, failure) -> {
                            if (failure != null) {
                                permit.close();
                            }
                        });
    }

    /**
     * Prepares a fresh Spot instance and restores it. A restore failure discards the
     * partially-restored instance and fails explicitly — no retry, no partial reuse.
     * Capture/factory/restore/staging failures are {@link ZLinkFrameworkErrorKind#INTERNAL_FAILURE}
     * per the spec 15 failure table; {@code DATA_LOST} stays reserved for chunk-assembly or
     * checksum verification failures and is never produced here — it is only preserved when the
     * cause already carries that classification (spec 07e0234db5).
     */
    private CompletionStage<PreparedSpot> prepareAndRestoreSpot(
            Request request, ZLinkRelocationCancellation cancellation) {
        return backend.prepareSpot(request)
                .thenCompose(
                        preparedSpot ->
                                backend.restoreSpot(preparedSpot, request, cancellation)
                                        .thenApply(ignored -> preparedSpot)
                                        .exceptionallyCompose(
                                                failure -> {
                                                    Throwable cause = unwrapCompletion(failure);
                                                    return SpotActivationBase.finishCleanup(
                                                                    relocationInternalFailure(
                                                                            cause),
                                                                    backend.discardSpot(
                                                                            preparedSpot))
                                                            .<PreparedSpot>thenApply(
                                                                    ignored -> null);
                                                }));
    }

    private static ZLinkFrameworkException relocationInternalFailure(Throwable cause) {
        if (cause instanceof ZLinkFrameworkException framework) {
            //  The deeper layer already classified this failure (e.g. a
            //  genuine chunk-assembly/checksum DATA_LOST) — preserve it
            //  rather than relabeling it as a generic internal failure.
            return framework;
        }
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                "User Spot relocation restore failed; the target instance is "
                        + "discarded, not partially reused",
                cause);
    }

    private CompletionStage<Void> prepareActors(
            PreparedSpot preparedSpot,
            Request request,
            ZLinkRelocationCancellation cancellation,
            List<Object> prepared) {
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (ActorParticipant participant : request.actors()) {
            chain =
                    chain.thenCompose(
                            ignored ->
                                    backend.prepareActor(participant, cancellation)
                                            .thenCompose(
                                                    actor -> {
                                                        prepared.add(actor);
                                                        return backend.stageActorTimers(
                                                                preparedSpot,
                                                                actor,
                                                                participant,
                                                                participant.timerEnvelope());
                                                    }));
        }
        return chain;
    }

    private CompletionStage<Void> discardPartial(PreparedSpot spot, List<Object> actorsToDiscard) {
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (int index = actorsToDiscard.size() - 1; index >= 0; index--) {
            var actor = actorsToDiscard.get(index);
            chain =
                    chain.handle(
                                    (ignored, failure) ->
                                            SpotActivationBase.finishCleanup(
                                                    failure, backend.discardActor(actor)))
                            .thenCompose(stage -> stage);
        }
        return chain.handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(
                                        failure, backend.discardSpot(spot)))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> publishAndReplay(Staged staged, JournalReplayer replayer) {
        return publishAndReplay(staged, staged.request, replayer);
    }

    CompletionStage<Void> publishAndReplay(
            Staged staged, Request finalRequest, JournalReplayer replayer) {
        return closeDurableBacklog(staged, finalRequest, replayer)
                .thenCompose(
                        backlog -> {
                            return publishHidden(backlog, Map.of())
                                    .thenCompose(ignored -> drainDurableBacklog(backlog))
                                    .thenCompose(ignored -> openAdmission(staged));
                        });
    }

    CompletionStage<DurableBacklog> closeDurableBacklog(
            Staged staged, Request finalRequest, JournalReplayer replayer) {
        requireActive(staged);
        requireStagingPrefix(staged.request, finalRequest);
        Objects.requireNonNull(replayer, "replayer");
        DurableBacklog backlog =
                inStateLane(
                        staged,
                        () -> {
                            if (staged.ingressClosed) {
                                throw new IllegalStateException(
                                        "aggregate staging ingress was already closed");
                            }
                            staged.ingressClosed = true;
                            List<PendingIngress> relayed = List.copyOf(staged.relayedIngress);
                            List<PendingIngress> temporary = List.copyOf(staged.pendingIngress);
                            staged.relayedIngress.clear();
                            staged.pendingIngress.clear();
                            DurableBacklog created =
                                    new DurableBacklog(
                                            this,
                                            staged,
                                            finalRequest,
                                            replayer,
                                            relayed,
                                            temporary);
                            staged.durableBacklog = created;
                            return created;
                        });
        return backend.completeRelocationReady(staged.spot)
                .thenApply(
                        ignored ->
                                inStateLane(
                                        staged,
                                        () -> {
                                            staged.backlogSealed = true;
                                            return backlog;
                                        }));
    }

    void setCommittedAuthorities(Staged staged, Map<String, ZLinkAuthoritySnapshot> snapshots) {
        requireActive(staged);
        staged.committed = Map.copyOf(snapshots);
        staged.spot.setCommittedAuthority(
                snapshots.get(ZLinkAuthorityKeyCodec.spot(staged.request.spotId())));
        for (int index = 0; index < staged.actors.size(); index++) {
            String actorId = staged.request.actors().get(index).actorId();
            backend.setCommittedActorAuthority(
                    staged.actors.get(index), snapshots.get(ZLinkAuthorityKeyCodec.actor(actorId)));
        }
    }

    void setMovingSessions(Staged staged, ZLinkMovingSessions sessions) {
        requireActive(staged);
        staged.sessions = sessions;
    }

    CompletionStage<Void> publishHidden(
            DurableBacklog backlog, Map<String, Long> actorOwnerGenerations) {
        Objects.requireNonNull(backlog, "backlog");
        if (backlog.owner != this) {
            throw new IllegalStateException("aggregate durable backlog belongs to another owner");
        }
        Staged staged = backlog.staged;
        requireActive(staged);
        if (!staged.backlogSealed || staged.durableBacklog != backlog || backlog.consumed) {
            throw new IllegalStateException(
                    "aggregate durable backlog publication fence is invalid");
        }
        Objects.requireNonNull(actorOwnerGenerations, "actorOwnerGenerations");
        CompletionStage<Void> chain = CompletableFuture.completedFuture(null);
        for (int index = 0; index < staged.actors.size(); index++) {
            Object actor = staged.actors.get(index);
            String actorId = backlog.finalRequest.actors().get(index).actorId();
            Long ownerGeneration = actorOwnerGenerations.get(actorId);
            chain =
                    chain.thenCompose(
                            ignored ->
                                    backend.publishActor(
                                            staged.spot,
                                            actor,
                                            backlog.finalRequest.spotId(),
                                            ownerGeneration));
        }
        return chain.thenCompose(ignored -> backend.publishSpot(staged.spot))
                .thenRun(
                        () ->
                                inStateLane(
                                        staged,
                                        () -> {
                                            staged.published = true;
                                            staged.restorePermit.close();
                                            return null;
                                        }));
    }

    CompletionStage<Void> openAdmission(Staged staged) {
        return openAdmission(staged, () -> {});
    }

    CompletionStage<Void> openAdmission(Staged staged, Runnable requireLease) {
        requireLease.run();
        requireActive(staged);
        if (!staged.published) {
            throw new IllegalStateException("aggregate staging is not published");
        }
        if (!staged.backlogSealed) {
            throw new IllegalStateException(
                    "aggregate durable backlog or lifecycle fence is invalid");
        }
        return backend.resumeIngress(
                        staged.spot,
                        staged.ingressHold,
                        () -> {
                            requireLease.run();
                            staged.requireExecution();
                            publishTimers(staged);
                        })
                .thenRun(
                        () -> {
                            requireLease.run();
                            staged.requireExecution();
                            for (Object actor : staged.actors) backend.completeActor(actor);
                            staged.terminal = true;
                        });
    }

    private void publishTimers(Staged staged) {
        for (int index = 0; index < staged.actors.size(); index++) {
            Object actor = staged.actors.get(index);
            ActorParticipant participant = staged.request.actors().get(index);
            backend.publishActorTimers(staged.spot, actor, participant);
        }
        backend.publishTimers(staged.spot);
    }

    boolean acceptSpotIngress(
            Staged staged,
            WireRecord record,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return acceptSpotIngress(staged, () -> record, reply, failure, null);
    }

    boolean acceptSpotIngress(
            Staged staged,
            Supplier<WireRecord> acceptedJournalRecord,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            CompletableFuture<Boolean> confirmation) {
        return acceptIngress(
                staged,
                () ->
                        new PendingIngress(
                                staged.request.spotId(),
                                false,
                                acceptedJournalRecord.get(),
                                reply,
                                failure,
                                confirmation));
    }

    boolean acceptSpotIngress(
            Staged staged,
            Function<InstanceRouteFence, WireRecord> acceptedJournalRecord,
            long recordSizeHint,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            CompletableFuture<Boolean> confirmation) {
        return acceptIngress(
                staged,
                () ->
                        new PendingIngress(
                                SPOT_LANE,
                                spot -> {
                                    var route = spot.committedInstanceRoute();
                                    return () -> acceptedJournalRecord.apply(route);
                                },
                                recordSizeHint,
                                reply,
                                failure,
                                confirmation,
                                null));
    }

    void openSubscriptions(Staged staged) {
        requireActive(staged);
        staged.spot.openSubscriptions();
    }

    /** Holds a publish in the temporary queue, where it runs after the backlog. */
    boolean acceptPublish(Staged staged, RoutingId publisher, Supplier<WireRecord> record) {
        return acceptIngress(
                staged,
                () -> {
                    var frozen = record.get();
                    return new PendingIngress(
                            SPOT_LANE,
                            PendingIngress.frozenRecord(frozen),
                            frozen.size(),
                            null,
                            null,
                            null,
                            publisher);
                });
    }

    boolean acceptActorIngress(
            Staged staged,
            String actorId,
            WireRecord record,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure) {
        return acceptActorIngress(staged, actorId, () -> record, reply, failure, null);
    }

    boolean acceptActorIngress(
            Staged staged,
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            CompletableFuture<Boolean> confirmation) {
        if (staged.request.actors().stream()
                .noneMatch(participant -> participant.actorId().equals(actorId))) {
            return false;
        }
        return acceptIngress(
                staged,
                () ->
                        new PendingIngress(
                                actorId,
                                true,
                                acceptedJournalRecord.get(),
                                reply,
                                failure,
                                confirmation));
    }

    private boolean acceptIngress(Staged staged, Supplier<PendingIngress> prepare) {
        requireOwner(staged);
        return inStateLane(
                staged,
                () -> {
                    if (staged.terminal
                            || (staged.ingressClosed
                                    && (staged.durableBacklog == null
                                            || staged.durableBacklog.consumed))) return false;
                    var ingress = prepare.get();
                    assert staged.debugProbe.expect(
                                    "temporary:"
                                            + ingress.laneId()
                                            + ":"
                                            + (staged.pendingIngress.size()
                                                    + (staged.durableBacklog == null
                                                            ? 0
                                                            : staged.durableBacklog.temporary
                                                                    .size())),
                                    "aggregate staging owner")
                            != null;
                    staged.pendingIngress.add(ingress);
                    return true;
                });
    }

    CompletionStage<Void> stageRelayedRecord(
            Staged staged, String objectId, boolean actor, WireRecord frozenRecord) {
        requireActive(staged);
        if (actor
                && staged.request.actors().stream()
                        .noneMatch(participant -> participant.actorId().equals(objectId))) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException(
                            "relayed record Actor is outside the staged aggregate"));
        }
        IllegalStateException closed =
                inStateLane(
                        staged,
                        () -> {
                            if (staged.ingressClosed) {
                                return new IllegalStateException(
                                        "aggregate staging ingress is closed");
                            }
                            PendingIngress ingress =
                                    new PendingIngress(
                                            objectId, actor, frozenRecord, null, null, null);
                            assert staged.debugProbe.expect(
                                            "relayed:"
                                                    + ingress.laneId()
                                                    + ":"
                                                    + staged.relayedIngress.size(),
                                            "aggregate staging owner")
                                    != null;
                            staged.relayedIngress.add(ingress);
                            return null;
                        });
        if (closed != null) {
            return CompletableFuture.failedFuture(closed);
        }
        return CompletableFuture.completedFuture(null);
    }

    CompletionStage<Void> drainDurableBacklog(DurableBacklog backlog) {
        Objects.requireNonNull(backlog, "backlog");
        if (backlog.owner != this) {
            return CompletableFuture.<Void>failedFuture(
                    new IllegalStateException(
                            "aggregate durable backlog belongs to another owner"));
        }
        Staged staged = backlog.staged;
        requireActive(staged);
        if (!staged.published) {
            return CompletableFuture.<Void>failedFuture(
                    new IllegalStateException("aggregate durable backlog is not runnable"));
        }
        CompletionStage<List<QueuedTurn>> preparation =
                CompletableFuture.completedFuture(new ArrayList<>());
        for (Object actor : staged.actors) {
            preparation =
                    preparation.thenCompose(
                            dispatches ->
                                    backend.prepareIngress(actor)
                                            .thenApply(
                                                    dispatch -> {
                                                        dispatches.add(dispatch);
                                                        return dispatches;
                                                    }));
        }
        return preparation
                .thenCompose(dispatches -> admitBacklog(backlog, dispatches))
                .thenRun(
                        () -> {
                            inStateLane(
                                    staged,
                                    () -> {
                                        staged.durableBacklog = null;
                                        return null;
                                    });
                            assert backlog.debugProbe.assertDrainedResult();
                        });
    }

    private CompletionStage<Void> admitBacklog(
            DurableBacklog backlog, List<QueuedTurn> dispatches) {
        Staged staged = backlog.staged;
        return inStateLane(
                staged,
                () -> {
                    if (backlog.consumed) {
                        return CompletableFuture.<Void>failedFuture(
                                new IllegalStateException(
                                        "aggregate durable backlog was already consumed"));
                    }
                    var temporary = new ArrayList<>(backlog.temporary);
                    temporary.addAll(staged.pendingIngress);
                    backlog.consumed = true;
                    List<CompletableFuture<Void>> replay = new ArrayList<>();
                    for (var lane : backlog.finalRequest.acceptedJournal().entrySet()) {
                        for (var record : lane.getValue()) {
                            CompletionStage<Void> admitted =
                                    enqueueAcceptedBacklogTurn(
                                            backlog, dispatches, lane.getKey(), record);
                            assert (admitted =
                                            backlog.debugProbe.completeOn(
                                                    admitted,
                                                    "journal:"
                                                            + lane.getKey()
                                                            + ":"
                                                            + record.sequence()))
                                    != null;
                            replay.add(admitted.toCompletableFuture());
                        }
                    }
                    int relayedIndex = 0;
                    for (PendingIngress ingress : backlog.relayed) {
                        var record =
                                new ZLinkQueuedWireRecord(
                                        1, ingress.bindRecord().apply(staged.spot).get());
                        CompletionStage<Void> admitted =
                                enqueueAcceptedBacklogTurn(
                                        backlog, dispatches, ingress.laneId(), record);
                        assert (admitted =
                                        backlog.debugProbe.completeOn(
                                                admitted,
                                                "relayed:" + ingress.laneId() + ":" + relayedIndex))
                                != null;
                        relayedIndex++;
                        replay.add(admitted.toCompletableFuture());
                    }
                    int temporaryIndex = 0;
                    for (PendingIngress ingress : temporary) {
                        String obligation = null;
                        assert (obligation = "temporary:" + ingress.laneId() + ":" + temporaryIndex)
                                != null;
                        temporaryIndex++;
                        var record =
                                atCommittedGeneration(
                                        staged,
                                        ingress.laneId(),
                                        ingress.bindRecord().apply(staged.spot));
                        if (!ingress.laneId().equals(SPOT_LANE)
                                && !staged.sessions.queueWaiting(
                                        record.get(), ingress.confirmation(), ingress.failure())) {
                            assert backlog.debugProbe.complete(obligation);
                            continue;
                        }
                        CompletionStage<Void> admitted =
                                enqueueBacklogTurn(
                                        staged,
                                        dispatches,
                                        ingress.laneId(),
                                        record,
                                        ingress.recordSizeHint(),
                                        ignored ->
                                                ZLinkConfirmedReplay.after(
                                                        ingress.confirmation(),
                                                        () ->
                                                                replayIngress(
                                                                        staged,
                                                                        ingress,
                                                                        record.get())),
                                        ingress);
                        assert (admitted = backlog.debugProbe.completeOn(admitted, obligation))
                                != null;
                        replay.add(admitted.toCompletableFuture());
                    }
                    staged.pendingIngress.clear();
                    return CompletableFuture.allOf(replay.toArray(CompletableFuture[]::new));
                });
    }

    /** A message that waited for the commit is queued with the generation the commit gave. */
    private static Supplier<WireRecord> atCommittedGeneration(
            Staged staged, String laneId, Supplier<WireRecord> record) {
        if (staged.request.spotKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT) return record;
        var snapshot =
                staged.committed.get(
                        laneId.equals(SPOT_LANE)
                                ? ZLinkAuthorityKeyCodec.spot(staged.request.spotId())
                                : ZLinkAuthorityKeyCodec.actor(
                                        laneId.substring("actor:".length())));
        return snapshot == null
                ? record
                : () ->
                        ZLinkServiceFrozenRecordCodec.withAuthorityOwnerGeneration(
                                record.get(), snapshot.authorityOwnerGeneration());
    }

    private CompletionStage<Void> enqueueAcceptedBacklogTurn(
            DurableBacklog backlog,
            List<QueuedTurn> dispatches,
            String laneId,
            ZLinkQueuedWireRecord record) {
        var frozen = record.payload();
        backlog.staged.sessions.queueAccepted(frozen);
        return enqueueBacklogTurn(
                backlog.staged,
                dispatches,
                laneId,
                () -> frozen,
                frozen.size(),
                terminal ->
                        backlog.replayer.prepareReplay(
                                laneId, record, terminal, backend::observeReply),
                null);
    }

    private CompletionStage<Void> enqueueBacklogTurn(
            Staged staged,
            List<QueuedTurn> dispatches,
            String laneId,
            Supplier<WireRecord> record,
            long recordSizeHint,
            Function<CompletionStage<Void>, Supplier<CompletionStage<Void>>> prepareTurn,
            PendingIngress ingress) {
        var admission = new CompletableFuture<Void>();
        var terminal = new CompletableFuture<Void>();
        try {
            var turn = prepareTurn.apply(terminal);
            backend.enqueueIngress(
                            staged.spot,
                            dispatches,
                            laneId,
                            record,
                            recordSizeHint,
                            turn,
                            admission)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    terminal.complete(null);
                                } else {
                                    terminal.completeExceptionally(unwrapCompletion(failure));
                                    admission.completeExceptionally(unwrapCompletion(failure));
                                    if (ingress != null)
                                        notifyIngressFailure(ingress, unwrapCompletion(failure));
                                }
                            });
        } catch (RuntimeException failure) {
            terminal.completeExceptionally(failure);
            admission.completeExceptionally(failure);
            if (ingress != null) notifyIngressFailure(ingress, failure);
        }
        return admission;
    }

    private CompletionStage<Void> replayIngress(
            Staged staged, PendingIngress ingress, WireRecord record) {
        CompletionStage<List<byte[]>> replay;
        try {
            if (ingress.laneId().equals(SPOT_LANE)) {
                var accepted = ZLinkSpotAcceptedJournal.decode(record);
                replay =
                        replaySpot(
                                staged,
                                ingress.publisher() == null
                                        ? accepted
                                        : accepted.publishedBy(ingress.publisher()));
            } else {
                var accepted = ZLinkActorAcceptedJournal.decode(record);
                replay =
                        replayActor(staged, accepted)
                                .thenApply(
                                        reply ->
                                                reply.stream()
                                                        .map(
                                                                payload ->
                                                                        ActorPacketFrames
                                                                                .encodeReplayedReply(
                                                                                        accepted
                                                                                                .header(),
                                                                                        payload))
                                                        .toList());
            }
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
        return replay.handle(
                (reply, failure) -> {
                    if (failure != null) {
                        Throwable cause = unwrapCompletion(failure);
                        throw new CompletionException(cause);
                    }
                    if (ingress.reply() != null && !reply.isEmpty()) {
                        List<Message> parts = reply.stream().map(Message::from).toList();
                        try {
                            ingress.reply().accept(parts);
                        } catch (RuntimeException callbackFailure) {
                            parts.forEach(Message::close);
                            throw callbackFailure;
                        }
                    }
                    return null;
                });
    }

    private static void notifyIngressFailure(PendingIngress ingress, Throwable failure) {
        if (ingress.failure() != null) {
            ingress.failure().accept(failure);
        }
    }

    CompletionStage<List<byte[]>> replaySpot(
            Staged staged, ZLinkSpotAcceptedJournal.Record record) {
        requireOwner(staged);
        return backend.replaySpot(staged.spot, record);
    }

    CompletionStage<Optional<byte[]>> replayActor(
            Staged staged, ZLinkActorAcceptedJournal.Record record) {
        requireOwner(staged);
        for (int index = 0; index < staged.request.actors().size(); index++) {
            if (staged.request.actors().get(index).actorId().equals(record.actorId())) {
                return backend.replayActor(staged.spot, staged.actors.get(index), record);
            }
        }
        return CompletableFuture.failedFuture(
                new IllegalArgumentException(
                        "accepted journal references an Actor outside the aggregate"));
    }

    private static void requireStagingPrefix(Request initial, Request finalRequest) {
        Objects.requireNonNull(finalRequest, "finalRequest");
        if (initial.spotKind() != finalRequest.spotKind()
                || initial.spotType() != finalRequest.spotType()
                || !initial.spotStableType().equals(finalRequest.spotStableType())
                || !initial.spotId().equals(finalRequest.spotId())
                || initial.objectGeneration() != finalRequest.objectGeneration()
                || initial.restoreSpotSnapshot() != finalRequest.restoreSpotSnapshot()
                || !Arrays.equals(initial.spotState(), finalRequest.spotState())
                || !Arrays.equals(initial.timerEnvelope(), finalRequest.timerEnvelope())
                || !sameActors(initial.actors(), finalRequest.actors())
                || !journalIsPrefix(initial.acceptedJournal(), finalRequest.acceptedJournal())) {
            throw new IllegalArgumentException(
                    "final relocation root does not extend its staging root");
        }
    }

    private static boolean sameActors(
            List<ActorParticipant> initial, List<ActorParticipant> finalActors) {
        if (initial.size() != finalActors.size()) {
            return false;
        }
        for (int index = 0; index < initial.size(); index++) {
            ActorParticipant left = initial.get(index);
            ActorParticipant right = finalActors.get(index);
            if (!left.actorId().equals(right.actorId())
                    || !left.actorType().equals(right.actorType())
                    || left.restoreSnapshot() != right.restoreSnapshot()
                    || !Objects.equals(left.preparedActorRef(), right.preparedActorRef())
                    || !Arrays.equals(left.state(), right.state())
                    || !Arrays.equals(left.timerEnvelope(), right.timerEnvelope())) {
                return false;
            }
        }
        return true;
    }

    private static boolean journalIsPrefix(
            Map<String, List<ZLinkQueuedWireRecord>> initial,
            Map<String, List<ZLinkQueuedWireRecord>> finalJournal) {
        for (var lane : initial.entrySet()) {
            List<ZLinkQueuedWireRecord> completed = finalJournal.get(lane.getKey());
            if (completed == null || completed.size() < lane.getValue().size()) {
                return false;
            }
            for (int index = 0; index < lane.getValue().size(); index++) {
                if (!sameRecord(lane.getValue().get(index), completed.get(index))) {
                    return false;
                }
            }
        }
        return true;
    }

    private static boolean sameRecord(ZLinkQueuedWireRecord left, ZLinkQueuedWireRecord right) {
        return left.sequence() == right.sequence()
                && Objects.equals(left.payload(), right.payload());
    }

    CompletionStage<Void> discard(Staged staged) {
        Objects.requireNonNull(staged, "staged");
        List<String> debugDiscardNames = new ArrayList<>();
        List<PendingIngress> pending =
                inStateLane(
                        staged,
                        () -> {
                            requireActive(staged);
                            if (staged.published) {
                                throw new IllegalStateException(
                                        "committed aggregate staging cannot roll back to source");
                            }
                            assert captureDiscardedIngress(staged, debugDiscardNames);
                            staged.ingressClosed = true;
                            staged.terminal = true;
                            List<PendingIngress> captured =
                                    new ArrayList<>(
                                            staged.relayedIngress.size()
                                                    + staged.pendingIngress.size());
                            captured.addAll(staged.relayedIngress);
                            captured.addAll(staged.pendingIngress);
                            if (staged.durableBacklog != null) {
                                captured.addAll(staged.durableBacklog.relayed);
                                captured.addAll(staged.durableBacklog.temporary);
                                staged.durableBacklog = null;
                            }
                            staged.relayedIngress.clear();
                            staged.pendingIngress.clear();
                            return captured;
                        });
        ZLinkFrameworkException aborted =
                ZLinkFrameworkErrorOrigin.framework(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "aggregate relocation target staging was aborted");
        pending.forEach(ingress -> notifyIngressFailure(ingress, aborted));
        return ZLinkHandlerStages.fromStageSupplier(
                        () -> discardPartial(staged.spot, staged.actors))
                .whenComplete(
                        (ignored, failure) -> {
                            staged.restorePermit.close();
                            if (failure == null) {
                                for (String name : debugDiscardNames) {
                                    assert staged.debugProbe.complete(name);
                                }
                                assert staged.debugProbe.assertDrainedResult();
                            }
                        });
    }

    private static boolean captureDiscardedIngress(Staged staged, List<String> names) {
        List<PendingIngress> relayed = staged.relayedIngress;
        List<PendingIngress> temporary = staged.pendingIngress;
        if (staged.durableBacklog != null) {
            relayed = staged.durableBacklog.relayed;
            temporary = staged.durableBacklog.temporary;
            for (var lane : staged.durableBacklog.finalRequest.acceptedJournal().entrySet()) {
                for (var record : lane.getValue()) {
                    names.add("journal:" + lane.getKey() + ":" + record.sequence());
                }
            }
        }
        int relayedIndex = 0;
        for (PendingIngress ingress : relayed) {
            names.add("relayed:" + ingress.laneId() + ":" + relayedIndex++);
        }
        int temporaryIndex = 0;
        for (PendingIngress ingress : temporary) {
            names.add("temporary:" + ingress.laneId() + ":" + temporaryIndex++);
        }
        return true;
    }

    private void requireOwner(Staged staged) {
        if (staged == null || staged.owner != this) {
            throw new IllegalStateException("aggregate staging belongs to another owner");
        }
    }

    private void requireActive(Staged staged) {
        requireOwner(staged);
        if (staged.terminal) {
            throw new IllegalStateException("aggregate staging fence is not active");
        }
    }

    private static <T> T inStateLane(Staged staged, Supplier<T> work) {
        return staged.stateLane.awaitResult(work);
    }

    private static void validateJournal(Map<String, List<ZLinkQueuedWireRecord>> journal) {
        for (Map.Entry<String, List<ZLinkQueuedWireRecord>> lane : journal.entrySet()) {
            if (lane.getKey() == null || lane.getKey().isBlank()) {
                throw new IllegalArgumentException("accepted journal lane id is required");
            }
            long previous = 0;
            for (ZLinkQueuedWireRecord record : lane.getValue()) {
                if (record.sequence() <= previous) {
                    throw new IllegalArgumentException(
                            "accepted journal sequence must be strictly increasing");
                }
                previous = record.sequence();
            }
        }
    }

    @FunctionalInterface
    interface JournalReplayer {
        CompletionStage<Void> replay(String laneId, ZLinkQueuedWireRecord record);

        default java.util.function.Supplier<CompletionStage<Void>> prepareReplay(
                String laneId,
                ZLinkQueuedWireRecord record,
                CompletionStage<Void> terminal,
                java.util.function.Consumer<CompletionStage<Void>> observe) {
            observe.accept(terminal);
            return () -> replay(laneId, record);
        }
    }

    interface IngressHold {
        CompletionStage<Void> resume(Runnable beforeDispatch);
    }

    interface PreparedSpot {
        void requireExecution();

        Object surface();

        CompletionStage<Void> completeRelocationReady();

        CompletionStage<IngressHold> beginIngressHold();

        CompletionStage<Void> enqueue(
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> turn,
                CompletableFuture<Void> admission);

        default void setCommittedAuthority(ZLinkAuthoritySnapshot snapshot) {}

        default InstanceRouteFence committedInstanceRoute() {
            throw new IllegalStateException("staged Spot is not an Instance Spot");
        }

        CompletionStage<Void> publish();

        void publishTimers();

        CompletionStage<List<byte[]>> replay(ZLinkSpotAcceptedJournal.Record record);

        CompletionStage<Void> discard();

        default void openSubscriptions() {}

        default ZLinkSpot<?> actorSpot() {
            throw new IllegalStateException("staged Spot does not own Actor participants");
        }

        default void stageActorTimers(String actorId, byte[] timerEnvelope) {
            throw new IllegalStateException("staged Spot does not own Actor participants");
        }

        default void publishActorTimers(String actorId) {
            throw new IllegalStateException("staged Spot does not own Actor participants");
        }

        default CompletionStage<Optional<byte[]>> replayActor(
                ZLinkActorRuntime.PreparedTransferredActor actor,
                ZLinkActorAcceptedJournal.Record record) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("staged Spot does not own Actor participants"));
        }
    }

    interface StagingBackend {
        default void observeReply(CompletionStage<Void> delivery) {}

        CompletionStage<PreparedSpot> prepareSpot(Request request);

        CompletionStage<Void> restoreSpot(
                PreparedSpot preparedSpot,
                Request request,
                ZLinkRelocationCancellation cancellation);

        CompletionStage<Object> prepareActor(
                ActorParticipant participant, ZLinkRelocationCancellation cancellation);

        default CompletionStage<Void> completeRelocationReady(PreparedSpot preparedSpot) {
            return preparedSpot.completeRelocationReady();
        }

        default CompletionStage<IngressHold> beginIngressHold(PreparedSpot preparedSpot) {
            return preparedSpot.beginIngressHold();
        }

        default CompletionStage<Void> resumeIngress(
                PreparedSpot preparedSpot, IngressHold ingressHold, Runnable beforeDispatch) {
            return ingressHold.resume(beforeDispatch);
        }

        CompletionStage<QueuedTurn> prepareIngress(Object preparedActor);

        CompletionStage<Void> enqueueIngress(
                PreparedSpot preparedSpot,
                List<QueuedTurn> dispatches,
                String laneId,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> turn,
                CompletableFuture<Void> admission);

        default CompletionStage<Void> stageActorTimers(
                PreparedSpot preparedSpot,
                Object preparedActor,
                ActorParticipant participant,
                byte[] timerEnvelope) {
            return stageActorTimers(preparedActor, timerEnvelope);
        }

        default CompletionStage<Void> stageActorTimers(Object preparedActor, byte[] timerEnvelope) {
            if (ZLinkSpotTimerRelocationEnvelope.canonicalize(timerEnvelope).isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            return CompletableFuture.failedFuture(
                    new IllegalStateException("staged Actor timer runtime is unavailable"));
        }

        default CompletionStage<Void> publishSpot(PreparedSpot preparedSpot) {
            return preparedSpot.publish();
        }

        default void setCommittedActorAuthority(
                Object preparedActor, ZLinkAuthoritySnapshot snapshot) {}

        CompletionStage<Void> publishActor(
                PreparedSpot preparedSpot,
                Object preparedActor,
                String targetSpotId,
                Long targetOwnerGeneration);

        void completeActor(Object preparedActor);

        default void publishActorTimers(
                PreparedSpot preparedSpot, Object preparedActor, ActorParticipant participant) {
            if (!ZLinkSpotTimerRelocationEnvelope.canonicalize(participant.timerEnvelope())
                    .isEmpty()) {
                throw new IllegalStateException("staged Actor timer runtime is unavailable");
            }
        }

        default void publishTimers(PreparedSpot preparedSpot) {
            preparedSpot.publishTimers();
        }

        default CompletionStage<List<byte[]>> replaySpot(
                PreparedSpot preparedSpot, ZLinkSpotAcceptedJournal.Record record) {
            return preparedSpot.replay(record);
        }

        default CompletionStage<Optional<byte[]>> replayActor(
                PreparedSpot preparedSpot,
                Object preparedActor,
                ZLinkActorAcceptedJournal.Record record) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("staged Actor replay is unavailable"));
        }

        CompletionStage<Void> discardActor(Object preparedActor);

        default CompletionStage<Void> discardSpot(PreparedSpot preparedSpot) {
            return preparedSpot.discard();
        }
    }

    record ActorParticipant(
            String actorId,
            String actorType,
            byte[] state,
            boolean restoreSnapshot,
            ZLinkBackendActorRef preparedActorRef,
            byte[] timerEnvelope) {
        ActorParticipant(
                String actorId,
                String actorType,
                byte[] state,
                boolean restoreSnapshot,
                ZLinkBackendActorRef preparedActorRef) {
            this(
                    actorId,
                    actorType,
                    state,
                    restoreSnapshot,
                    preparedActorRef,
                    ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of()));
        }

        ActorParticipant {
            if (actorId == null || actorId.isBlank() || actorType == null || actorType.isBlank()) {
                throw new IllegalArgumentException("Actor id and stable type are required");
            }
            state = Objects.requireNonNull(state, "state").clone();
            timerEnvelope = Objects.requireNonNull(timerEnvelope, "timerEnvelope").clone();
            ZLinkSpotTimerRelocationEnvelope.canonicalize(timerEnvelope);
        }

        @Override
        public byte[] state() {
            return state.clone();
        }

        @Override
        public byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }
    }

    record Request(
            ZLinkPlacementObjectKind spotKind,
            Class<?> spotType,
            String spotStableType,
            String spotId,
            long objectGeneration,
            byte[] spotState,
            boolean restoreSpotSnapshot,
            byte[] timerEnvelope,
            List<ActorParticipant> actors,
            Map<String, List<ZLinkQueuedWireRecord>> acceptedJournal) {
        Request(
                Class<?> spotType,
                String spotStableType,
                String spotId,
                long objectGeneration,
                byte[] spotState,
                boolean restoreSpotSnapshot,
                byte[] timerEnvelope,
                List<ActorParticipant> actors,
                Map<String, List<ZLinkQueuedWireRecord>> acceptedJournal) {
            this(
                    ZLinkPlacementObjectKind.USER_SPOT,
                    spotType,
                    spotStableType,
                    spotId,
                    objectGeneration,
                    spotState,
                    restoreSpotSnapshot,
                    timerEnvelope,
                    actors,
                    acceptedJournal);
        }

        Request {
            Objects.requireNonNull(spotKind, "spotKind");
            Objects.requireNonNull(spotType, "spotType");
            // objectGeneration is spec-bounded to `1..long.MaxValue`
            // (01-glossary "ObjectGeneration"), so `<= 0` never
            // misclassifies valid traffic. Aligned to `== 0` for
            // consistency with the equivalent check already fixed at
            // ZLinkJavaRawSpotNode.createSpot (commit b7443ed9b4).
            if (spotStableType == null
                    || spotStableType.isBlank()
                    || spotId == null
                    || spotId.isBlank()
                    || objectGeneration == 0) {
                throw new IllegalArgumentException(
                        "Spot stable type, id and generation are required");
            }
            spotState = Objects.requireNonNull(spotState, "spotState").clone();
            timerEnvelope = Objects.requireNonNull(timerEnvelope, "timerEnvelope").clone();
            actors = List.copyOf(Objects.requireNonNull(actors, "actors"));
            LinkedHashMap<String, List<ZLinkQueuedWireRecord>> journalCopy = new LinkedHashMap<>();
            Objects.requireNonNull(acceptedJournal, "acceptedJournal")
                    .forEach((lane, records) -> journalCopy.put(lane, List.copyOf(records)));
            acceptedJournal = Collections.unmodifiableMap(journalCopy);
            validateJournal(acceptedJournal);
        }

        @Override
        public byte[] spotState() {
            return spotState.clone();
        }

        @Override
        public byte[] timerEnvelope() {
            return timerEnvelope.clone();
        }
    }

    static final class Staged {
        private final ZLinkUserSpotAggregateStagingOwner owner;
        private final Request request;
        private final PreparedSpot spot;
        private final List<Object> actors;
        private final IngressHold ingressHold;
        private final ZLinkActivationAdmission.Permit restorePermit;
        private final List<PendingIngress> relayedIngress = new ArrayList<>();
        private final List<PendingIngress> pendingIngress = new ArrayList<>();
        private AsyncDrainProbe debugProbe;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        DurableBacklog durableBacklog;
        private Map<String, ZLinkAuthoritySnapshot> committed = Map.of();
        private ZLinkMovingSessions sessions = ZLinkMovingSessions.NONE;
        private volatile boolean published;
        private boolean ingressClosed;
        private boolean backlogSealed;
        private boolean terminal;

        private Staged(
                ZLinkUserSpotAggregateStagingOwner owner,
                Request request,
                PreparedSpot spot,
                List<Object> actors,
                IngressHold ingressHold,
                ZLinkActivationAdmission.Permit restorePermit) {
            this.owner = owner;
            this.request = request;
            this.spot = spot;
            this.actors = List.copyOf(actors);
            this.ingressHold = ingressHold;
            this.restorePermit = restorePermit;
            assert (debugProbe = new AsyncDrainProbe()) != null;
        }

        List<AsyncDrainProbe.Pending> pendingDrainWork() {
            return inStateLane(this, debugProbe::pending);
        }

        boolean hasTemporarySpotIngress(String spotId) {
            return request.spotId().equals(spotId)
                    && pendingDrainWork().stream()
                            .anyMatch(item -> item.name().startsWith("temporary:spot:"));
        }

        boolean isPublished() {
            return published;
        }

        void requireExecution() {
            spot.requireExecution();
            for (Object actor : actors) {
                if (actor instanceof ZLinkActorRuntime.PreparedTransferredActor prepared) {
                    prepared.requireExecution();
                }
            }
        }

        int actorCount() {
            return request.actors().size();
        }
    }

    static final class DurableBacklog {
        private final ZLinkUserSpotAggregateStagingOwner owner;
        private final Staged staged;
        private final Request finalRequest;
        private final JournalReplayer replayer;
        private final List<PendingIngress> relayed;
        private final List<PendingIngress> temporary;
        private AsyncDrainProbe debugProbe;
        private boolean consumed;

        private DurableBacklog(
                ZLinkUserSpotAggregateStagingOwner owner,
                Staged staged,
                Request finalRequest,
                JournalReplayer replayer,
                List<PendingIngress> relayed,
                List<PendingIngress> temporary) {
            this.owner = owner;
            this.staged = staged;
            this.finalRequest = finalRequest;
            this.replayer = replayer;
            this.relayed = List.copyOf(relayed);
            this.temporary = List.copyOf(temporary);
            assert (debugProbe = staged.debugProbe) != null;
            assert registerObligations();
        }

        private boolean registerObligations() {
            for (var lane : finalRequest.acceptedJournal().entrySet()) {
                for (var record : lane.getValue()) {
                    debugProbe.expect(
                            "journal:" + lane.getKey() + ":" + record.sequence(),
                            "aggregate staging owner");
                }
            }
            return true;
        }
    }

    private static final class ProductionBackend implements StagingBackend {
        @Override
        public void observeReply(CompletionStage<Void> delivery) {
            runtime.observeRelocationReply(delivery);
        }

        private final ZLinkSpotLifecycle spots;
        private final ZLinkActorRuntime actors;
        private final ZLinkRelocationAdapterRegistry adapters;
        private final ZLinkSpotRuntime runtime;
        private final String meshName;

        private ProductionBackend(
                ZLinkSpotLifecycle spots,
                ZLinkActorRuntime actors,
                ZLinkRelocationAdapterRegistry adapters,
                ZLinkSpotRuntime runtime,
                String meshName) {
            this.meshName = meshName;
            this.spots = spots;
            this.actors = actors;
            this.adapters = adapters;
            this.runtime = runtime;
        }

        @Override
        public CompletionStage<PreparedSpot> prepareSpot(Request request) {
            if (request.spotKind() == ZLinkPlacementObjectKind.INSTANCE_SPOT) {
                return runtime.prepareInstanceSpotRelocation(
                                meshName,
                                request.spotType().asSubclass(ZLinkInstanceSpot.class),
                                request.spotId(),
                                request.objectGeneration(),
                                request.timerEnvelope())
                        .thenApply(PreparedInstanceSpot::new);
            }
            return spots.prepareRelocationReserved(
                            meshName,
                            request.spotType(),
                            request.spotId(),
                            request.objectGeneration(),
                            request.timerEnvelope())
                    .thenApply(PreparedUserSpot::new);
        }

        @Override
        public CompletionStage<Void> restoreSpot(
                PreparedSpot spot, Request request, ZLinkRelocationCancellation cancellation) {
            CompletionStage<Void> restore =
                    request.restoreSpotSnapshot()
                            ? adapters.restoreSpot(
                                    request.spotStableType(),
                                    spot.surface(),
                                    request.spotState(),
                                    cancellation)
                            : CompletableFuture.completedFuture(null);
            return restore.thenRun(() -> validateJournal(request.acceptedJournal()));
        }

        @Override
        public CompletionStage<QueuedTurn> prepareIngress(Object actor) {
            return actors.prepareTransferredActorDispatch(
                    (ZLinkActorRuntime.PreparedTransferredActor) actor);
        }

        @Override
        public CompletionStage<Void> enqueueIngress(
                PreparedSpot spot,
                List<QueuedTurn> dispatches,
                String laneId,
                Supplier<WireRecord> record,
                long recordSizeHint,
                Supplier<CompletionStage<Void>> turn,
                CompletableFuture<Void> admission) {
            if (laneId.equals(SPOT_LANE)) {
                return spot.enqueue(record, recordSizeHint, turn, admission);
            }
            if (laneId.startsWith("actor:")) {
                var dispatch =
                        dispatches.stream()
                                .filter(
                                        candidate ->
                                                candidate
                                                        .actorId()
                                                        .equals(
                                                                laneId.substring(
                                                                        "actor:".length())))
                                .findFirst()
                                .orElseThrow(
                                        () ->
                                                new IllegalArgumentException(
                                                        "Actor dispatch is outside aggregate"));
                return actors.submitActorDispatchLazyRecord(
                        dispatch, record, recordSizeHint, turn, () -> {}, admission);
            }
            throw new IllegalArgumentException("unknown accepted journal lane: " + laneId);
        }

        @Override
        public CompletionStage<Object> prepareActor(
                ActorParticipant participant, ZLinkRelocationCancellation cancellation) {
            return actors.prepareRelocatedActor(
                            meshName,
                            participant.actorId(),
                            participant.actorType(),
                            participant.state(),
                            participant.restoreSnapshot(),
                            adapters,
                            cancellation,
                            participant.preparedActorRef())
                    .thenApply(value -> value);
        }

        @Override
        public CompletionStage<Void> stageActorTimers(
                PreparedSpot spot,
                Object preparedActor,
                ActorParticipant participant,
                byte[] timerEnvelope) {
            spot.stageActorTimers(participant.actorId(), timerEnvelope);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void setCommittedActorAuthority(Object value, ZLinkAuthoritySnapshot snapshot) {
            ((ZLinkActorRuntime.PreparedTransferredActor) value).setCommittedAuthority(snapshot);
        }

        @Override
        public CompletionStage<Void> publishActor(
                PreparedSpot spot, Object value, String targetSpotId, Long targetOwnerGeneration) {
            var prepared = (ZLinkActorRuntime.PreparedTransferredActor) value;
            var published =
                    targetOwnerGeneration == null
                            ? actors.publishPreparedTransferredActor(prepared)
                            : actors.publishPreparedTransferredActor(
                                    prepared,
                                    targetSpotId,
                                    targetOwnerGeneration,
                                    spot.actorSpot());
            return published.thenApply(ignored -> null);
        }

        @Override
        public void completeActor(Object value) {
            actors.completePreparedTransferredActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) value);
        }

        @Override
        public void publishActorTimers(
                PreparedSpot spot, Object preparedActor, ActorParticipant participant) {
            spot.publishActorTimers(participant.actorId());
        }

        @Override
        public CompletionStage<Optional<byte[]>> replayActor(
                PreparedSpot spot, Object preparedActor, ZLinkActorAcceptedJournal.Record record) {
            return spot.replayActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) preparedActor, record);
        }

        @Override
        public CompletionStage<Void> discardActor(Object value) {
            return actors.discardPreparedTransferredActor(
                    (ZLinkActorRuntime.PreparedTransferredActor) value);
        }

        private final class PreparedUserSpot implements PreparedSpot {
            private final ZLinkSpotLifecycle.PreparedUserSpot prepared;
            private ZLinkAuthoritySnapshot committed;

            private PreparedUserSpot(ZLinkSpotLifecycle.PreparedUserSpot prepared) {
                this.prepared = prepared;
            }

            @Override
            public ZLinkSpot<?> surface() {
                return spots.preparedSpot(prepared);
            }

            @Override
            public CompletionStage<Void> completeRelocationReady() {
                return spots.completeRelocationReady(prepared);
            }

            @Override
            public void requireExecution() {
                prepared.created().activation().context.requireExecution();
            }

            @Override
            public CompletionStage<IngressHold> beginIngressHold() {
                return spots.beginReservedIngressHold(prepared)
                        .thenApply(
                                seal ->
                                        beforeDispatch ->
                                                spots.resumeReservedIngress(
                                                        prepared, seal, beforeDispatch));
            }

            @Override
            public CompletionStage<Void> enqueue(
                    Supplier<WireRecord> record,
                    long recordSizeHint,
                    Supplier<CompletionStage<Void>> turn,
                    CompletableFuture<Void> admission) {
                return prepared.created()
                        .activation()
                        .context
                        .enqueueAcceptedDispatch(record, recordSizeHint, turn, () -> {}, admission);
            }

            @Override
            public void setCommittedAuthority(ZLinkAuthoritySnapshot snapshot) {
                committed = snapshot;
            }

            @Override
            public CompletionStage<Void> publish() {
                return spots.publishReserved(prepared, committed);
            }

            @Override
            public void publishTimers() {
                spots.publishReservedTimers(prepared);
            }

            @Override
            public CompletionStage<List<byte[]>> replay(ZLinkSpotAcceptedJournal.Record record) {
                return spots.replayReserved(prepared, record);
            }

            @Override
            public CompletionStage<Void> discard() {
                return spots.discardReserved(prepared);
            }

            @Override
            public void openSubscriptions() {
                prepared.created().activation().backendSpot.openSubscriptions();
            }

            @Override
            public ZLinkSpot<?> actorSpot() {
                return surface();
            }

            @Override
            public void stageActorTimers(String actorId, byte[] timerEnvelope) {
                spots.stageReservedActorTimers(prepared, actorId, timerEnvelope);
            }

            @Override
            public void publishActorTimers(String actorId) {
                spots.publishReservedActorTimers(prepared, actorId);
            }

            @Override
            public CompletionStage<Optional<byte[]>> replayActor(
                    ZLinkActorRuntime.PreparedTransferredActor actor,
                    ZLinkActorAcceptedJournal.Record record) {
                if (runtime == null) {
                    return CompletableFuture.failedFuture(
                            new IllegalStateException(
                                    "staged Actor replay runtime is unavailable"));
                }
                return runtime.replayPreparedActor(prepared, actor, record);
            }
        }

        private final class PreparedInstanceSpot implements PreparedSpot {
            private final ZLinkInstanceSpotActivation activation;
            private ZLinkAuthoritySnapshot committed;

            private PreparedInstanceSpot(ZLinkInstanceSpotActivation activation) {
                this.activation = activation;
            }

            @Override
            public ZLinkInstanceSpot surface() {
                return activation.spot();
            }

            @Override
            public CompletionStage<Void> completeRelocationReady() {
                return activation.context.initializeRelocation(
                        () -> activation.initializeRelocatedSpot(surface()::onInitialize));
            }

            @Override
            public void requireExecution() {
                ZLinkSpotCloseCallAccess.requireExecution(activation.context.ownerQueue(), true);
            }

            @Override
            public CompletionStage<IngressHold> beginIngressHold() {
                var queue = activation.context.ownerQueue();
                return ZLinkSpotCloseCallAccess.relocationPreparationSeal(queue)
                        .thenApply(
                                seal -> {
                                    var held = seal.orElseThrow();
                                    return beforeDispatch ->
                                            ZLinkSpotCloseCallAccess.abortRelocation(
                                                            queue, held, beforeDispatch)
                                                    .thenAccept(ZLinkSpotLifecycle::requireResumed);
                                });
            }

            @Override
            public CompletionStage<Void> enqueue(
                    Supplier<WireRecord> record,
                    long recordSizeHint,
                    Supplier<CompletionStage<Void>> turn,
                    CompletableFuture<Void> admission) {
                return ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                        activation.context.ownerQueue(),
                        record,
                        recordSizeHint,
                        turn,
                        () -> {},
                        admission);
            }

            @Override
            public void setCommittedAuthority(ZLinkAuthoritySnapshot snapshot) {
                committed = snapshot;
                runtime.setRelocatedInstanceAuthority(activation, snapshot);
            }

            @Override
            public InstanceRouteFence committedInstanceRoute() {
                return activation.authorityRouteFence();
            }

            @Override
            public CompletionStage<Void> publish() {
                return runtime.publishRelocatedInstanceSpot(activation, committed);
            }

            @Override
            public void publishTimers() {
                activation.context.timers.publishStagedRestore();
            }

            @Override
            public CompletionStage<List<byte[]>> replay(ZLinkSpotAcceptedJournal.Record record) {
                return activation.replayAccepted(
                        record, received -> activation.replayMessage(received, null));
            }

            @Override
            public CompletionStage<Void> discard() {
                return activation
                        .context
                        .ownerQueue()
                        .discardActivationPreparation()
                        .thenCompose(ignored -> runtime.discardInstanceSpotActivation(activation));
            }
        }
    }

    /** {@code publisher} is the node a held publish came from; its record names this node. */
    private record PendingIngress(
            String laneId,
            Function<PreparedSpot, Supplier<WireRecord>> bindRecord,
            long recordSizeHint,
            Consumer<List<Message>> reply,
            Consumer<Throwable> failure,
            CompletableFuture<Boolean> confirmation,
            RoutingId publisher) {
        private PendingIngress(
                String objectId,
                boolean actor,
                WireRecord record,
                Consumer<List<Message>> reply,
                Consumer<Throwable> failure,
                CompletableFuture<Boolean> confirmation) {
            this(
                    actor ? "actor:" + objectId : SPOT_LANE,
                    frozenRecord(record),
                    record.size(),
                    reply,
                    failure,
                    confirmation,
                    null);
        }

        private static Function<PreparedSpot, Supplier<WireRecord>> frozenRecord(
                WireRecord record) {
            return ignored -> () -> record;
        }
    }
}
