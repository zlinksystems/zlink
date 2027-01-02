package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkRelocationCancellation;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime.LocalActorReply;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.spots.ZLinkSpot;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

final class ZLinkActorSessionCoordinator {
    private static final long RELOCATION_RECORD_OVERHEAD_BYTES = 512L;

    record ActorRoute(
            Optional<String> joinedSpotId,
            ZLinkBackendActorRef actorRef,
            boolean remoteJoinedSpot) {}

    record LocalDispatch(ZLinkActor actor, Optional<String> joinedSpotId) {}

    ZLinkActorRuntime actors;

    void attach(
            ZLinkActorRuntime actors,
            ZLinkActorRuntime.CreatedNotifier createdNotifier,
            Supplier<Object> actorCreateContextSupplier,
            Function<ZLinkActor, CompletionStage<Void>> disconnectedNotifier,
            Function<String, ZLinkSpot<?>> spotResolver,
            Function<String, String> spotMeshResolver) {
        this.actors = actors;
        actors.setCreatedNotifier(createdNotifier);
        actors.setActorCreateContextSupplier(actorCreateContextSupplier);
        actors.setDisconnectedNotifier(disconnectedNotifier);
        actors.setSpotResolver(spotResolver);
        actors.setSpotMeshResolver(spotMeshResolver);
    }

    boolean available() {
        return actors != null;
    }

    boolean hasActorsInSpot(String spotId) {
        return actors != null && actors.hasActorsInSpot(spotId);
    }

    List<String> actorIdsInSpot(String spotId) {
        return actors == null ? List.of() : actors.actorIdsInSpot(spotId);
    }

    CompletionStage<ZLinkSerialExecutionQueue> actorRelocationLaneAsync(String actorId) {
        return requireActors().actorRelocationLaneAsync(actorId);
    }

    CompletionStage<Boolean> destroyClosingDecision(String actorId) {
        return actors == null ? null : actors.destroyClosingDecision(actorId);
    }

    ZLinkActorRuntime.RelocationActorSnapshot relocationActorSnapshot(String actorId) {
        return actors == null ? null : actors.relocationActorSnapshot(actorId);
    }

    boolean wasDiscardedByExecutionRightLoss(String actorId, long expectedGeneration) {
        return actors != null
                && actors.wasDiscardedByExecutionRightLoss(actorId, expectedGeneration);
    }

    systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken currentOwnerToken() {
        return actors == null ? null : actors.currentOwnerToken();
    }

    boolean isSourceOwnerLeaseLost(
            systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken
                    sourceOwner) {
        return actors != null && actors.isSourceOwnerLeaseLost(sourceOwner);
    }

    CompletionStage<
                    Optional<
                            systems.zlink.framework.runtime.internal.relocation
                                    .ZLinkRetainedSerialQueueCommit.Commit>>
            retainActorRelocationCommitAsync(String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return requireActors().retainActorRelocationCommitAsync(actorId, seal);
    }

    CompletionStage<Boolean> abortActorRelocationAsync(
            String actorId, ZLinkQueuedWireRecord.Seal seal) {
        return requireActors().abortActorRelocationAsync(actorId, seal);
    }

    Optional<ZLinkActor> localActor(String actorId) {
        return actors == null ? Optional.empty() : actors.localActor(actorId);
    }

    ZLinkActorRuntime.DispatchLocation dispatchLocation(String actorId) {
        return actors == null ? null : actors.dispatchLocation(actorId);
    }

    CompletionStage<ZLinkActorRuntime.DispatchLocation> dispatchLocationAsync(String actorId) {
        return actors == null
                ? CompletableFuture.completedFuture(null)
                : actors.dispatchLocationAsync(actorId);
    }

    void stageRelocationMessageFollow(
            String targetMeshName,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    target) {
        requireActors().stageRelocationMessageFollow(targetMeshName, source, target);
    }

    CompletionStage<Void> stageRelocationMessageFollowAsync(
            String targetMeshName,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source,
            ZLinkBackendActorRef targetActor,
            CompletionStage<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6BWireCodec.ActorRouteFence>
                    targetFence) {
        return requireActors()
                .stageRelocationMessageFollowAsync(
                        targetMeshName, source, targetActor, targetFence);
    }

    CompletionStage<Void> commitRelocationMessageFollowAsync(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source) {
        return requireActors().commitRelocationMessageFollowAsync(source);
    }

    CompletionStage<Void> confirmRelocationMessageFollow(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source) {
        return requireActors().confirmRelocationMessageFollow(source);
    }

    void abortRelocationMessageFollow(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source) {
        requireActors().abortRelocationMessageFollow(source);
    }

    void abortRelocationMessageFollow(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source,
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    target) {
        requireActors().abortRelocationMessageFollow(source, target);
    }

    CompletionStage<Void> abortRelocationMessageFollowAsync(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .ActorRouteFence
                    source) {
        return requireActors().abortRelocationMessageFollowAsync(source);
    }

    String actorType(String actorId) {
        ZLinkActor actor =
                localActor(actorId)
                        .orElseThrow(
                                () ->
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "local actor is not available: " + actorId));
        return requireActors().actorTypeFor(actor);
    }

    String actorMeshName(String actorId) {
        return localActor(actorId)
                .orElseThrow(
                        () ->
                                new ZLinkConfigurationException(
                                        "local actor is not available: " + actorId))
                .context()
                .meshName();
    }

    Optional<ZLinkBackendActorRef> localActorRef(String actorId) {
        return requireActors().localActorRef(actorId);
    }

    ZLinkBackendActorRef actorRef(String actorId) {
        return localActorRef(actorId)
                .orElseThrow(
                        () ->
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                                        "local actor is not available: " + actorId));
    }

    CompletionStage<ZLinkActorRuntime.PreparedTransferredActor> prepareRelocatedActor(
            String targetMeshName,
            String actorId,
            String actorType,
            byte[] state,
            boolean restoreSnapshot,
            systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry
                    adapters,
            ZLinkRelocationCancellation cancellation,
            ZLinkBackendActorRef actorRef) {
        return requireActors()
                .prepareRelocatedActor(
                        targetMeshName,
                        actorId,
                        actorType,
                        state,
                        restoreSnapshot,
                        adapters,
                        cancellation,
                        actorRef);
    }

    CompletionStage<Void> publishRelocatedActor(
            ZLinkActorRuntime.PreparedTransferredActor actor,
            String targetSpotId,
            long authorityOwnerGeneration,
            ZLinkSpot<?> membershipSpot) {
        return requireActors()
                .publishPreparedTransferredActor(
                        actor, targetSpotId, authorityOwnerGeneration, membershipSpot)
                .thenApply(ignored -> null);
    }

    CompletionStage<java.util.List<CompletableFuture<Void>>> admitRelocationPrefix(
            ZLinkActorRuntime.PreparedTransferredActor prepared,
            systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget target,
            java.util.List<ZLinkQueuedWireRecord> records,
            java.util.function.BiFunction<
                            ZLinkQueuedWireRecord,
                            CompletableFuture<Void>,
                            java.util.function.Supplier<CompletionStage<Void>>>
                    replay,
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue jobs) {
        return requireActors().admitRelocationPrefix(prepared, target, records, replay, jobs);
    }

    void openRelocatedActorAdmission(ZLinkActorRuntime.PreparedTransferredActor actor) {
        requireActors().completePreparedTransferredActor(actor);
    }

    CompletionStage<Void> discardRelocatedActor(ZLinkActorRuntime.PreparedTransferredActor actor) {
        return requireActors().discardPreparedTransferredActor(actor);
    }

    boolean hasBoundSession(String actorId) {
        ZLinkActor actor =
                localActor(actorId)
                        .orElseThrow(
                                () ->
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "local actor is not available: " + actorId));
        return requireActors().hasBoundSession(actor);
    }

    Optional<ZLinkInternalSpotNode.BoundSessionRoute> boundSessionRoute(String actorId) {
        ZLinkActor actor =
                localActor(actorId)
                        .orElseThrow(
                                () ->
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "local actor is not available: " + actorId));
        return requireActors().boundSessionRoute(actor);
    }

    CompletionStage<Void> completeRelocationSource(List<String> actorIds) {
        List<Supplier<? extends CompletionStage<Void>>> cleanups = new ArrayList<>();
        for (String actorId : List.copyOf(actorIds))
            cleanups.add(() -> requireActors().completeRelocationSource(actorId));
        return ZLinkHandlerStages.completeAll(cleanups);
    }

    CompletionStage<Void> retireCommittedRelocationSource(String actorId) {
        return requireActors().retireCommittedRelocationSource(actorId);
    }

    boolean isActorMember(String spotId, String actorId) {
        if (actors == null) {
            return false;
        }
        return actors.localActor(actorId)
                .flatMap(actors::spotId)
                .filter(spotId::equals)
                .isPresent();
    }

    CompletionStage<Optional<Message>> dispatchTransferBacklog(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Predicate<String> isLocalSpot,
            Function<LocalDispatch, CompletionStage<Optional<Message>>> localDispatch) {
        ZLinkActorAcceptedJournal.Record accepted =
                ZLinkActorAcceptedJournal.decode(acceptedJournalRecord);
        if (!accepted.actorId().equals(actorRef.actorId())
                || accepted.objectGeneration() != actorRef.generation()
                || !accepted.header().packetName().equals(header.packetName())
                || accepted.header().requestSequence().isPresent()
                || !Arrays.equals(accepted.payload(), payload.toByteArray())) {
            //  Spec 32-framework-error-model:40 — a decoded handoff record that
            //  fails its integrity check is a ProtocolError.
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor handoff record does not match its frozen target and payload"));
        }
        ZLinkActorRuntime runtime = requireActors();
        Optional<ZLinkActor> localActor = runtime.localActor(actorRef.actorId());
        if (localActor.isEmpty()) {
            //  Spec 32-framework-error-model:36, 15-spot-actor:374 — the local
            //  target actor is not currently available: Unavailable.
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "local actor is not available: " + actorRef.actorId()));
        }
        ZLinkActor actor = localActor.get();
        Optional<String> joinedSpotId = runtime.spotId(actor);
        CompletableFuture<Optional<Message>> result = new CompletableFuture<>();
        // The target-side transfer commit already owns the actor's serialized
        // turn. Enqueuing the replay behind that turn would wait for the
        // commit to finish while the commit waits for this replay.
        if (!runtime.claimAcceptedHandoffOperation(
                actor, accepted.operationHigh(), accepted.operationLow())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return invokeLocalDispatch(localDispatch, new LocalDispatch(actor, joinedSpotId), result)
                .thenCompose(ignored -> result);
    }

    CompletionStage<Optional<LocalActorReply>> dispatchMessageFollow(
            ZLinkBackendActorRef actorRef,
            ZLinkStreamHeader header,
            Message payload,
            WireRecord acceptedJournalRecord,
            Function<LocalDispatch, CompletionStage<Optional<LocalActorReply>>> localDispatch) {
        ZLinkActorAcceptedJournal.Record accepted =
                ZLinkActorAcceptedJournal.decode(acceptedJournalRecord);
        boolean request = header.requestSequence().isPresent();
        if (!accepted.actorId().equals(actorRef.actorId())
                || accepted.objectGeneration() != actorRef.generation()
                || !accepted.header().packetName().equals(header.packetName())
                || !accepted.header().requestSequence().equals(header.requestSequence())
                || accepted.header().codec() != header.codec()
                || !accepted.header().metadata().equals(header.metadata())
                || request != accepted.replyRouteId().isPresent()
                || !Arrays.equals(accepted.payload(), payload.toByteArray())) {
            //  Spec 32-framework-error-model:40 — a Message Follow record that
            //  fails its integrity check is a ProtocolError.
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Message Follow record does not match its original operation"));
        }
        ZLinkActorRuntime runtime = requireActors();
        Optional<ZLinkActor> localActor = runtime.localActor(actorRef.actorId());
        ZLinkBackendActorRef currentRef = localActor.map(runtime::currentRef).orElse(null);
        if (currentRef == null || !currentRef.equals(actorRef)) {
            //  Spec 15-spot-actor:373-374 — a matching ActorId with a different
            //  generation is a stale generation (InvalidOperation); an absent
            //  actor or a differing owner/membership is Unavailable.
            ZLinkFrameworkErrorKind kind =
                    currentRef != null
                                    && currentRef.actorId().equals(actorRef.actorId())
                                    && currentRef.generation() != actorRef.generation()
                            ? ZLinkFrameworkErrorKind.INVALID_OPERATION
                            : ZLinkFrameworkErrorKind.UNAVAILABLE;
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            kind,
                            "Message Follow target actor is not current: " + actorRef.actorId()));
        }
        ZLinkActor actor = localActor.orElseThrow();
        if (!runtime.claimAcceptedHandoffOperation(
                actor, accepted.operationHigh(), accepted.operationLow())) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        Optional<String> joinedSpotId = runtime.spotId(actor);
        CompletableFuture<Optional<LocalActorReply>> result = new CompletableFuture<>();
        return runtime.submitActorDispatch(
                        actor.context().actorId(),
                        acceptedJournalRecord,
                        () ->
                                invokeLocalDispatch(
                                        localDispatch,
                                        new LocalDispatch(actor, joinedSpotId),
                                        result))
                .thenCompose(ignored -> result);
    }

    CompletionStage<Optional<LocalActorReply>> dispatchLocalSession(
            ZLinkBackendActorRef actorRef,
            WireRecord acceptedRecord,
            ZLinkStreamHeader header,
            Message payload,
            CompletableFuture<Void> admission,
            Predicate<String> isLocalSpot,
            Function<LocalDispatch, CompletionStage<Optional<LocalActorReply>>> localDispatch) {
        ZLinkActorRuntime runtime = requireActors();
        Optional<ZLinkActor> localActor = runtime.localActor(actorRef.actorId());
        if (localActor.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "local actor is not available: " + actorRef.actorId()));
        }
        ZLinkActor actor = localActor.get();
        if (runtime.isMoving(actor)) {
            CompletionStage<Optional<Message>> captured =
                    runtime.captureMovingPacket(actor, header, payload, null, acceptedRecord);
            if (captured != null) {
                return captured.thenApply(
                        reply ->
                                reply.map(message -> new LocalActorReply(message, header.codec())));
            }
            return runtime.awaitMoveCompletion(actor)
                    .thenCompose(
                            ignored ->
                                    dispatchLocalSession(
                                            actorRef,
                                            acceptedRecord,
                                            header,
                                            payload,
                                            admission,
                                            isLocalSpot,
                                            localDispatch));
        }
        Optional<String> joinedSpotId = runtime.spotId(actor);
        Optional<ZLinkBackendActorRef> messageFollowTarget =
                runtime.messageFollowTargetActorRef(actor);
        if (messageFollowTarget.isPresent()) {
            // Source cleanup clears membership before the Session owner has
            // switched its route. The committed Message Follow target is the
            // only valid dispatch surface during that bounded interval.
            return runtime.dispatchRemoteJoinedActor(
                            messageFollowTarget.orElseThrow(),
                            null,
                            header,
                            payload,
                            acceptedRecord)
                    .thenApply(reply -> decodeRoutedReply(header, reply));
        }
        if (joinedSpotId.isPresent()
                && currentSpotSurface(actor) == null
                && !isLocalSpot.test(joinedSpotId.get())
                && runtime.canRouteRemoteJoinedSpot(joinedSpotId.get())) {
            return runtime.dispatchRemoteJoinedActor(
                            runtime.currentRef(actor),
                            joinedSpotId.get(),
                            header,
                            payload,
                            acceptedRecord)
                    .thenApply(reply -> decodeRoutedReply(header, reply));
        }
        WireRecord journalRecord =
                acceptedRecord == null
                        ? runtime.encodeLocalActorAccepted(actor, header, payload)
                        : acceptedRecord;
        if (journalRecord == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "canonical local Session Actor journal context is unavailable"));
        }
        String actorId = actor.context().actorId();
        WireRecord record =
                ZLinkActorAcceptedJournal.encode(actorId, header, payload, journalRecord);
        LocalDispatch dispatch = new LocalDispatch(actor, joinedSpotId);
        if (admission != null) {
            return runtime.submitActorDispatch(
                            actorId,
                            record,
                            () -> localDispatch.apply(dispatch).thenAccept(ignored -> {}),
                            () -> {},
                            admission)
                    .thenApply(ignored -> Optional.empty());
        }
        CompletableFuture<Optional<LocalActorReply>> result = new CompletableFuture<>();
        return runtime.submitActorDispatch(
                        actorId, record, () -> invokeLocalDispatch(localDispatch, dispatch, result))
                .thenCompose(ignored -> result);
    }

    private static Optional<LocalActorReply> decodeRoutedReply(
            ZLinkStreamHeader requestHeader, Optional<Message> reply) {
        if (reply.isEmpty()) {
            return Optional.empty();
        }
        try (Message frame = reply.orElseThrow()) {
            return Optional.of(ActorPacketFrames.decodeRoutedReply(requestHeader, frame));
        }
    }

    CompletionStage<Optional<Message>> runPacketTurn(
            ZLinkActor actor,
            ZLinkBackendActorReceived headerPart,
            Supplier<CompletionStage<Optional<Message>>> operation,
            Supplier<WireRecord> relocationRecord,
            Runnable relocationRelease) {
        ZLinkActorRuntime runtime = requireActors();
        String actorId = actor.context().actorId();
        CompletableFuture<Optional<Message>> result = new CompletableFuture<>();
        Supplier<CompletionStage<Void>> turn =
                () ->
                        operation
                                .get()
                                .handle(
                                        (reply, failure) -> {
                                            if (failure == null) {
                                                result.complete(reply);
                                            } else {
                                                result.completeExceptionally(failure);
                                            }
                                            return null;
                                        });
        CompletionStage<Void> submitted =
                !headerPart.hasAcceptedJournalRecord()
                        ? runtime.submitActorDispatch(actorId, turn)
                        : runtime.submitActorDispatchLazyRecord(
                                actorId,
                                relocationRecord,
                                headerPart.message().size() + RELOCATION_RECORD_OVERHEAD_BYTES,
                                turn,
                                () -> {
                                    relocationRelease.run();
                                    result.complete(Optional.empty());
                                });
        return submitted.thenCompose(ignored -> result);
    }

    boolean hasBoundSession(ZLinkActor actor) {
        return requireActors().hasBoundSession(actor);
    }

    Object spotSurface(
            ZLinkActor actor, Function<String, Object> resolver, Supplier<Object> fallback) {
        if (actors != null) {
            String spotId = actor.context().spotId().orElseGet(() -> actors.entrySpotId(actor));
            Object resolved = resolver.apply(spotId);
            if (resolved != null) {
                return resolved;
            }
        }
        return fallback.get();
    }

    ActorRoute routeFor(ZLinkActor actor, RoutingId localNodeRid, Predicate<String> isLocalSpot) {
        ZLinkActorRuntime runtime = requireActors();
        Optional<String> joinedSpotId = runtime.spotId(actor);
        ZLinkBackendActorRef actorRef = runtime.currentRef(actor);
        boolean remote =
                joinedSpotId.isPresent()
                        && !actorRef.nodeRid().equals(localNodeRid)
                        && !isLocalSpot.test(joinedSpotId.get())
                        && runtime.canRouteRemoteJoinedSpot(joinedSpotId.get());
        return new ActorRoute(joinedSpotId, actorRef, remote);
    }

    private static <T> CompletionStage<Void> invokeLocalDispatch(
            Function<LocalDispatch, CompletionStage<Optional<T>>> dispatch,
            LocalDispatch local,
            CompletableFuture<Optional<T>> result) {
        try {
            return dispatch.apply(local)
                    .whenComplete(
                            (reply, error) -> {
                                if (error != null) {
                                    result.completeExceptionally(error);
                                } else {
                                    result.complete(reply);
                                }
                            })
                    .thenApply(ignored -> null);
        } catch (RuntimeException error) {
            result.completeExceptionally(error);
            return CompletableFuture.failedFuture(error);
        }
    }

    private ZLinkActorRuntime requireActors() {
        if (actors == null) {
            throw new ZLinkConfigurationException(
                    "actor runtime is required for Spot actor operation");
        }
        return actors;
    }

    ZLinkActorRuntime runtime() {
        return requireActors();
    }

    private Object currentSpotSurface(ZLinkActor actor) {
        return requireActors().currentSpot(actor);
    }
}
