package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.execution.ZLinkDiscardedExecutionException;
import systems.zlink.framework.runtime.internal.messaging.ZLinkEncodedPayloadAccess;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotActorJoinResult;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;

import zlink.framework.service.v1.ServiceWireV1;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

final class SpotActivation extends SpotActivationBase<DefaultSpotContext>
        implements ZLinkSpotRelocationUnit.Source {
    private final ZLinkSpot<?> spot;
    private volatile String meshName;

    SpotActivation(
            ZLinkSpotRuntime host,
            ZLinkSpotHandlerInvoker spotHandlerInvoker,
            ZLinkSpot<?> spot,
            ZLinkBackendSpot backendSpot,
            DefaultSpotContext context) {
        super(host, spotHandlerInvoker, spot, backendSpot, context);
        this.spot = spot;
        context.bindCloseAdmission(this::hasCommittedClose);
    }

    @Override
    public SpotActivation activation() {
        return this;
    }

    @Override
    public ZLinkUserSpotRelocationBarrier relocationBarrier(ZLinkActorSessionCoordinator actors) {
        return context.relocationBarrier(actors);
    }

    @Override
    public boolean matchesAuthorityFence(
            systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot snapshot) {
        return snapshot.objectGeneration() == context.objectGeneration()
                && snapshot.allocation().objectKind()
                        == systems.zlink.framework.locations.ZLinkPlacementObjectKind.USER_SPOT;
    }

    @Override
    public CompletionStage<Void> cleanupRelocationSource(
            ZLinkSpotLifecycle spots,
            ZLinkUserSpotRelocationBarrier barrier,
            long generation,
            Instant deadline) {
        // A shell remains until its Actors have settled.
        return barrier.relocatesActorMembers()
                ? spots.completeRelocationSource(context.spotId(), generation, deadline)
                : CompletableFuture.completedFuture(null);
    }

    ZLinkSpot<?> spot() {
        return spot;
    }

    /** Records the MeshNode that admitted this User Spot activation (runtime monitoring §5). */
    void admittedBy(String meshName) {
        this.meshName = java.util.Objects.requireNonNull(meshName, "meshName");
    }

    String meshName() {
        return meshName;
    }

    @Override
    CompletionStage<Void> appendSpotHandler(
            CompletionStage<Void> tail, Supplier<CompletionStage<Void>> operation) {
        return tail.thenCompose(ignored -> operation.get());
    }

    CompletionStage<Void> handleDispatchEvent(ZLinkBackendSpotDispatchInfo info) {
        if (info.event() == ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
            return drainRoutesForDispatch();
        }
        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE
                && host.isActorInfrastructureControl(info.actorMessages())) {
            CompletionStage<Void> control =
                    context.enqueueInfrastructureDispatch(
                            () -> dispatchActorMessages(info.actorMessages()));
            return control.whenComplete(
                    (ignored, error) -> {
                        for (ZLinkBackendActorReceived actorMessage : info.actorMessages()) {
                            actorMessage.close();
                        }
                    });
        }
        return context.enqueueDispatch(
                () ->
                        dispatchEventAsync(info)
                                .whenComplete(
                                        (ignored, error) -> {
                                            for (ZLinkBackendActorReceived actorMessage :
                                                    info.actorMessages()) {
                                                actorMessage.close();
                                            }
                                        }));
    }

    private CompletionStage<Void> dispatchEventAsync(ZLinkBackendSpotDispatchInfo info) {
        if (info.event() == ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
            return drainRoutesAsync();
        }
        if (info.event() == ZLinkBackendSpotDispatchEvent.SUBSCRIBE_READABLE) {
            return drainSubscriptionsAsync();
        }
        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
            return dispatchActorMessages(info.actorMessages());
        }
        return CompletableFuture.completedFuture(null);
    }

    private CompletionStage<Void> drainRoutesForDispatch() {
        List<CompletableFuture<Void>> completions = new ArrayList<>();
        ZLinkReceiveBatchBudget batch = new ZLinkReceiveBatchBudget();
        while (batch.canReceiveNext()) {
            var permit =
                    host.reserveApplicationJob(
                            systems.zlink.framework.runtime.internal.dispatch
                                    .ZLinkApplicationJobQueue.Origin.REMOTE);
            if (permit == null) {
                break;
            }
            try (var ignored =
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .enter(permit)) {
                ZLinkBackendReceived received =
                        backendSpot.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                if (received == null) {
                    break;
                }
                long routeBytes =
                        ZLinkReceiveBatchBudget.bytesOf(
                                received.parts(),
                                received.applicationMetadataSize(),
                                received.acceptedJournalRecordSize());
                permit.setPayloadBytes(routeBytes);
                batch.record(routeBytes);
                if (host.dispatchSpotRouteBridgePacket(received)) {
                    received.close();
                    continue;
                }
                var replyRoute =
                        host.registerRelocationReplyLazy(
                                () -> ZLinkSpotAcceptedJournal.encode(received),
                                received,
                                context.spotId(),
                                backendSpot.lifecycleGeneration());
                completions.add(
                        context.enqueueAcceptedDispatch(
                                        replyRoute::record,
                                        received.acceptedJournalRecordSize(),
                                        () ->
                                                dispatchRouteAsync(received)
                                                        .whenComplete(
                                                                (ignoredResult, failure) ->
                                                                        replyRoute.completeLocal()),
                                        replyRoute::releaseForRelocation)
                                .toCompletableFuture());
            } finally {
                permit.abandonReservation();
            }
        }
        return CompletableFuture.allOf(completions.toArray(CompletableFuture[]::new));
    }

    CompletionStage<Void> admitRoute(ZLinkBackendReceived received) {
        return admitRoute(received, null);
    }

    CompletionStage<Void> admitRoute(
            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
        CompletableFuture<Void> accepted =
                admission == null ? new CompletableFuture<>() : admission;
        accepted.whenComplete(
                (ignored, failure) -> {
                    if (failure != null && !ZLinkRelocatedOwnerFailure.matches(failure))
                        received.close();
                });
        long routeBytes =
                ZLinkReceiveBatchBudget.bytesOf(
                        received.parts(),
                        received.applicationMetadataSize(),
                        received.acceptedJournalRecordSize());
        var dispatched =
                host.admitExistingOrNewApplicationJob(
                        context,
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
                                .Origin.LOCAL,
                        routeBytes,
                        () -> {
                            ZLinkFrameworkException hostRejection =
                                    host.spotHostAdmissionFailure(context.spotId());
                            if (hostRejection != null)
                                return CompletableFuture.failedFuture(hostRejection);
                            if (host.dispatchSpotRouteBridgePacket(received)) {
                                received.close();
                                accepted.complete(null);
                                return CompletableFuture.completedFuture(null);
                            }
                            var replyRoute =
                                    host.registerRelocationReplyLazy(
                                            () -> ZLinkSpotAcceptedJournal.encode(received),
                                            received,
                                            context.spotId(),
                                            backendSpot.lifecycleGeneration());
                            CompletionStage<Void> admitted;
                            try {
                                admitted =
                                        context.enqueueAcceptedDispatch(
                                                replyRoute::record,
                                                received.acceptedJournalRecordSize(),
                                                () ->
                                                        dispatchRouteAsync(received)
                                                                .whenComplete(
                                                                        (done, failure) ->
                                                                                replyRoute
                                                                                        .completeLocal()),
                                                replyRoute::releaseForRelocation,
                                                accepted);
                            } catch (RuntimeException | Error failure) {
                                replyRoute.completeLocal();
                                throw failure;
                            }
                            accepted.whenComplete(
                                    (done, failure) -> {
                                        if (failure != null) replyRoute.completeLocal();
                                    });
                            CompletableFuture<Void> settled =
                                    systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                                            .newCancellationFuture();
                            systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                                    .forwardCancellation(settled, admitted);
                            admitted.whenComplete(
                                    (done, failure) -> {
                                        if (failure == null) settled.complete(done);
                                        else settled.completeExceptionally(failure);
                                    });
                            return settled;
                        });
        dispatched.whenComplete(
                (done, failure) -> {
                    if (failure != null) {
                        accepted.completeExceptionally(failure);
                    }
                });
        return dispatched;
    }

    @Override
    boolean postTopic(ZLinkBackendTopicMessage message) {
        if (host.spotHostAdmissionFailure(context.spotId()) != null) {
            message.parts().forEach(Message::close);
            return false;
        }
        Runnable release = () -> message.parts().forEach(Message::close);
        boolean accepted;
        try {
            accepted =
                    context.tryEnqueueSpotLazyRecord(
                            () -> backendSpot.acceptedPublishRecord(message),
                            () -> dispatchSpotSubscription(message),
                            release);
        } catch (RuntimeException | Error failure) {
            release.run();
            throw failure;
        }
        if (!accepted) release.run();
        return accepted;
    }

    CompletionStage<ZLinkSpotActorJoinResult> admitActorJoin(
            Supplier<CompletionStage<ZLinkSpotActorJoinResult>> operation) {
        host.ensureOwnerAdmissionOpen();
        return host.admitExistingOrNewApplicationJob(
                context,
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue.Origin
                        .REMOTE,
                0L,
                () -> {
                    var rejection = host.spotHostAdmissionFailure(context.spotId());
                    if (rejection != null) {
                        return CompletableFuture.failedFuture(rejection);
                    }
                    CompletableFuture<ZLinkSpotActorJoinResult> response =
                            new CompletableFuture<>();
                    return context.enqueueJoinLifecycle(
                                    () -> {
                                        startSpotHandler();
                                        return operation.get().thenAccept(response::complete);
                                    })
                            .thenCompose(done -> response);
                });
    }

    @Override
    CompletionStage<Void> admitActorIngress(Supplier<CompletionStage<Void>> operation) {
        var hostRejection = host.spotHostAdmissionFailure(context.spotId());
        return hostRejection == null
                ? context.admitActorIngress(operation)
                : CompletableFuture.failedFuture(hostRejection);
    }

    void drainPolledDispatchQueues() {
        drainRoutesForDispatch();
    }

    private CompletionStage<Void> drainRoutesAsync() {
        CompletionStage<Void> tail = CompletableFuture.completedFuture(null);
        ZLinkReceiveBatchBudget batch = new ZLinkReceiveBatchBudget();
        while (batch.canReceiveNext()) {
            var permit =
                    host.reserveApplicationJob(
                            systems.zlink.framework.runtime.internal.dispatch
                                    .ZLinkApplicationJobQueue.Origin.REMOTE);
            if (permit == null) {
                return tail;
            }
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .QueuedOwnership
                    ownership = null;
            ZLinkBackendReceived received;
            try (var ignored =
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .enter(permit)) {
                received = backendSpot.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                if (received == null) {
                    return tail;
                }
                long routeBytes =
                        ZLinkReceiveBatchBudget.bytesOf(
                                received.parts(),
                                received.applicationMetadataSize(),
                                received.acceptedJournalRecordSize());
                permit.setPayloadBytes(routeBytes);
                batch.record(routeBytes);
                if (host.dispatchSpotRouteBridgePacket(received)) {
                    received.close();
                    continue;
                }
                ownership =
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                                .transferToQueuedJob();
            } finally {
                permit.abandonReservation();
            }
            CompletionStage<Void> prior = tail;
            var queuedOwnership = ownership;
            tail =
                    prior.thenCompose(
                            ignored ->
                                    host.runQueuedApplicationJob(
                                            queuedOwnership, () -> dispatchRouteAsync(received)));
        }
        return tail;
    }

    private CompletionStage<Void> dispatchRouteAsync(ZLinkBackendReceived received) {
        trackRouteReceived(received);
        //  Spec 27 §4: decode and install the inbound flow pair (or start a new
        //  flow) only while capture is enabled; at Off suppress flow state.
        boolean captureFlow = host.flowCaptureEnabled();
        if (ZLinkSpotRuntime.isProbeFrame(received.parts())) {
            closeRouteReceived(received);
            return CompletableFuture.completedFuture(null);
        }
        ParsedPacket packet;
        try {
            packet = ZLinkSpotRuntime.parsePacket(received.parts(), captureFlow);
        } catch (ZLinkFrameworkException invalidEnvelope) {
            failRouteInvalidFlow(received, invalidEnvelope);
            return CompletableFuture.completedFuture(null);
        }
        ZLinkFlowContext.State inboundFlow =
                captureFlow ? ZLinkSpotFlowFrame.fromEnvelopeHeader(packet.header()) : null;
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        try {
            host.traceSpotRouteFlow(
                    ZLinkMessageFlowOutcome.RECEIVED,
                    received.requestSeq().isPresent()
                            ? ZLinkDispatchMessageKind.REQUEST
                            : ZLinkDispatchMessageKind.SEND,
                    packet.packetName(),
                    received.requestSeq(),
                    backendSpot.spotId());
            if (ZLinkActorSpotRoutePackets.ACTOR_PACKET_NAME.equals(packet.packetName())) {
                return handleRoutedActorPacketParts(received.parts(), received.receivedAt())
                        .thenAccept(
                                reply -> {
                                    if (received.requestSeq().isPresent()) {
                                        // A routed one-way Actor packet has no application
                                        // reply, but the route request still needs a
                                        // transport acknowledgement so the sender can retire
                                        // the handoff packet.
                                        received.reply(
                                                List.of(
                                                        reply.orElseGet(
                                                                ZLinkActorSpotRoutePackets
                                                                        ::createHandoffDirectReplyAck)));
                                    } else {
                                        reply.ifPresent(Message::close);
                                    }
                                })
                        .thenApply(ignored -> (Void) null)
                        .whenComplete((ignored, error) -> closeRouteReceived(received));
            }
            return dispatchSpotRouteHandler(received, packet);
        } finally {
            flowScope.close();
        }
    }

    CompletionStage<List<byte[]>> replayAccepted(ZLinkSpotAcceptedJournal.Record record) {
        return replayAccepted(
                record,
                received -> context.runLifecycleExecution(() -> dispatchRouteAsync(received)));
    }

    private CompletionStage<Void> drainSubscriptionsAsync() {
        CompletionStage<Void> tail = CompletableFuture.completedFuture(null);
        ZLinkReceiveBatchBudget batch = new ZLinkReceiveBatchBudget();
        while (batch.canReceiveNext()) {
            var permit =
                    host.reserveApplicationJob(
                            systems.zlink.framework.runtime.internal.dispatch
                                    .ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            if (permit == null) {
                return tail;
            }
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .QueuedOwnership
                    ownership;
            ZLinkBackendTopicMessage received;
            try (var ignored =
                    systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                            .enter(permit)) {
                received = backendSpot.subscribe(ZLinkBackendRecvMode.DONT_WAIT);
                if (received == null) {
                    return tail;
                }
                long subBytes =
                        ZLinkReceiveBatchBudget.bytesOf(
                                received.parts(),
                                received.applicationMetadataSize(),
                                ZLinkReceiveBatchBudget.utf8Length(received.topic()));
                permit.setPayloadBytes(subBytes);
                batch.record(subBytes);
                ownership =
                        systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                                .transferToQueuedJob();
            } finally {
                permit.abandonReservation();
            }
            CompletionStage<Void> prior = tail;
            var queuedOwnership = ownership;
            tail =
                    prior.thenCompose(
                            ignored ->
                                    host.runQueuedApplicationJob(
                                            queuedOwnership,
                                            () -> dispatchSpotSubscription(received)));
        }
        return tail;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    CompletionStage<ZLinkSpotActorJoinResult> admitCanonicalActorJoin(
            ZLinkActorSpotRoutePackets.TransferRequest request,
            ServiceWireV1.ActorJoin canonicalJoin,
            byte[] payload,
            ZLinkActivationAdmission.Permit admissionPermit) {
        return admitActorJoin(
                () ->
                        host.actorAdmissions()
                                .prepareCanonicalRoutedActor(
                                        request,
                                        backendSpot.spotId(),
                                        host.spotFor(backendSpot.spotId()),
                                        canonicalJoin,
                                        payload,
                                        host::actorJoinPreparationTime,
                                        actor -> host.notifySpotActorJoined(spot, actor),
                                        actorId ->
                                                host.runWithOutbound(
                                                        context.dispatchOutbound(),
                                                        () ->
                                                                ZLinkHandlerStages
                                                                        .fromStageSupplier(
                                                                                () ->
                                                                                        (CompletionStage<
                                                                                                        ZLinkSpotActorJoinResult>)
                                                                                                ((ZLinkSpot)
                                                                                                                spot)
                                                                                                        .onActorJoin(
                                                                                                                actorId,
                                                                                                                joinMessage(
                                                                                                                        canonicalJoin,
                                                                                                                        payload)))),
                                        admissionPermit));
    }

    private ZLinkMessage joinMessage(ServiceWireV1.ActorJoin canonicalJoin, byte[] payload) {
        return ZLinkReceivedPayload.fromEncoded(
                ZLinkEncodedPayloadAccess.fromOwned(payload),
                host.serializerForSpot(),
                canonicalJoin.hasPayloadDescriptor()
                        ? canonicalJoin.getPayloadDescriptor().getContentType()
                        : null);
    }

    CompletionStage<Void> closeAsync() {
        return closeAsync(
                ZLinkSpotCloseReason.EXPLICIT_CLOSE,
                host.defaultCloseDeadline(Instant.ofEpochMilli(System.currentTimeMillis())));
    }

    CompletionStage<Void> closeAsync(ZLinkSpotCloseReason reason, Instant deadline) {
        return closingStage(reason, deadline)
                .handle((ignored, failure) -> finishCleanup(failure, closeResourcesAsync()))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> closingStage(ZLinkSpotCloseReason reason, Instant deadline) {
        if (spot == null) {
            return CompletableFuture.completedFuture(null);
        }
        var closing =
                context.runClosing(
                        () ->
                                context.workers.beforeClosing(
                                        waited -> {
                                            Instant hostShutdown =
                                                    reason == ZLinkSpotCloseReason.HOST_SHUTDOWN
                                                            ? null
                                                            : host.shutdownDeadline();
                                            Instant effectiveDeadline =
                                                    hostShutdown != null
                                                            ? hostShutdown
                                                            : (waited || deadline == null
                                                                    ? host.defaultCloseDeadline(
                                                                            Instant.ofEpochMilli(
                                                                                    System
                                                                                            .currentTimeMillis()))
                                                                    : deadline);
                                            return closingCallback(
                                                    () ->
                                                            host.runWithOutbound(
                                                                    context.dispatchOutbound(),
                                                                    () ->
                                                                            ZLinkHandlerStages
                                                                                    .fromStageSupplier(
                                                                                            () ->
                                                                                                    spot
                                                                                                            .onClosing(
                                                                                                                    new ZLinkSpotClosingContext(
                                                                                                                            reason,
                                                                                                                            effectiveDeadline)))));
                                        }));
        return reason == ZLinkSpotCloseReason.HOST_SHUTDOWN
                ? closing.exceptionallyCompose(ZLinkDiscardedExecutionException::awaitDisposal)
                : closing;
    }

    CompletionStage<Void> closeResourcesAsync() {
        closePendingActorMessage();
        closeActiveRouteReceives();
        return context.closeResourcesAsync();
    }
}
