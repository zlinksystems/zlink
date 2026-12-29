package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkShutdownDrainSignal;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

final class ZLinkBoundActor implements ZLinkSessionActor {
    static final int MAX_ACTOR_SLOT = 0xffff;
    private final ZLinkBackendStreamSocket stream;
    private volatile ZLinkInternalSpotNode actorSpotNode;
    private final RoutingId sessionRid;
    private volatile ZLinkBackendActorRef ref;
    private volatile String meshName;
    private final Optional<ZLinkActor> managedActor;
    private final ZLinkActorRuntime actors;
    private final ZLinkMessageSerializer serializer;
    private final long bindingToken;
    private final ZLinkSessionDisconnected disconnectIdentity;
    private final ZLinkSessionActorsRuntime.ActorSlot actorSlot;
    private final ZLinkSessionActorsRuntime.LocalActorDispatcher localActorDispatcher;
    private final boolean nativeSessionRelayAttached;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkSessionRelayHeaders relayHeaders;
    private final ZLinkMessageFlowTracer flow;
    private final BooleanSupplier currentBinding;
    private final ZLinkSessionActorsRuntime.IngressAdmission ingressAdmission;
    private final ZLinkRelayMetadataPolicy metadataPolicy;
    private Supplier<CompletionStage<Void>> unbindListener =
            () -> CompletableFuture.completedFuture(null);
    private volatile boolean nativeRebound;
    private volatile ZLinkShutdownDrainSignal drainSignal;
    private CompletableFuture<Void> disconnect;

    void setDrainSignal(ZLinkShutdownDrainSignal drainSignal) {
        this.drainSignal = drainSignal;
    }

    ZLinkBoundActor(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef ref,
            String meshName,
            Optional<ZLinkActor> managedActor,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            long bindingToken,
            ZLinkSessionDisconnected disconnectIdentity,
            ZLinkSessionActorsRuntime.ActorSlot actorSlot,
            ZLinkSessionActorsRuntime.LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkSessionRelayHeaders relayHeaders,
            ZLinkMessageFlowTracer flow,
            BooleanSupplier currentBinding,
            ZLinkSessionActorsRuntime.IngressAdmission ingressAdmission,
            ZLinkRelayMetadataPolicy metadataPolicy) {
        this(
                stream,
                sessionRid,
                ref,
                meshName,
                managedActor,
                actors,
                serializer,
                bindingToken,
                disconnectIdentity,
                actorSlot,
                localActorDispatcher,
                nativeSessionRelayAttached,
                defaultCodec,
                relayHeaders,
                flow,
                currentBinding,
                ingressAdmission,
                metadataPolicy,
                null);
    }

    ZLinkBoundActor(
            ZLinkBackendStreamSocket stream,
            RoutingId sessionRid,
            ZLinkBackendActorRef ref,
            String meshName,
            Optional<ZLinkActor> managedActor,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            long bindingToken,
            ZLinkSessionDisconnected disconnectIdentity,
            ZLinkSessionActorsRuntime.ActorSlot actorSlot,
            ZLinkSessionActorsRuntime.LocalActorDispatcher localActorDispatcher,
            boolean nativeSessionRelayAttached,
            ZLinkStreamCodec defaultCodec,
            ZLinkSessionRelayHeaders relayHeaders,
            ZLinkMessageFlowTracer flow,
            BooleanSupplier currentBinding,
            ZLinkSessionActorsRuntime.IngressAdmission ingressAdmission,
            ZLinkRelayMetadataPolicy metadataPolicy,
            ZLinkInternalSpotNode actorSpotNode) {
        this.disconnectIdentity = disconnectIdentity;
        this.stream = stream;
        this.actorSpotNode = actorSpotNode;
        this.sessionRid = sessionRid;
        this.ref = ref;
        this.meshName = Objects.requireNonNull(meshName, "meshName");
        this.managedActor = managedActor;
        this.actors = actors;
        this.serializer = Objects.requireNonNull(serializer, "serializer");
        this.bindingToken = bindingToken;
        if (disconnectIdentity.bindingGeneration() <= 0) {
            throw new IllegalArgumentException("bound Session binding generation must be positive");
        }
        if (actorSlot.number() <= 0 || actorSlot.number() > MAX_ACTOR_SLOT) {
            throw new IllegalArgumentException(
                    "bound Session Actor slot must be in 1.." + MAX_ACTOR_SLOT);
        }
        this.actorSlot = actorSlot;
        this.localActorDispatcher = localActorDispatcher;
        this.nativeSessionRelayAttached = nativeSessionRelayAttached;
        this.defaultCodec = defaultCodec == null ? ZLinkStreamCodec.JSON : defaultCodec;
        this.relayHeaders = relayHeaders;
        this.flow = flow;
        this.currentBinding = currentBinding == null ? () -> true : currentBinding;
        this.ingressAdmission =
                ingressAdmission == null ? operation -> operation.apply(0) : ingressAdmission;
        this.metadataPolicy =
                metadataPolicy == null ? ZLinkRelayMetadataPolicy.EMPTY : metadataPolicy;
    }

    @Override
    public String actorId() {
        return ref.actorId();
    }

    @Override
    public ActorRef ref() {
        ZLinkBackendActorRef current = ref;
        return new ActorRef(current.actorId(), current.generation(), meshName, current.nodeRid());
    }

    void rebindNativeActor(ZLinkBackendActorRef targetActor) {
        if (!ref.actorId().equals(targetActor.actorId())) {
            throw new ZLinkConfigurationException(
                    "bound session actor id mismatch: " + targetActor.actorId());
        }
        if (ref.generation() != targetActor.generation()) {
            throw new ZLinkConfigurationException(
                    "relocation cannot rebind bound session actor "
                            + targetActor.actorId()
                            + " from generation "
                            + ref.generation()
                            + " to "
                            + targetActor.generation()
                            + "; a new actor incarnation requires an explicit bind");
        }
        ref = targetActor;
        nativeRebound = true;
    }

    long bindingGeneration() {
        return disconnectIdentity.bindingGeneration();
    }

    int actorSlot() {
        return actorSlot.number();
    }

    int udpGeneration() {
        return actorSlot.udpGeneration();
    }

    CompletionStage<Void> prepareNativeActorRoute(
            String targetMeshName,
            ZLinkBackendActorRef targetActor,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            Duration timeout) {
        if (!ref.actorId().equals(targetActor.actorId())
                || ref.generation() != targetActor.generation()) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "relocation route switch requires the same Actor "
                                    + "identity and generation"));
        }
        if (actors != null) {
            actors.prepareRelocatedSessionBinding(
                    targetMeshName,
                    targetActor,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration,
                    targetNodeGeneration);
        }
        return stream.relocateBoundActor(
                sessionRid,
                ref.actorId(),
                bindingGeneration(),
                targetActor,
                actors == null ? null : actors.actorSpotNode(targetMeshName),
                timeout);
    }

    void commitPreparedNativeActorRoute(ZLinkBackendActorRef targetActor) {
        commitPreparedNativeActorRoute(targetActor, meshName);
    }

    void commitPreparedNativeActorRoute(ZLinkBackendActorRef targetActor, String targetMeshName) {
        if (actors != null) {
            actorSpotNode = actors.actorSpotNode(targetMeshName);
            meshName = targetMeshName;
        }
        rebindNativeActor(targetActor);
    }

    void setUnbindListener(Supplier<CompletionStage<Void>> unbindListener) {
        this.unbindListener = Objects.requireNonNull(unbindListener, "unbindListener");
    }

    @Override
    public CompletionStage<Void> relay(ZLinkMessage payload) {
        return relay(relayHeaders.current(), payload);
    }

    @Override
    public CompletionStage<Void> relay(ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
        return relay(relayHeaders.find(dispatch).or(relayHeaders::current), payload);
    }

    private CompletionStage<Void> relay(
            Optional<ZLinkStreamHeader> currentHeader, ZLinkMessage payload) {
        if (payload == null) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("payload is required"));
        }
        if (currentHeader.isEmpty()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException(
                            "Session actor relay requires an active stream dispatch."));
        }
        ZLinkStreamHeader requestHeader = currentHeader.orElseThrow();
        ZLinkStreamHeader header = metadataPolicy.sessionToActor(requestHeader);
        traceRelay(header, null);
        Message message = ZLinkMessagePayloads.message(payload, serializer);
        byte[] payloadBytes = message.toByteArray();
        message.close();
        CompletionStage<Void> submission =
                ingressAdmission.submit(
                        sourceSessionSequence -> {
                            if (managedActor.isPresent()
                                    && localActorDispatcher != null
                                    && !nativeRebound) {
                                return relayLocal(
                                        requestHeader, header, payloadBytes, sourceSessionSequence);
                            }
                            return relayUsingStoredBinding(
                                    requestHeader, header, payloadBytes, sourceSessionSequence);
                        });
        if (flow != null && flow.dispatchErrorsEnabled()) {
            submission =
                    submission.whenComplete(
                            (ignored, failure) -> {
                                Throwable cause = failure;
                                while (cause instanceof CompletionException
                                        && cause.getCause() != null) {
                                    cause = cause.getCause();
                                }
                                if (cause
                                        instanceof
                                        ZLinkSessionActorsRuntime.RelayBindingUnavailable) {
                                    traceRelay(header, cause);
                                }
                            });
        }
        return header.requestSequence().isPresent()
                ? submission
                : ZLinkOneWayCalls.adaptOneWay(submission);
    }

    private void traceRelay(ZLinkStreamHeader header, Throwable failure) {
        ZLinkMessageFlowOutcome phase =
                failure == null ? ZLinkMessageFlowOutcome.SENT : ZLinkMessageFlowOutcome.DROPPED;
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow == null ? null : flow.begin(phase);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                                phase,
                                ZLinkDispatchErrorSurface.SPOT_ACTOR,
                                header.requestSequence().isPresent()
                                        ? ZLinkDispatchMessageKind.ACTOR_REQUEST
                                        : ZLinkDispatchMessageKind.ACTOR_SEND,
                                header.packetName(),
                                null,
                                null,
                                header.correlationId().orElse(null),
                                null,
                                null,
                                ref.actorId(),
                                null,
                                failure == null ? null : ZLinkDispatchErrorReason.STALE_TARGET,
                                null,
                                failure == null ? null : failure.getClass().getName(),
                                failure == null ? null : failure.getMessage(),
                                header.flowId().orElse(null),
                                header.flowOrigin().orElse(null))
                        .withStreamSessionId(sessionRid.toHex()));
    }

    private CompletionStage<Void> relayLocal(
            ZLinkStreamHeader requestHeader,
            ZLinkStreamHeader header,
            byte[] payloadBytes,
            long sourceSessionSequence) {
        if (localActorDispatcher == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "local actor dispatch requires a Spot runtime"));
        }
        Message payload = Message.from(payloadBytes);
        boolean request = header.requestSequence().isPresent();
        ZLinkRequestMetrics.Series metric = request ? ZLinkRequestMetrics.actor(meshName) : null;
        long started =
                metric != null && ZLinkRequestMetrics.durationEnabled()
                        ? System.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        var submitted =
                request
                        ? new java.util.concurrent.atomic.AtomicReference<CompletionStage<Void>>(
                                CompletableFuture.completedFuture(null))
                        : null;
        CompletionStage<Void> dispatch;
        try {
            dispatch =
                    localActorDispatcher.dispatch(
                            ref,
                            ref.nodeRid(),
                            sessionRid,
                            bindingGeneration(),
                            sourceSessionSequence,
                            header,
                            payload,
                            request
                                    ? reply ->
                                            submitted.set(replyLocal(requestHeader, header, reply))
                                    : reply -> reply.payload().close());
        } catch (RuntimeException | Error failure) {
            payload.close();
            completeRequest(metric, started, failure);
            throw failure;
        }
        return request
                ? dispatch.whenComplete(
                                (ignored, failure) -> completeRequest(metric, started, failure))
                        .thenCompose(ignored -> submitted.get())
                : dispatch;
    }

    private CompletionStage<Void> replyLocal(
            ZLinkStreamHeader requestHeader,
            ZLinkStreamHeader header,
            ZLinkSessionActorsRuntime.LocalActorReply reply) {
        ZLinkFrameworkMultipartView retained = ZLinkFrameworkMultipartView.owned(reply.payload());
        if (header.requestSequence().isEmpty()) {
            retained.close();
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "actor reply requires a stream request sequence: "
                                    + header.packetName()));
        }
        ZLinkStreamHeader replyHeader;
        try {
            replyHeader =
                    ZLinkStreamHeader.createResponse(
                                    header,
                                    reply.codec(),
                                    EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                                    header.packetName(),
                                    Map.of())
                            .withActorSlot(actorSlot());
        } catch (RuntimeException | Error failure) {
            retained.close();
            throw failure;
        }
        CompletionStage<Void> submission;
        try {
            submission = stream.replyAsync(sessionRid, replyHeader, retained);
        } catch (RuntimeException failure) {
            retained.close();
            return CompletableFuture.failedFuture(failure);
        } catch (Error failure) {
            retained.close();
            throw failure;
        }
        return completeRelayReply(submission, requestHeader, retained::close);
    }

    private CompletionStage<Void> relayUsingStoredBinding(
            ZLinkStreamHeader requestHeader,
            ZLinkStreamHeader header,
            byte[] payloadBytes,
            long sourceSessionSequence) {
        if (header.requestSequence().isPresent()) {
            return requestUsingStoredBinding(
                    requestHeader, header, payloadBytes, sourceSessionSequence);
        }
        Message payloadPart = Message.from(payloadBytes);
        CompletionStage<Void> submission;
        try {
            submission =
                    stream.relayBoundActorAsync(
                            sessionRid,
                            ref.actorId(),
                            sourceSessionSequence,
                            header,
                            List.of(payloadPart));
        } catch (RuntimeException failure) {
            payloadPart.close();
            return CompletableFuture.failedFuture(failure);
        }
        submission.whenComplete((ignored, failure) -> payloadPart.close());
        return submission;
    }

    private CompletionStage<Void> requestUsingStoredBinding(
            ZLinkStreamHeader originalHeader,
            ZLinkStreamHeader requestHeader,
            byte[] payloadBytes,
            long sourceSessionSequence) {
        Message payloadPart = Message.from(payloadBytes);
        ZLinkRequestMetrics.Series metric = ZLinkRequestMetrics.actor(meshName);
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? System.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        CompletionStage<List<Message>> request;
        try {
            request =
                    stream.requestBoundActor(
                            sessionRid,
                            ref.actorId(),
                            sourceSessionSequence,
                            requestHeader,
                            List.of(payloadPart),
                            ZLinkSessionActorsRuntime.RELAY_SUBMIT_TIMEOUT);
        } catch (RuntimeException failure) {
            payloadPart.close();
            completeRequest(metric, started, failure);
            return CompletableFuture.failedFuture(failure);
        }
        // The actor request terminal precedes forwarding its reply to STREAM.
        request.whenComplete(
                (ignored, failure) -> {
                    payloadPart.close();
                    completeRequest(metric, started, failure);
                });
        return request.thenCompose(reply -> replyRemote(originalHeader, requestHeader, reply));
    }

    private static void completeRequest(
            ZLinkRequestMetrics.Series metric, long started, Throwable failure) {
        ZLinkRequestMetrics.complete(
                metric,
                started == ZLinkRequestMetrics.NO_START
                        ? -1L
                        : ZLinkRequestMetrics.elapsed(started, System.nanoTime()),
                failure);
    }

    private CompletionStage<Void> replyRemote(
            ZLinkStreamHeader originalHeader,
            ZLinkStreamHeader requestHeader,
            List<Message> reply) {
        Message body = null;
        try {
            if (reply == null || reply.size() != 1) {
                throw new IllegalArgumentException(
                        "bound Actor request reply requires one STREAM frame");
            }
            ZLinkStreamFrameCodec.DecodedFrame decoded =
                    ZLinkStreamFrameCodec.tryDecode(reply.getFirst().toByteArray())
                            .orElseThrow(
                                    () ->
                                            new IllegalArgumentException(
                                                    "bound Actor request reply is not a STREAM"
                                                            + " frame"));
            ZLinkStreamHeader remoteHeader = ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header());
            //  Flow fields are observation-only (spec 27 §2/§7): a reply from
            //  an Off peer legitimately carries none, so the fence compares
            //  them only when both sides carry a pair.
            if ((remoteHeader.kind() != ZLinkStreamMessageKind.RESPONSE
                            && remoteHeader.kind() != ZLinkStreamMessageKind.ERROR)
                    || !remoteHeader.correlationId().equals(requestHeader.correlationId())
                    || (remoteHeader.flowId().isPresent()
                            && requestHeader.flowId().isPresent()
                            && (!remoteHeader.flowId().equals(requestHeader.flowId())
                                    || !remoteHeader
                                            .flowOrigin()
                                            .equals(requestHeader.flowOrigin())))) {
                throw new IllegalArgumentException(
                        "bound Actor request reply does not match its request");
            }
            ZLinkStreamHeader clientHeader =
                    new ZLinkStreamHeader(
                            remoteHeader.kind(),
                            remoteHeader.codec(),
                            remoteHeader.flags(),
                            requestHeader.requestSequence(),
                            "",
                            remoteHeader.metadata(),
                            requestHeader.correlationId(),
                            requestHeader.flowId(),
                            requestHeader.flowOrigin(),
                            Optional.of(actorSlot()));
            body = Message.from(decoded.body());
            Message replyBody = body;
            return completeRelayReply(
                    stream.replyAsync(sessionRid, clientHeader, List.of(replyBody)),
                    originalHeader,
                    replyBody::close);
        } catch (RuntimeException failure) {
            if (body != null) {
                body.close();
            }
            return CompletableFuture.failedFuture(failure);
        } finally {
            if (reply != null) {
                reply.forEach(Message::close);
            }
        }
    }

    private CompletionStage<Void> completeRelayReply(
            CompletionStage<Void> submission, ZLinkStreamHeader requestHeader, Runnable release) {
        return submission.whenComplete(
                (ignored, failure) -> {
                    try {
                        if (failure == null) {
                            relayHeaders.replyAccepted(requestHeader);
                        }
                    } finally {
                        release.run();
                    }
                });
    }

    synchronized boolean ownedByDisconnect() {
        return disconnect != null || currentBinding.getAsBoolean();
    }

    @Override
    public CompletionStage<Void> notifyDisconnected() {
        return notifyDisconnected(ZLinkSessionActorsRuntime.RELAY_SUBMIT_TIMEOUT);
    }

    CompletionStage<Void> notifyDisconnected(Duration timeout) {
        return notifyDisconnected(timeout, null, null);
    }

    CompletionStage<Void> notifyDisconnected(
            Duration timeout,
            CompletableFuture<Void> deadline,
            CompletableFuture<Void> forcedStop) {
        Objects.requireNonNull(timeout, "timeout");
        CompletableFuture<Void> result;
        boolean bindingCurrent;
        synchronized (this) {
            if (disconnect != null) {
                return disconnect;
            }
            result = new CompletableFuture<>();
            disconnect = result;
        }
        try {
            bindingCurrent = currentBinding.getAsBoolean();
        } catch (RuntimeException failure) {
            result.completeExceptionally(failure);
            return result;
        }
        if (!bindingCurrent) {
            result.complete(null);
            return result;
        }
        // Synchronous notification rejection must still reach unbind and settle disconnect.
        CompletionStage<Void> notification =
                ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                managedActor.isPresent() && !nativeRebound
                                        ? actors.clearSessionBinding(
                                                        managedActor.get(), bindingToken)
                                                .thenCompose(
                                                        cleared ->
                                                                cleared
                                                                                && (forcedStop
                                                                                                == null
                                                                                        || !forcedStop
                                                                                                .isDone())
                                                                        ? actors.notifyDisconnected(
                                                                                managedActor.get(),
                                                                                disconnectIdentity)
                                                                        : CompletableFuture
                                                                                .<Void>
                                                                                        completedFuture(
                                                                                                null))
                                        : notifyRemoteDisconnected());
        var notificationTerminal = notification.toCompletableFuture();
        var boundedTerminal =
                deadline == null
                        ? ZLinkExecutionSubmission.orTimeout(
                                notificationTerminal, timeout.toMillis(), TimeUnit.MILLISECONDS)
                        : CompletableFuture.anyOf(notificationTerminal, deadline);
        (forcedStop == null
                        ? boundedTerminal
                        : CompletableFuture.anyOf(boundedTerminal, forcedStop))
                .handle((ignored, notifyError) -> notifyError)
                //  The disconnect notification can complete inline inside the
                //  transport's reply callback, still inside the native router
                //  submit that carried it. Submitting the unbind request from that
                //  frame re-enters the same socket while its non-reentrant public
                //  API sync is held and livelocks the service pump (observed as a
                //  shutdown hang that ends in SIGKILL). Always hop off the
                //  completing thread before the unbind submit.
                .thenComposeAsync(
                        notifyError -> {
                            if (forcedStop != null && forcedStop.isDone()) {
                                return CompletableFuture.completedFuture(null);
                            }
                            CompletableFuture<Void> unbindAccepted = new CompletableFuture<>();
                            CompletionStage<Void> unbind =
                                    awaitReplyOrAcceptOnDrain(
                                            stream.unbindActor(sessionRid, ref.actorId())
                                                    .submit(timeout, unbindAccepted),
                                            unbindAccepted,
                                            drainSignal,
                                            false);
                            return unbind.handle(
                                    (ignored, unbindError) -> {
                                        if (notifyError != null) {
                                            throw new CompletionException(notifyError);
                                        }
                                        if (unbindError != null) {
                                            throw new CompletionException(unbindError);
                                        }
                                        return null;
                                    });
                        },
                        ZLinkExecutionSubmission.infrastructureExecutor())
                .whenComplete(
                        (ignored, error) -> {
                            ZLinkHandlerStages.fromStageSupplier(unbindListener)
                                    .whenComplete(
                                            (removed, listenerFailure) -> {
                                                if (error != null) {
                                                    if (listenerFailure != null
                                                            && listenerFailure != error) {
                                                        error.addSuppressed(listenerFailure);
                                                    }
                                                    result.completeExceptionally(error);
                                                } else if (listenerFailure != null) {
                                                    result.completeExceptionally(listenerFailure);
                                                } else {
                                                    result.complete(null);
                                                }
                                            });
                        });
        return result;
    }

    private CompletionStage<Void> notifyRemoteDisconnected() {
        if (!nativeSessionRelayAttached) {
            return CompletableFuture.completedFuture(null);
        }
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        ZLinkActorSpotRoutePackets.SESSION_DISCONNECTED_PACKET_NAME,
                        Map.of());
        try (Message payloadPart = Message.from(disconnectIdentity.encode())) {
            CompletableFuture<Void> accepted = new CompletableFuture<>();
            CompletionStage<List<Message>> reply =
                    stream.requestExactActor(
                            ref,
                            header,
                            List.of(payloadPart),
                            ZLinkSessionActorsRuntime.RELAY_SUBMIT_TIMEOUT,
                            actorSpotNode,
                            accepted);
            return awaitReplyOrAcceptOnDrain(reply, accepted, drainSignal, true)
                    .thenAccept(
                            response -> {
                                if (response == null) {
                                    return;
                                }
                                try {
                                    ZLinkActorReplyDecoder.decodeTerminal(response);
                                } finally {
                                    Message.closeAll(response);
                                }
                            });
        }
    }

    static <T> CompletableFuture<T> awaitReplyOrAcceptOnDrain(
            CompletionStage<T> replyStage,
            CompletableFuture<Void> accepted,
            ZLinkShutdownDrainSignal drainSignal,
            boolean closeListOnDiscard) {
        CompletableFuture<T> reply = replyStage.toCompletableFuture();
        if (drainSignal == null) {
            return reply;
        }
        CompletableFuture<T> result = new CompletableFuture<>();
        if (reply.isDone()) {
            reply.whenComplete(
                    (value, failure) -> {
                        if (failure == null) {
                            result.complete(value);
                            accepted.complete(null);
                        } else {
                            accepted.completeExceptionally(failure);
                            result.completeExceptionally(failure);
                        }
                    });
            return result;
        }
        Runnable unregister =
                drainSignal.register(
                        () -> {
                            if (result.isDone()) {
                                return;
                            }
                            accepted.whenComplete(
                                    (ignored, failure) -> {
                                        if (failure == null) {
                                            if (result.complete(null)) {
                                                reply.cancel(false);
                                            }
                                        } else {
                                            result.completeExceptionally(failure);
                                        }
                                    });
                        });
        reply.whenComplete(
                (value, failure) -> {
                    unregister.run();
                    if (failure == null) {
                        boolean delivered = result.complete(value);
                        accepted.complete(null);
                        if (!delivered && closeListOnDiscard && value instanceof List<?> list) {
                            @SuppressWarnings("unchecked")
                            List<Message> messages = (List<Message>) list;
                            Message.closeAll(messages);
                        }
                    } else {
                        accepted.completeExceptionally(failure);
                        result.completeExceptionally(failure);
                    }
                });
        return result;
    }
}
