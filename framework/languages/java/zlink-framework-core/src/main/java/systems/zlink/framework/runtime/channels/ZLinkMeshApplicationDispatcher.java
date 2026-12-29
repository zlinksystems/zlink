package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerScanner;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandler;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerCatalog;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerKind;
import systems.zlink.framework.runtime.handlers.ZLinkScannedHandlerSurface;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.binding.spot.Dispatch;
import systems.zlink.framework.runtime.internal.binding.spot.ReceiveRecord;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.binding.spot.ReplyToken;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchFailure;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter;
import systems.zlink.framework.runtime.internal.metrics.ZLinkMeshMessageMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkPacketNames;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;

/**
 * Dispatches MeshNode application records through the framework's typed serializer and handler
 * activation path.
 */
public final class ZLinkMeshApplicationDispatcher implements ZLinkMeshApplicationReceiver {
    @FunctionalInterface
    interface ReplySender {
        void send(ReplyToken token, List<Message> parts);
    }

    private static final String NODE_NAMESPACE = "";

    private final systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration
            framework;
    private final ZLinkChannelHandlerInvoker invoker;
    private final ReplySender replies;
    private final String meshName;
    private final ZLinkMeshMessageMetrics messageMetrics;
    private final ZLinkMeshDrainCoordinator drains;
    private final ZLinkApplicationJobQueue applicationJobQueue;
    private final ZLinkDispatchErrorReporter dispatchErrors;
    private final ZLinkMessageFlowTracer flow;
    private final Map<String, Namespace> namespaces = new HashMap<>();

    public ZLinkMeshApplicationDispatcher(
            MeshNodeRegistration mesh,
            ZLinkMessageSerializer serializer,
            ZLinkFrameworkRegistration framework,
            ZLinkHandlerActivator handlerFactory) {
        this(
                mesh,
                serializer,
                framework,
                handlerFactory,
                (token, parts) -> Dispatch.reply(token, parts, SendFlags.NONE),
                null);
    }

    public ZLinkMeshApplicationDispatcher(
            MeshNodeRegistration mesh,
            ZLinkMessageSerializer serializer,
            ZLinkFrameworkRegistration framework,
            ZLinkHandlerActivator handlerFactory,
            ZLinkMeshDrainCoordinator drains) {
        this(
                mesh,
                serializer,
                framework,
                handlerFactory,
                (token, parts) -> Dispatch.reply(token, parts, SendFlags.NONE),
                drains);
    }

    ZLinkMeshApplicationDispatcher(
            MeshNodeRegistration mesh,
            ZLinkMessageSerializer serializer,
            ZLinkFrameworkRegistration framework,
            ZLinkHandlerActivator handlerFactory,
            ReplySender replies) {
        this(mesh, serializer, framework, handlerFactory, replies, null);
    }

    ZLinkMeshApplicationDispatcher(
            MeshNodeRegistration mesh,
            ZLinkMessageSerializer serializer,
            ZLinkFrameworkRegistration framework,
            ZLinkHandlerActivator handlerFactory,
            ReplySender replies,
            ZLinkMeshDrainCoordinator drains) {
        Objects.requireNonNull(mesh, "mesh");
        this.framework = Objects.requireNonNull(framework, "framework");
        this.meshName = mesh.meshName();
        this.messageMetrics = ZLinkMeshMessageMetrics.forMesh(meshName);
        this.drains = drains;
        this.applicationJobQueue = framework.applicationJobQueue();
        this.dispatchErrors =
                new ZLinkDispatchErrorReporter(
                        framework.dispatchOptions(), handlerFactory, framework.handlerExecutor());
        this.flow = dispatchErrors.flow();
        this.replies = Objects.requireNonNull(replies, "replies");
        this.invoker =
                new ZLinkChannelHandlerInvoker(
                        Objects.requireNonNull(serializer, "serializer"),
                        framework.codecs(),
                        Objects.requireNonNull(handlerFactory, "handlerFactory"),
                        framework.handlerExecutor(),
                        framework.filters(),
                        meshName);
        ZLinkScannedHandlerCatalog scannedHandlers =
                ZLinkHandlerScanner.scan(framework.handlerPackageMarkers());
        namespaces.put(
                NODE_NAMESPACE,
                routeNamespace(
                        mesh.envelopeNames(),
                        mesh.nodeHandlers(),
                        ZLinkApplicationExecutionScheduler.shared(
                                framework.handlerExecutor(), framework.workers().maxThreads()),
                        framework.suspendHandlerInvokers()));
        mesh.channelHandlers()
                .forEach(
                        (name, handlers) ->
                                namespaces.put(
                                        name,
                                        channelNamespace(
                                                mesh.channelEnvelopeNames(name),
                                                name,
                                                handlers,
                                                mesh.channelHandlerGroups()
                                                        .getOrDefault(name, List.of()),
                                                scannedHandlers,
                                                ZLinkApplicationExecutionScheduler.shared(
                                                        framework.handlerExecutor(),
                                                        framework.workers().maxThreads()),
                                                framework.suspendHandlerInvokers())));
        namespaces
                .values()
                .forEach(
                        namespace -> {
                            namespace
                                    .routeRequests
                                    .values()
                                    .forEach(
                                            handler -> {
                                                invoker.prepare(handler.requestType());
                                                if (handler.replyType() != handler.requestType())
                                                    invoker.prepare(handler.replyType());
                                            });
                            namespace
                                    .channelRequests
                                    .values()
                                    .forEach(
                                            handler -> {
                                                invoker.prepare(handler.requestType());
                                                if (handler.replyType() != handler.requestType())
                                                    invoker.prepare(handler.replyType());
                                            });
                        });
    }

    @Override
    public void accept(ZLinkMeshDispatchRecord record) {
        Objects.requireNonNull(record, "record");
        ZLinkMeshDrainCoordinator.Claim claim = drains == null ? null : drains.tryClaim(meshName);
        if (drains != null && claim == null) {
            recordDrop(record, ZLinkDispatchErrorReason.SHUTDOWN);
            reject(record, "RouteMesh application admission is sealed", null);
            return;
        }
        RecordKind kind = record.receive().kind();
        Namespace namespace = namespace(kind, record.receive().channelName());
        if (namespace == null || record.parts().size() < 2) {
            recordDrop(
                    record,
                    namespace == null
                            ? ZLinkDispatchErrorReason.HANDLER_MISSING
                            : ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED);
            reject(
                    record,
                    "MeshNode message has no registered handler namespace or payload",
                    claim);
            return;
        }

        boolean captureFlow = flow.captureEnabled();
        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope;
        try {
            envelope =
                    systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                            .decodeDispatchHeader(record.parts(), captureFlow);
        } catch (systems.zlink.framework.errors.ZLinkFrameworkException invalidEnvelope) {
            //  A frame that cannot be parsed and validated as ChannelHeader is a protocol error.
            recordDrop(record, ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED);
            var rejectedEnvelope =
                    invalidEnvelope
                                    instanceof
                                    ZLinkChannelEnvelope.HeaderDecodeException decodedFailure
                            ? decodedFailure.header()
                            : null;
            boolean request = kind == RecordKind.NODE_REQUEST || kind == RecordKind.CHANNEL_REQUEST;
            boolean canReply =
                    request
                            && (record.receive().replyToken() != null || record.canReply())
                            && rejectedEnvelope != null
                            && rejectedEnvelope.canCorrelateReply();
            dispatchErrors.report(
                    new ZLinkDispatchFailure(
                            kind == RecordKind.NODE_REQUEST || kind == RecordKind.NODE_SEND
                                    ? ZLinkDispatchErrorSurface.NODE
                                    : ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            request
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            canReply
                                    ? ZLinkDispatchErrorAction.REPLY_ERROR
                                    : ZLinkDispatchErrorAction.DROP,
                            rejectedEnvelope == null ? null : rejectedEnvelope.messageName(),
                            record.receive().channelName(),
                            null,
                            null,
                            null,
                            record.receive().sourceNodeRid() == null
                                    ? null
                                    : record.receive().sourceNodeRid().toString(),
                            rejectedEnvelope == null ? null : rejectedEnvelope.correlationId(),
                            null,
                            null,
                            null,
                            null,
                            invalidEnvelope));
            if (canReply) {
                reject(
                        record,
                        rejectedEnvelope,
                        invalidEnvelope.kind(),
                        invalidEnvelope.getMessage(),
                        claim);
            } else {
                closeRecord(record, claim);
            }
            return;
        }
        ZLinkFlowContext.State inboundFlow =
                captureFlow ? ZLinkChannelFlowFrame.fromEnvelopeHeader(envelope) : null;
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        try (flowScope) {
            String packetName =
                    ZLinkChannelEnvelope.decodeDispatchPacket(record.parts(), envelope)
                            .packetName();
            String contentType = envelope.contentType();
            Map<String, String> metadata =
                    !envelope.metadata().isEmpty()
                            ? envelope.metadata()
                            : ZLinkApplicationMetadata.values(record.applicationMetadata());
            switch (kind) {
                case NODE_SEND, CHANNEL_SEND ->
                        dispatchSend(record, namespace, packetName, metadata, contentType, claim);
                case NODE_REQUEST, CHANNEL_REQUEST ->
                        dispatchRequest(
                                record,
                                namespace,
                                envelope,
                                packetName,
                                ZLinkFrameworkMultipartView.buffer(record.parts(), 1),
                                metadata,
                                contentType,
                                claim);
                default -> closeRecord(record, claim);
            }
        }
    }

    @Override
    public void setLocalNodeReadyHandler(Runnable handler) {
        Objects.requireNonNull(handler, "handler");
    }

    @Override
    public CompletionStage<Integer> submitLocalNodeSend(
            RoutingId sourceNodeRid, MetadataFrame metadataBytes, List<Message> parts) {
        Namespace namespace = namespaces.get(NODE_NAMESPACE);
        if (namespace == null || parts.size() < 2) {
            return CompletableFuture.completedFuture(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        }
        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope;
        try {
            envelope =
                    systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                            .decodeDispatchHeader(parts, false);
        } catch (systems.zlink.framework.errors.ZLinkFrameworkException invalidEnvelope) {
            return CompletableFuture.completedFuture(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        }
        String packetName = ZLinkChannelEnvelope.decodeDispatchPacket(parts, envelope).packetName();
        ChannelRouteSendHandlerRegistration route = namespace.routeSends.get(packetName);
        if (route == null) {
            return CompletableFuture.completedFuture(ZLinkOneWayCalls.TARGET_NOT_FOUND);
        }
        ZLinkMeshDrainCoordinator.Claim claim = drains == null ? null : drains.tryClaim(meshName);
        if (drains != null && claim == null) {
            return CompletableFuture.completedFuture(ZLinkOneWayCalls.SHUTDOWN);
        }

        Message payload = null;
        try {
            payload = Message.from(parts.get(1));
            Map<String, String> metadata =
                    !envelope.metadata().isEmpty()
                            ? envelope.metadata()
                            : ZLinkApplicationMetadata.values(metadataBytes);
            String contentType = envelope.contentType();
            Message ownedPayload = payload;
            long localJobBytes = parts.getFirst().size() + (long) payload.size();
            CompletableFuture<ZLinkApplicationJobQueue.Permit> acquisition =
                    applicationJobQueue
                            .acquire(ZLinkApplicationJobQueue.Origin.LOCAL)
                            .toCompletableFuture();
            CompletableFuture<Integer> admission = new CompletableFuture<>();
            ZLinkCompletionBridge.forwardCancellation(admission, acquisition);
            acquisition.whenComplete(
                    (permit, failure) -> {
                        if (failure != null) {
                            closeLocalSubmission(ownedPayload, claim);
                            if (!admission.isCancelled()) {
                                admission.completeExceptionally(failure);
                            }
                            return;
                        }
                        if (admission.isCancelled()) {
                            permit.close();
                            closeLocalSubmission(ownedPayload, claim);
                            return;
                        }
                        Instant receivedAt = Instant.now();
                        permit.setPayloadBytes(localJobBytes);
                        try (ZLinkApplicationJobContext.Scope ignored =
                                ZLinkApplicationJobContext.enter(permit)) {
                            boolean accepted =
                                    ZLinkHandlerDispatch.tryEnqueue(
                                            namespace.queue,
                                            packetName,
                                            () -> {
                                                CompletionStage<Void> invocation;
                                                try {
                                                    traceLocalNodeSend(
                                                            ZLinkMessageFlowOutcome.ADMITTED,
                                                            packetName,
                                                            sourceNodeRid);
                                                    traceLocalNodeSend(
                                                            ZLinkMessageFlowOutcome.DISPATCHED,
                                                            packetName,
                                                            sourceNodeRid);
                                                    invocation =
                                                            invoker.executeHandler(
                                                                    () ->
                                                                            invoker
                                                                                    .invokeRouteSendHandler(
                                                                                            null,
                                                                                            route,
                                                                                            sourceNodeRid,
                                                                                            ownedPayload
                                                                                                    .dataBuffer(),
                                                                                            metadata,
                                                                                            contentType,
                                                                                            receivedAt,
                                                                                            null));
                                                } catch (RuntimeException handlerFailure) {
                                                    invocation =
                                                            CompletableFuture.failedFuture(
                                                                    handlerFailure);
                                                }
                                                return invocation;
                                            },
                                            claim,
                                            error -> {
                                                try {
                                                    finishSend(
                                                            null, packetName, sourceNodeRid, error);
                                                } finally {
                                                    closeLocalSubmission(ownedPayload, null);
                                                }
                                            });
                            if (!accepted) {
                                traceLocalNodeSend(
                                        ZLinkMessageFlowOutcome.BACKPRESSURED,
                                        packetName,
                                        sourceNodeRid);
                                permit.abandonReservation();
                                closeLocalSubmission(ownedPayload, claim);
                                admission.complete(ZLinkOneWayCalls.BACKPRESSURED);
                                return;
                            }
                            permit.abandonReservation();
                            admission.complete(ZLinkOneWayCalls.SUBMITTED);
                        } catch (RuntimeException dispatchFailure) {
                            permit.abandonReservation();
                            closeLocalSubmission(ownedPayload, claim);
                            admission.completeExceptionally(dispatchFailure);
                        }
                    });
            return admission;
        } catch (RuntimeException failure) {
            if (payload != null) {
                payload.close();
            }
            if (claim != null) {
                claim.close();
            }
            throw failure;
        }
    }

    private static void closeLocalSubmission(
            Message payload, ZLinkMeshDrainCoordinator.Claim claim) {
        try {
            payload.close();
        } finally {
            if (claim != null) {
                claim.close();
            }
        }
    }

    private void dispatchSend(
            ZLinkMeshDispatchRecord record,
            Namespace namespace,
            String packetName,
            Map<String, String> metadata,
            String contentType,
            ZLinkMeshDrainCoordinator.Claim claim) {
        ChannelRouteSendHandlerRegistration route = namespace.routeSends.get(packetName);
        ChannelSendHandlerRegistration channel = namespace.channelSends.get(packetName);
        if (route == null && channel == null) {
            recordDrop(record, ZLinkDispatchErrorReason.HANDLER_MISSING);
            closeRecord(record, claim);
            return;
        }
        traceFlow(ZLinkMessageFlowOutcome.RECEIVED, record, packetName);
        try {
            ZLinkHandlerDispatch.enqueue(
                    namespace.queue,
                    packetName,
                    () -> {
                        traceFlow(ZLinkMessageFlowOutcome.ADMITTED, record, packetName);
                        ByteBuffer payload = ZLinkFrameworkMultipartView.buffer(record.parts(), 1);
                        CompletionStage<Void> invocation =
                                route != null
                                        ? invoker.executeHandler(
                                                () ->
                                                        invoker.invokeRouteSendHandler(
                                                                record.receive().channelName(),
                                                                route,
                                                                record.receive().sourceNodeRid(),
                                                                payload,
                                                                metadata,
                                                                contentType,
                                                                record.receivedAt(),
                                                                flow.enabled(
                                                                                ZLinkMessageFlowOutcome
                                                                                        .DISPATCHED)
                                                                        ? () ->
                                                                                traceFlow(
                                                                                        ZLinkMessageFlowOutcome
                                                                                                .DISPATCHED,
                                                                                        record,
                                                                                        packetName)
                                                                        : null))
                                        : invoker.executeHandler(
                                                () ->
                                                        invoker.invokeSendHandler(
                                                                record.receive().channelName(),
                                                                channel,
                                                                payload,
                                                                metadata,
                                                                contentType,
                                                                record.receivedAt(),
                                                                flow.enabled(
                                                                                ZLinkMessageFlowOutcome
                                                                                        .DISPATCHED)
                                                                        ? () ->
                                                                                traceFlow(
                                                                                        ZLinkMessageFlowOutcome
                                                                                                .DISPATCHED,
                                                                                        record,
                                                                                        packetName)
                                                                        : null));
                        return invocation;
                    },
                    null,
                    claim,
                    error -> {
                        try {
                            finishSend(record, packetName, record.receive().sourceNodeRid(), error);
                        } finally {
                            closeRecord(record, null);
                        }
                    });

        } catch (RuntimeException error) {
            try {
                finishSend(record, packetName, record.receive().sourceNodeRid(), error);
            } finally {
                closeRecord(record, claim);
            }
            throw error;
        }
    }

    private void finishSend(
            ZLinkMeshDispatchRecord record,
            String packetName,
            RoutingId sourceNodeRid,
            Throwable error) {
        Throwable cause = ZLinkChannelCallRuntime.unwrap(error);
        if (cause == null) {
            if (record == null) {
                traceLocalNodeSend(ZLinkMessageFlowOutcome.COMPLETED, packetName, sourceNodeRid);
            } else {
                traceFlow(ZLinkMessageFlowOutcome.COMPLETED, record, packetName);
            }
            return;
        }
        ZLinkDispatchErrorReason reason = ZLinkChannelDispatchReporter.reasonFrom(cause);
        if (record != null && reason == ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED) {
            recordDrop(record, ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED);
        }
        ReceiveRecord receive = record == null ? null : record.receive();
        dispatchErrors.report(
                receive == null || receive.kind() == RecordKind.NODE_SEND
                        ? ZLinkDispatchErrorSurface.NODE
                        : ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                ZLinkDispatchMessageKind.SEND,
                reason,
                ZLinkDispatchErrorAction.DROP,
                packetName,
                receive == null ? null : receive.channelName(),
                null,
                null,
                null,
                sourceNodeRid,
                receive == null ? null : receive.applicationCorrelation(),
                cause);
    }

    private void dispatchRequest(
            ZLinkMeshDispatchRecord record,
            Namespace namespace,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope,
            String packetName,
            ByteBuffer payload,
            Map<String, String> metadata,
            String contentType,
            ZLinkMeshDrainCoordinator.Claim claim) {
        ReplyToken token = record.receive().replyToken();
        ChannelRouteRequestHandlerRegistration route = namespace.routeRequests.get(packetName);
        ChannelRequestHandlerRegistration channel = namespace.channelRequests.get(packetName);
        if ((token == null && !record.canReply()) || (route == null && channel == null)) {
            // Mirrors the one-way TARGET_NOT_FOUND convention just above
            // (submitLocalNodeSend) and every other cross-language host's
            // route-mesh reply for an unregistered request handler: NOT_FOUND,
            // not the reject(...) overload's INTERNAL_FAILURE default.
            //  The error envelope must echo the request's channel/message
            //  names and correlation id exactly like the handler-failure
            //  path below (replyError(record, token, envelope, error)) and
            //  like every other language's reply writer. An error envelope
            //  built without the request header carries no messageName, and
            //  a peer that validates the reply header against the request
            //  cannot decode it as a framework error at all -- it surfaces
            //  as an unclassified internal failure instead of NOT_FOUND.
            reject(
                    record,
                    envelope,
                    ZLinkFrameworkErrorKind.NOT_FOUND,
                    "MeshNode request handler is not registered: " + packetName,
                    claim);
            return;
        }
        traceFlow(ZLinkMessageFlowOutcome.RECEIVED, record, packetName);
        try {
            ZLinkHandlerDispatch.enqueue(
                    namespace.queue,
                    packetName,
                    () -> {
                        traceFlow(ZLinkMessageFlowOutcome.ADMITTED, record, packetName);
                        try {
                            CompletionStage<ZLinkFrameworkMultipartView> invocation =
                                    route != null
                                            ? invoker.executeHandler(
                                                    () ->
                                                            invoker.invokeRouteRequestHandler(
                                                                    null,
                                                                    route,
                                                                    record.receive()
                                                                            .sourceNodeRid(),
                                                                    payload,
                                                                    metadata,
                                                                    contentType,
                                                                    record.receivedAt(),
                                                                    flow.enabled(
                                                                                    ZLinkMessageFlowOutcome
                                                                                            .DISPATCHED)
                                                                            ? () ->
                                                                                    traceFlow(
                                                                                            ZLinkMessageFlowOutcome
                                                                                                    .DISPATCHED,
                                                                                            record,
                                                                                            packetName)
                                                                            : null))
                                            : invoker.executeHandler(
                                                    () ->
                                                            invoker.invokeRequestHandler(
                                                                    record.receive().channelName(),
                                                                    channel,
                                                                    payload,
                                                                    metadata,
                                                                    contentType,
                                                                    record.receivedAt(),
                                                                    flow.enabled(
                                                                                    ZLinkMessageFlowOutcome
                                                                                            .DISPATCHED)
                                                                            ? () ->
                                                                                    traceFlow(
                                                                                            ZLinkMessageFlowOutcome
                                                                                                    .DISPATCHED,
                                                                                            record,
                                                                                            packetName)
                                                                            : null));
                            return invocation.<Void>handle(
                                    (reply, error) -> {
                                        if (error == null) {
                                            try {
                                                replyAndClose(
                                                        record,
                                                        token,
                                                        ZLinkChannelDispatchReporter.replyParts(
                                                                envelope,
                                                                reply,
                                                                namespace.channelNames,
                                                                route != null
                                                                        ? route.envelopeNames()
                                                                        : channel.envelopeNames(),
                                                                framework.codecs()));
                                                traceFlow(
                                                        ZLinkMessageFlowOutcome.REPLIED,
                                                        record,
                                                        packetName);
                                            } catch (RuntimeException replyFailure) {
                                                reportReplyPathMissing(
                                                        record, packetName, replyFailure);
                                            }
                                        } else {
                                            replyError(record, token, envelope, error);
                                        }
                                        return null;
                                    });
                        } catch (RuntimeException failure) {
                            return CompletableFuture.<Void>failedFuture(failure);
                        }
                    },
                    null,
                    claim,
                    error -> {
                        if (error instanceof ZLinkFrameworkException failure
                                && failure.kind() == ZLinkFrameworkErrorKind.SHUTTING_DOWN) {
                            reject(record, envelope, failure.kind(), failure.getMessage(), null);
                        } else {
                            closeRecord(record, null);
                        }
                    });
        } catch (RuntimeException error) {
            closeRecord(record, claim);
            throw error;
        }
    }

    private void reject(ZLinkMeshDispatchRecord record, String message) {
        reject(record, message, null);
    }

    private void recordDrop(ZLinkMeshDispatchRecord record, ZLinkDispatchErrorReason reason) {
        switch (record.receive().kind()) {
            case NODE_SEND ->
                    messageMetrics.dropped(
                            ZLinkDispatchErrorSurface.NODE.traceName(), reason.traceName());
            case CHANNEL_SEND ->
                    messageMetrics.dropped(
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL.traceName(),
                            reason.traceName());
            default -> {}
        }
    }

    private void reject(
            ZLinkMeshDispatchRecord record, String message, ZLinkMeshDrainCoordinator.Claim claim) {
        ReplyToken token = record.receive().replyToken();
        try {
            if (token != null || record.canReply()) {
                replyError(record, token, message);
            }
        } finally {
            closeRecord(record, claim);
        }
    }

    private void reject(
            ZLinkMeshDispatchRecord record,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope,
            ZLinkFrameworkErrorKind kind,
            String message,
            ZLinkMeshDrainCoordinator.Claim claim) {
        ReplyToken token = record.receive().replyToken();
        try {
            if (token != null || record.canReply()) {
                replyAndClose(
                        record,
                        token,
                        ZLinkFrameworkErrorReply.create(envelope, kind, message, Map.of()));
            }
        } finally {
            closeRecord(record, claim);
        }
    }

    private static void closeRecord(
            ZLinkMeshDispatchRecord record, ZLinkMeshDrainCoordinator.Claim claim) {
        try {
            record.close();
        } finally {
            if (claim != null) {
                claim.close();
            }
        }
    }

    private void replyError(ZLinkMeshDispatchRecord record, ReplyToken token, String message) {
        replyAndClose(record, token, ZLinkFrameworkErrorReply.create(message));
    }

    private void replyError(
            ZLinkMeshDispatchRecord record,
            ReplyToken token,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope,
            Throwable error) {
        Throwable cause = error;
        while ((cause instanceof CompletionException || cause instanceof ExecutionException)
                && cause.getCause() != null) {
            cause = cause.getCause();
        }
        ZLinkFrameworkErrorKind kind = ZLinkChannelDispatchReporter.frameworkErrorKind(cause);
        replyAndClose(
                record,
                token,
                ZLinkFrameworkErrorReply.create(
                        envelope,
                        kind,
                        ZLinkFrameworkErrorReply.remoteErrorMessage(cause),
                        Map.of()));
    }

    private void replyAndClose(
            ZLinkMeshDispatchRecord record, ReplyToken token, List<Message> parts) {
        try {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            if (record.canReply()) {
                record.reply(parts);
            } else {
                replies.send(token, parts);
            }
        } finally {
            ZLinkFrameworkMultipartView.closeAll(parts);
        }
    }

    private Namespace namespace(RecordKind kind, String channelName) {
        return switch (kind) {
            case NODE_SEND, NODE_REQUEST -> namespaces.get(NODE_NAMESPACE);
            case CHANNEL_SEND, CHANNEL_REQUEST -> namespaces.get(channelName);
            default -> null;
        };
    }

    private void traceFlow(
            ZLinkMessageFlowOutcome outcome, ZLinkMeshDispatchRecord record, String packetName) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(outcome);
        if (tracePoint == null) {
            return;
        }
        ReceiveRecord receive = record.receive();
        ZLinkDispatchMessageKind kind =
                switch (receive.kind()) {
                    case NODE_REQUEST, CHANNEL_REQUEST -> ZLinkDispatchMessageKind.REQUEST;
                    default -> ZLinkDispatchMessageKind.SEND;
                };
        Long correlation = receive.applicationCorrelation();
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        outcome,
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                        kind,
                        packetName,
                        receive.channelName(),
                        null,
                        correlation == null ? null : Long.toUnsignedString(correlation),
                        receive.sourceNodeRid() == null ? null : receive.sourceNodeRid().toString(),
                        null,
                        null,
                        null));
    }

    private void reportReplyPathMissing(
            ZLinkMeshDispatchRecord record, String packetName, RuntimeException replyFailure) {
        ReceiveRecord receive = record.receive();
        dispatchErrors.report(
                receive.kind() == RecordKind.NODE_REQUEST
                        ? ZLinkDispatchErrorSurface.NODE
                        : ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                ZLinkDispatchMessageKind.REQUEST,
                ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                ZLinkDispatchErrorAction.DROP,
                packetName,
                receive.channelName(),
                null,
                null,
                null,
                receive.sourceNodeRid(),
                receive.applicationCorrelation(),
                replyFailure);
    }

    private void traceLocalNodeSend(
            ZLinkMessageFlowOutcome phase, String packetName, RoutingId sourceNodeRid) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(phase);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        phase,
                        ZLinkDispatchErrorSurface.NODE,
                        ZLinkDispatchMessageKind.SEND,
                        packetName,
                        null,
                        null,
                        null,
                        sourceNodeRid == null ? null : sourceNodeRid.toString(),
                        null,
                        null,
                        null));
    }

    private static Namespace routeNamespace(
            ZLinkChannelEnvelope.PreparedNames channelNames,
            List<MeshNodeRegistration.DispatchHandler> handlers,
            ZLinkApplicationExecutionScheduler scheduler,
            List<ZLinkSuspendInvocationAdapter> suspendInvokers) {
        Namespace namespace = new Namespace(scheduler, channelNames);
        for (MeshNodeRegistration.DispatchHandler handler : handlers) {
            String packetName = ZLinkPacketNames.resolve(handler.messageType());
            if (handler.request()) {
                putUnique(
                        namespace.routeRequests,
                        packetName,
                        new ChannelRouteRequestHandlerRegistration(
                                handler.handlerType(),
                                handler.messageType(),
                                handler.replyType(),
                                packetName,
                                suspendInvokers));
            } else {
                putUnique(
                        namespace.routeSends,
                        packetName,
                        new ChannelRouteSendHandlerRegistration(
                                handler.handlerType(),
                                handler.messageType(),
                                packetName,
                                suspendInvokers));
            }
        }
        return namespace;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Namespace channelNamespace(
            ZLinkChannelEnvelope.PreparedNames channelNames,
            String channelName,
            List<MeshNodeRegistration.DispatchHandler> handlers,
            List<String> handlerGroups,
            ZLinkScannedHandlerCatalog scannedHandlers,
            ZLinkApplicationExecutionScheduler scheduler,
            List<ZLinkSuspendInvocationAdapter> suspendInvokers) {
        Namespace namespace = new Namespace(scheduler, channelNames);
        Set<String> groups =
                handlerGroups.isEmpty() ? Set.of(channelName) : Set.copyOf(handlerGroups);
        for (ZLinkScannedHandler handler :
                scannedHandlers.matching(
                        groups,
                        ZLinkScannedHandlerSurface.CHANNEL,
                        ZLinkScannedHandlerKind.REQUEST)) {
            putUnique(
                    namespace.channelRequests,
                    handler.packetName(),
                    new ChannelRequestHandlerRegistration(
                            handler.handlerType(),
                            handler.handlerMethod(),
                            handler.messageType(),
                            handler.replyType(),
                            handler.packetName(),
                            suspendInvokers));
        }
        for (ZLinkScannedHandler handler :
                scannedHandlers.matching(
                        groups, ZLinkScannedHandlerSurface.CHANNEL, ZLinkScannedHandlerKind.SEND)) {
            putUnique(
                    namespace.channelSends,
                    handler.packetName(),
                    new ChannelSendHandlerRegistration(
                            handler.handlerType(),
                            handler.handlerMethod(),
                            handler.messageType(),
                            handler.packetName(),
                            suspendInvokers));
        }
        for (ZLinkScannedHandler handler :
                scannedHandlers.matching(
                        groups, ZLinkScannedHandlerSurface.ROUTE, ZLinkScannedHandlerKind.SEND)) {
            putUnique(
                    namespace.routeSends,
                    handler.packetName(),
                    new ChannelRouteSendHandlerRegistration(
                            handler.handlerType(),
                            handler.handlerMethod(),
                            handler.messageType(),
                            handler.packetName(),
                            suspendInvokers));
        }
        for (MeshNodeRegistration.DispatchHandler handler : handlers) {
            String packetName = ZLinkPacketNames.resolve(handler.messageType());
            if (handler.request()) {
                putUnique(
                        namespace.channelRequests,
                        packetName,
                        new ChannelRequestHandlerRegistration(
                                handler.handlerType(),
                                handler.messageType(),
                                handler.replyType(),
                                packetName,
                                suspendInvokers));
            } else if (handler.routeContext()) {
                putUnique(
                        namespace.routeSends,
                        packetName,
                        new ChannelRouteSendHandlerRegistration(
                                handler.handlerType(),
                                handler.messageType(),
                                packetName,
                                suspendInvokers));
            } else {
                putUnique(
                        namespace.channelSends,
                        packetName,
                        new ChannelSendHandlerRegistration(
                                handler.handlerType(),
                                handler.messageType(),
                                packetName,
                                suspendInvokers));
            }
        }
        return namespace;
    }

    private static <T> void putUnique(Map<String, T> handlers, String packetName, T handler) {
        if (handlers.putIfAbsent(packetName, handler) != null) {
            throw new ZLinkConfigurationException(
                    "duplicate MeshNode handler packet name: " + packetName);
        }
    }

    public void expire() {
        namespaces.values().forEach(namespace -> namespace.queue.expire());
    }

    public void collectRunning(java.util.List<String> items) {
        namespaces.forEach(
                (name, namespace) -> namespace.queue.collectRunning(items, meshName + "/" + name));
    }

    private static final class Namespace {
        private final Map<String, ChannelRouteSendHandlerRegistration> routeSends = new HashMap<>();
        private final Map<String, ChannelRouteRequestHandlerRegistration> routeRequests =
                new HashMap<>();
        private final Map<String, ChannelSendHandlerRegistration> channelSends = new HashMap<>();
        private final Map<String, ChannelRequestHandlerRegistration> channelRequests =
                new HashMap<>();
        private final ZLinkApplicationExecutionScheduler.Owner queue;

        private final ZLinkChannelEnvelope.PreparedNames channelNames;

        Namespace(
                ZLinkApplicationExecutionScheduler scheduler,
                ZLinkChannelEnvelope.PreparedNames channelNames) {
            this.channelNames = channelNames;
            queue = scheduler.register();
        }
    }
}
