package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

final class ZLinkChannelMessageDispatcher {
    private final ZLinkChannelDispatchRegistry registry;
    private final ZLinkChannelHandlerInvoker invoker;
    private final ZLinkChannelDispatchReporter errors;
    private final ZLinkMessageFlowTracer flow;

    ZLinkChannelMessageDispatcher(
            ZLinkChannelDispatchRegistry registry,
            ZLinkChannelHandlerInvoker invoker,
            ZLinkChannelDispatchReporter errors,
            ZLinkMessageFlowTracer flow) {
        this.registry = registry;
        this.invoker = invoker;
        this.errors = errors;
        this.flow = flow;
    }

    private static final CompletableFuture<Void> COMPLETED = CompletableFuture.completedFuture(null);

    /**
     * Enqueues a raw ClientServer record onto the channel worker without decoding its header or
     * looking up handlers on the receive thread. Returns {@code true} when ownership of {@code
     * received} and {@code permit} transferred to the queued record; returns {@code false} when
     * rejected/closed (in which case {@code received} is already closed and the caller abandons
     * {@code permit}).
     */
    boolean dispatchClientServerRaw(
            String channelName,
            Received received,
            ZLinkApplicationJobQueue.Permit permit) {
        ZLinkApplicationExecutionScheduler.Owner owner = registry.clientServerQueue(channelName);
        if (owner != null
                && registry.enqueueClientServer(
                        owner,
                        received,
                        permit,
                        record -> executeClientServerRaw(channelName, record),
                        (record, current, failure) ->
                                handleClientServerFailure(channelName, record, current, failure))) {
            return true;
        }
        // Only on shutdown rejection: decode header to send SHUTTING_DOWN if reply-route remains.
        try (received) {
            replyClientServerShutdownIfReplyable(channelName, received);
        }
        return false;
    }

    private void replyClientServerShutdownIfReplyable(String channelName, Received received) {
        boolean isRequest = received.replyToken().isPresent();
        ZLinkChannelEnvelope.Header replyHeader = null;
        String packetName = null;
        Throwable decodeFailure = null;
        try {
            ZLinkRecordCodec.Ranges ranges =
                    ZLinkRecordCodec.decode(received.singlePartOrThrow().dataBuffer())
                            .requireKind(ZLinkRecordCodec.CHANNEL);
            var packet = ZLinkChannelEnvelope.decodeRecord(ranges, false);
            packetName = packet.packetName();
            if (packet.header().canCorrelateReply()) {
                replyHeader = packet.header();
            }
        } catch (RuntimeException failure) {
            decodeFailure = failure;
            replyHeader = ZLinkChannelEnvelope.replyableHeader(failure);
        }
        if (isRequest && received.getRoutingId().isPresent() && replyHeader != null) {
            errors.replyError(
                    received,
                    ZLinkDispatchErrorSurface.CHANNEL,
                    ZLinkDispatchMessageKind.REQUEST,
                    ZLinkDispatchErrorReason.SHUTDOWN,
                    packetName,
                    channelName,
                    received.getRoutingId().orElseThrow().toString(),
                    replyHeader,
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            "channel runtime is closing",
                            decodeFailure));
        } else if (decodeFailure != null) {
            errors.report(
                    ZLinkDispatchErrorSurface.CHANNEL,
                    isRequest ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND,
                    ZLinkDispatchErrorReason.INVALID_FRAME,
                    ZLinkDispatchErrorAction.DROP,
                    null,
                    channelName,
                    null,
                    decodeFailure);
        }
    }

    private void handleClientServerFailure(
            String channelName,
            ZLinkApplicationExecutionScheduler.ChannelRecord record,
            Received received,
            Throwable failure) {
        boolean isRequest = received != null && received.replyToken().isPresent();
        String sourceRid =
                received == null ? null : received.getRoutingId().map(RoutingId::toString).orElse(null);
        ZLinkChannelEnvelope.Header replyHeader = record.replyHeader();
        String packetName = record.packetName();
        if (replyHeader == null && isRequest && sourceRid != null) {
            try {
                ZLinkRecordCodec.Ranges ranges =
                        ZLinkRecordCodec.decode(received.singlePartOrThrow().dataBuffer())
                                .requireKind(ZLinkRecordCodec.CHANNEL);
                var packet = ZLinkChannelEnvelope.decodeRecord(ranges, false);
                if (packetName == null) {
                    packetName = packet.packetName();
                }
                if (packet.header().canCorrelateReply()) {
                    replyHeader = packet.header();
                }
            } catch (RuntimeException decodeFailure) {
                replyHeader = ZLinkChannelEnvelope.replyableHeader(decodeFailure);
            }
        }
        ZLinkDispatchMessageKind kind =
                isRequest ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND;
        if (isRequest && sourceRid != null && replyHeader != null && record.tryBeginReply()) {
            try {
                errors.replyError(
                        received,
                        ZLinkDispatchErrorSurface.CHANNEL,
                        kind,
                        ZLinkChannelDispatchReporter.reasonFrom(failure),
                        packetName,
                        channelName,
                        sourceRid,
                        replyHeader,
                        failure);
                return;
            } catch (RuntimeException | Error replyFailure) {
                errors.report(
                        ZLinkDispatchErrorSurface.CHANNEL,
                        kind,
                        ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packetName,
                        channelName,
                        sourceRid,
                        replyFailure);
                return;
            }
        }
        errors.report(
                ZLinkDispatchErrorSurface.CHANNEL,
                kind,
                ZLinkChannelDispatchReporter.reasonFrom(failure),
                ZLinkDispatchErrorAction.DROP,
                packetName,
                channelName,
                sourceRid,
                failure);
    }

    private CompletionStage<Void> executeClientServerRaw(
            String channelName, ZLinkApplicationExecutionScheduler.ChannelRecord record) {
        Received received = record.received();
        boolean captureFlow = flow.captureEnabled();
        boolean isRequest = received.replyToken().isPresent();
        ZLinkRecordCodec.Ranges ranges;
        ZLinkChannelEnvelope.ChannelRecord packet;
        try {
            ranges =
                    ZLinkRecordCodec.decode(received.singlePartOrThrow().dataBuffer())
                            .requireKind(ZLinkRecordCodec.CHANNEL);
            packet = ZLinkChannelEnvelope.decodeRecord(ranges, captureFlow);
        } catch (RuntimeException failure) {
            ZLinkChannelEnvelope.Header replyHeader = ZLinkChannelEnvelope.replyableHeader(failure);
            if (received.getRoutingId().isPresent()
                    && isRequest
                    && replyHeader != null
                    && record.tryBeginReply()) {
                errors.replyError(
                        received,
                        ZLinkDispatchErrorSurface.CHANNEL,
                        ZLinkDispatchMessageKind.REQUEST,
                        ZLinkDispatchErrorReason.INVALID_FRAME,
                        null,
                        channelName,
                        received.getRoutingId().orElseThrow().toString(),
                        replyHeader,
                        failure);
            } else {
                errors.report(
                        ZLinkDispatchErrorSurface.CHANNEL,
                        isRequest
                                ? ZLinkDispatchMessageKind.REQUEST
                                : ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReason.INVALID_FRAME,
                        ZLinkDispatchErrorAction.DROP,
                        null,
                        channelName,
                        null,
                        failure);
            }
            return COMPLETED;
        }
        record.installReplyMetadata(
                packet.header().canCorrelateReply() ? packet.header() : null, packet.packetName());
        var inboundFlow =
                captureFlow ? ZLinkChannelFlowFrame.fromEnvelopeHeader(packet.header()) : null;
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        if (captureFlow) {
            record.installFlow(ZLinkFlowContext.current());
        }
        try {
            if (ZLinkFrameworkErrorReply.isPacketName(packet.packetName())) {
                errors.report(
                        ZLinkDispatchErrorSurface.CLASSIC_FANOUT,
                        isRequest
                                ? ZLinkDispatchMessageKind.REQUEST
                                : ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        received.getRoutingId().map(RoutingId::toString).orElse(null),
                        null);
                return COMPLETED;
            }
            if (received.getRoutingId().isEmpty()) {
                errors.report(
                        ZLinkDispatchErrorSurface.CHANNEL,
                        ZLinkDispatchMessageKind.REQUEST,
                        ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        null,
                        null);
                return COMPLETED;
            }
            String contentType = packet.header().contentType();
            String packetName = packet.packetName();
            if (!isRequest) {
                ChannelSendHandlerRegistration registration =
                        registry.sendHandler(channelName, packetName);
                if (registration == null) {
                    errors.report(
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.HANDLER_MISSING,
                            ZLinkDispatchErrorAction.DROP,
                            packetName,
                            channelName,
                            null,
                            null);
                    return COMPLETED;
                }
                traceFlow(
                        ZLinkMessageFlowOutcome.RECEIVED,
                        ZLinkDispatchMessageKind.SEND,
                        packetName,
                        channelName,
                        null,
                        0L);
                traceFlow(
                        ZLinkMessageFlowOutcome.ADMITTED,
                        ZLinkDispatchMessageKind.SEND,
                        packetName,
                        channelName,
                        null,
                        0L);
                return invokeStarted(
                                () ->
                                        invoker.executeHandler(
                                                () ->
                                                        invoker.invokeSendHandler(
                                                                channelName,
                                                                registration,
                                                                packet.payload(),
                                                                packet.header().metadata(),
                                                                contentType,
                                                                null,
                                                                flow.enabled(
                                                                                ZLinkMessageFlowOutcome
                                                                                        .DISPATCHED)
                                                                        ? () ->
                                                                                traceFlow(
                                                                                        ZLinkMessageFlowOutcome
                                                                                                .DISPATCHED,
                                                                                        ZLinkDispatchMessageKind
                                                                                                .SEND,
                                                                                        packetName,
                                                                                        channelName,
                                                                                        null,
                                                                                        0L)
                                                                        : null)))
                        .handle(
                                (ignored, error) -> {
                                    if (error != null) {
                                        errors.report(
                                                ZLinkDispatchErrorSurface.CHANNEL,
                                                ZLinkDispatchMessageKind.SEND,
                                                ZLinkChannelDispatchReporter.reasonFrom(error),
                                                ZLinkDispatchErrorAction.DROP,
                                                packetName,
                                                channelName,
                                                null,
                                                error);
                                    } else {
                                        traceFlow(
                                                ZLinkMessageFlowOutcome.COMPLETED,
                                                ZLinkDispatchMessageKind.SEND,
                                                packetName,
                                                channelName,
                                                null,
                                                0L);
                                    }
                                    return null;
                                });
            }
            ChannelRequestHandlerRegistration registration =
                    registry.requestHandler(channelName, packetName);
            if (registration == null) {
                if (record.tryBeginReply()) {
                    errors.replyError(
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.HANDLER_MISSING,
                            packetName,
                            channelName,
                            null,
                            packet.header(),
                            null);
                }
                return COMPLETED;
            }
            traceReceivedRequest(channelName, packetName, 0L);
            traceFlow(
                    ZLinkMessageFlowOutcome.ADMITTED,
                    ZLinkDispatchMessageKind.REQUEST,
                    packetName,
                    channelName,
                    null,
                    0L);
            return invoker.executeHandler(
                            () ->
                                    invoker.invokeRequestHandler(
                                            channelName,
                                            registration,
                                            packet.payload(),
                                            packet.header().metadata(),
                                            contentType,
                                            null,
                                            flow.enabled(ZLinkMessageFlowOutcome.DISPATCHED)
                                                    ? () ->
                                                            traceFlow(
                                                                    ZLinkMessageFlowOutcome
                                                                            .DISPATCHED,
                                                                    ZLinkDispatchMessageKind
                                                                            .REQUEST,
                                                                    packetName,
                                                                    channelName,
                                                                    null,
                                                                    0L)
                                                    : null))
                    .handle(
                            (reply, error) -> {
                                if (!record.tryBeginReply()) {
                                    if (error != null) {
                                        errors.report(
                                                ZLinkDispatchErrorSurface.CHANNEL,
                                                ZLinkDispatchMessageKind.REQUEST,
                                                ZLinkChannelDispatchReporter.reasonFrom(error),
                                                ZLinkDispatchErrorAction.DROP,
                                                packetName,
                                                channelName,
                                                null,
                                                error);
                                    }
                                    return null;
                                }
                                if (error != null) {
                                    errors.replyError(
                                            received,
                                            ZLinkDispatchErrorSurface.CHANNEL,
                                            ZLinkDispatchMessageKind.REQUEST,
                                            ZLinkChannelDispatchReporter.reasonFrom(error),
                                            packetName,
                                            channelName,
                                            null,
                                            packet.header(),
                                            error);
                                } else {
                                    try {
                                        errors.replyRegisteredPayloadAndClose(
                                                received,
                                                packet.header(),
                                                reply,
                                                registration.channelEnvelopeNames(),
                                                registration.envelopeNames(),
                                                ZLinkDispatchErrorSurface.CHANNEL);
                                        traceFlow(
                                                ZLinkMessageFlowOutcome.REPLIED,
                                                ZLinkDispatchMessageKind.REQUEST,
                                                packetName,
                                                channelName,
                                                null,
                                                0L);
                                    } catch (RuntimeException | Error replyFailure) {
                                        errors.report(
                                                ZLinkDispatchErrorSurface.CHANNEL,
                                                ZLinkDispatchMessageKind.REQUEST,
                                                ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                                                ZLinkDispatchErrorAction.DROP,
                                                packetName,
                                                channelName,
                                                null,
                                                replyFailure);
                                    }
                                }
                                return null;
                            });
        } finally {
            flowScope.close();
        }
    }

    void dispatchRequest(
            String channelName, ZLinkBackendRouterSocket router, ZLinkBackendReceived received) {
        dispatchRequest(
                channelName,
                router,
                received,
                ZLinkRecordCodec.messages(received.parts()).requireKind(ZLinkRecordCodec.CHANNEL));
    }

    void dispatchRequest(
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            ZLinkRecordCodec.Ranges ranges) {
        boolean captureFlow = flow.captureEnabled();
        ZLinkChannelEnvelope.ChannelRecord packet;
        try {
            packet = ZLinkChannelEnvelope.decodeRecord(ranges, captureFlow);
        } catch (ZLinkFrameworkException failure) {
            try (received) {
                ZLinkChannelEnvelope.Header replyHeader =
                        ZLinkChannelEnvelope.replyableHeader(failure);
                if (received.routingId().isPresent()
                        && received.isRequest()
                        && replyHeader != null) {
                    errors.replyError(
                            router,
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            null,
                            channelName,
                            received.routingId().orElseThrow().toString(),
                            replyHeader,
                            failure);
                } else {
                    errors.report(
                            ZLinkDispatchErrorSurface.CHANNEL,
                            received.isRequest()
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            ZLinkDispatchErrorAction.DROP,
                            null,
                            channelName,
                            null,
                            failure);
                }
            }
            return;
        }
        var inboundFlow =
                captureFlow ? ZLinkChannelFlowFrame.fromEnvelopeHeader(packet.header()) : null;
        boolean transferred = false;
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        try {
            if (ZLinkFrameworkErrorReply.isPacketName(packet.packetName())) {
                errors.report(
                        ZLinkDispatchErrorSurface.CLASSIC_FANOUT,
                        received.isRequest()
                                ? ZLinkDispatchMessageKind.REQUEST
                                : ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        received.routingId().map(RoutingId::toString).orElse(null),
                        null);
                return;
            }
            if (received.routingId().isEmpty()) {
                errors.report(
                        ZLinkDispatchErrorSurface.CHANNEL,
                        ZLinkDispatchMessageKind.REQUEST,
                        ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        null,
                        null);
                return;
            }
            String contentType = packet.header().contentType();
            if (!received.isRequest()) {
                transferred = true;
                dispatchSend(channelName, packet, contentType, received);
                return;
            }
            ChannelRequestHandlerRegistration registration =
                    registry.requestHandler(channelName, packet.packetName());
            long requestSeq = received.requestSeq().orElse(0L);
            if (registration == null) {
                errors.replyError(
                        router,
                        received,
                        ZLinkDispatchErrorSurface.CHANNEL,
                        ZLinkDispatchMessageKind.REQUEST,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        packet.packetName(),
                        channelName,
                        null,
                        packet.header(),
                        null);
                return;
            }
            traceReceivedRequest(channelName, packet.packetName(), requestSeq);
            transferred = true;
            dispatchRequestHandler(
                    channelName, router, received, requestSeq, packet, registration, contentType);
        } finally {
            flowScope.close();
            if (!transferred) {
                if (received.isRequest()) received.closeParts();
                else received.close();
            }
        }
    }

    void dispatchPublish(String channelName, ZLinkBackendTopicMessage received) {
        ZLinkFlowContext.State inboundFlow = null;
        ZLinkChannelEnvelope.Header envelope = null;
        boolean captureFlow = flow.captureEnabled();
        if (captureFlow) {
            try {
                envelope = ZLinkChannelEnvelope.decodeDispatchHeader(received.parts(), true);
                inboundFlow = ZLinkChannelFlowFrame.fromEnvelopeHeader(envelope);
            } catch (ZLinkFrameworkException invalidFlow) {
                errors.report(
                        ZLinkDispatchErrorSurface.CLASSIC_FANOUT,
                        ZLinkDispatchMessageKind.PUBLISH,
                        ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED,
                        ZLinkDispatchErrorAction.DROP,
                        null,
                        channelName,
                        received.topic(),
                        null,
                        invalidFlow);
                received.parts().forEach(Message::close);
                return;
            }
        }
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        try {
            ZLinkChannelEnvelope.DispatchPacket packet;
            try {
                packet = ZLinkChannelEnvelope.decodeDispatchPacket(received.parts(), envelope);
            } catch (ZLinkFrameworkException invalidEnvelope) {
                errors.report(
                        ZLinkDispatchErrorSurface.CLASSIC_FANOUT,
                        ZLinkDispatchMessageKind.PUBLISH,
                        ZLinkDispatchErrorReason.INVALID_FRAME,
                        ZLinkDispatchErrorAction.DROP,
                        null,
                        channelName,
                        received.topic(),
                        null,
                        invalidEnvelope);
                return;
            }
            String contentType = packet.header().contentType();
            ChannelPublishHandlerRegistration registration =
                    registry.publishHandler(channelName, packet.packetName());
            if (registration == null) {
                errors.report(
                        ZLinkDispatchErrorSurface.CLASSIC_FANOUT,
                        ZLinkDispatchMessageKind.PUBLISH,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        received.topic(),
                        null,
                        null);
                return;
            }
            String packetName = packet.packetName();
            String topic = received.topic();
            Message payload = Message.from(packet.payload());
            CompletableFuture<Void> admission = new CompletableFuture<>();
            try {
                registry.enqueueChannel(
                        registry.publishQueue(channelName),
                        () ->
                                invokeStarted(
                                                () ->
                                                        invoker.executeHandler(
                                                                () ->
                                                                        invoker
                                                                                .invokePublishHandler(
                                                                                        channelName,
                                                                                        registration,
                                                                                        topic,
                                                                                        payload
                                                                                                .dataBuffer(),
                                                                                        contentType)))
                                        .whenComplete(
                                                (ignored, error) -> {
                                                    if (error != null) {
                                                        errors.report(
                                                                ZLinkDispatchErrorSurface
                                                                        .CLASSIC_FANOUT,
                                                                ZLinkDispatchMessageKind.PUBLISH,
                                                                ZLinkChannelDispatchReporter
                                                                        .reasonFrom(error),
                                                                ZLinkDispatchErrorAction.DROP,
                                                                packetName,
                                                                channelName,
                                                                topic,
                                                                null,
                                                                error);
                                                    }
                                                })
                                        .whenComplete(
                                                (ignored, error) -> {
                                                    payload.close();
                                                }),
                        admission);
                ZLinkChannelDispatchReporter.onAdmissionRejected(admission, payload::close, null);
            } catch (RuntimeException error) {
                payload.close();
                throw error;
            }
        } finally {
            flowScope.close();
            received.parts().forEach(Message::close);
        }
    }

    private void dispatchSend(
            String channelName,
            ZLinkChannelEnvelope.ChannelRecord packet,
            String contentType,
            ZLinkBackendReceived received) {
        boolean handedOff = false;
        try {
            ChannelSendHandlerRegistration registration =
                    registry.sendHandler(channelName, packet.packetName());
            if (registration == null) {
                errors.report(
                        ZLinkDispatchErrorSurface.CHANNEL,
                        ZLinkDispatchMessageKind.SEND,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        ZLinkDispatchErrorAction.DROP,
                        packet.packetName(),
                        channelName,
                        null,
                        null);
                return;
            }
            String packetName = packet.packetName();
            traceFlow(
                    ZLinkMessageFlowOutcome.RECEIVED,
                    ZLinkDispatchMessageKind.SEND,
                    packetName,
                    channelName,
                    null,
                    0L);
            CompletableFuture<Void> admission = new CompletableFuture<>();
            registry.enqueueChannel(
                    registry.clientServerQueue(channelName),
                    () -> {
                        traceFlow(
                                ZLinkMessageFlowOutcome.ADMITTED,
                                ZLinkDispatchMessageKind.SEND,
                                packetName,
                                channelName,
                                null,
                                0L);
                        return invokeStarted(
                                        () ->
                                                invoker.executeHandler(
                                                        () ->
                                                                invoker.invokeSendHandler(
                                                                        channelName,
                                                                        registration,
                                                                        packet.payload(),
                                                                        packet.header().metadata(),
                                                                        contentType,
                                                                        null,
                                                                        flow.enabled(
                                                                                        ZLinkMessageFlowOutcome
                                                                                                .DISPATCHED)
                                                                                ? () ->
                                                                                        traceFlow(
                                                                                                ZLinkMessageFlowOutcome
                                                                                                        .DISPATCHED,
                                                                                                ZLinkDispatchMessageKind
                                                                                                        .SEND,
                                                                                                packetName,
                                                                                                channelName,
                                                                                                null,
                                                                                                0L)
                                                                                : null)))
                                .whenComplete(
                                        (ignored, error) -> {
                                            if (error != null) {
                                                errors.report(
                                                        ZLinkDispatchErrorSurface.CHANNEL,
                                                        ZLinkDispatchMessageKind.SEND,
                                                        ZLinkChannelDispatchReporter.reasonFrom(
                                                                error),
                                                        ZLinkDispatchErrorAction.DROP,
                                                        packetName,
                                                        channelName,
                                                        null,
                                                        error);
                                            } else {
                                                traceFlow(
                                                        ZLinkMessageFlowOutcome.COMPLETED,
                                                        ZLinkDispatchMessageKind.SEND,
                                                        packetName,
                                                        channelName,
                                                        null,
                                                        0L);
                                            }
                                        });
                    },
                    admission,
                    ignored -> received.close());
            handedOff = true;
        } finally {
            if (!handedOff) {
                received.close();
            }
        }
    }

    private void dispatchRequestHandler(
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            long requestSeq,
            ZLinkChannelEnvelope.ChannelRecord packet,
            ChannelRequestHandlerRegistration registration,
            String contentType) {
        boolean handedOff = false;
        try {
            CompletableFuture<Void> admission = new CompletableFuture<>();
            errors.replyShutdownOnAdmissionRejected(
                    admission,
                    router,
                    received,
                    ZLinkDispatchErrorSurface.CHANNEL,
                    packet.packetName(),
                    channelName,
                    null,
                    packet.header());
            registry.enqueueChannel(
                    registry.clientServerQueue(channelName),
                    () -> {
                        traceFlow(
                                ZLinkMessageFlowOutcome.ADMITTED,
                                ZLinkDispatchMessageKind.REQUEST,
                                packet.packetName(),
                                channelName,
                                null,
                                requestSeq);
                        return invoker.executeHandler(
                                        () ->
                                                invoker.invokeRequestHandler(
                                                        channelName,
                                                        registration,
                                                        packet.payload(),
                                                        packet.header().metadata(),
                                                        contentType,
                                                        null,
                                                        flow.enabled(
                                                                        ZLinkMessageFlowOutcome
                                                                                .DISPATCHED)
                                                                ? () ->
                                                                        traceFlow(
                                                                                ZLinkMessageFlowOutcome
                                                                                        .DISPATCHED,
                                                                                ZLinkDispatchMessageKind
                                                                                        .REQUEST,
                                                                                packet.packetName(),
                                                                                channelName,
                                                                                null,
                                                                                requestSeq)
                                                                : null))
                                .handle(
                                        (reply, error) -> {
                                            if (error != null) {
                                                errors.replyError(
                                                        router,
                                                        received,
                                                        ZLinkDispatchErrorSurface.CHANNEL,
                                                        ZLinkDispatchMessageKind.REQUEST,
                                                        ZLinkChannelDispatchReporter.reasonFrom(
                                                                error),
                                                        packet.packetName(),
                                                        channelName,
                                                        null,
                                                        packet.header(),
                                                        error);
                                            } else {
                                                try {
                                                    errors.replyRegisteredPayloadAndClose(
                                                            router,
                                                            received,
                                                            packet.header(),
                                                            reply,
                                                            registration.channelEnvelopeNames(),
                                                            registration.envelopeNames(),
                                                            ZLinkDispatchErrorSurface.CHANNEL);
                                                    traceFlow(
                                                            ZLinkMessageFlowOutcome.REPLIED,
                                                            ZLinkDispatchMessageKind.REQUEST,
                                                            packet.packetName(),
                                                            channelName,
                                                            null,
                                                            requestSeq);
                                                } catch (RuntimeException replyFailure) {
                                                    errors.report(
                                                            ZLinkDispatchErrorSurface.CHANNEL,
                                                            ZLinkDispatchMessageKind.REQUEST,
                                                            ZLinkDispatchErrorReason
                                                                    .REPLY_PATH_MISSING,
                                                            ZLinkDispatchErrorAction.DROP,
                                                            packet.packetName(),
                                                            channelName,
                                                            null,
                                                            replyFailure);
                                                }
                                            }
                                            return null;
                                        });
                    },
                    admission,
                    ignored -> received.closeParts());
            handedOff = true;
        } finally {
            if (!handedOff) {
                received.closeParts();
            }
        }
    }

    private static <T> CompletionStage<T> invokeStarted(Supplier<CompletionStage<T>> invocation) {
        return invocation.get();
    }

    private void traceReceivedRequest(String channelName, String packetName, long requestSeq) {
        traceFlow(
                ZLinkMessageFlowOutcome.RECEIVED,
                ZLinkDispatchMessageKind.REQUEST,
                packetName,
                channelName,
                null,
                requestSeq);
    }

    /** Spec 26 §4: requestSeq 0 means none; strings are built after the gate. */
    private void traceFlow(
            ZLinkMessageFlowOutcome outcome,
            ZLinkDispatchMessageKind kind,
            String packetName,
            String channelName,
            String topic,
            long requestSeq) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(outcome);
        if (tracePoint == null) {
            return;
        }
        tracePoint.trace(
                new ZLinkMessageFlowEvent(
                        outcome,
                        ZLinkDispatchErrorSurface.CHANNEL,
                        kind,
                        packetName,
                        channelName,
                        topic,
                        requestSeq == 0 ? null : String.valueOf(requestSeq),
                        null,
                        null,
                        null,
                        null));
    }
}
