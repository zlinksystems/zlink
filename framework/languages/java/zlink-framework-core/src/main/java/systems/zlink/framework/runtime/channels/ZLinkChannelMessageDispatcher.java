package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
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
                if (received.routingId().isPresent()
                        && received.isRequest()
                        && failure instanceof ZLinkChannelEnvelope.HeaderDecodeException decoded
                        && decoded.header() != null) {
                    errors.replyError(
                            router,
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            null,
                            channelName,
                            received.routingId().orElseThrow().toString(),
                            decoded.header(),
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
