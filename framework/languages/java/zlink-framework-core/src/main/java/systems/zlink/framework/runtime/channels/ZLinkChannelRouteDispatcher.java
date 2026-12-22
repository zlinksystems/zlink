package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkChannelRouteDispatcher {
    private final ZLinkChannelSocketRegistry sockets;
    private final ZLinkChannelDispatchRegistry registry;
    private final ZLinkChannelHandlerInvoker invoker;
    private final ZLinkChannelDispatchReporter errors;
    private final ZLinkMessageFlowTracer flow;
    private final ZLinkSpotRouteBridgeDrainer bridgeDrainer;
    private final Function<String, ZLinkBackendSpotRouteBridge> bridgeResolver;

    ZLinkChannelRouteDispatcher(
            ZLinkChannelSocketRegistry sockets,
            ZLinkChannelDispatchRegistry registry,
            ZLinkChannelHandlerInvoker invoker,
            ZLinkChannelDispatchReporter errors,
            ZLinkMessageFlowTracer flow,
            ZLinkSpotRouteBridgeDrainer bridgeDrainer,
            Function<String, ZLinkBackendSpotRouteBridge> bridgeResolver) {
        this.sockets = sockets;
        this.registry = registry;
        this.invoker = invoker;
        this.errors = errors;
        this.flow = flow;
        this.bridgeDrainer = bridgeDrainer;
        this.bridgeResolver = bridgeResolver;
    }

    void dispatch(
            String channelName, ZLinkBackendRouterSocket router, ZLinkBackendReceived received) {
        if (isProbeFrame(received.parts())) {
            received.close();
            return;
        }
        //  Spec 27 §4: decode and install the inbound flow pair (or start a new
        //  flow) only while capture is enabled; at Off suppress flow state.
        boolean transferred = false;
        ZLinkFlowContext.State inboundFlow = null;
        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header envelope = null;
        boolean captureFlow = flow.captureEnabled();
        if (captureFlow) {
            try {
                envelope =
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                                .decodeDispatchHeader(received.parts(), true);
                inboundFlow = ZLinkChannelFlowFrame.fromEnvelopeHeader(envelope);
            } catch (PayloadDecodeDispatchException
                    | systems.zlink.framework.errors.ZLinkFrameworkException invalidFlow) {
                String packetName =
                        received.parts().isEmpty()
                                ? null
                                : received.parts().getFirst().toUtf8String();
                ZLinkChannelEnvelope.Header replyHeader =
                        ZLinkChannelEnvelope.replyableHeader(invalidFlow);
                if (received.routingId().isPresent()
                        && received.isRequest()
                        && replyHeader != null) {
                    errors.replyError(
                            router,
                            received,
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            packetName,
                            channelName,
                            received.routingId().orElseThrow().toString(),
                            replyHeader,
                            invalidFlow);
                } else {
                    errors.report(
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            received.isRequest()
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            ZLinkDispatchErrorAction.DROP,
                            packetName,
                            channelName,
                            null,
                            invalidFlow);
                }
                if (received.isRequest()) {
                    received.closeParts();
                } else {
                    received.close();
                }
                return;
            }
        }
        var flowScope =
                captureFlow
                        ? ZLinkFlowContext.enterOrCreate(inboundFlow, ZLinkFlowOrigin.INBOUND)
                        : ZLinkFlowContext.suppress();
        try {
            if (dispatchBridgePacket(channelName, received)) {
                return;
            }
            ZLinkChannelEnvelope.DispatchPacket packet;
            try {
                packet = ZLinkChannelEnvelope.decodeDispatchPacket(received.parts(), envelope);
            } catch (systems.zlink.framework.errors.ZLinkFrameworkException invalidEnvelope) {
                //  Spec 02-channel-messaging §8 reply-route-remains, 06-wire-protocol:191:
                //  reply only when ChannelHeader parses and carries a valid correlation_id.
                ZLinkChannelEnvelope.Header replyHeader =
                        ZLinkChannelEnvelope.replyableHeader(invalidEnvelope);
                if (received.routingId().isPresent()
                        && received.isRequest()
                        && replyHeader != null) {
                    errors.replyError(
                            router,
                            received,
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            null,
                            channelName,
                            received.routingId().orElseThrow().toString(),
                            replyHeader,
                            invalidEnvelope);
                } else {
                    errors.report(
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            received.isRequest()
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            ZLinkDispatchErrorAction.DROP,
                            null,
                            channelName,
                            null,
                            invalidEnvelope);
                }
                return;
            }
            if (ZLinkFrameworkErrorReply.isPacketName(packet.packetName())
                    || packet.header().isError()) {
                errors.report(
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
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
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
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
            RoutingId source = received.routingId().get();
            if (!received.isRequest()) {
                transferred = true;
                dispatchSend(channelName, source, packet, contentType, received);
                return;
            }
            long requestSeq = received.requestSeq().orElse(0L);
            if (dispatchInternalRequest(channelName, router, received, source, packet)) {
                transferred = true;
                return;
            }
            ChannelRouteRequestHandlerRegistration registration =
                    registry.routeRequestHandler(channelName, packet.packetName());
            if (registration == null) {
                errors.replyError(
                        router,
                        received,
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                        ZLinkDispatchMessageKind.REQUEST,
                        ZLinkDispatchErrorReason.HANDLER_MISSING,
                        packet.packetName(),
                        channelName,
                        source.toString(),
                        packet.header(),
                        null);
                return;
            }
            traceFlow(
                    ZLinkMessageFlowOutcome.RECEIVED,
                    ZLinkDispatchMessageKind.REQUEST,
                    packet.packetName(),
                    channelName,
                    requestSeq,
                    source);
            transferred = true;
            dispatchRequestHandler(
                    channelName,
                    router,
                    received,
                    source,
                    requestSeq,
                    packet,
                    registration,
                    contentType);
        } finally {
            flowScope.close();
            if (!transferred) {
                if (received.isRequest()) received.closeParts();
                else received.close();
            }
        }
    }

    boolean dispatchBridgePacket(ZLinkBackendReceived received) {
        for (String channelName : sockets.spotRouteBridgeChannelNames()) {
            if (dispatchBridgePacket(channelName, received)) {
                return true;
            }
        }
        return false;
    }

    boolean dispatchBridgePacket(String channelName, ZLinkBackendReceived received) {
        if (received.routingId().isEmpty()
                || !ZLinkChannelRuntime.looksLikeSpotRouteBridgePacket(received.parts())) {
            return false;
        }
        ZLinkBackendSpotRouteBridge bridge = sockets.spotRouteBridge(channelName);
        if (bridge == null) {
            ChannelRegistration registration = sockets.registration(channelName);
            if (registration == null || registration.kind() != ChannelKind.ROUTE_MESH) {
                return false;
            }
            bridge = bridgeResolver.apply(channelName);
            if (bridge == null) {
                return false;
            }
        }
        RoutingId source = received.routingId().get();
        List<Message> parts = ZLinkChannelRuntime.copyMessages(received.parts());
        try {
            synchronized (bridge) {
                if (!bridge.handleRouterReceived(
                        channelName, source, received.requestSeq().orElse(0L), parts)) {
                    return true;
                }
            }
            bridgeDrainer.drainNow(channelName);
        } catch (RuntimeException error) {
            errors.report(
                    ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                    received.isRequest()
                            ? ZLinkDispatchMessageKind.REQUEST
                            : ZLinkDispatchMessageKind.SEND,
                    ZLinkDispatchErrorReason.INVALID_FRAME,
                    ZLinkDispatchErrorAction.DROP,
                    null,
                    channelName,
                    source.toString(),
                    error);
        } finally {
            parts.forEach(Message::close);
        }
        return true;
    }

    private boolean dispatchInternalRequest(
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            RoutingId source,
            ZLinkChannelEnvelope.DispatchPacket packet) {
        ZLinkChannelRuntime.RouteInternalRequestHandler handler =
                registry.internalRequest(packet.packetName());
        if (handler == null) {
            return false;
        }
        Message payload = Message.from(packet.payload());
        CompletableFuture<Void> admission = new CompletableFuture<>();
        errors.replyShutdownOnAdmissionRejected(
                admission,
                router,
                received,
                ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                packet.packetName(),
                channelName,
                source.toString(),
                packet.header());
        registry.enqueueChannel(
                registry.internalQueue(channelName),
                () ->
                        handler.handle(source, payload)
                                .thenAccept(
                                        reply -> {
                                            try {
                                                ZLinkChannelDispatchReporter.replyAndClose(
                                                        router, received, reply);
                                            } catch (RuntimeException replyFailure) {
                                                errors.report(
                                                        ZLinkDispatchErrorSurface
                                                                .ROUTE_MESH_CHANNEL,
                                                        ZLinkDispatchMessageKind.REQUEST,
                                                        ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                                                        ZLinkDispatchErrorAction.DROP,
                                                        packet.packetName(),
                                                        channelName,
                                                        source.toString(),
                                                        replyFailure);
                                            }
                                        }),
                admission,
                ignored -> {
                    try {
                        payload.close();
                    } finally {
                        received.closeParts();
                    }
                });

        return true;
    }

    private void dispatchRequestHandler(
            String channelName,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            RoutingId source,
            long requestSeq,
            ZLinkChannelEnvelope.DispatchPacket packet,
            ChannelRouteRequestHandlerRegistration registration,
            String contentType) {
        boolean handedOff = false;
        try {
            CompletableFuture<Void> admission = new CompletableFuture<>();
            errors.replyShutdownOnAdmissionRejected(
                    admission,
                    router,
                    received,
                    ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                    packet.packetName(),
                    channelName,
                    source.toString(),
                    packet.header());
            registry.enqueueChannel(
                    registry.routeQueue(channelName),
                    () -> {
                        traceFlow(
                                ZLinkMessageFlowOutcome.ADMITTED,
                                ZLinkDispatchMessageKind.REQUEST,
                                packet.packetName(),
                                channelName,
                                requestSeq,
                                source);
                        return invoker.executeHandler(
                                        () ->
                                                invoker.invokeRouteRequestHandler(
                                                        channelName,
                                                        registration,
                                                        source,
                                                        ZLinkFrameworkMultipartView.buffer(
                                                                received.parts(),
                                                                packet.payloadIndex()),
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
                                                                                requestSeq,
                                                                                source)
                                                                : null))
                                .handle(
                                        (reply, error) -> {
                                            if (error != null) {
                                                errors.replyError(
                                                        router,
                                                        received,
                                                        ZLinkDispatchErrorSurface
                                                                .ROUTE_MESH_CHANNEL,
                                                        ZLinkDispatchMessageKind.REQUEST,
                                                        ZLinkChannelDispatchReporter.reasonFrom(
                                                                error),
                                                        packet.packetName(),
                                                        channelName,
                                                        source.toString(),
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
                                                            ZLinkDispatchErrorSurface
                                                                    .ROUTE_MESH_CHANNEL);
                                                    traceFlow(
                                                            ZLinkMessageFlowOutcome.REPLIED,
                                                            ZLinkDispatchMessageKind.REQUEST,
                                                            packet.packetName(),
                                                            channelName,
                                                            requestSeq,
                                                            source);
                                                } catch (RuntimeException replyFailure) {
                                                    errors.report(
                                                            ZLinkDispatchErrorSurface
                                                                    .ROUTE_MESH_CHANNEL,
                                                            ZLinkDispatchMessageKind.REQUEST,
                                                            ZLinkDispatchErrorReason
                                                                    .REPLY_PATH_MISSING,
                                                            ZLinkDispatchErrorAction.DROP,
                                                            packet.packetName(),
                                                            channelName,
                                                            source.toString(),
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

    private void dispatchSend(
            String channelName,
            RoutingId source,
            ZLinkChannelEnvelope.DispatchPacket packet,
            String contentType,
            ZLinkBackendReceived received) {
        boolean handedOff = false;
        try {
            ChannelRouteSendHandlerRegistration registration =
                    registry.routeSendHandler(channelName, packet.packetName());
            if (registration == null) {
                errors.report(
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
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
                    0L,
                    source);
            CompletableFuture<Void> admission = new CompletableFuture<>();
            registry.enqueueChannel(
                    registry.routeQueue(channelName),
                    () -> {
                        traceFlow(
                                ZLinkMessageFlowOutcome.ADMITTED,
                                ZLinkDispatchMessageKind.SEND,
                                packetName,
                                channelName,
                                0L,
                                source);
                        return invokeStarted(
                                        () ->
                                                invoker.executeHandler(
                                                        () ->
                                                                invoker.invokeRouteSendHandler(
                                                                        channelName,
                                                                        registration,
                                                                        source,
                                                                        packet.payload()
                                                                                .dataBuffer(),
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
                                                                                                0L,
                                                                                                source)
                                                                                : null)))
                                .whenComplete(
                                        (ignored, error) -> {
                                            if (error != null) {
                                                errors.report(
                                                        ZLinkDispatchErrorSurface
                                                                .ROUTE_MESH_CHANNEL,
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
                                                        0L,
                                                        source);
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

    private static <T> CompletionStage<T> invokeStarted(Supplier<CompletionStage<T>> invocation) {
        return invocation.get();
    }

    /** Spec 26 §4: requestSeq 0 means none; strings are built after the gate. */
    private void traceFlow(
            ZLinkMessageFlowOutcome outcome,
            ZLinkDispatchMessageKind kind,
            String packetName,
            String channelName,
            long requestSeq,
            RoutingId source) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(outcome);
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                            outcome,
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            kind,
                            packetName,
                            channelName,
                            null,
                            requestSeq == 0 ? null : String.valueOf(requestSeq),
                            source == null ? null : source.toString(),
                            null,
                            null,
                            null));
        }
    }

    private static boolean isProbeFrame(List<Message> parts) {
        return parts.isEmpty() || !ZLinkFrameworkMultipartView.buffer(parts, 0).hasRemaining();
    }
}
