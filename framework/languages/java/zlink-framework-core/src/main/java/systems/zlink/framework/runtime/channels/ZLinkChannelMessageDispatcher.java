package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

final class ZLinkChannelMessageDispatcher {
    private final ZLinkChannelDispatchRegistry registry;
    private final ZLinkChannelHandlerInvoker invoker;
    private final ZLinkChannelDispatchReporter errors;
    private final ZLinkMessageFlowTracer flow;
    private final Function<String, ZLinkClientServerServerState> serverStates;
    private final ZLinkRuntimeEventDispatcher runtimeEvents;

    ZLinkChannelMessageDispatcher(
            ZLinkChannelDispatchRegistry registry,
            ZLinkChannelHandlerInvoker invoker,
            ZLinkChannelDispatchReporter errors,
            ZLinkMessageFlowTracer flow) {
        this(registry, invoker, errors, flow, ignored -> null, null);
    }

    ZLinkChannelMessageDispatcher(
            ZLinkChannelDispatchRegistry registry,
            ZLinkChannelHandlerInvoker invoker,
            ZLinkChannelDispatchReporter errors,
            ZLinkMessageFlowTracer flow,
            Function<String, ZLinkClientServerServerState> serverStates) {
        this(registry, invoker, errors, flow, serverStates, null);
    }

    ZLinkChannelMessageDispatcher(
            ZLinkChannelDispatchRegistry registry,
            ZLinkChannelHandlerInvoker invoker,
            ZLinkChannelDispatchReporter errors,
            ZLinkMessageFlowTracer flow,
            Function<String, ZLinkClientServerServerState> serverStates,
            ZLinkRuntimeEventDispatcher runtimeEvents) {
        this.registry = registry;
        this.invoker = invoker;
        this.errors = errors;
        this.flow = flow;
        this.serverStates = serverStates == null ? ignored -> null : serverStates;
        this.runtimeEvents =
                runtimeEvents == null ? new ZLinkRuntimeEventDispatcher() : runtimeEvents;
    }

    private static final CompletableFuture<Void> COMPLETED =
            CompletableFuture.completedFuture(null);

    /**
     * Enqueues a raw ClientServer record onto the channel worker without decoding its header or
     * looking up handlers on the receive thread. Returns {@code true} when ownership of {@code
     * received} and {@code permit} transferred to the queued record; returns {@code false} when
     * rejected/closed (in which case {@code received} is already closed and the caller abandons
     * {@code permit}).
     */
    ZLinkApplicationExecutionScheduler.ChannelRecord stageClientServerRaw(
            String channelName, Received received, ZLinkApplicationJobQueue.Permit permit) {
        ZLinkApplicationExecutionScheduler.Owner owner = registry.clientServerQueue(channelName);
        ZLinkClientServerServerState serverState = serverStates.apply(channelName);
        if (owner != null) {
            var record =
                    registry.stageClientServer(
                            serverState,
                            received,
                            permit,
                            r -> executeClientServerRaw(channelName, r),
                            (r, current, failure) ->
                                    handleClientServerFailure(channelName, r, current, failure));
            if (record != null) {
                return record;
            }
        }
        try (received) {
            replyClientServerShutdownIfReplyable(channelName, received, permit);
        }
        return null;
    }

    int flushClientServerBatch(
            String channelName,
            java.util.List<ZLinkApplicationExecutionScheduler.ChannelRecord> batch) {
        return registry.flushClientServerBatch(
                registry.clientServerQueue(channelName),
                batch,
                record -> rejectStagedClientServer(channelName, record));
    }

    private void rejectStagedClientServer(
            String channelName, ZLinkApplicationExecutionScheduler.ChannelRecord record) {
        try {
            record.releasePermit();
            Received current = record.received();
            if (current != null) {
                replyClientServerShutdownIfReplyable(channelName, current, null);
            }
        } finally {
            record.finish(null);
        }
    }

    boolean dispatchClientServerRaw(
            String channelName, Received received, ZLinkApplicationJobQueue.Permit permit) {
        ZLinkApplicationExecutionScheduler.Owner owner = registry.clientServerQueue(channelName);
        ZLinkClientServerServerState serverState = serverStates.apply(channelName);
        if (owner != null
                && registry.enqueueClientServer(
                        owner,
                        serverState,
                        received,
                        permit,
                        record -> executeClientServerRaw(channelName, record),
                        (record, current, failure) ->
                                handleClientServerFailure(channelName, record, current, failure))) {
            return true;
        }
        // Only on drain/fencing or shutdown rejection: decode header to send REJECTED/SHUTTING_DOWN
        // if reply-route remains.
        try (received) {
            replyClientServerShutdownIfReplyable(channelName, received, permit);
        }
        return false;
    }

    private void replyClientServerShutdownIfReplyable(
            String channelName, Received received, ZLinkApplicationJobQueue.Permit permit) {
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
        ZLinkClientServerServerState serverState = serverStates.apply(channelName);
        boolean drainingReject =
                !registry.isClosing() && serverState != null && !serverState.isAcceptingWork();
        if (isRequest && received.getRoutingId().isPresent() && replyHeader != null) {
            if (permit != null) permit.close();
            errors.replyError(
                    replyOrigin(serverState, received),
                    received,
                    ZLinkDispatchErrorSurface.CHANNEL,
                    ZLinkDispatchMessageKind.REQUEST,
                    drainingReject
                            ? ZLinkDispatchErrorReason.ACTIVATION_REJECTED
                            : ZLinkDispatchErrorReason.SHUTDOWN,
                    packetName,
                    channelName,
                    received.getRoutingId().orElseThrow().toString(),
                    replyHeader,
                    new ZLinkFrameworkException(
                            drainingReject
                                    ? ZLinkFrameworkErrorKind.REJECTED
                                    : ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            drainingReject
                                    ? (serverState.isFencedView()
                                            ? "client/server host is fenced"
                                            : "client/server host is draining")
                                    : "channel runtime is closing",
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
        } else if (drainingReject) {
            errors.report(
                    ZLinkDispatchErrorSurface.CHANNEL,
                    isRequest ? ZLinkDispatchMessageKind.REQUEST : ZLinkDispatchMessageKind.SEND,
                    ZLinkDispatchErrorReason.ACTIVATION_REJECTED,
                    ZLinkDispatchErrorAction.DROP,
                    packetName,
                    channelName,
                    received.getRoutingId().map(RoutingId::toString).orElse(null),
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.REJECTED, "client/server host is draining"));
        }
    }

    private void handleClientServerFailure(
            String channelName,
            ZLinkApplicationExecutionScheduler.ChannelRecord record,
            Received received,
            Throwable failure) {
        boolean isRequest = received != null && received.replyToken().isPresent();
        String sourceRid =
                received == null
                        ? null
                        : received.getRoutingId().map(RoutingId::toString).orElse(null);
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
                        record,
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

    CompletionStage<Void> executeClientServerRaw(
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
                        record,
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
                        ZLinkDispatchErrorSurface.CHANNEL,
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
            ZLinkClientServerServerState serverState = serverStates.apply(channelName);
            RoutingId senderRidObj = received.getRoutingId().orElseThrow();
            String messageChannel = packet.header().channelName();
            if (!channelName.equals(messageChannel)) {
                String sourceRid = senderRidObj.toString();
                String senderAddress =
                        serverState == null
                                ? ZLinkClientServerServerState.UNKNOWN_ADDRESS
                                : serverState.senderAddress(senderRidObj);
                runtimeEvents.publishClientServerWrongChannel(
                        channelName, messageChannel, sourceRid, senderAddress);
                ZLinkFrameworkException protocolError =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                "message channel '"
                                        + messageChannel
                                        + "' does not match server channel '"
                                        + channelName
                                        + "'");
                if (isRequest && packet.header().canCorrelateReply() && record.tryBeginReply()) {
                    errors.replyError(
                            record,
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            packet.packetName(),
                            channelName,
                            sourceRid,
                            packet.header(),
                            protocolError);
                } else {
                    errors.report(
                            ZLinkDispatchErrorSurface.CHANNEL,
                            isRequest
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            ZLinkDispatchErrorAction.DROP,
                            packet.packetName(),
                            channelName,
                            sourceRid,
                            protocolError);
                }
                return COMPLETED;
            }
            int headerKind = packet.header().kind();
            boolean validKind =
                    isRequest
                            ? headerKind == ZLinkChannelEnvelope.KIND_REQUEST
                            : headerKind == ZLinkChannelEnvelope.KIND_COMMAND;
            if (!validKind) {
                String sourceRid = senderRidObj.toString();
                ZLinkFrameworkException protocolError =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                "invalid ClientServer header kind "
                                        + headerKind
                                        + " for "
                                        + (isRequest ? "request" : "send"));
                if (isRequest && packet.header().canCorrelateReply() && record.tryBeginReply()) {
                    errors.replyError(
                            record,
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            packet.packetName(),
                            channelName,
                            sourceRid,
                            packet.header(),
                            protocolError);
                } else {
                    errors.report(
                            ZLinkDispatchErrorSurface.CHANNEL,
                            isRequest
                                    ? ZLinkDispatchMessageKind.REQUEST
                                    : ZLinkDispatchMessageKind.SEND,
                            ZLinkDispatchErrorReason.INVALID_FRAME,
                            ZLinkDispatchErrorAction.DROP,
                            packet.packetName(),
                            channelName,
                            sourceRid,
                            protocolError);
                }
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
                CompletionStage<Void> stage;
                try {
                    stage =
                            invoker.finishExecuteHandler(
                                    invoker.invokeSendHandler(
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
                                                                    ZLinkDispatchMessageKind.SEND,
                                                                    packetName,
                                                                    channelName,
                                                                    null,
                                                                    0L)
                                                    : null));
                } catch (RuntimeException error) {
                    stage = CompletableFuture.failedFuture(error);
                }
                if (ZLinkChannelHandlerInvoker.isSucceededExactFuture(stage)) {
                    try {
                        finishClientServerSend(packetName, channelName, null);
                        return COMPLETED;
                    } catch (Throwable failure) {
                        return CompletableFuture.failedFuture(failure);
                    }
                }
                return stage.handle(
                        (ignored, error) -> {
                            finishClientServerSend(packetName, channelName, error);
                            return null;
                        });
            }
            ChannelRequestHandlerRegistration registration =
                    registry.requestHandler(channelName, packetName);
            if (registration == null) {
                if (record.tryBeginReply()) {
                    errors.replyError(
                            record,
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
            CompletionStage<
                            systems.zlink.framework.runtime.internal.service
                                    .ZLinkFrameworkMultipartView>
                    stage;
            try {
                stage =
                        invoker.finishExecuteHandler(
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
                                                                ZLinkMessageFlowOutcome.DISPATCHED,
                                                                ZLinkDispatchMessageKind.REQUEST,
                                                                packetName,
                                                                channelName,
                                                                null,
                                                                0L)
                                                : null));
            } catch (RuntimeException error) {
                stage = CompletableFuture.failedFuture(error);
            }
            if (ZLinkChannelHandlerInvoker.isSucceededExactFuture(stage)) {
                try {
                    finishClientServerRequest(
                            record,
                            received,
                            packet,
                            registration,
                            senderRidObj,
                            packetName,
                            channelName,
                            stage.toCompletableFuture().resultNow(),
                            null);
                    return COMPLETED;
                } catch (Throwable failure) {
                    return CompletableFuture.failedFuture(failure);
                }
            }
            return stage.handle(
                    (reply, error) -> {
                        finishClientServerRequest(
                                record,
                                received,
                                packet,
                                registration,
                                senderRidObj,
                                packetName,
                                channelName,
                                reply,
                                error);
                        return null;
                    });
        } finally {
            flowScope.close();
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
                        () -> {
                            CompletionStage<Void> publishStage;
                            try {
                                publishStage =
                                        invoker.finishExecuteHandler(
                                                invoker.invokePublishHandler(
                                                        channelName,
                                                        registration,
                                                        topic,
                                                        payload.dataBuffer(),
                                                        contentType));
                            } catch (RuntimeException error) {
                                publishStage = CompletableFuture.failedFuture(error);
                            }
                            return publishStage
                                    .whenComplete(
                                            (ignored, error) -> {
                                                if (error != null) {
                                                    errors.report(
                                                            ZLinkDispatchErrorSurface
                                                                    .CLASSIC_FANOUT,
                                                            ZLinkDispatchMessageKind.PUBLISH,
                                                            ZLinkChannelDispatchReporter.reasonFrom(
                                                                    error),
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
                                            });
                        },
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

    private static boolean isMessageTooLarge(Throwable failure) {
        Throwable current = failure;
        while (current != null) {
            if (current instanceof ZlinkSubmitException submit && submit.isMessageTooLarge()) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private void finishClientServerSend(String packetName, String channelName, Throwable error) {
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
    }

    private void finishClientServerRequest(
            ZLinkApplicationExecutionScheduler.ChannelRecord record,
            Received received,
            ZLinkChannelEnvelope.ChannelRecord packet,
            ChannelRequestHandlerRegistration registration,
            RoutingId senderRidObj,
            String packetName,
            String channelName,
            systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView reply,
            Throwable error) {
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
            return;
        }
        if (error != null) {
            errors.replyError(
                    record,
                    received,
                    ZLinkDispatchErrorSurface.CHANNEL,
                    ZLinkDispatchMessageKind.REQUEST,
                    ZLinkChannelDispatchReporter.reasonFrom(error),
                    packetName,
                    channelName,
                    null,
                    packet.header(),
                    error);
            return;
        }
        boolean encoded = false;
        try {
            Message message =
                    errors.encodeRegisteredReply(
                            packet.header(),
                            reply,
                            registration.channelEnvelopeNames(),
                            registration.envelopeNames(),
                            ZLinkDispatchErrorSurface.CHANNEL);
            encoded = true;
            if (errors.replyRawMessageAndClose(record, received, message, packet.header(), null)) {
                traceReplied(channelName, packetName);
            }
        } catch (RuntimeException | Error replyFailure) {
            String sourceRid = senderRidObj.toString();
            // The connection holds the reply token until Core takes an answer.
            if ((!encoded || isMessageTooLarge(replyFailure))
                    && packet.header().canCorrelateReply()) {
                try {
                    errors.replyError(
                            record,
                            received,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            ZLinkDispatchErrorReason.PAYLOAD_ENCODE_FAILED,
                            packetName,
                            channelName,
                            sourceRid,
                            packet.header(),
                            isMessageTooLarge(replyFailure)
                                    ? new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.REJECTED,
                                            "server reply exceeded maximum message size",
                                            replyFailure)
                                    : replyFailure);
                    return;
                } catch (RuntimeException | Error errorReplyFailure) {
                    replyFailure.addSuppressed(errorReplyFailure);
                }
            }
            errors.report(
                    ZLinkDispatchErrorSurface.CHANNEL,
                    ZLinkDispatchMessageKind.REQUEST,
                    ZLinkDispatchErrorReason.REPLY_PATH_MISSING,
                    ZLinkDispatchErrorAction.DROP,
                    packetName,
                    channelName,
                    sourceRid,
                    replyFailure);
        }
    }

    private static ZLinkClientServerReplyQueue.Origin replyOrigin(
            ZLinkClientServerServerState serverState, Received received) {
        ZLinkClientServerReplyQueue replies = serverState == null ? null : serverState.replies();
        return replies == null ? null : replies.origin(received);
    }

    /** Records how the replies of one Server channel that Core did not take at once ended. */
    ZLinkClientServerReplyQueue.Outcomes replyOutcomes(String channelName) {
        return new ZLinkClientServerReplyQueue.Outcomes() {
            @Override
            public void sent(ZLinkClientServerReplyQueue.WaitingReply reply) {
                if (reply.replaced()) {
                    return;
                }
                if (reply.failure == null) {
                    try (var flowScope = enterFlow(reply)) {
                        traceReplied(channelName, reply.request.messageName());
                    }
                } else {
                    failed(
                            reply,
                            reply.failure.reason(),
                            ZLinkDispatchErrorAction.REPLY_ERROR,
                            null);
                }
            }

            @Override
            public void failed(
                    ZLinkClientServerReplyQueue.WaitingReply reply,
                    ZLinkDispatchErrorReason reason,
                    ZLinkDispatchErrorAction action,
                    Throwable cause) {
                try (var flowScope = enterFlow(reply)) {
                    errors.report(
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            reason,
                            action,
                            reply.request.messageName(),
                            channelName,
                            reply.client.toString(),
                            cause == null && reply.failure != null ? reply.failure.cause() : cause);
                }
            }

            private ZLinkFlowContext.Scope enterFlow(
                    ZLinkClientServerReplyQueue.WaitingReply reply) {
                return reply.flow == null
                        ? ZLinkFlowContext.suppress()
                        : ZLinkFlowContext.enter(reply.flow);
            }
        };
    }

    private void traceReplied(String channelName, String packetName) {
        traceFlow(
                ZLinkMessageFlowOutcome.REPLIED,
                ZLinkDispatchMessageKind.REQUEST,
                packetName,
                channelName,
                null,
                0L);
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
