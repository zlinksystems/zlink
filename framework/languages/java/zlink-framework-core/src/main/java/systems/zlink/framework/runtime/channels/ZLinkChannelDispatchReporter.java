package systems.zlink.framework.runtime.channels;

import static systems.zlink.framework.runtime.channels.ZLinkChannelCallRuntime.SOCKET_SUBMISSIONS;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.Consumer;

final class ZLinkChannelDispatchReporter {
    private final ZLinkDispatchErrorReporter reporter;
    private final ZLinkCodecRegistration codecs;
    private final ZLinkMeshDrainCoordinator socketSubmissions;

    ZLinkChannelDispatchReporter(
            ZLinkDispatchErrorReporter reporter, ZLinkCodecRegistration codecs) {
        this(reporter, codecs, new ZLinkMeshDrainCoordinator(List.of(SOCKET_SUBMISSIONS)));
    }

    ZLinkChannelDispatchReporter(
            ZLinkDispatchErrorReporter reporter,
            ZLinkCodecRegistration codecs,
            ZLinkMeshDrainCoordinator socketSubmissions) {
        this.reporter = reporter;
        this.codecs = codecs;
        this.socketSubmissions = socketSubmissions;
    }

    private void beginReply() {
        if (!socketSubmissions.tryAcquire(SOCKET_SUBMISSIONS)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.SHUTTING_DOWN, "channel runtime is closed");
        }
    }

    private void endReply() {
        socketSubmissions.release(SOCKET_SUBMISSIONS);
    }

    void replyRegisteredPayloadAndClose(
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            ZLinkChannelEnvelope.Header header,
            ZLinkFrameworkMultipartView reply,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkDispatchErrorSurface surface) {
        replyPartsAndClose(
                router,
                received,
                encodeReply(surface, replyParts(header, reply, channelNames, names, codecs)));
    }

    /** Encodes the reply of a ClientServer handler and closes its payload. */
    Message encodeRegisteredReply(
            ZLinkChannelEnvelope.Header header,
            ZLinkFrameworkMultipartView reply,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkDispatchErrorSurface surface) {
        if (surface == ZLinkDispatchErrorSurface.CHANNEL && header != null) {
            try {
                return ZLinkChannelEnvelope.encodeChannelRecord(
                        ZLinkChannelEnvelope.reply(header),
                        reply,
                        channelNames,
                        names,
                        codecs == null
                                ? null
                                : codecs.envelopeContentNamesFor(header.contentType()));
            } catch (RuntimeException | Error failure) {
                reply.close();
                throw failure;
            }
        }
        return encodeReplyMessage(surface, replyParts(header, reply, channelNames, names, codecs));
    }

    static void onAdmissionRejected(
            CompletableFuture<Void> admission, Runnable release, Consumer<Throwable> rejected) {
        admission.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        release.run();
                        if (rejected != null) rejected.accept(failure);
                    }
                });
    }

    void replyShutdownOnAdmissionRejected(
            CompletableFuture<Void> admission,
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            ZLinkDispatchErrorSurface surface,
            String packetName,
            String channelName,
            String sourceRid,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader) {
        admission.whenComplete(
                (ignored, failure) -> {
                    if (failure != null)
                        replyError(
                                router,
                                received,
                                surface,
                                ZLinkDispatchMessageKind.REQUEST,
                                ZLinkDispatchErrorReason.SHUTDOWN,
                                packetName,
                                channelName,
                                sourceRid,
                                requestHeader,
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                        "channel runtime is closing",
                                        failure));
                });
    }

    void replyError(
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            Throwable error) {
        replyError(
                router,
                received,
                surface,
                kind,
                reason,
                packetName,
                channelName,
                sourceRid,
                null,
                error);
    }

    void replyError(
            ZLinkBackendRouterSocket router,
            ZLinkBackendReceived received,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader,
            Throwable error) {
        if (received.hasDirectReplyPath()) {
            replyError(
                    received,
                    surface,
                    kind,
                    reason,
                    packetName,
                    channelName,
                    sourceRid,
                    requestHeader,
                    error);
            return;
        }
        replyError(
                router,
                received.routingId().orElseThrow(),
                received.requestSeq().orElseThrow(),
                surface,
                kind,
                reason,
                packetName,
                channelName,
                sourceRid,
                requestHeader,
                error);
    }

    void replyError(
            ZLinkBackendReceived received,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            Throwable error) {
        replyError(
                received, surface, kind, reason, packetName, channelName, sourceRid, null, error);
    }

    void replyError(
            ZLinkBackendReceived received,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader,
            Throwable error) {
        Throwable cause = unwrap(error);
        List<Message> reply =
                encodeReply(
                        surface,
                        ZLinkFrameworkErrorReply.create(
                                requestHeader,
                                frameworkErrorKind(error),
                                errorText(reason, packetName, cause),
                                java.util.Map.of()));
        replyRawAndClose(received, reply);
        report(
                surface,
                kind,
                reason,
                ZLinkDispatchErrorAction.REPLY_ERROR,
                packetName,
                channelName,
                sourceRid,
                cause);
    }

    void replyError(
            ZLinkClientServerReplyQueue.Origin origin,
            Received received,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader,
            Throwable error) {
        Throwable cause = unwrap(error);
        Message reply =
                encodeReplyMessage(
                        surface,
                        ZLinkFrameworkErrorReply.create(
                                requestHeader,
                                frameworkErrorKind(error),
                                errorText(reason, packetName, cause),
                                java.util.Map.of()));
        if (replyRawMessageAndClose(
                origin,
                received,
                reply,
                requestHeader,
                new ZLinkClientServerReplyQueue.Failure(reason, cause))) {
            report(
                    surface,
                    kind,
                    reason,
                    ZLinkDispatchErrorAction.REPLY_ERROR,
                    packetName,
                    channelName,
                    sourceRid,
                    cause);
        }
    }

    void replyError(
            ZLinkBackendRouterSocket router,
            RoutingId routingId,
            long requestSeq,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            Throwable error) {
        replyError(
                router,
                routingId,
                requestSeq,
                surface,
                kind,
                reason,
                packetName,
                channelName,
                sourceRid,
                null,
                error);
    }

    void replyError(
            ZLinkBackendRouterSocket router,
            RoutingId routingId,
            long requestSeq,
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            String packetName,
            String channelName,
            String sourceRid,
            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.Header requestHeader,
            Throwable error) {
        Throwable cause = unwrap(error);
        List<Message> reply =
                encodeReply(
                        surface,
                        ZLinkFrameworkErrorReply.create(
                                requestHeader,
                                frameworkErrorKind(error),
                                errorText(reason, packetName, cause),
                                java.util.Map.of()));
        replyRawAndClose(router, routingId, requestSeq, reply);
        report(
                surface,
                kind,
                reason,
                ZLinkDispatchErrorAction.REPLY_ERROR,
                packetName,
                channelName,
                sourceRid,
                cause);
    }

    void report(
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            ZLinkDispatchErrorAction action,
            String packetName,
            String channelName,
            String sourceRid,
            Throwable error) {
        report(surface, kind, reason, action, packetName, channelName, null, sourceRid, error);
    }

    void report(
            ZLinkDispatchErrorSurface surface,
            ZLinkDispatchMessageKind kind,
            ZLinkDispatchErrorReason reason,
            ZLinkDispatchErrorAction action,
            String packetName,
            String channelName,
            String topic,
            String sourceRid,
            Throwable error) {
        reporter.report(
                surface,
                kind,
                reason,
                action,
                packetName == null || packetName.isBlank() ? null : packetName,
                channelName,
                topic,
                null,
                null,
                sourceRid,
                null,
                error);
    }

    static ZLinkDispatchErrorReason reasonFrom(Throwable error) {
        Throwable cause = unwrap(error);
        return cause instanceof PayloadDecodeDispatchException
                        || cause instanceof FrameworkPayloadDecodeException
                ? ZLinkDispatchErrorReason.PAYLOAD_DECODE_FAILED
                : systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter.reasonFrom(
                        frameworkErrorKind(error));
    }

    static ZLinkFrameworkErrorKind frameworkErrorKind(Throwable error) {
        Throwable cause = unwrap(error);
        if (cause instanceof ZLinkFrameworkException frameworkError) {
            return frameworkError.kind();
        }
        if (cause instanceof PayloadDecodeDispatchException decode) {
            //  Spec 32-framework-error-model:40 — an unprocessable payload is a
            //  ProtocolError even when it arrives without a nested framework kind.
            return decode.getCause() instanceof ZLinkFrameworkException frameworkError
                    ? frameworkError.kind()
                    : ZLinkFrameworkErrorKind.PROTOCOL_ERROR;
        }
        return ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
    }

    void replyAndClose(
            ZLinkBackendRouterSocket router, ZLinkBackendReceived received, Message reply) {
        replyPartsAndClose(router, received, List.of(reply));
    }

    private static List<Message> encodeReply(
            ZLinkDispatchErrorSurface surface, List<Message> logicalParts) {
        return surface == ZLinkDispatchErrorSurface.CHANNEL
                ? ZLinkRecordCodec.channelMessage(logicalParts)
                : logicalParts;
    }

    // Used by replyError(...) and headerless CHANNEL replies (header == null).
    private static Message encodeReplyMessage(
            ZLinkDispatchErrorSurface surface, List<Message> logicalParts) {
        if (surface == ZLinkDispatchErrorSurface.CHANNEL) {
            return ZLinkRecordCodec.channelRecordMessage(logicalParts);
        }
        return logicalParts.getFirst();
    }

    /**
     * Returns whether Core took the reply now. Otherwise the reply queue of the Server socket
     * records its outcome. {@code failure} is null for the reply of a handler.
     */
    boolean replyRawMessageAndClose(
            ZLinkClientServerReplyQueue.Origin origin,
            Received received,
            Message reply,
            ZLinkChannelEnvelope.Header request,
            ZLinkClientServerReplyQueue.Failure failure) {
        var connection = origin == null ? null : origin.connection();
        if (connection != null) {
            return queueReplyAndClose(
                    connection, origin.arrival(), received, reply, request, failure);
        }
        try {
            beginReply();
            try {
                received.reply().message(reply).submit();
                return true;
            } finally {
                endReply();
            }
        } finally {
            reply.close();
        }
    }

    private boolean queueReplyAndClose(
            ZLinkClientServerReplyQueue.Connection connection,
            ZLinkClientServerReplyQueue.Arrival arrival,
            Received received,
            Message reply,
            ZLinkChannelEnvelope.Header request,
            ZLinkClientServerReplyQueue.Failure failure) {
        // The close stops the reply queues before it refuses submissions, so a reply that is
        // refused here is dropped by its queue and does not reach the socket.
        boolean mayReachSocket = socketSubmissions.tryAcquire(SOCKET_SUBMISSIONS);
        boolean queued = false;
        try {
            boolean sent = connection.submit(arrival, received, reply, request, failure);
            queued = true;
            return sent;
        } finally {
            if (mayReachSocket) {
                endReply();
            }
            if (!queued) {
                reply.close();
            }
        }
    }

    private void replyPartsAndClose(
            ZLinkBackendRouterSocket router, ZLinkBackendReceived received, List<Message> parts) {
        try {
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                    .beforeFirstApplicationInstruction();
            beginReply();
            try {
                if (received.hasDirectReplyPath()) received.reply(parts);
                else
                    router.reply(
                            received.routingId().orElseThrow(),
                            received.requestSeq().orElseThrow(),
                            parts);
            } finally {
                endReply();
            }
        } finally {
            ZLinkFrameworkMultipartView.closeAll(parts);
        }
    }

    static List<Message> replyParts(
            ZLinkChannelEnvelope.Header requestHeader,
            ZLinkFrameworkMultipartView reply,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkCodecRegistration codecs) {
        if (requestHeader == null) return reply;
        try {
            return ZLinkChannelEnvelope.encode(
                    ZLinkChannelEnvelope.reply(requestHeader),
                    reply,
                    channelNames,
                    names,
                    codecs == null
                            ? null
                            : codecs.envelopeContentNamesFor(requestHeader.contentType()));
        } catch (RuntimeException | Error failure) {
            reply.close();
            throw failure;
        }
    }

    private void replyRawAndClose(ZLinkBackendReceived received, List<Message> reply) {
        try {
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                    .beforeFirstApplicationInstruction();
            beginReply();
            try {
                received.reply(reply);
            } finally {
                endReply();
            }
        } finally {
            reply.forEach(Message::close);
        }
    }

    private void replyRawAndClose(
            ZLinkBackendRouterSocket router,
            RoutingId routingId,
            long requestSeq,
            List<Message> reply) {
        try {
            systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext
                    .beforeFirstApplicationInstruction();
            beginReply();
            try {
                router.reply(routingId, requestSeq, reply);
            } finally {
                endReply();
            }
        } finally {
            reply.forEach(Message::close);
        }
    }

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null
                ? error.getCause()
                : error;
    }

    private static String errorText(
            ZLinkDispatchErrorReason reason, String packetName, Throwable error) {
        if (error != null) {
            return ZLinkFrameworkErrorReply.remoteErrorMessage(error);
        }
        return reason + " for packet '" + packetName + "'";
    }
}
