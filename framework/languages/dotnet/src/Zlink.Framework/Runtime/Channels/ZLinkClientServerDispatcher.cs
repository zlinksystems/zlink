using Microsoft.Extensions.Logging;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkClientServerDispatcher(
    ZLinkChannelCommandDispatchPipeline commandPipeline,
    ZLinkChannelRequestDispatchPipeline requestPipeline,
    ZLinkCodecRegistryBuilder codecs,
    Func<bool> flowCaptureEnabled,
    ZLinkDispatchErrorReporter? dispatchErrors = null,
    ILogger? logger = null
)
{
    private const string UnknownPeerValue = "(unknown)";

    internal bool FlowCaptureEnabled => flowCaptureEnabled();

    public async ValueTask DispatchAsync(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        uint maximumMessageBytes,
        CancellationToken cancellationToken,
        (
            ZLinkEnvelopeHeader? Header,
            ZLinkEnvelopeProtocolException? Error,
            ZLinkMultipartPayloadView Payload
        )? decodedEnvelope = null,
        DateTimeOffset? receivedAt = null,
        ZLinkClientServerServerIdentity? identity = null,
        Func<RoutingId, string?>? resolvePeerAddress = null
    )
    {
        var envelope = decodedEnvelope ?? ReadHeader(received);
        ZLinkEnvelopeHeader header;
        try
        {
            if (envelope.Error is { } error)
                throw error;
            header = envelope.Header!;
            if (!StringComparer.Ordinal.Equals(header.ChannelName, channelName))
            {
                LogWrongChannel(channelName, header.ChannelName, received, resolvePeerAddress);
                throw new ZLinkEnvelopeProtocolException(
                    header,
                    $"ClientServer channel '{channelName}' received an envelope for "
                        + $"'{header.ChannelName}'."
                );
            }
        }
        catch (ZLinkEnvelopeProtocolException protocolError)
        {
            ReplyProtocolError(
                channelName,
                router,
                received,
                replyGate,
                protocolError.Header,
                protocolError.Message,
                maximumMessageBytes
            );
            return;
        }

        if (header.Kind == ZLinkMessageKind.Command && received.ReplyToken is not null)
        {
            ReplyProtocolError(
                channelName,
                router,
                received,
                replyGate,
                header,
                "ClientServer command envelope cannot carry a reply token.",
                maximumMessageBytes
            );
            return;
        }
        if (header.Kind == ZLinkMessageKind.Request && received.ReplyToken is null)
        {
            ReplyProtocolError(
                channelName,
                router,
                received,
                replyGate,
                header,
                "ClientServer request envelope requires a reply token.",
                maximumMessageBytes
            );
            return;
        }
        if (header.Kind is not (ZLinkMessageKind.Command or ZLinkMessageKind.Request))
        {
            ReplyProtocolError(
                channelName,
                router,
                received,
                replyGate,
                header,
                $"ClientServer server cannot accept '{header.Kind}' envelopes.",
                maximumMessageBytes
            );
            return;
        }

        var payload = envelope.Payload;

        // Spec 27 §5: the ClientServer handler context preserves the inbound
        // flow pair, so downstream calls reuse it and the reply encoder finds
        // it in the ambient context. Off suppresses installation entirely (§4).
        using var currentFlow = ZLinkFlowContext.Enter(
            header.FlowId,
            header.FlowOrigin,
            flowCaptureEnabled(),
            ZLinkFlowOrigin.Inbound
        );
        var metadata = header.Metadata is { Count: > 0 } values
            ? new ZLinkMessageMetadata(values)
            : ZLinkMessageMetadata.Empty;
        if (header.Kind is ZLinkMessageKind.Command or ZLinkMessageKind.Request && identity is not null)
        {
            if (!identity.TryBeginAcceptedWork())
            {
                RejectNotAccepting(
                    channelName,
                    router,
                    received,
                    replyGate,
                    header,
                    maximumMessageBytes,
                    identity.IsFenced
                );
                return;
            }
        }
        try
        {
            switch (header.Kind)
            {
                case ZLinkMessageKind.Command:
                    await commandPipeline
                        .DispatchAsync(
                            channelName,
                            payload,
                            header,
                            cancellationToken,
                            metadata,
                            receivedAt: receivedAt
                        )
                        .ConfigureAwait(false);
                    break;
                case ZLinkMessageKind.Request:
                    await requestPipeline
                        .DispatchAsync(
                            channelName,
                            payload,
                            header,
                            (Self: this, replyGate, router, received, header, maximumMessageBytes),
                            static (s, replyHeader, reply, replyType) =>
                            {
                                s.Self.Reply(
                                    s.replyGate,
                                    s.router,
                                    s.received,
                                    s.header,
                                    replyHeader,
                                    reply,
                                    replyType,
                                    s.maximumMessageBytes
                                );
                                return ValueTask.CompletedTask;
                            },
                            static (s, errorHeader) =>
                            {
                                s.Self.Reply(
                                    s.replyGate,
                                    s.router,
                                    s.received,
                                    s.header,
                                    errorHeader,
                                    null,
                                    null,
                                    s.maximumMessageBytes
                                );
                                return ValueTask.CompletedTask;
                            },
                            cancellationToken,
                            metadata,
                            receivedAt: receivedAt
                        )
                        .ConfigureAwait(false);
                    break;
                default:
                    ReplyProtocolError(
                        channelName,
                        router,
                        received,
                        replyGate,
                        header,
                        $"ClientServer server cannot accept '{header.Kind}' envelopes.",
                        maximumMessageBytes
                    );
                    break;
            }
        }
        finally
        {
            if (header.Kind is ZLinkMessageKind.Command or ZLinkMessageKind.Request)
                identity?.EndAcceptedWork();
        }
    }

    internal (
        ZLinkEnvelopeHeader? Header,
        ZLinkEnvelopeProtocolException? Error,
        ZLinkMultipartPayloadView Payload
    ) ReadHeader(Received received)
    {
        try
        {
            var payload = received.IsSinglePart
                ? ZLinkEnvelopeCodec.DecodeChannelRecord(received.FirstPart())
                : ZLinkEnvelopeCodec.DecodeChannelRecord(received.Parts);
            return (ZLinkEnvelopeCodec.DecodeHeader(payload, flowCaptureEnabled()), null, payload);
        }
        catch (ZLinkEnvelopeProtocolException error)
        {
            return (null, error, default);
        }
    }

    internal (
        ZLinkEnvelopeHeader? Header,
        ZLinkEnvelopeProtocolException? Error,
        ZLinkMultipartPayloadView Payload
    ) ReadHeader(IReadOnlyList<Message> parts)
    {
        try
        {
            var payload = ZLinkEnvelopeCodec.DecodeChannelRecord(parts);
            return (ZLinkEnvelopeCodec.DecodeHeader(payload, flowCaptureEnabled()), null, payload);
        }
        catch (ZLinkEnvelopeProtocolException error)
        {
            return (null, error, default);
        }
    }

    internal void TraceReceived(ZLinkEnvelopeHeader? header, string channelName) =>
        TraceFlowStep(
            header,
            channelName,
            ZLinkMessageFlowOutcome.Received,
            updateHeaderFlow: true
        );

    internal void TraceAdmitted(ZLinkEnvelopeHeader? header, string channelName) =>
        TraceFlowStep(
            header,
            channelName,
            ZLinkMessageFlowOutcome.Admitted,
            updateHeaderFlow: false
        );

    private void TraceFlowStep(
        ZLinkEnvelopeHeader? header,
        string channelName,
        ZLinkMessageFlowOutcome outcome,
        bool updateHeaderFlow
    )
    {
        if (
            header?.ChannelName != channelName
            || header.Kind is not (ZLinkMessageKind.Command or ZLinkMessageKind.Request)
        )
            return;

        using var flow = ZLinkFlowContext.Enter(
            header.FlowId,
            header.FlowOrigin,
            flowCaptureEnabled(),
            ZLinkFlowOrigin.Inbound
        );
        if (updateHeaderFlow && ZLinkFlowContext.Current is { } current)
        {
            header.FlowId = current.FlowId;
            header.FlowOrigin = current.Origin;
        }
        if (dispatchErrors is null)
            return;
        var scope = new ZLinkDispatchFlowScope(
            ZLinkDispatchErrorSurface.Channel,
            flowCaptureEnabled(),
            header.Kind == ZLinkMessageKind.Request
                ? ZLinkDispatchMessageKind.Request
                : ZLinkDispatchMessageKind.Send,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId
        );
        scope.Trace(dispatchErrors, outcome);
    }

    private void LogWrongChannel(
        string serverChannel,
        string messageChannel,
        Received received,
        Func<RoutingId, string?>? resolvePeerAddress
    )
    {
        if (logger is null)
            return;
        var senderRid = received.RoutingId is { Size: > 0 } rid
            ? rid.ToString()
            : UnknownPeerValue;
        var senderAddress = received.RoutingId is { Size: > 0 } peerRid
            && resolvePeerAddress?.Invoke(peerRid) is { Length: > 0 } address
            ? address
            : UnknownPeerValue;
        logger.LogError(
            "ClientServer channel mismatch: server_channel={server_channel} message_channel={message_channel} sender_rid={sender_rid} sender_address={sender_address}",
            serverChannel,
            messageChannel,
            senderRid,
            senderAddress
        );
    }

    private void ReplyProtocolError(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        ZLinkEnvelopeHeader request,
        string message,
        uint maximumMessageBytes
    )
    {
        var canReply =
            received.ReplyToken is not null && ZLinkEnvelopeCodec.CanCorrelateReply(request);
        //  Spec 26 §3.1 closed vocabulary: a malformed channel envelope records
        //  `zlink.dispatch_error(invalid_frame)` in addition to the protocol
        //  error reply the peer already receives.
        if (dispatchErrors is { Enabled: true })
        {
            // Keep whatever flow the invalid frame carried in readable form,
            // but never fabricate a fresh id for its failure record (spec 27 §7).
            var validFlow = ZLinkEnvelopeCodec.ValidFlow(request);
            using var flow = ZLinkFlowContext.Enter(
                validFlow.FlowId,
                validFlow.FlowOrigin,
                dispatchErrors.Flow.CaptureEnabled,
                ZLinkFlowOrigin.Inbound,
                createIfAbsent: false
            );
            dispatchErrors.Report(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.Channel,
                    received.ReplyToken is not null
                        ? ZLinkDispatchMessageKind.Request
                        : ZLinkDispatchMessageKind.Send,
                    ZLinkDispatchErrorReason.InvalidFrame,
                    canReply ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
                    request.MessageName,
                    channelName,
                    CorrelationId: request.CorrelationId
                )
            );
        }
        if (!canReply)
            return;
        Reply(
            replyGate,
            router,
            received,
            request,
            ZLinkChannelReplyWriter.CreateProtocolErrorHeader(channelName, request, message),
            null,
            null,
            maximumMessageBytes
        );
    }

    private void RejectNotAccepting(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        ZLinkEnvelopeHeader request,
        uint maximumMessageBytes,
        bool fenced
    )
    {
        var canReply =
            received.ReplyToken is not null && ZLinkEnvelopeCodec.CanCorrelateReply(request);
        if (request.Kind == ZLinkMessageKind.Request && canReply)
        {
            var reasonText = fenced
                ? $"ClientServer server '{channelName}' is fenced."
                : $"ClientServer server '{channelName}' is draining.";
            Reply(
                replyGate,
                router,
                received,
                request,
                ZLinkChannelReplyWriter.CreateErrorHeader(
                    channelName,
                    request,
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        reasonText,
                        ZLinkRetryAdvice.RetryAfterBackoff
                    )
                ),
                null,
                null,
                maximumMessageBytes
            );
            return;
        }

        if (dispatchErrors is { Enabled: true })
        {
            dispatchErrors.Report(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.Channel,
                    received.ReplyToken is not null
                        ? ZLinkDispatchMessageKind.Request
                        : ZLinkDispatchMessageKind.Send,
                    fenced
                        ? ZLinkDispatchErrorReason.StaleTarget
                        : ZLinkDispatchErrorReason.Shutdown,
                    ZLinkDispatchErrorAction.Drop,
                    request.MessageName,
                    channelName,
                    CorrelationId: request.CorrelationId
                )
            );
        }
    }

    internal void RejectMessageTooLarge(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        uint maximumMessageBytes
    )
    {
        try
        {
            var request = ZLinkEnvelopeCodec.DecodeHeader(
                ZLinkEnvelopeCodec.DecodeChannelRecord(received.Parts),
                flowCaptureEnabled()
            );
            if (
                request.Kind != ZLinkMessageKind.Request
                || !StringComparer.Ordinal.Equals(request.ChannelName, channelName)
            )
                return;
            Reply(
                replyGate,
                router,
                received,
                request,
                ZLinkChannelReplyWriter.CreateErrorHeader(
                    channelName,
                    request,
                    ZLinkClientServerMessageBound.CreateExceededException(maximumMessageBytes)
                ),
                null,
                null,
                maximumMessageBytes
            );
        }
        catch (ZLinkEnvelopeProtocolException) { }
    }

    private void Reply(
        ZLinkChannelReplyGate replyGate,
        IRouterSocket router,
        Received received,
        ZLinkEnvelopeHeader requestHeader,
        ZLinkEnvelopeHeader replyHeader,
        object? body,
        Type? bodyType,
        uint maximumMessageBytes
    )
    {
        replyGate.TryInvoke(
            static state =>
            {
                var (
                    received,
                    requestHeader,
                    replyHeader,
                    body,
                    bodyType,
                    maximumMessageBytes,
                    codecs
                ) = state;
                if (received.ReplyToken is null)
                    return;

                var reply = ZLinkEnvelopeCodec.EncodeChannelRecord(
                    replyHeader,
                    body,
                    bodyType,
                    codecs
                );
                if (!ZLinkClientServerMessageBound.Fits(reply, maximumMessageBytes))
                {
                    ZLinkMessageParts.DisposeAll(reply);
                    reply = ZLinkEnvelopeCodec.EncodeChannelRecord(
                        ZLinkChannelReplyWriter.CreateErrorHeader(
                            requestHeader.ChannelName,
                            requestHeader,
                            ZLinkClientServerMessageBound.CreateExceededException(
                                maximumMessageBytes
                            )
                        ),
                        null,
                        null,
                        codecs
                    );
                    if (!ZLinkClientServerMessageBound.Fits(reply, maximumMessageBytes))
                    {
                        ZLinkMessageParts.DisposeAll(reply);
                        return;
                    }
                }
                try
                {
                    received.Reply().Messages(reply).Submit();
                }
                finally
                {
                    ZLinkMessageParts.DisposeAll(reply);
                }
            },
            (received, requestHeader, replyHeader, body, bodyType, maximumMessageBytes, codecs)
        );
    }
}
