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
    private static readonly EventId WrongChannelEventId = new(
        28002,
        "zlink.runtime.client_server.wrong_channel"
    );

    internal bool FlowCaptureEnabled => flowCaptureEnabled();

    public ValueTask DispatchAsync(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        CancellationToken cancellationToken,
        (
            ZLinkEnvelopeHeader? Header,
            ZLinkEnvelopeProtocolException? Error,
            ZLinkMultipartPayloadView Payload
        )? decodedEnvelope = null,
        DateTimeOffset? receivedAt = null,
        ZLinkClientServerServerIdentity? identity = null,
        Func<RoutingId, string?>? resolvePeerAddress = null,
        bool? acceptedAtReceive = null
    )
    {
        var serverRidHex = identity?.ServerRidHex;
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
                serverRidHex
            );
            return ValueTask.CompletedTask;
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
                serverRidHex
            );
            return ValueTask.CompletedTask;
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
                serverRidHex
            );
            return ValueTask.CompletedTask;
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
                serverRidHex
            );
            return ValueTask.CompletedTask;
        }

        var payload = envelope.Payload;

        // Spec 27 §5: the ClientServer handler context preserves the inbound
        // flow pair, so downstream calls reuse it and the reply encoder finds
        // it in the ambient context. Off suppresses installation entirely (§4).
        var currentFlow = ZLinkFlowContext.Enter(
            header.FlowId,
            header.FlowOrigin,
            flowCaptureEnabled(),
            ZLinkFlowOrigin.Inbound
        );
        var metadata = header.Metadata is { Count: > 0 } values
            ? new ZLinkMessageMetadata(values)
            : ZLinkMessageMetadata.Empty;
        var releaseAcceptedWorkHere = false;
        if (acceptedAtReceive is false)
        {
            try
            {
                RejectNotAccepting(
                    channelName,
                    router,
                    received,
                    replyGate,
                    header,
                    identity?.IsFenced ?? false,
                    serverRidHex
                );
                return ValueTask.CompletedTask;
            }
            catch (Exception error)
            {
                return ValueTask.FromException(error);
            }
            finally
            {
                currentFlow.Dispose();
            }
        }
        if (acceptedAtReceive is null && identity is not null)
        {
            if (!identity.TryBeginAcceptedWork())
            {
                try
                {
                    RejectNotAccepting(
                        channelName,
                        router,
                        received,
                        replyGate,
                        header,
                        identity.IsFenced,
                        serverRidHex
                    );
                    return ValueTask.CompletedTask;
                }
                catch (Exception error)
                {
                    return ValueTask.FromException(error);
                }
                finally
                {
                    currentFlow.Dispose();
                }
            }
            releaseAcceptedWorkHere = true;
        }
        ValueTask pending;
        try
        {
            pending = header.Kind switch
            {
                ZLinkMessageKind.Command => commandPipeline.DispatchAsync(
                    channelName,
                    payload,
                    header,
                    cancellationToken,
                    metadata,
                    receivedAt: receivedAt,
                    serverRid: serverRidHex
                ),
                ZLinkMessageKind.Request => requestPipeline.DispatchAsync(
                    channelName,
                    payload,
                    header,
                    (Self: this, replyGate, router, received, header),
                    static (s, replyHeader, reply, replyType) =>
                    {
                        s.Self.Reply(
                            s.replyGate,
                            s.router,
                            s.received,
                            s.header,
                            replyHeader,
                            reply,
                            replyType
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
                            null
                        );
                        return ValueTask.CompletedTask;
                    },
                    cancellationToken,
                    metadata,
                    receivedAt: receivedAt,
                    serverRid: serverRidHex
                ),
                _ => ValueTask.CompletedTask,
            };
        }
        catch (Exception error)
        {
            try
            {
                if (releaseAcceptedWorkHere)
                    identity!.EndAcceptedWork();
            }
            finally
            {
                currentFlow.Dispose();
            }
            return ValueTask.FromException(error);
        }

        if (pending.IsCompletedSuccessfully)
        {
            pending.GetAwaiter().GetResult();
            try
            {
                if (releaseAcceptedWorkHere)
                    identity!.EndAcceptedWork();
            }
            finally
            {
                currentFlow.Dispose();
            }
            return ValueTask.CompletedTask;
        }

        return AwaitDispatchCompletionAsync(
            pending,
            currentFlow,
            identity,
            releaseAcceptedWorkHere
        );
    }

    private static async ValueTask AwaitDispatchCompletionAsync(
        ValueTask pending,
        ZLinkFlowContext.Scope currentFlow,
        ZLinkClientServerServerIdentity? identity,
        bool releaseAcceptedWorkHere
    )
    {
        try
        {
            await pending.ConfigureAwait(false);
        }
        finally
        {
            try
            {
                if (releaseAcceptedWorkHere)
                    identity!.EndAcceptedWork();
            }
            finally
            {
                currentFlow.Dispose();
            }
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
            ZLinkRecordView record;
            ReadOnlySpan<byte> head;
            var ok = received.IsSinglePart
                ? ZLinkRecordCodec.TryRead(
                    received.FirstPart(),
                    ZLinkRecordKind.Channel,
                    out record,
                    out head,
                    out _
                )
                : ZLinkRecordCodec.TryRead(
                    received.Parts,
                    ZLinkRecordKind.Channel,
                    out record,
                    out head,
                    out _
                );
            if (!ok)
                throw ZLinkEnvelopeCodec.MissingHeader();
            return (
                ZLinkEnvelopeCodec.DecodeHeader(head, flowCaptureEnabled()),
                null,
                record.AsChannelPayload()
            );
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
            if (
                !ZLinkRecordCodec.TryRead(
                    parts,
                    ZLinkRecordKind.Channel,
                    out var record,
                    out var head,
                    out _
                )
            )
                throw ZLinkEnvelopeCodec.MissingHeader();
            return (
                ZLinkEnvelopeCodec.DecodeHeader(head, flowCaptureEnabled()),
                null,
                record.AsChannelPayload()
            );
        }
        catch (ZLinkEnvelopeProtocolException error)
        {
            return (null, error, default);
        }
    }

    internal void TraceReceived(
        ZLinkEnvelopeHeader? header,
        string channelName,
        string? serverRid = null
    ) =>
        TraceFlowStep(
            header,
            channelName,
            ZLinkMessageFlowOutcome.Received,
            updateHeaderFlow: true,
            serverRid: serverRid
        );

    internal void TraceAdmitted(
        ZLinkEnvelopeHeader? header,
        string channelName,
        string? serverRid = null
    ) =>
        TraceFlowStep(
            header,
            channelName,
            ZLinkMessageFlowOutcome.Admitted,
            updateHeaderFlow: false,
            serverRid: serverRid
        );

    private void TraceFlowStep(
        ZLinkEnvelopeHeader? header,
        string channelName,
        ZLinkMessageFlowOutcome outcome,
        bool updateHeaderFlow,
        string? serverRid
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
            header.CorrelationId,
            serverRid: serverRid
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
        var senderRid = received.RoutingId is { Size: > 0 } rid ? rid.ToString() : UnknownPeerValue;
        var senderAddress =
            received.RoutingId is { Size: > 0 } peerRid
            && resolvePeerAddress?.Invoke(peerRid) is { Length: > 0 } address
                ? address
                : UnknownPeerValue;
        logger.LogError(
            WrongChannelEventId,
            "zlink.runtime.client_server.wrong_channel server_channel={server_channel} message_channel={message_channel} sender_rid={sender_rid} sender_address={sender_address}",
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
        string? serverRid = null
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
                    ServerRid: serverRid,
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
            null
        );
    }

    internal void RejectQueueClosed(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        (
            ZLinkEnvelopeHeader? Header,
            ZLinkEnvelopeProtocolException? Error,
            ZLinkMultipartPayloadView Payload
        )? decodedEnvelope = null,
        string? serverRid = null
    )
    {
        var envelope = decodedEnvelope ?? ReadHeader(received);
        var request = envelope.Header;
        if (request is null)
            return;

        // Spec 03-client-server-channel §6: once the host has started to stop and
        // closed the queue accepting new work, arriving requests complete with ShuttingDown.
        var canReply =
            received.ReplyToken is not null && ZLinkEnvelopeCodec.CanCorrelateReply(request);
        if (request.Kind == ZLinkMessageKind.Request && canReply)
        {
            Reply(
                replyGate,
                router,
                received,
                request,
                ZLinkChannelReplyWriter.CreateErrorHeader(
                    channelName,
                    request,
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.ShuttingDown,
                        $"ClientServer server '{channelName}' is shutting down.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    )
                ),
                null,
                null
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
                    ZLinkDispatchErrorReason.Shutdown,
                    ZLinkDispatchErrorAction.Drop,
                    request.MessageName,
                    channelName,
                    ServerRid: serverRid,
                    CorrelationId: request.CorrelationId
                )
            );
        }
    }

    private void RejectNotAccepting(
        string channelName,
        IRouterSocket router,
        Received received,
        ZLinkChannelReplyGate replyGate,
        ZLinkEnvelopeHeader request,
        bool fenced,
        string? serverRid = null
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
                null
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
                    ServerRid: serverRid,
                    CorrelationId: request.CorrelationId
                )
            );
        }
    }

    private void Reply(
        ZLinkChannelReplyGate replyGate,
        IRouterSocket router,
        Received received,
        ZLinkEnvelopeHeader requestHeader,
        ZLinkEnvelopeHeader replyHeader,
        object? body,
        Type? bodyType
    )
    {
        _ = router;
        replyGate.TryInvoke(
            static state =>
            {
                var (received, requestHeader, replyHeader, body, bodyType, codecs) = state;
                if (received.ReplyToken is null)
                    return;

                var reply = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                    replyHeader,
                    body,
                    bodyType,
                    codecs
                );
                try
                {
                    received.Reply().Message(reply).Submit();
                }
                catch (ZlinkSubmitException error) when (error.IsMessageTooLarge)
                {
                    // Spec 06-wire-protocol §4: when a reply exceeds the Client's
                    // MaxMessageSize, return a Rejected error reply so the caller does not
                    // wait until timeout.
                    var rejected = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                        ZLinkChannelReplyWriter.CreateErrorHeader(
                            requestHeader.ChannelName,
                            requestHeader,
                            ZLinkRequestFailureMapper.CreateClientServerSubmitException(
                                error,
                                $"ClientServer reply failed for '{requestHeader.ChannelName}'"
                            )
                        ),
                        null,
                        null,
                        codecs
                    );
                    try
                    {
                        received.Reply().Message(rejected).Submit();
                    }
                    catch (ZlinkSubmitException)
                    {
                        // Even the small error reply could not be delivered.
                    }
                    finally
                    {
                        rejected.Dispose();
                    }
                }
                finally
                {
                    reply.Dispose();
                }
            },
            (received, requestHeader, replyHeader, body, bodyType, codecs)
        );
    }
}
