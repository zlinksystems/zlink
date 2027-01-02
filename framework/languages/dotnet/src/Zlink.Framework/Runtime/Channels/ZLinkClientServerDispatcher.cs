using Microsoft.Extensions.Logging;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkClientServerDispatcher(
    ZLinkChannelCommandDispatchPipeline commandPipeline,
    ZLinkChannelRequestDispatchPipeline requestPipeline,
    ZLinkCodecRegistryBuilder codecs,
    Func<bool> flowCaptureEnabled,
    ZLinkDispatchErrorReporter? dispatchErrors = null,
    ILogger? logger = null,
    TimeProvider? timeProvider = null
)
{
    private const string UnknownPeerValue = "(unknown)";
    private static readonly EventId WrongChannelEventId = new(
        28002,
        "zlink.runtime.client_server.wrong_channel"
    );

    internal bool FlowCaptureEnabled => flowCaptureEnabled();

    internal bool HasFilters => commandPipeline.HasFilters || requestPipeline.HasFilters;

    public async ValueTask DispatchAsync(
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
        bool? acceptedAtReceive = null,
        long receivedTimestamp = 0,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        var serverRidHex = identity?.ServerRidHex;
        ZLinkDispatchHeader header;
        ZLinkMultipartPayloadView payload;
        try
        {
            if (decodedEnvelope is { } preDecoded)
            {
                if (preDecoded.Error is { } error)
                    throw error;
                header = ZLinkDispatchHeader.From(preDecoded.Header!);
                payload = preDecoded.Payload;
            }
            else
            {
                header = DecodeDispatchHeader(received, out payload);
            }
            Execution.ZLinkProcessExecutionPool.NameHandler(header.MessageName);
            if (!StringComparer.Ordinal.Equals(header.ChannelName, channelName))
            {
                LogWrongChannel(channelName, header.ChannelName, received, resolvePeerAddress);
                throw new ZLinkEnvelopeProtocolException(
                    header.ToHeader(),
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
                serverRidHex,
                receivedAt,
                receivedTimestamp,
                admission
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
                header.ToHeader(),
                "ClientServer command envelope cannot carry a reply token.",
                serverRidHex,
                receivedAt,
                receivedTimestamp,
                admission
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
                header.ToHeader(),
                "ClientServer request envelope requires a reply token.",
                serverRidHex,
                receivedAt,
                receivedTimestamp,
                admission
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
                header.ToHeader(),
                $"ClientServer server cannot accept '{header.Kind}' envelopes.",
                serverRidHex,
                receivedAt,
                receivedTimestamp,
                admission
            );
            return;
        }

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
        var releaseAcceptedWorkHere = false;
        if (acceptedAtReceive is false)
        {
            RejectNotAccepting(
                channelName,
                router,
                received,
                replyGate,
                header.ToHeader(),
                identity?.IsFenced ?? false,
                serverRidHex,
                receivedAt,
                receivedTimestamp,
                admission
            );
            return;
        }
        if (acceptedAtReceive is null && identity is not null)
        {
            if (!identity.TryBeginAcceptedWork())
            {
                RejectNotAccepting(
                    channelName,
                    router,
                    received,
                    replyGate,
                    header.ToHeader(),
                    identity.IsFenced,
                    serverRidHex,
                    receivedAt,
                    receivedTimestamp,
                    admission
                );
                return;
            }
            releaseAcceptedWorkHere = true;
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
                            receivedAt: receivedAt,
                            serverRid: serverRidHex,
                            admission: admission
                        )
                        .ConfigureAwait(false);
                    break;
                case ZLinkMessageKind.Request:
                    await requestPipeline
                        .DispatchAsync(
                            channelName,
                            payload,
                            header,
                            (
                                Self: this,
                                channelName,
                                replyGate,
                                router,
                                received,
                                header,
                                receivedAt,
                                receivedTimestamp,
                                serverRidHex,
                                admission
                            ),
                            static (s, replyHeader, reply, replyType) =>
                            {
                                _waitingReply = s.Self.Reply(
                                    s.channelName,
                                    s.replyGate,
                                    s.router,
                                    s.received,
                                    in s.header,
                                    in replyHeader,
                                    reply,
                                    replyType,
                                    s.serverRidHex,
                                    s.receivedAt,
                                    s.receivedTimestamp,
                                    s.admission
                                );
                                return ValueTask.CompletedTask;
                            },
                            static (s, errorHeader) =>
                            {
                                _waitingReply = s.Self.Reply(
                                    s.channelName,
                                    s.replyGate,
                                    s.router,
                                    s.received,
                                    in s.header,
                                    in errorHeader,
                                    null,
                                    null,
                                    s.serverRidHex,
                                    s.receivedAt,
                                    s.receivedTimestamp,
                                    s.admission
                                );
                                return ValueTask.CompletedTask;
                            },
                            cancellationToken,
                            metadata,
                            receivedAt: receivedAt,
                            serverRid: serverRidHex,
                            waitingReply: static s => TakeWaiting(s.received.ReplyToken),
                            admission: admission
                        )
                        .ConfigureAwait(false);
                    break;
            }
        }
        finally
        {
            if (releaseAcceptedWorkHere)
                identity!.EndAcceptedWork();
        }
    }

    private ZLinkDispatchHeader DecodeDispatchHeader(
        Received received,
        out ZLinkMultipartPayloadView payload
    )
    {
        payload = received.IsSinglePart
            ? ZLinkEnvelopeCodec.DecodeChannelRecord(received.FirstPart())
            : ZLinkEnvelopeCodec.DecodeChannelRecord(received.Parts);
        var validateFlow = flowCaptureEnabled();
        return ZLinkEnvelopeCodec.DecodeDispatchHeader(payload, validateFlow);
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
        string? serverRid = null,
        DateTimeOffset? receivedAt = null,
        long receivedTimestamp = 0,
        ZLinkApplicationJobQueueLease? admission = null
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
            channelName,
            replyGate,
            router,
            received,
            request,
            ZLinkChannelReplyWriter.CreateProtocolErrorHeader(channelName, request, message),
            null,
            null,
            serverRid,
            receivedAt,
            receivedTimestamp,
            admission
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
        string? serverRid = null,
        Func<RoutingId, string?>? resolvePeerAddress = null,
        DateTimeOffset? receivedAt = null,
        long receivedTimestamp = 0
    )
    {
        var envelope = decodedEnvelope ?? ReadHeader(received);
        var request = envelope.Header;
        if (request is null)
        {
            if (dispatchErrors is { Enabled: true })
            {
                dispatchErrors.Report(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.Channel,
                        received.ReplyToken is not null
                            ? ZLinkDispatchMessageKind.Request
                            : ZLinkDispatchMessageKind.Send,
                        ZLinkDispatchErrorReason.InvalidFrame,
                        ZLinkDispatchErrorAction.Drop,
                        string.Empty,
                        channelName,
                        ServerRid: serverRid
                    )
                );
            }
            return;
        }
        if (!StringComparer.Ordinal.Equals(request.ChannelName, channelName))
        {
            LogWrongChannel(channelName, request.ChannelName, received, resolvePeerAddress);
            ReplyProtocolError(
                channelName,
                router,
                received,
                replyGate,
                request,
                $"ClientServer channel '{channelName}' received an envelope for "
                    + $"'{request.ChannelName}'.",
                serverRid,
                receivedAt,
                receivedTimestamp
            );
            return;
        }

        // Spec 03-client-server-channel §6: once the host has started to stop and
        // closed the queue accepting new work, arriving requests complete with ShuttingDown.
        var canReply =
            received.ReplyToken is not null && ZLinkEnvelopeCodec.CanCorrelateReply(request);
        if (request.Kind == ZLinkMessageKind.Request && canReply)
        {
            Reply(
                channelName,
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
                null,
                serverRid,
                receivedAt,
                receivedTimestamp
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
        string? serverRid = null,
        DateTimeOffset? receivedAt = null,
        long receivedTimestamp = 0,
        ZLinkApplicationJobQueueLease? admission = null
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
                channelName,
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
                serverRid,
                receivedAt,
                receivedTimestamp,
                admission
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

    /// <summary>
    /// The reply queue of one listener. The gate of the listener keeps it, so every reply
    /// of that ROUTER meets the same queue.
    /// </summary>
    internal ZLinkClientServerReplyQueue Replies(
        ZLinkChannelReplyGate replyGate,
        string channelName,
        IRouterSocket router,
        string? serverRid = null,
        IZLinkClientServerReplyMemory? memory = null
    ) =>
        replyGate.Replies
        ?? replyGate.AddReplies(
            new ZLinkClientServerReplyQueue(
                channelName,
                new ZLinkClientServerReplyRouter(router),
                codecs,
                dispatchErrors,
                logger,
                timeProvider,
                memory,
                serverRid: serverRid,
                replyGate: replyGate
            )
        );

    private static ZLinkClientServerReplyRequest CreateReplyRequest(
        Received received,
        in ZLinkDispatchHeader header,
        DateTimeOffset? receivedAt,
        long receivedTimestamp
    ) =>
        new(
            received.RoutingId.GetValueOrDefault(),
            received.ReplyToken,
            received.RouteGeneration,
            in header,
            receivedAt,
            receivedTimestamp
        );

    // The reply callbacks of the request pipeline return no value. The reply that began to wait
    // reaches the Replied record of its request through this slot: the pipeline asks for it on
    // the same thread, right after the callback.
    [ThreadStatic]
    private static ZLinkWaitingReply? _waitingReply;

    private static ZLinkWaitingReply? TakeWaiting(ReplyToken? replyToken)
    {
        var waiting = _waitingReply;
        _waitingReply = null;
        return waiting is not null && waiting.Request.ReplyToken == replyToken ? waiting : null;
    }

    private ZLinkWaitingReply? Reply(
        string channelName,
        ZLinkChannelReplyGate replyGate,
        IRouterSocket router,
        Received received,
        ZLinkEnvelopeHeader requestHeader,
        ZLinkEnvelopeHeader replyHeader,
        object? body,
        Type? bodyType,
        string? serverRid,
        DateTimeOffset? receivedAt,
        long receivedTimestamp,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        var dispatchHeader = ZLinkDispatchHeader.From(requestHeader);
        var replyWrite = ZLinkEnvelopeHeaderWrite.From(replyHeader);
        return Reply(
            channelName,
            replyGate,
            router,
            received,
            in dispatchHeader,
            in replyWrite,
            body,
            bodyType,
            serverRid,
            receivedAt,
            receivedTimestamp,
            admission
        );
    }

    // The turn of the caller ends here: a reply without room waits in the queue of its
    // connection (client-server channel section 5.4). Returns the reply whose end the queue
    // decides, and null when Core took it.
    private ZLinkWaitingReply? Reply(
        string channelName,
        ZLinkChannelReplyGate replyGate,
        IRouterSocket router,
        Received received,
        in ZLinkDispatchHeader requestHeader,
        in ZLinkEnvelopeHeaderWrite replyHeader,
        object? body,
        Type? bodyType,
        string? serverRid,
        DateTimeOffset? receivedAt,
        long receivedTimestamp,
        ZLinkApplicationJobQueueLease? admission = null
    )
    {
        if (received.ReplyToken is null)
            return null;
        admission?.Dispose();
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        if (
            replyGate.TryInvoke(
                static state =>
                    state
                        .Self.Replies(
                            state.replyGate,
                            state.channelName,
                            state.router,
                            state.serverRid
                        )
                        .Submit(
                            CreateReplyRequest(
                                state.received,
                                in state.requestHeader,
                                state.receivedAt,
                                state.receivedTimestamp
                            ),
                            ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                                in state.replyHeader,
                                state.body,
                                state.bodyType,
                                state.codecs
                            )
                        ),
                (
                    Self: this,
                    replyGate,
                    channelName,
                    router,
                    serverRid,
                    received,
                    requestHeader,
                    receivedAt,
                    receivedTimestamp,
                    replyHeader,
                    body,
                    bodyType,
                    codecs
                ),
                out var waiting
            )
        )
            return waiting;
        // The listener no longer takes replies (section 6, step 4).
        return replyGate.Replies?.Refuse(
            CreateReplyRequest(received, in requestHeader, receivedAt, receivedTimestamp)
        );
    }
}
