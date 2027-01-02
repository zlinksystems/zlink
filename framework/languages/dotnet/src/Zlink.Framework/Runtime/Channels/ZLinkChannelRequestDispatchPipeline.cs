namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelRequestDispatchPipeline(
    string? meshName,
    ZLinkHandlerRegistry handlerRegistry,
    ZLinkHandlerDispatcher dispatcher,
    Func<string, IReadOnlySet<string>> resolveMappedGroups,
    ZLinkCodecRegistryBuilder codecs,
    ZLinkDispatchErrorReporter dispatchErrors,
    TimeProvider? timeProvider = null
)
{
    internal async Task DispatchAsync<TState>(
        string channelName,
        ZLinkMultipartPayloadView parts,
        ZLinkDispatchHeader header,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeaderWrite, object?, Type?, ValueTask> reply,
        Func<TState, ZLinkEnvelopeHeaderWrite, ValueTask> replyError,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata = null,
        RoutingId? sourceNodeRid = null,
        DateTimeOffset? receivedAt = null,
        string? serverRid = null,
        Func<TState, ZLinkWaitingReply?>? waitingReply = null
    )
    {
        var scope = new ZLinkDispatchFlowScope(
            sourceNodeRid is null
                ? ZLinkDispatchErrorSurface.Channel
                : ZLinkDispatchErrorSurface.RouteMeshChannel,
            dispatchErrors.Flow.CaptureEnabled,
            ZLinkDispatchMessageKind.Request,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId,
            serverRid: serverRid
        );
        if (
            !handlerRegistry.TryGetRequest(
                channelName,
                resolveMappedGroups(channelName),
                header.MessageName,
                out var endpoint
            ) || endpoint is null
        )
        {
            var error = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"No request handler is registered for '{channelName}:{header.MessageName}'."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
            scope.HandlerMissing(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeaderWrite(channelName, in header, error)
                )
                .ConfigureAwait(false);
            TraceReplied(scope, replyState, waitingReply);
            return;
        }

        if (
            !scope.TryDecode(
                parts,
                endpoint.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.ReplyError,
                Zlink.Framework.Runtime.Diagnostics.ZLinkTraceFormat.MessageKindKey(
                    ZLinkDispatchMessageKind.Request
                ),
                out var message,
                out var decodeError
            )
        )
        {
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeaderWrite(
                        channelName,
                        in header,
                        decodeError!
                    )
                )
                .ConfigureAwait(false);
            TraceReplied(scope, replyState, waitingReply);
            return;
        }

        var rawMessage = message as Message;
        try
        {
            IZLinkMessageContext context = sourceNodeRid is { } source
                ? new ZLinkRouteMessageContext(
                    meshName,
                    channelName,
                    source,
                    header.MessageName,
                    header.ContentType,
                    metadata,
                    header.CorrelationId,
                    receivedAt,
                    timeProvider: timeProvider
                )
                : new ZLinkMessageContext(
                    meshName,
                    channelName,
                    header.MessageName,
                    header.ContentType,
                    metadata,
                    header.CorrelationId,
                    receivedAt,
                    timeProvider: timeProvider
                );
            try
            {
                var dispatch = await dispatcher
                    .DispatchAsync(
                        endpoint,
                        message,
                        context,
                        ZLinkHandlerDispatchKind.ChannelRequest,
                        cancellationToken,
                        serverRid: serverRid
                    )
                    .ConfigureAwait(false);
                if (!dispatch.HandlerInvoked)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        $"A handler filter rejected '{channelName}:{header.MessageName}'."
                    )
                    {
                        Origin = ZLinkErrorOrigin.Framework,
                    };
                await reply(
                        replyState,
                        ZLinkChannelReplyWriter.CreateReplyHeaderWrite(
                            ZLinkMessageKind.Response,
                            channelName,
                            in header,
                            endpoint.ReplyHeader
                        ),
                        dispatch.Value,
                        endpoint.ReplyType
                    )
                    .ConfigureAwait(false);
                TraceReplied(scope, replyState, waitingReply);
            }
            catch (Exception ex)
            {
                await replyError(
                        replyState,
                        ZLinkChannelReplyWriter.CreateErrorHeaderWrite(channelName, in header, ex)
                    )
                    .ConfigureAwait(false);
                scope.DispatchFailure(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, ex);
                TraceReplied(scope, replyState, waitingReply);
            }
        }
        finally
        {
            rawMessage?.Dispose();
        }
    }

    public async Task DispatchAsync<TState>(
        string channelName,
        ZLinkMultipartPayloadView parts,
        ZLinkEnvelopeHeader header,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeader, object?, Type?, ValueTask> reply,
        Func<TState, ZLinkEnvelopeHeader, ValueTask> replyError,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata = null,
        RoutingId? sourceNodeRid = null,
        DateTimeOffset? receivedAt = null,
        string? serverRid = null,
        Func<TState, ZLinkWaitingReply?>? waitingReply = null
    )
    {
        var scope = new ZLinkDispatchFlowScope(
            sourceNodeRid is null
                ? ZLinkDispatchErrorSurface.Channel
                : ZLinkDispatchErrorSurface.RouteMeshChannel,
            dispatchErrors.Flow.CaptureEnabled,
            ZLinkDispatchMessageKind.Request,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId,
            serverRid: serverRid
        );
        if (
            !handlerRegistry.TryGetRequest(
                channelName,
                resolveMappedGroups(channelName),
                header.MessageName,
                out var endpoint
            ) || endpoint is null
        )
        {
            var error = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"No request handler is registered for '{channelName}:{header.MessageName}'."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
            scope.HandlerMissing(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, error)
                )
                .ConfigureAwait(false);
            TraceReplied(scope, replyState, waitingReply);
            return;
        }

        if (
            !scope.TryDecode(
                parts,
                endpoint.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.ReplyError,
                Zlink.Framework.Runtime.Diagnostics.ZLinkTraceFormat.MessageKindKey(
                    ZLinkDispatchMessageKind.Request
                ),
                out var message,
                out var decodeError
            )
        )
        {
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, decodeError!)
                )
                .ConfigureAwait(false);
            TraceReplied(scope, replyState, waitingReply);
            return;
        }

        var rawMessage = message as Message;
        try
        {
            IZLinkMessageContext context = sourceNodeRid is { } source
                ? new ZLinkRouteMessageContext(
                    meshName,
                    channelName,
                    source,
                    header.MessageName,
                    header.ContentType,
                    metadata,
                    header.CorrelationId,
                    receivedAt,
                    timeProvider: timeProvider
                )
                : new ZLinkMessageContext(
                    meshName,
                    channelName,
                    header.MessageName,
                    header.ContentType,
                    metadata,
                    header.CorrelationId,
                    receivedAt,
                    timeProvider: timeProvider
                );
            try
            {
                var dispatch = await dispatcher
                    .DispatchAsync(
                        endpoint,
                        message,
                        context,
                        ZLinkHandlerDispatchKind.ChannelRequest,
                        cancellationToken,
                        serverRid: serverRid
                    )
                    .ConfigureAwait(false);
                if (!dispatch.HandlerInvoked)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Rejected,
                        $"A handler filter rejected '{channelName}:{header.MessageName}'."
                    )
                    {
                        Origin = ZLinkErrorOrigin.Framework,
                    };
                await reply(
                        replyState,
                        ZLinkChannelReplyWriter.CreateReplyHeader(
                            ZLinkMessageKind.Response,
                            channelName,
                            header,
                            endpoint.ReplyHeader
                        ),
                        dispatch.Value,
                        endpoint.ReplyType
                    )
                    .ConfigureAwait(false);
                TraceReplied(scope, replyState, waitingReply);
            }
            catch (Exception ex)
            {
                await replyError(
                        replyState,
                        ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, ex)
                    )
                    .ConfigureAwait(false);
                scope.DispatchFailure(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, ex);
                TraceReplied(scope, replyState, waitingReply);
            }
        }
        finally
        {
            rawMessage?.Dispose();
        }
    }

    // A reply that waits for room is Replied when Core takes it, and not at all when it is
    // dropped or replaced (client-server channel section 5.4).
    private void TraceReplied<TState>(
        ZLinkDispatchFlowScope scope,
        TState replyState,
        Func<TState, ZLinkWaitingReply?>? waitingReply
    )
    {
        if (waitingReply?.Invoke(replyState) is { } waiting)
            waiting.RecordWhenSent(scope, dispatchErrors);
        else
            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
    }

    // Generic reply state lets callers pass cached static lambdas instead of
    // allocating two closures per request.
    public async Task DispatchAsync<TState>(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkEnvelopeHeader header,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeader, object?, Type?, ValueTask> reply,
        Func<TState, ZLinkEnvelopeHeader, ValueTask> replyError,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata = null,
        RoutingId? sourceNodeRid = null,
        DateTimeOffset? receivedAt = null,
        string? serverRid = null
    )
    {
        var scope = new ZLinkDispatchFlowScope(
            sourceNodeRid is null
                ? ZLinkDispatchErrorSurface.Channel
                : ZLinkDispatchErrorSurface.RouteMeshChannel,
            dispatchErrors.Flow.CaptureEnabled,
            ZLinkDispatchMessageKind.Request,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId,
            serverRid: serverRid
        );
        if (
            !handlerRegistry.TryGetRequest(
                channelName,
                resolveMappedGroups(channelName),
                header.MessageName,
                out var endpoint
            ) || endpoint is null
        )
        {
            // Route resolution failure is framework-generated (zlink.origin
            // marker on the resulting error reply).
            var error = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"No request handler is registered for '{channelName}:{header.MessageName}'."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
            scope.HandlerMissing(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, error)
                )
                .ConfigureAwait(false);
            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
            return;
        }

        if (
            !scope.TryDecode(
                parts,
                endpoint.MessageType,
                scope.ContentType!,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.ReplyError,
                Zlink.Framework.Runtime.Diagnostics.ZLinkTraceFormat.MessageKindKey(
                    ZLinkDispatchMessageKind.Request
                ),
                out var message,
                out var decodeError
            )
        )
        {
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, decodeError!)
                )
                .ConfigureAwait(false);
            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
            return;
        }

        IZLinkMessageContext context = sourceNodeRid is { } source
            ? new ZLinkRouteMessageContext(
                meshName,
                channelName,
                source,
                scope.PacketName!,
                scope.ContentType,
                metadata,
                header.CorrelationId,
                receivedAt,
                timeProvider: timeProvider
            )
            : new ZLinkMessageContext(
                meshName,
                channelName,
                scope.PacketName!,
                scope.ContentType,
                metadata,
                header.CorrelationId,
                receivedAt,
                timeProvider: timeProvider
            );

        try
        {
            var dispatch = await dispatcher
                .DispatchAsync(
                    endpoint,
                    message,
                    context,
                    ZLinkHandlerDispatchKind.ChannelRequest,
                    cancellationToken,
                    serverRid: serverRid
                )
                .ConfigureAwait(false);
            if (!dispatch.HandlerInvoked)
                // Dispatch rejection is framework-generated (zlink.origin
                // marker on the resulting error reply).
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"A handler filter rejected '{channelName}:{header.MessageName}'."
                )
                {
                    Origin = ZLinkErrorOrigin.Framework,
                };

            await reply(
                    replyState,
                    ZLinkChannelReplyWriter.CreateReplyHeader(
                        ZLinkMessageKind.Response,
                        channelName,
                        header,
                        endpoint.ReplyHeader
                    ),
                    dispatch.Value,
                    endpoint.ReplyType
                )
                .ConfigureAwait(false);

            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
        }
        catch (Exception ex)
        {
            await replyError(
                    replyState,
                    ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, ex)
                )
                .ConfigureAwait(false);
            scope.DispatchFailure(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, ex);
            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
        }
    }
}
