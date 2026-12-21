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
    public ValueTask DispatchAsync<TState>(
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
            var error = new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"No request handler is registered for '{channelName}:{header.MessageName}'."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };
            scope.HandlerMissing(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
            var notFoundReply = replyError(
                replyState,
                ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, error)
            );
            if (notFoundReply.IsCompletedSuccessfully)
            {
                notFoundReply.GetAwaiter().GetResult();
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
                return ValueTask.CompletedTask;
            }

            return AwaitReplyErrorAsync(
                notFoundReply,
                error: null,
                scope,
                dispatchErrors,
                rawMessage: null
            );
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
            var decodeReply = replyError(
                replyState,
                ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, decodeError!)
            );
            if (decodeReply.IsCompletedSuccessfully)
            {
                decodeReply.GetAwaiter().GetResult();
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
                return ValueTask.CompletedTask;
            }

            return AwaitReplyErrorAsync(
                decodeReply,
                error: null,
                scope,
                dispatchErrors,
                rawMessage: null
            );
        }

        var rawMessage = message as Message;
        IZLinkMessageContext context;
        try
        {
            context = sourceNodeRid is { } source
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
        }
        catch
        {
            rawMessage?.Dispose();
            throw;
        }

        try
        {
            var dispatchTask = dispatcher.DispatchAsync(
                endpoint,
                message,
                context,
                ZLinkHandlerDispatchKind.ChannelRequest,
                cancellationToken,
                serverRid: serverRid
            );
            if (!dispatchTask.IsCompletedSuccessfully)
                return AwaitDispatchAsync(
                    channelName,
                    header,
                    endpoint,
                    dispatchTask,
                    replyState,
                    reply,
                    replyError,
                    scope,
                    dispatchErrors,
                    rawMessage
                );

            var dispatch = dispatchTask.GetAwaiter().GetResult();
            if (!dispatch.HandlerInvoked)
                throw CreateRejectedException(channelName, header.MessageName);

            var replyTask = reply(
                replyState,
                ZLinkChannelReplyWriter.CreateReplyHeader(
                    ZLinkMessageKind.Response,
                    channelName,
                    header,
                    endpoint.ReplyHeader
                ),
                dispatch.Value,
                endpoint.ReplyType
            );
            if (replyTask.IsCompletedSuccessfully)
            {
                replyTask.GetAwaiter().GetResult();
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
                rawMessage?.Dispose();
                return ValueTask.CompletedTask;
            }

            return AwaitReplyAsync(
                channelName,
                header,
                replyTask,
                replyState,
                replyError,
                scope,
                dispatchErrors,
                rawMessage
            );
        }
        catch (Exception ex)
        {
            return HandleDispatchException(
                channelName,
                header,
                ex,
                replyState,
                replyError,
                scope,
                dispatchErrors,
                rawMessage
            );
        }
    }

    private static ZLinkFrameworkException CreateRejectedException(
        string channelName,
        string messageName
    ) =>
        new(
            ZLinkFrameworkErrorKind.Rejected,
            $"A handler filter rejected '{channelName}:{messageName}'."
        )
        {
            Origin = ZLinkErrorOrigin.Framework,
        };

    private static ValueTask HandleDispatchException<TState>(
        string channelName,
        ZLinkEnvelopeHeader header,
        Exception ex,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeader, ValueTask> replyError,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors,
        Message? rawMessage
    )
    {
        try
        {
            var errorReplyTask = replyError(
                replyState,
                ZLinkChannelReplyWriter.CreateErrorHeader(channelName, header, ex)
            );
            if (errorReplyTask.IsCompletedSuccessfully)
            {
                errorReplyTask.GetAwaiter().GetResult();
                scope.DispatchFailure(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, ex);
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
                rawMessage?.Dispose();
                return ValueTask.CompletedTask;
            }

            return AwaitReplyErrorAsync(errorReplyTask, ex, scope, dispatchErrors, rawMessage);
        }
        catch
        {
            rawMessage?.Dispose();
            throw;
        }
    }

    private static async ValueTask AwaitDispatchAsync<TState>(
        string channelName,
        ZLinkEnvelopeHeader header,
        ZLinkHandlerEndpointDescriptor endpoint,
        ValueTask<ZLinkHandlerDispatchResult> dispatchTask,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeader, object?, Type?, ValueTask> reply,
        Func<TState, ZLinkEnvelopeHeader, ValueTask> replyError,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors,
        Message? rawMessage
    )
    {
        try
        {
            var dispatch = await dispatchTask.ConfigureAwait(false);
            if (!dispatch.HandlerInvoked)
                throw CreateRejectedException(channelName, header.MessageName);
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
        finally
        {
            rawMessage?.Dispose();
        }
    }

    private static async ValueTask AwaitReplyAsync<TState>(
        string channelName,
        ZLinkEnvelopeHeader header,
        ValueTask replyTask,
        TState replyState,
        Func<TState, ZLinkEnvelopeHeader, ValueTask> replyError,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors,
        Message? rawMessage
    )
    {
        try
        {
            await replyTask.ConfigureAwait(false);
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
        finally
        {
            rawMessage?.Dispose();
        }
    }

    private static async ValueTask AwaitReplyErrorAsync(
        ValueTask replyErrorTask,
        Exception? error,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors,
        Message? rawMessage
    )
    {
        try
        {
            await replyErrorTask.ConfigureAwait(false);
            if (error is not null)
                scope.DispatchFailure(dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
            scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
        }
        finally
        {
            rawMessage?.Dispose();
        }
    }

    // Generic reply state lets callers pass cached static lambdas instead of
    // allocating two closures per request.
    public async ValueTask DispatchAsync<TState>(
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
