namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelCommandDispatchPipeline(
    string? meshName,
    ZLinkHandlerRegistry handlerRegistry,
    ZLinkHandlerDispatcher dispatcher,
    Func<string, IReadOnlySet<string>> resolveMappedGroups,
    ZLinkDispatchErrorReporter dispatchErrors,
    ZLinkCodecRegistryBuilder codecs,
    TimeProvider? timeProvider = null
)
{
    public ValueTask DispatchAsync(
        string channelName,
        ZLinkMultipartPayloadView parts,
        ZLinkEnvelopeHeader header,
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
            ZLinkDispatchMessageKind.Send,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId,
            serverRid: serverRid
        );
        if (
            !handlerRegistry.TryGetCommand(
                channelName,
                resolveMappedGroups(channelName),
                header.MessageName,
                out var endpoint
            ) || endpoint is null
        )
        {
            scope.Dropped(dispatchErrors);
            return ValueTask.CompletedTask;
        }

        if (
            !scope.TryDecode(
                parts,
                endpoint.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.Drop,
                out var message
            )
        )
            return ValueTask.CompletedTask;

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
                ZLinkHandlerDispatchKind.ChannelSend,
                cancellationToken,
                serverRid: serverRid
            );
            if (dispatchTask.IsCompletedSuccessfully)
            {
                if (dispatchTask.GetAwaiter().GetResult().HandlerInvoked)
                    scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Completed);
                rawMessage?.Dispose();
                return ValueTask.CompletedTask;
            }

            return AwaitDispatchAsync(dispatchTask, scope, dispatchErrors, rawMessage);
        }
        catch (Exception ex)
        {
            scope.HandlerException(dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
            rawMessage?.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    private static async ValueTask AwaitDispatchAsync(
        ValueTask<ZLinkHandlerDispatchResult> dispatchTask,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors,
        Message? rawMessage
    )
    {
        try
        {
            if ((await dispatchTask.ConfigureAwait(false)).HandlerInvoked)
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Completed);
        }
        catch (Exception ex)
        {
            scope.HandlerException(dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
        }
        finally
        {
            rawMessage?.Dispose();
        }
    }

    public async ValueTask DispatchAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        ZLinkEnvelopeHeader header,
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
            ZLinkDispatchMessageKind.Send,
            header.MessageName,
            channelName,
            header.ContentType,
            header.CorrelationId,
            serverRid: serverRid
        );
        if (
            !handlerRegistry.TryGetCommand(
                channelName,
                resolveMappedGroups(channelName),
                header.MessageName,
                out var endpoint
            ) || endpoint is null
        )
        {
            scope.Dropped(dispatchErrors);
            return;
        }

        if (
            !scope.TryDecode(
                parts,
                endpoint.MessageType,
                scope.ContentType!,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.Drop,
                out var message
            )
        )
            return;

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
            if (
                (
                    await dispatcher
                        .DispatchAsync(
                            endpoint,
                            message,
                            context,
                            ZLinkHandlerDispatchKind.ChannelSend,
                            cancellationToken,
                            serverRid: serverRid
                        )
                        .ConfigureAwait(false)
                ).HandlerInvoked
            )
                scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Completed);
        }
        catch (Exception ex)
        {
            scope.HandlerException(dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
        }
    }
}
