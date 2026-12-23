namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkRouteHandlerInvoker(
    ZLinkHandlerDispatcher dispatcher,
    ZLinkCodecRegistryBuilder codecs
)
{
    public async ValueTask InvokeSendAsync(
        ZLinkRouteHandlerDescriptor descriptor,
        string routerChannelId,
        RoutingId sourceRid,
        ZLinkEnvelopeHeader header,
        IReadOnlyList<Message> parts,
        ZLinkMultipartPayloadView? payloadView,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata,
        DateTimeOffset? receivedAt,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors
    )
    {
        var decoded = payloadView is { } view
            ? scope.TryDecode(
                view,
                descriptor.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.Drop,
                out var message
            )
            : scope.TryDecode(
                parts,
                descriptor.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.Drop,
                out message
            );
        if (!decoded)
            return;

        var ownedMessage = payloadView is not null ? message as Message : null;
        try
        {
            var context = new ZLinkRouteMessageContext(
                routerChannelId,
                null,
                sourceRid,
                header.MessageName!,
                header.ContentType,
                metadata,
                header.CorrelationId,
                receivedAt
            );
            await dispatcher
                .DispatchRouteAsync(
                    descriptor,
                    message,
                    context,
                    ZLinkHandlerDispatchKind.NodeDirectSend,
                    cancellationToken,
                    handlerStarted: dispatchErrors.Flow.Enabled(ZLinkMessageFlowOutcome.Dispatched)
                        ? scope.CreateHandlerStartTrace(dispatchErrors)
                        : null
                )
                .ConfigureAwait(false);
        }
        finally
        {
            ownedMessage?.Dispose();
        }
    }

    public async ValueTask<ZLinkRouteHandlerReply> InvokeRequestAsync(
        ZLinkRouteHandlerDescriptor descriptor,
        string routerChannelId,
        RoutingId sourceRid,
        ZLinkEnvelopeHeader header,
        object? message,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata = null,
        DateTimeOffset? receivedAt = null
    )
    {
        var context = new ZLinkRouteMessageContext(
            routerChannelId,
            null,
            sourceRid,
            header.MessageName!,
            header.ContentType,
            metadata,
            header.CorrelationId,
            receivedAt
        );
        var dispatch = await dispatcher
            .DispatchRouteAsync(
                descriptor,
                message,
                context,
                ZLinkHandlerDispatchKind.NodeDirectRequest,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (!dispatch.HandlerInvoked)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Rejected,
                $"A handler filter rejected '{header.MessageName}'."
            )
            {
                Origin = ZLinkErrorOrigin.Framework,
            };

        return new ZLinkRouteHandlerReply(dispatch.Value, descriptor.ReplyType);
    }
}

internal readonly record struct ZLinkRouteHandlerReply(object? Message, Type? MessageType);
