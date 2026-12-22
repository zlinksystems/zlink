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
        ZLinkMultipartPayloadView parts,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata,
        DateTimeOffset? receivedAt,
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors
    )
    {
        if (
            !scope.TryDecode(
                parts,
                descriptor.MessageType,
                header.ContentType,
                codecs,
                dispatchErrors,
                ZLinkDispatchErrorAction.Drop,
                out var message
            )
        )
            return;

        var rawMessage = message as Message;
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
            rawMessage?.Dispose();
        }
    }

    // The caller closes OwnedRequest after it submits the reply, which may be the request itself.
    public async ValueTask<ZLinkRouteHandlerReply> InvokeRequestAsync(
        ZLinkRouteHandlerDescriptor descriptor,
        string routerChannelId,
        RoutingId sourceRid,
        ZLinkEnvelopeHeader header,
        ZLinkMultipartPayloadView parts,
        CancellationToken cancellationToken,
        ZLinkMessageMetadata? metadata = null,
        DateTimeOffset? receivedAt = null
    )
    {
        var message = ZLinkEnvelopeCodec.DecodeBody(
            parts,
            descriptor.MessageType,
            header.ContentType,
            codecs
        );
        var rawMessage = message as Message;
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
                );

            return new ZLinkRouteHandlerReply(dispatch.Value, descriptor.ReplyType, rawMessage);
        }
        catch
        {
            rawMessage?.Dispose();
            throw;
        }
    }
}

internal readonly record struct ZLinkRouteHandlerReply(
    object? Message,
    Type? MessageType,
    Message? OwnedRequest = null
);
