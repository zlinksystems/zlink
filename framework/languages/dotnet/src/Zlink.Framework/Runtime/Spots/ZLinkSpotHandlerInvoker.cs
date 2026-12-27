using System.Runtime.InteropServices;
using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Handlers;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotHandlerInvoker(
    ZLinkScopedHandlerInstanceOwner handlerInstances,
    object spot,
    string meshName,
    ZLinkCodecRegistryBuilder codecs,
    IZlinkStreamCompressionCodec? compressionCodec,
    ZLinkSpotActivation? activation = null,
    Func<IZLinkActor, ValueTask<ZLinkScopedHandlerInstanceOwner>>? actorHandlerInstances = null,
    TimeProvider? timeProvider = null
)
{
    internal ZLinkSpotHandlerInvoker(
        ZLinkScopedHandlerInstanceOwner handlerInstances,
        object spot,
        ZLinkCodecRegistryBuilder codecs,
        IZlinkStreamCompressionCodec? compressionCodec
    )
        : this(handlerInstances, spot, "test-mesh", codecs, compressionCodec) { }

    public async ValueTask<IReadOnlyList<Message>?> InvokeMessageAsync(
        ZLinkSpotDescriptor descriptor,
        object? message,
        ZLinkEnvelopeHeader header,
        ZLinkBackendRouteReceived received,
        CancellationToken cancellationToken,
        string? replyChannel = null
    )
    {
        using var joins = ZLinkDeferredActorJoinHandlerScope.Open(spot is not IZLinkInstanceSpot);
        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        var result = await (
            descriptor.IsAttributed
                ? descriptor.PassCancellationToken
                    ? InvokeAsync(
                        descriptor.HandlerType,
                        descriptor.Invoker,
                        message,
                        cancellationToken
                    )
                    : InvokeAsync(descriptor.HandlerType, descriptor.Invoker, message)
                : InvokeAsync(
                    descriptor.HandlerType,
                    descriptor.Invoker,
                    spot,
                    new ZLinkMessageContext(
                        meshName,
                        received.ChannelName,
                        header.MessageName,
                        header.ContentType,
                        received.Metadata.Values.Count == 0
                        && header.Metadata is { Count: > 0 } values
                            ? new ZLinkMessageMetadata(values)
                            : received.Metadata,
                        header.CorrelationId,
                        received.ReceivedAt
                    ),
                    message,
                    cancellationToken
                )
        ).ConfigureAwait(false);
        var replyParts = replyChannel is null
            ? null
            : ZLinkSpotReplyEnvelope.EncodeResponseParts(
                replyChannel,
                descriptor.MessageName,
                header.CorrelationId,
                result,
                descriptor.ReplyType,
                codecs
            );
        joins.Complete();
        relocationReady.Complete();
        return replyParts;
    }

    public async ValueTask InvokeSubscriptionAsync(
        ZLinkSpotSubscriptionDescriptor descriptor,
        object? message,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken
    )
    {
        using var joins = ZLinkDeferredActorJoinHandlerScope.Open(spot is not IZLinkInstanceSpot);
        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        var invocation = descriptor.IsAttributed
            ? descriptor.PassCancellationToken
                ? InvokeAsync(
                    descriptor.HandlerType,
                    descriptor.Invoker,
                    message,
                    cancellationToken
                )
                : InvokeAsync(descriptor.HandlerType, descriptor.Invoker, message)
            : InvokeAsync(
                descriptor.HandlerType,
                descriptor.Invoker,
                spot,
                message,
                context,
                cancellationToken
            );
        await invocation.ConfigureAwait(false);
        joins.Complete();
        relocationReady.Complete();
    }

    public async ValueTask InvokeTimerAsync(
        ZLinkSpotTimerDescriptor descriptor,
        ZLinkTimerTick tick,
        CancellationToken cancellationToken
    )
    {
        using var joins = ZLinkDeferredActorJoinHandlerScope.Open(spot is not IZLinkInstanceSpot);
        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        await InvokeAsync(descriptor.HandlerType, descriptor.Invoker, spot, tick, cancellationToken)
            .ConfigureAwait(false);
        joins.Complete();
        relocationReady.Complete();
    }

    public async ValueTask<ZLinkSpotActorJoinResult> InvokeActorJoinAsync(
        ZLinkSpotActorJoinDescriptor descriptor,
        string actorId,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        if (descriptor.PassSpotArgument)
        {
            var result = await InvokeAsync(
                    descriptor.HandlerType,
                    descriptor.Invoker,
                    spot,
                    actorId,
                    request,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return (ZLinkSpotActorJoinResult)result!;
        }

        var hookResult = await InvokeAsync(
                descriptor.HandlerType,
                descriptor.Invoker,
                actorId,
                request,
                cancellationToken
            )
            .ConfigureAwait(false);
        return (ZLinkSpotActorJoinResult)hookResult!;
    }

    public async ValueTask InvokeActorPacketAsync(
        ZLinkSpotActorPacketDescriptor descriptor,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body,
        CancellationToken cancellationToken,
        DateTimeOffset? receivedAt = null
    )
    {
        EnsureActorType(
            descriptor.HandlerType,
            descriptor.ActorType,
            actor,
            "SPOT actor packet handler"
        );

        var message = ZLinkStreamPacketPayloadCodec.Decode(
            header,
            body,
            descriptor.MessageType,
            codecs,
            compressionCodec
        );
        var context = CreateSendContext(header, cancellationToken, receivedAt);
        var handler = await ResolveActorHandlerAsync(descriptor.HandlerType, actor)
            .ConfigureAwait(false);
        using var joins = ZLinkDeferredActorJoinHandlerScope.Open(spot is not IZLinkInstanceSpot);
        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        await ZLinkHandlerInvocationEngine
            .InvokeAsync(
                handler,
                descriptor.Invoker,
                spot,
                actor,
                context,
                message,
                cancellationToken
            )
            .ConfigureAwait(false);
        joins.Complete();
        relocationReady.Complete();
    }

    public async ValueTask<ZLinkActorReply> InvokeActorPacketForReplyAsync(
        ZLinkSpotActorPacketDescriptor descriptor,
        IZLinkActor actor,
        ZlinkStreamHeader header,
        Message body,
        CancellationToken cancellationToken,
        DateTimeOffset? receivedAt = null
    )
    {
        if (descriptor.ReplyType is null)
            throw new InvalidOperationException(
                $"Actor packet handler '{descriptor.HandlerType}' does not declare a reply type."
            );

        EnsureActorType(
            descriptor.HandlerType,
            descriptor.ActorType,
            actor,
            "SPOT actor packet handler"
        );

        var message = ZLinkStreamPacketPayloadCodec.Decode(
            header,
            body,
            descriptor.MessageType,
            codecs,
            compressionCodec
        );
        var context = CreateMessageContext(header, receivedAt);
        var handler = await ResolveActorHandlerAsync(descriptor.HandlerType, actor)
            .ConfigureAwait(false);
        using var joins = ZLinkDeferredActorJoinHandlerScope.Open(spot is not IZLinkInstanceSpot);
        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        var reply = await ZLinkHandlerInvocationEngine
            .InvokeAsync(
                handler,
                descriptor.Invoker,
                spot,
                actor,
                context,
                message,
                cancellationToken
            )
            .ConfigureAwait(false);
        var encoded = ZLinkStreamPacketPayloadCodec.Encode(reply, descriptor.ReplyType, codecs);
        // Encode always wraps a freshly allocated array, so unwrap
        // it instead of copying the reply body a second time.
        var payload =
            MemoryMarshal.TryGetArray(encoded.Payload, out var segment)
            && segment.Offset == 0
            && segment.Array is { } array
            && segment.Count == array.Length
                ? array
                : encoded.Payload.ToArray();
        var actorReply = ZLinkActorReply.FromPayload(
            encoded.Codec,
            payload,
            ZLinkSpotActorReplyOptionsSnapshot.Default,
            compressionCodec
        );
        joins.Complete();
        relocationReady.Complete();
        return actorReply;
    }

    private ZLinkMessageContext CreateSendContext(
        ZlinkStreamHeader header,
        CancellationToken cancellationToken,
        DateTimeOffset? receivedAt
    )
    {
        return CreateMessageContext(header, receivedAt);
    }

    private ZLinkMessageContext CreateMessageContext(
        ZlinkStreamHeader header,
        DateTimeOffset? receivedAt = null
    )
    {
        return new ZLinkMessageContext(
            meshName,
            channelName: null,
            header.Name!,
            ZLinkEnvelopeCodec.DefaultContentType,
            CreateMessageMetadata(header),
            header.CorrelationId,
            receivedAt,
            timeProvider
        );
    }

    private ZLinkMessageMetadata CreateMessageMetadata(ZlinkStreamHeader header)
    {
        if (header.Metadata.Count == 0)
            return ZLinkMessageMetadata.Empty;

        var policy = handlerInstances.Services.GetRequiredService<IZLinkMessageMetadataPolicy>();
        Dictionary<string, string>? application = null;

        foreach (var (key, value) in header.Metadata.Values)
            if (policy.CanForward(key))
            {
                application ??= new Dictionary<string, string>(StringComparer.Ordinal);
                application[key] = value;
            }

        if (application is null)
            return ZLinkMessageMetadata.Empty;

        return new ZLinkMessageMetadata(application);
    }

    public async ValueTask InvokeActorLifecycleAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        CancellationToken cancellationToken
    )
    {
        await InvokeActorLifecycleAsync(descriptor, actor, null, cancellationToken)
            .ConfigureAwait(false);
    }

    public async ValueTask InvokeActorLifecycleAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage? request,
        CancellationToken cancellationToken,
        bool useSpotScope = false
    )
    {
        EnsureActorType(
            descriptor.HandlerType,
            descriptor.ActorType,
            actor,
            "SPOT actor lifecycle handler"
        );

        using var relocationReady = ZLinkSpotRelocationReadyHandlerScope.Open(activation);
        var handler = useSpotScope
            ? ResolveHandler(descriptor.HandlerType)
            : await ResolveActorHandlerAsync(descriptor.HandlerType, actor).ConfigureAwait(false);
        if (descriptor.PassRequestArgument)
        {
            await ZLinkHandlerInvocationEngine
                .InvokeAsync(
                    handler,
                    descriptor.Invoker,
                    actor,
                    request ?? ZLinkMessage.Empty,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        else if (descriptor.PassSpotArgument)
        {
            await ZLinkHandlerInvocationEngine
                .InvokeAsync(handler, descriptor.Invoker, spot, actor, cancellationToken)
                .ConfigureAwait(false);
        }
        else
        {
            await ZLinkHandlerInvocationEngine
                .InvokeAsync(handler, descriptor.Invoker, actor, cancellationToken)
                .ConfigureAwait(false);
        }
        relocationReady.Complete();
    }

    public async ValueTask<ZLinkActorCreateResponse> InvokeActorCreateAsync(
        ZLinkSpotActorLifecycleDescriptor descriptor,
        IZLinkActor actor,
        ZLinkMessage request,
        CancellationToken cancellationToken
    )
    {
        EnsureActorType(
            descriptor.HandlerType,
            descriptor.ActorType,
            actor,
            "Entry Spot actor creation handler"
        );
        var result = await ZLinkHandlerInvocationEngine
            .InvokeAsync(
                await ResolveActorHandlerAsync(descriptor.HandlerType, actor).ConfigureAwait(false),
                descriptor.Invoker,
                actor,
                request,
                cancellationToken
            )
            .ConfigureAwait(false);
        return result is ZLinkActorCreateResponse response
            ? response
            : throw new InvalidOperationException(
                $"Entry Spot actor creation handler '{descriptor.HandlerType}' returned an invalid result."
            );
    }

    private static void EnsureActorType(
        Type handlerType,
        Type expectedActorType,
        IZLinkActor actor,
        string handlerKind
    )
    {
        if (expectedActorType.IsInstanceOfType(actor))
            return;

        throw new InvalidOperationException(
            $"{handlerKind} '{handlerType}' expects actor '{expectedActorType}', but received '{actor.GetType()}'."
        );
    }

    private ValueTask<object?> InvokeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0
    )
    {
        var handler = ResolveHandler(handlerType);
        return ZLinkHandlerInvocationEngine.InvokeAsync(handler, invoker, arg0);
    }

    private ValueTask<object?> InvokeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0,
        object? arg1
    )
    {
        var handler = ResolveHandler(handlerType);
        return ZLinkHandlerInvocationEngine.InvokeAsync(handler, invoker, arg0, arg1);
    }

    private ValueTask<object?> InvokeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0,
        object? arg1,
        object? arg2
    )
    {
        var handler = ResolveHandler(handlerType);
        return ZLinkHandlerInvocationEngine.InvokeAsync(handler, invoker, arg0, arg1, arg2);
    }

    private ValueTask<object?> InvokeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0,
        object? arg1,
        object? arg2,
        object? arg3
    )
    {
        var handler = ResolveHandler(handlerType);
        return ZLinkHandlerInvocationEngine.InvokeAsync(handler, invoker, arg0, arg1, arg2, arg3);
    }

    private ValueTask<object?> InvokeAsync(
        Type handlerType,
        ZLinkHandlerMethodInvoker invoker,
        object? arg0,
        object? arg1,
        object? arg2,
        object? arg3,
        object? arg4
    )
    {
        var handler = ResolveHandler(handlerType);
        return ZLinkHandlerInvocationEngine.InvokeAsync(
            handler,
            invoker,
            arg0,
            arg1,
            arg2,
            arg3,
            arg4
        );
    }

    private object? ResolveSpotHandler(Type handlerType) =>
        handlerType.IsInstanceOfType(spot) ? spot : null;

    private object ResolveHandler(Type handlerType) =>
        ResolveSpotHandler(handlerType) ?? handlerInstances.Resolve(handlerType);

    private async ValueTask<object> ResolveActorHandlerAsync(Type handlerType, IZLinkActor actor)
    {
        if (ResolveSpotHandler(handlerType) is { } handler)
            return handler;
        var instances = actorHandlerInstances is null
            ? handlerInstances
            : await actorHandlerInstances(actor).ConfigureAwait(false);
        return instances.Resolve(handlerType);
    }
}
