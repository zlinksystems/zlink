using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Runtime.Host;

namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkRemoteActorReplyProtocol
{
    public const string PacketName = "$zlink.actor.reply-relay.v1";
}

internal sealed record ZLinkRemoteActorReplyRelay(
    string ActorId,
    ulong RequestId,
    uint Flags,
    string ReplyCapability,
    string ResponderNodeRid,
    byte[] Frame
);

internal sealed class ZLinkRemoteActorReplyRelayHandler(ZLinkFrameworkRuntime runtime)
    : IZLinkRouteSendHandler<ZLinkRemoteActorReplyRelay>
{
    public async ValueTask HandleAsync(
        ZLinkRemoteActorReplyRelay message,
        ZLinkRouteMessageContext context,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"remote_actor_reply_handler actor={message.ActorId} request_id={message.RequestId} source_node={context.SourceNodeRid} responder_node={message.ResponderNodeRid}"
        );
        await runtime
            .DeliverRemoteActorReplyAsync(
                message.ActorId,
                message.RequestId,
                message.Flags,
                message.ReplyCapability,
                context.SourceNodeRid,
                RoutingId.FromHex(message.ResponderNodeRid),
                message.Frame,
                cancellationToken
            )
            .ConfigureAwait(false);
    }
}
