using System.Text;
using Zlink.Framework.Contracts.Channels;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Streams;

// Cross-node bound-session push relay. Core's bound-session send only reaches
// sessions whose STREAM service is on the same MeshNode, so the Actor node
// relays the encoded stream frame to the Session node.
internal static class ZLinkRemoteSessionPushProtocol
{
    public const string PacketName = "$zlink.session.push-relay.v1";

    internal static bool IsPush(ZLinkEnvelopeHeader header) =>
        header.Kind == ZLinkMessageKind.Command && header.MessageName == PacketName;
}

internal static class ZLinkOrderedNodeRelayProtocol
{
    private static readonly byte[] PushPacketName = Encoding.UTF8.GetBytes(
        ZLinkRemoteSessionPushProtocol.PacketName
    );
    internal static ZLinkEnvelopeHeader? DecodeHeader(
        ZLinkMultipartPayloadView parts,
        bool validateFlow
    )
    {
        if (parts.Count == 0)
            return null;
        var bytes = parts.GetSpan(0);
        if (bytes.IndexOf(PushPacketName) < 0)
            return null;

        try
        {
            var header = ZLinkEnvelopeCodec.DecodeHeader(bytes, validateFlow);
            return ZLinkRemoteSessionPushProtocol.IsPush(header) ? header : null;
        }
        catch (ZLinkEnvelopeProtocolException)
        {
            // The node dispatcher reports malformed application envelopes.
            return null;
        }
    }
}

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

internal sealed record ZLinkRemoteSessionPushRelay(
    string ActorId,
    ulong ObjectGeneration,
    string MeshName,
    string TargetNodeRid,
    ulong TargetNodeGeneration,
    ulong AuthorityOwnerGeneration,
    ulong OwnerLeaseGeneration,
    ulong BindingGeneration,
    ulong SessionOwnerNodeGeneration,
    string SessionRid,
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
