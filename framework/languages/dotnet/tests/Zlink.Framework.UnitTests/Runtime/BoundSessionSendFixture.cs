using Systems.Zlink.Framework.Runtime.Protocol;

namespace Zlink.Framework.UnitTests;

/// <summary>Builds the generated boundSessionSend(36) head record the way the
/// Actor owner does (04-session/02-session-actor-binding §5).</summary>
internal static class BoundSessionSendFixture
{
    internal static ServiceWireCodec.BoundSessionSend36 Record(
        string actorId,
        ulong objectGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        ulong expectedBindingGeneration,
        byte? unreliableChannel = null
    ) =>
        new(
            unreliableChannel is null ? (byte)0 : (byte)ServiceWireConstants.Flag.Unreliable,
            new ServiceWireCodec.ActorRouteFence(
                new(new(actorId), new(objectGeneration)),
                new(targetNodeRid),
                new(targetNodeGeneration),
                new(authorityOwnerGeneration),
                new(ownerLeaseGeneration)
            ),
            new(expectedBindingGeneration),
            unreliableChannel is { } channel ? new(channel) : null,
            default
        );
}
