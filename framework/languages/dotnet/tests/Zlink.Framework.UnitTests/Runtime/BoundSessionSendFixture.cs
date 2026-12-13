using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

/// <summary>Builds a protobuf boundSessionSend(36) record with the Actor owner's route fence.</summary>
internal static class BoundSessionSendFixture
{
    internal static Pb.BoundSessionSend Record(
        string actorId,
        ulong objectGeneration,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        ulong expectedBindingGeneration,
        byte? unreliableChannel = null
    )
    {
        var record = new Pb.BoundSessionSend
        {
            Actor = ZLinkServiceWireCodec.ToWireActorRouteFence(
                actorId,
                objectGeneration,
                targetNodeRid,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            ),
            ExpectedBindingGeneration = expectedBindingGeneration,
            PayloadDescriptor = ZLinkServiceWireCodec.FrameworkMultipartDescriptor(),
        };
        if (unreliableChannel is { } channel)
            record.Channel = channel;
        return record;
    }
}
