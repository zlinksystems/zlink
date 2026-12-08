using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

internal static class ZLinkAggregateParticipantPayload
{
    internal static byte[] Commit(
        ZLinkPlacementObjectKind kind,
        ZLinkAuthorityGenerationTransition transition,
        ReadOnlySpan<byte> sourcePayload,
        ZLinkLocationOwnerToken owner,
        ZLinkMeshNodeDescriptorKey descriptor,
        ulong nodeGeneration
    )
    {
        var preserve = transition == ZLinkAuthorityGenerationTransition.Preserve;
        var ownerGeneration = checked((ulong)owner.LeaseGeneration);
        (
            string OwnerId,
            ulong LeaseGeneration,
            string MeshName,
            RoutingId NodeRid,
            ulong NodeGeneration
        ) sourceLocation;

        if (
            kind == ZLinkPlacementObjectKind.Actor
            && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(sourcePayload, out var actor)
        )
        {
            if (!preserve)
                return ZLinkActorAuthorityPayloadCodec.Encode(
                    actor with
                    {
                        OwnerId = owner.OwnerId,
                        OwnerLeaseGeneration = ownerGeneration,
                        MeshName = descriptor.MeshName,
                        NodeRid = descriptor.Rid,
                        NodeGeneration = nodeGeneration,
                    }
                );

            sourcePayload = ZLinkRelocationAuthorityPayloadCodec.ApplicationPayloadOrOriginal(
                sourcePayload
            );
            sourceLocation = (
                actor.OwnerId,
                actor.OwnerLeaseGeneration,
                actor.MeshName,
                actor.NodeRid,
                actor.NodeGeneration
            );
        }
        else
        {
            sourcePayload = ZLinkRelocationAuthorityPayloadCodec.ApplicationPayloadOrOriginal(
                sourcePayload
            );
            if (
                kind == ZLinkPlacementObjectKind.UserSpot
                && ZLinkUserSpotAuthorityPayloadCodec.TryDecode(sourcePayload, out var user)
            )
            {
                if (!preserve)
                    return ZLinkUserSpotAuthorityPayloadCodec.Encode(
                        user with
                        {
                            OwnerId = owner.OwnerId,
                            OwnerLeaseGeneration = ownerGeneration,
                            MeshName = descriptor.MeshName,
                            NodeRid = descriptor.Rid,
                            NodeGeneration = nodeGeneration,
                        }
                    );

                sourceLocation = (
                    user.OwnerId,
                    user.OwnerLeaseGeneration,
                    user.MeshName,
                    user.NodeRid,
                    user.NodeGeneration
                );
            }
            else if (
                kind == ZLinkPlacementObjectKind.InstanceSpot
                && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(sourcePayload, out var instance)
            )
            {
                if (!preserve)
                    return ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                        instance with
                        {
                            OwnerId = owner.OwnerId,
                            OwnerLeaseGeneration = ownerGeneration,
                            MeshName = descriptor.MeshName,
                            NodeRid = descriptor.Rid,
                            NodeGeneration = nodeGeneration,
                        }
                    );

                sourceLocation = (
                    instance.OwnerId,
                    instance.OwnerLeaseGeneration,
                    instance.MeshName,
                    instance.NodeRid,
                    instance.NodeGeneration
                );
            }
            else
            {
                throw new ZLinkRelocationDataLostException(
                    $"Relocation participant kind '{kind}' has an invalid authority payload."
                );
            }
        }

        if (
            sourceLocation
            != (owner.OwnerId, ownerGeneration, descriptor.MeshName, descriptor.Rid, nodeGeneration)
        )
            throw new ZLinkRelocationDataLostException(
                $"Preserved relocation participant kind '{kind}' has an authority owner location that differs from the aggregate target."
            );

        return sourcePayload.ToArray();
    }
}
