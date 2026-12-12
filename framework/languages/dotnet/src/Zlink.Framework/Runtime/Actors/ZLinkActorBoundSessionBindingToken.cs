using System.Security.Cryptography;
using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal static class ZLinkActorBoundSessionBindingToken
{
    private const string NativePrefix = "native:";

    internal static string Canonical(
        RoutingId ownerNodeRid,
        ulong ownerNodeGeneration,
        string ownerId,
        ulong ownerLeaseGeneration,
        RoutingId sessionRid,
        ulong bindingGeneration
    )
    {
        var binding = new Pb.RelocationSessionBinding
        {
            ParticipantId = ZLinkCanonicalActorRelocationWriter.ParticipantId,
            SessionOwnerNodeRid = ByteString.CopyFrom(ownerNodeRid.ToBytes()),
            SessionOwnerNodeGeneration = ownerNodeGeneration,
            SessionOwnerId = ownerId,
            SessionOwnerLeaseGeneration = ownerLeaseGeneration,
            SessionRid = ByteString.CopyFrom(sessionRid.ToBytes()),
            BindingGeneration = bindingGeneration,
        };
        return Convert.ToHexString(SHA256.HashData(binding.ToByteArray()));
    }

    public static string Native(RoutingId sourceSessionRid)
    {
        return $"{NativePrefix}{sourceSessionRid.ToHex()}";
    }

    public static bool IsNative(string bindingToken)
    {
        return bindingToken.StartsWith(NativePrefix, StringComparison.Ordinal);
    }
}
