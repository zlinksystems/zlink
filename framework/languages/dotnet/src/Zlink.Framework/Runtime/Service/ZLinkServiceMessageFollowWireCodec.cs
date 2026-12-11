using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Systems.Zlink.Framework.Runtime.Protocol;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal const byte MessageFollowActorKind = 1;
    internal const byte MessageFollowSpotKind = 2;
    internal const byte MessageFollowMaximumHopCount = (byte)ServiceWireConstants.MessageFollowHopCount;

    /// <summary>
    /// A route fence carried by the infrastructure-only Message Follow record.
    /// ObjectKind is 1 for Actor and 2 for Spot; ObjectId is interpreted by
    /// that kind and is never dispatched as application data.
    /// </summary>
    internal readonly record struct MessageFollowRoute
    {
        internal MessageFollowRoute(
            byte objectKind,
            string objectId,
            ulong objectGeneration,
            RoutingId targetNodeRid,
            ulong targetNodeGeneration,
            ulong authorityOwnerGeneration,
            ulong ownerLeaseGeneration
        )
        {
            if (
                objectKind is not (MessageFollowActorKind or MessageFollowSpotKind)
                || string.IsNullOrWhiteSpace(objectId)
                || objectId.Contains('\0')
                || objectGeneration == 0
                || targetNodeRid.IsEmpty
                || targetNodeGeneration == 0
                || authorityOwnerGeneration == 0
                || ownerLeaseGeneration == 0
            )
                throw new ArgumentOutOfRangeException(nameof(objectId));
            ObjectKind = objectKind;
            ObjectId = objectId;
            ObjectGeneration = objectGeneration;
            TargetNodeRid = targetNodeRid;
            TargetNodeGeneration = targetNodeGeneration;
            AuthorityOwnerGeneration = authorityOwnerGeneration;
            OwnerLeaseGeneration = ownerLeaseGeneration;
        }

        internal byte ObjectKind { get; }
        internal string ObjectId { get; }
        internal ulong ObjectGeneration { get; }
        internal RoutingId TargetNodeRid { get; }
        internal ulong TargetNodeGeneration { get; }
        internal ulong AuthorityOwnerGeneration { get; }
        internal ulong OwnerLeaseGeneration { get; }
        internal bool IsActor => ObjectKind == MessageFollowActorKind;
    }

    /// <summary>
    /// The closed command-50 route notification. It contains no application
    /// payload and is consumed before the application dispatch path.
    /// </summary>
    internal readonly record struct MessageFollowRecord
    {
        internal MessageFollowRecord(
            MessageFollowRoute source,
            MessageFollowRoute target,
            byte hopCount,
            uint queuedMessages,
            uint queuedBytes,
            MeshOperationId originalOperation,
            ulong originalReplyRouteId
        )
        {
            if (
                source.ObjectKind != target.ObjectKind
                || !string.Equals(source.ObjectId, target.ObjectId, StringComparison.Ordinal)
                || source.ObjectGeneration != target.ObjectGeneration
                || hopCount is 0 or > MessageFollowMaximumHopCount
                || originalOperation == default
            )
                throw new ArgumentOutOfRangeException(nameof(source));
            Source = source;
            Target = target;
            HopCount = hopCount;
            QueuedMessages = queuedMessages;
            QueuedBytes = queuedBytes;
            OriginalOperation = originalOperation;
            OriginalReplyRouteId = originalReplyRouteId;
        }

        internal MessageFollowRoute Source { get; }
        internal MessageFollowRoute Target { get; }
        internal byte HopCount { get; }
        internal uint QueuedMessages { get; }
        internal uint QueuedBytes { get; }
        internal MeshOperationId OriginalOperation { get; }
        internal ulong OriginalReplyRouteId { get; }
    }

    internal static byte[] EncodeMessageFollow(MessageFollowRecord record) =>
        EncodeInfrastructureRecord(new()
        {
            MessageFollow = new()
            {
                Route = new()
                {
                    Source = ToWireMessageFollowRoute(record.Source),
                    Target = ToWireMessageFollowRoute(record.Target),
                    HopCount = record.HopCount,
                    QueuedMessages = record.QueuedMessages,
                    QueuedBytes = record.QueuedBytes,
                    OriginalOperation = new() { High = record.OriginalOperation.High, Low = record.OriginalOperation.Low },
                    OriginalReplyRouteId = record.OriginalReplyRouteId,
                },
            },
        });

    internal static bool TryDecodeMessageFollow(ReadOnlySpan<byte> bytes, out MessageFollowRecord record, out DecodeError error)
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.MessageFollow is not { } follow)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (!TryProjectMessageFollow(follow, out record))
        {
            error = DecodeError.InvalidField;
            return false;
        }
        return true;
    }

    internal static bool TryProjectMessageFollow(Pb.MessageFollow follow, out MessageFollowRecord record)
    {
        var route = follow.Route;
        try
        {
            record = new(
                ProjectMessageFollowRoute(route.Source), ProjectMessageFollowRoute(route.Target),
                checked((byte)route.HopCount), route.QueuedMessages, route.QueuedBytes,
                new(route.OriginalOperation.High, route.OriginalOperation.Low), route.OriginalReplyRouteId
            );
            return true;
        }
        catch (ArgumentOutOfRangeException)
        {
            record = default;
            return false;
        }
    }

    private static Pb.MessageFollowRoute ToWireMessageFollowRoute(MessageFollowRoute route) =>
        route.IsActor
            ? new() { Case1 = new() { Actor = ToWireActorRouteFence(route.ObjectId, route.ObjectGeneration,
                route.TargetNodeRid, route.TargetNodeGeneration, route.AuthorityOwnerGeneration, route.OwnerLeaseGeneration) } }
            : new() { Case2 = new() { Spot = new()
            {
                SpotId = route.ObjectId,
                SpotObjectGeneration = route.ObjectGeneration,
                TargetNodeRid = ByteString.CopyFrom(route.TargetNodeRid.ToBytes()),
                TargetNodeGeneration = route.TargetNodeGeneration,
                ExpectedAuthorityOwnerGeneration = route.AuthorityOwnerGeneration,
                ExpectedOwnerLeaseGeneration = route.OwnerLeaseGeneration,
            } } };

    private static MessageFollowRoute ProjectMessageFollowRoute(Pb.MessageFollowRoute route) =>
        route.Case1?.Actor is { } actor
            ? new(MessageFollowActorKind, actor.ActorId, actor.ActorObjectGeneration,
                RoutingId.From(actor.TargetNodeRid.Span), actor.TargetNodeGeneration,
                actor.ExpectedAuthorityOwnerGeneration, actor.ExpectedOwnerLeaseGeneration)
            : new(MessageFollowSpotKind, route.Case2.Spot.SpotId, route.Case2.Spot.SpotObjectGeneration,
                RoutingId.From(route.Case2.Spot.TargetNodeRid.Span), route.Case2.Spot.TargetNodeGeneration,
                route.Case2.Spot.ExpectedAuthorityOwnerGeneration, route.Case2.Spot.ExpectedOwnerLeaseGeneration);
}
