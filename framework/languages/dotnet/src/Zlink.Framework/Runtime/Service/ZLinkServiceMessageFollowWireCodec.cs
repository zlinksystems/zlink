using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal const byte MessageFollowActorKind = 1;
    internal const byte MessageFollowSpotKind = 2;
    internal const byte MessageFollowMaximumHopCount = ServiceWireValidator
        .BOUNDS
        .messageFollowHopCount;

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
        EncodeInfrastructureRecord(
            new()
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
                        OriginalOperation = new()
                        {
                            High = record.OriginalOperation.High,
                            Low = record.OriginalOperation.Low,
                        },
                        OriginalReplyRouteId = record.OriginalReplyRouteId,
                    },
                },
            }
        );

    internal static bool TryProjectMessageFollow(
        Pb.MessageFollow follow,
        out MessageFollowRecord record
    )
    {
        var route = follow.Route;
        var source = ProjectMessageFollowRoute(route.Source);
        var target = ProjectMessageFollowRoute(route.Target);
        if (
            source.ObjectKind != target.ObjectKind
            || !string.Equals(source.ObjectId, target.ObjectId, StringComparison.Ordinal)
            || source.ObjectGeneration != target.ObjectGeneration
        )
        {
            record = default;
            return false;
        }
        record = new(
            source,
            target,
            (byte)route.HopCount,
            route.QueuedMessages,
            route.QueuedBytes,
            new(route.OriginalOperation.High, route.OriginalOperation.Low),
            route.OriginalReplyRouteId
        );
        return true;
    }

    private static Pb.MessageFollowRoute ToWireMessageFollowRoute(MessageFollowRoute route) =>
        route.IsActor
            ? new()
            {
                Case1 = new()
                {
                    Actor = ToWireActorRouteFence(
                        route.ObjectId,
                        route.ObjectGeneration,
                        route.TargetNodeRid,
                        route.TargetNodeGeneration,
                        route.AuthorityOwnerGeneration,
                        route.OwnerLeaseGeneration
                    ),
                },
            }
            : new()
            {
                Case2 = new()
                {
                    Spot = new()
                    {
                        SpotId = route.ObjectId,
                        SpotObjectGeneration = route.ObjectGeneration,
                        TargetNodeRid = ByteString.CopyFrom(route.TargetNodeRid.ToBytes()),
                        TargetNodeGeneration = route.TargetNodeGeneration,
                        ExpectedAuthorityOwnerGeneration = route.AuthorityOwnerGeneration,
                        ExpectedOwnerLeaseGeneration = route.OwnerLeaseGeneration,
                    },
                },
            };

    private static MessageFollowRoute ProjectMessageFollowRoute(Pb.MessageFollowRoute route) =>
        route.Case1?.Actor is { } actor
            ? new(
                MessageFollowActorKind,
                actor.ActorId,
                actor.ActorObjectGeneration,
                RoutingId.From(actor.TargetNodeRid.Span),
                actor.TargetNodeGeneration,
                actor.ExpectedAuthorityOwnerGeneration,
                actor.ExpectedOwnerLeaseGeneration
            )
            : new(
                MessageFollowSpotKind,
                route.Case2.Spot.SpotId,
                route.Case2.Spot.SpotObjectGeneration,
                RoutingId.From(route.Case2.Spot.TargetNodeRid.Span),
                route.Case2.Spot.TargetNodeGeneration,
                route.Case2.Spot.ExpectedAuthorityOwnerGeneration,
                route.Case2.Spot.ExpectedOwnerLeaseGeneration
            );
}
