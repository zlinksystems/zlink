using Google.Protobuf;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using System.Buffers.Binary;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Actors;

internal readonly record struct ZLinkSessionRelocationContext(
    ZLinkServiceWireCodec.RelocationWireId RelocationId,
    ZLinkServiceWireCodec.RelocationCoordinatorFence Coordinator
)
{
    internal bool IsExact =>
        !RelocationId.IsEmpty
        && !string.IsNullOrWhiteSpace(Coordinator.OwnerId)
        && Coordinator.LeaseGeneration != 0
        && !Coordinator.NodeRid.IsEmpty
        && Coordinator.NodeGeneration != 0
        && !string.IsNullOrWhiteSpace(Coordinator.ExpectedAuthorityStoreVersion);

    internal static ZLinkSessionRelocationContext Create(
        Guid relocationId,
        string ownerId,
        ulong ownerLeaseGeneration,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        string expectedAuthorityStoreVersion
    )
    {
        var bytes = relocationId.ToByteArray(bigEndian: true);
        var context = new ZLinkSessionRelocationContext(
            new ZLinkServiceWireCodec.RelocationWireId(
                BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(0, 8)),
                BinaryPrimitives.ReadUInt64BigEndian(bytes.AsSpan(8, 8))
            ),
            new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                ownerId,
                ownerLeaseGeneration,
                sourceNodeRid,
                sourceNodeGeneration,
                expectedAuthorityStoreVersion
            )
        );
        if (!context.IsExact)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Session relocation requires the exact durable coordinator fence.",
                ZLinkRetryAdvice.DoNotRetry
            );
        return context;
    }
}

internal static class ZLinkSessionRelocationWire
{
    internal static Pb.RelocationSessionBinding? CaptureBinding(
        ZLinkRemoteActorBoundSessionRoute route
    ) =>
        route.IsBound
            ? new()
            {
                ParticipantId = ZLinkCanonicalActorRelocationWriter.ParticipantId,
                SessionOwnerNodeRid = ByteString.CopyFrom(route.NodeRid!.Value.ToBytes()),
                SessionOwnerNodeGeneration = route.SessionOwnerNodeGeneration,
                SessionOwnerId = route.SessionOwnerId!,
                SessionOwnerLeaseGeneration = route.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(route.SessionRid!.Value.ToBytes()),
                BindingGeneration = route.BindingGeneration,
            }
            : null;

    internal static ZLinkRemoteActorBoundSessionRoute RestoreBinding(
        Zlink.Framework.Runtime.Locations.ZLinkRelocationParticipantEnvelope participant,
        string meshName,
        ulong sourceNodeGeneration,
        ulong sourceLeaseGeneration
    )
    {
        if (participant.SessionBinding is not { } binding)
            return default;
        var sessionRid = RoutingId.From(binding.SessionRid.Span);
        var ownerNodeRid = RoutingId.From(binding.SessionOwnerNodeRid.Span);
        return new(
            ownerNodeRid,
            sessionRid,
            ZLinkActorBoundSessionBindingToken.Canonical(
                ownerNodeRid,
                binding.SessionOwnerNodeGeneration,
                binding.SessionOwnerId,
                binding.SessionOwnerLeaseGeneration,
                sessionRid,
                binding.BindingGeneration
            ),
            binding.BindingGeneration,
            participant.ObjectGeneration,
            participant.AuthorityOwnerGeneration,
            meshName,
            sourceNodeGeneration,
            sourceLeaseGeneration,
            binding.SessionOwnerNodeGeneration,
            // sessionBindings carries no accepted Session sequence; the target
            // starts at zero and relayed frames advance it with the sequence
            // the Session owner assigned.
            AcceptedHighWater: 0,
            SessionOwnerId: binding.SessionOwnerId,
            SessionOwnerLeaseGeneration: binding.SessionOwnerLeaseGeneration
        );
    }

    internal static ZLinkServiceWireCodec.SessionRelocationSealRecord CreateSeal(
        string actorId,
        RoutingId actorNodeRid,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext context,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration
    )
    {
        var route = new ZLinkRemoteActorBoundSessionRoute(
            session.SessionNodeRid,
            session.SessionRid,
            session.BindingToken,
            session.BindingGeneration,
            session.ObjectGeneration,
            session.AuthorityOwnerGeneration,
            session.MeshName.Value,
            session.TargetNodeGeneration,
            session.OwnerLeaseGeneration,
            session.SessionOwnerNodeGeneration,
            session.AcceptedHighWater,
            session.SessionOwnerId,
            session.SessionOwnerLeaseGeneration
        );
        return CreateSeal(
            actorId,
            actorNodeRid,
            route,
            context,
            targetNodeRid,
            targetNodeGeneration
        );
    }

    internal static ZLinkServiceWireCodec.SessionRelocationSealRecord CreateSeal(
        string actorId,
        RoutingId actorNodeRid,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext context,
        RoutingId targetNodeRid,
        ulong targetNodeGeneration
    )
    {
        RequireExact(route, context);
        if (actorNodeRid.IsEmpty)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Session relocation requires the exact Actor owner node.",
                ZLinkRetryAdvice.DoNotRetry
            );
        return new ZLinkServiceWireCodec.SessionRelocationSealRecord(
            context.RelocationId,
            context.Coordinator,
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.SessionActorRouteFenceRecord(
                new ZLinkServiceWireCodec.SessionActorIdentityRecord(
                    actorId,
                    route.ObjectGeneration
                ),
                // A bound Session route stores the Session owner's node. The
                // Actor fence names the independent current Actor owner.
                actorNodeRid,
                route.TargetNodeGeneration,
                route.AuthorityOwnerGeneration,
                route.OwnerLeaseGeneration
            ),
            CreateSessionFence(route),
            targetNodeRid,
            targetNodeGeneration
        );
    }

    internal static ZLinkServiceWireCodec.SessionRelocationRouteRecord CreateCommit(
        string actorId,
        ZLinkPendingActorSessionRoute pending
    )
    {
        var route = pending.Route;
        RequireExact(route, pending.WireContext);
        var target =
            pending.TargetActor
            ?? throw new InvalidOperationException(
                "Session relocation commit requires a target Actor."
            );
        return new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            pending.WireContext.RelocationId,
            pending.WireContext.Coordinator,
            ZLinkRelocationRole.Target,
            new ZLinkServiceWireCodec.SessionActorIdentityRecord(actorId, route.ObjectGeneration),
            CreateSessionFence(route),
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Commit(
                route.AuthorityOwnerGeneration,
                pending.TargetAuthorityOwnerGeneration,
                target.NodeRid,
                pending.TargetNodeGeneration,
                pending.TargetOwnerLeaseGeneration
            )
        );
    }

    internal static ZLinkServiceWireCodec.SessionRelocationRouteRecord CreateAbort(
        string actorId,
        ZLinkActorBoundSession session,
        ZLinkSessionRelocationContext context
    ) =>
        CreateAbort(
            actorId,
            new ZLinkRemoteActorBoundSessionRoute(
                session.SessionNodeRid,
                session.SessionRid,
                session.BindingToken,
                session.BindingGeneration,
                session.ObjectGeneration,
                session.AuthorityOwnerGeneration,
                session.MeshName.Value,
                session.TargetNodeGeneration,
                session.OwnerLeaseGeneration,
                session.SessionOwnerNodeGeneration,
                session.AcceptedHighWater,
                session.SessionOwnerId,
                session.SessionOwnerLeaseGeneration
            ),
            context
        );

    internal static ZLinkServiceWireCodec.SessionRelocationRouteRecord CreateAbort(
        string actorId,
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext context
    )
    {
        RequireExact(route, context);
        return new ZLinkServiceWireCodec.SessionRelocationRouteRecord(
            context.RelocationId,
            context.Coordinator,
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.SessionActorIdentityRecord(actorId, route.ObjectGeneration),
            CreateSessionFence(route),
            ZLinkServiceWireCodec.SessionRelocationRouteUpdateRecord.Abort(
                route.AuthorityOwnerGeneration
            )
        );
    }

    private static ZLinkServiceWireCodec.SessionOwnerFenceRecord CreateSessionFence(
        ZLinkRemoteActorBoundSessionRoute route
    ) =>
        new(
            route.NodeRid!.Value,
            route.SessionOwnerNodeGeneration,
            route.SessionOwnerId!,
            route.SessionOwnerLeaseGeneration,
            route.SessionRid!.Value,
            route.BindingGeneration
        );

    private static void RequireExact(
        ZLinkRemoteActorBoundSessionRoute route,
        ZLinkSessionRelocationContext context
    )
    {
        if (
            !route.IsBound
            || route.NodeRid is null
            || route.SessionRid is null
            || string.IsNullOrWhiteSpace(route.SessionOwnerId)
            || route.SessionOwnerLeaseGeneration == 0
            || !context.IsExact
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Session relocation requires exact route, owner, and coordinator fences.",
                ZLinkRetryAdvice.DoNotRetry
            );
    }
}
