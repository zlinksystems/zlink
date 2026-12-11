using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal enum SessionRelocationRouteAction : byte
    {
        Commit = 1,
        Abort = 2,
    }

    internal readonly record struct SessionActorIdentityRecord(
        string ActorId,
        ulong ObjectGeneration
    );

    internal readonly record struct SessionActorRouteFenceRecord(
        SessionActorIdentityRecord Actor,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration
    );

    internal readonly record struct SessionOwnerFenceRecord(
        RoutingId SessionOwnerNodeRid,
        ulong SessionOwnerNodeGeneration,
        string SessionOwnerId,
        ulong SessionOwnerLeaseGeneration,
        RoutingId SessionRid,
        ulong BindingGeneration
    );

    internal readonly record struct SessionRelocationSealRecord(
        RelocationWireId RelocationId,
        RelocationCoordinatorFence Coordinator,
        byte SenderRole,
        SessionActorRouteFenceRecord Actor,
        SessionOwnerFenceRecord Session,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration
    );

    internal readonly record struct SessionRelocationSealedRecord(
        RelocationWireId RelocationId,
        RelocationCoordinatorFence Coordinator,
        SessionActorRouteFenceRecord Actor,
        SessionOwnerFenceRecord Session,
        ServiceWirePilotCodec.SessionSealResult SealResult =
            ServiceWirePilotCodec.SessionSealResult.Sealed
    );

    internal readonly record struct SessionRelocationRouteUpdateRecord(
        SessionRelocationRouteAction Action,
        ulong PreviousAuthorityOwnerGeneration,
        ulong TargetAuthorityOwnerGeneration,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong TargetOwnerLeaseGeneration,
        ulong CurrentAuthorityOwnerGeneration
    )
    {
        internal static SessionRelocationRouteUpdateRecord Commit(
            ulong previousAuthorityOwnerGeneration,
            ulong targetAuthorityOwnerGeneration,
            RoutingId targetNodeRid,
            ulong targetNodeGeneration,
            ulong targetOwnerLeaseGeneration
        ) =>
            new(
                SessionRelocationRouteAction.Commit,
                previousAuthorityOwnerGeneration,
                targetAuthorityOwnerGeneration,
                targetNodeRid,
                targetNodeGeneration,
                targetOwnerLeaseGeneration,
                0
            );

        internal static SessionRelocationRouteUpdateRecord Abort(
            ulong currentAuthorityOwnerGeneration
        ) =>
            new(
                SessionRelocationRouteAction.Abort,
                0,
                0,
                default,
                0,
                0,
                currentAuthorityOwnerGeneration
            );
    }

    internal readonly record struct SessionRelocationRouteRecord(
        RelocationWireId RelocationId,
        RelocationCoordinatorFence Coordinator,
        byte SenderRole,
        SessionActorIdentityRecord Actor,
        SessionOwnerFenceRecord Session,
        SessionRelocationRouteUpdateRecord Route
    );

    internal static byte[] EncodeSessionRelocationSeal(SessionRelocationSealRecord record)
    {
        if (record.SenderRole != 1)
            throw new ArgumentOutOfRangeException(nameof(record));
        return EncodeInfrastructureRecord(new()
        {
            SessionRelocationSeal = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
                Actor = ToWireActorRouteFence(record.Actor.Actor.ActorId, record.Actor.Actor.ObjectGeneration,
                    record.Actor.TargetNodeRid, record.Actor.TargetNodeGeneration,
                    record.Actor.AuthorityOwnerGeneration, record.Actor.OwnerLeaseGeneration),
                SessionOwnerNodeRid = ByteString.CopyFrom(record.Session.SessionOwnerNodeRid.ToBytes()),
                SessionOwnerNodeGeneration = record.Session.SessionOwnerNodeGeneration,
                SessionOwnerId = record.Session.SessionOwnerId,
                SessionOwnerLeaseGeneration = record.Session.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(record.Session.SessionRid.ToBytes()),
                BindingGeneration = record.Session.BindingGeneration,
                TargetNodeRid = ByteString.CopyFrom(record.TargetNodeRid.ToBytes()),
                TargetNodeGeneration = record.TargetNodeGeneration,
            },
        });
    }

    internal static bool TryDecodeSessionRelocationSeal(
        ReadOnlySpan<byte> bytes, out SessionRelocationSealRecord record, out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationSeal is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectSessionRelocationSeal(body);
        return true;
    }

    internal static byte[] EncodeSessionRelocationSealed(SessionRelocationSealedRecord record)
    {
        return EncodeInfrastructureRecord(new()
        {
            SessionRelocationSealed = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                Actor = ToWireActorRouteFence(record.Actor.Actor.ActorId, record.Actor.Actor.ObjectGeneration,
                    record.Actor.TargetNodeRid, record.Actor.TargetNodeGeneration,
                    record.Actor.AuthorityOwnerGeneration, record.Actor.OwnerLeaseGeneration),
                SessionOwnerNodeRid = ByteString.CopyFrom(record.Session.SessionOwnerNodeRid.ToBytes()),
                SessionOwnerNodeGeneration = record.Session.SessionOwnerNodeGeneration,
                SessionOwnerId = record.Session.SessionOwnerId,
                SessionOwnerLeaseGeneration = record.Session.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(record.Session.SessionRid.ToBytes()),
                BindingGeneration = record.Session.BindingGeneration,
                SealResult = (Pb.SessionSealResult)((int)record.SealResult + 1),
            },
        });
    }

    internal static bool TryDecodeSessionRelocationSealed(
        ReadOnlySpan<byte> bytes, out SessionRelocationSealedRecord record, out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationSealed is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectSessionRelocationSealed(body);
        return true;
    }

    internal static byte[] EncodeSessionRelocationRoute(SessionRelocationRouteRecord record)
    {
        if (!IsSessionRelocationRouteSender(record.SenderRole, record.Route.Action))
            throw new ArgumentOutOfRangeException(nameof(record));
        return EncodeInfrastructureRecord(new()
        {
            SessionRelocationRoute = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
                ActorId = record.Actor.ActorId,
                ActorObjectGeneration = record.Actor.ObjectGeneration,
                SessionOwnerNodeRid = ByteString.CopyFrom(record.Session.SessionOwnerNodeRid.ToBytes()),
                SessionOwnerNodeGeneration = record.Session.SessionOwnerNodeGeneration,
                SessionOwnerId = record.Session.SessionOwnerId,
                SessionOwnerLeaseGeneration = record.Session.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(record.Session.SessionRid.ToBytes()),
                BindingGeneration = record.Session.BindingGeneration,
                Route = record.Route.Action == SessionRelocationRouteAction.Commit
                    ? new() { Case1 = new()
                    {
                        PreviousAuthorityOwnerGeneration = record.Route.PreviousAuthorityOwnerGeneration,
                        TargetAuthorityOwnerGeneration = record.Route.TargetAuthorityOwnerGeneration,
                        TargetNodeRid = ByteString.CopyFrom(record.Route.TargetNodeRid.ToBytes()),
                        TargetNodeGeneration = record.Route.TargetNodeGeneration,
                        TargetOwnerLeaseGeneration = record.Route.TargetOwnerLeaseGeneration,
                    } }
                    : new() { Case2 = new() { CurrentAuthorityOwnerGeneration = record.Route.CurrentAuthorityOwnerGeneration } },
            },
        });
    }

    internal static bool TryDecodeSessionRelocationRoute(
        ReadOnlySpan<byte> bytes, out SessionRelocationRouteRecord record, out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.SessionRelocationRoute is not { } body)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (!TryProjectSessionRelocationRoute(body, out record))
        {
            error = DecodeError.InvalidField;
            return false;
        }
        return true;
    }

    internal static SessionRelocationSealRecord ProjectSessionRelocationSeal(Pb.SessionRelocationSeal body) =>
        new(
            new(body.Relocation.High, body.Relocation.Low),
            ProjectRelocationCoordinator(body.Coordinator),
            (byte)(body.SenderRole - 1),
            ProjectSessionActorFence(body.Actor),
            new(RoutingId.From(body.SessionOwnerNodeRid.Span), body.SessionOwnerNodeGeneration, body.SessionOwnerId,
                body.SessionOwnerLeaseGeneration, RoutingId.From(body.SessionRid.Span), body.BindingGeneration),
            RoutingId.From(body.TargetNodeRid.Span), body.TargetNodeGeneration
        );

    internal static SessionRelocationSealedRecord ProjectSessionRelocationSealed(Pb.SessionRelocationSealed body) =>
        new(
            new(body.Relocation.High, body.Relocation.Low),
            ProjectRelocationCoordinator(body.Coordinator),
            ProjectSessionActorFence(body.Actor),
            new(RoutingId.From(body.SessionOwnerNodeRid.Span), body.SessionOwnerNodeGeneration, body.SessionOwnerId,
                body.SessionOwnerLeaseGeneration, RoutingId.From(body.SessionRid.Span), body.BindingGeneration),
            (ServiceWirePilotCodec.SessionSealResult)((int)body.SealResult - 1)
        );

    internal static bool TryProjectSessionRelocationRoute(Pb.SessionRelocationRoute body,
        out SessionRelocationRouteRecord record)
    {
        record = default;
        var role = (byte)(body.SenderRole - 1);
        var action = body.Route.Case1 is null ? SessionRelocationRouteAction.Abort : SessionRelocationRouteAction.Commit;
        if (!IsSessionRelocationRouteSender(role, action))
            return false;
        var update = body.Route.Case1 is { } commit
            ? SessionRelocationRouteUpdateRecord.Commit(commit.PreviousAuthorityOwnerGeneration,
                commit.TargetAuthorityOwnerGeneration, RoutingId.From(commit.TargetNodeRid.Span),
                commit.TargetNodeGeneration, commit.TargetOwnerLeaseGeneration)
            : SessionRelocationRouteUpdateRecord.Abort(body.Route.Case2.CurrentAuthorityOwnerGeneration);
        record = new(
            new(body.Relocation.High, body.Relocation.Low),
            ProjectRelocationCoordinator(body.Coordinator),
            role,
            new(body.ActorId, body.ActorObjectGeneration),
            new(RoutingId.From(body.SessionOwnerNodeRid.Span), body.SessionOwnerNodeGeneration, body.SessionOwnerId,
                body.SessionOwnerLeaseGeneration, RoutingId.From(body.SessionRid.Span), body.BindingGeneration),
            update
        );
        return true;
    }

    private static bool IsSessionRelocationRouteSender(byte senderRole, SessionRelocationRouteAction action) =>
        (senderRole, action) is (2, SessionRelocationRouteAction.Commit) or (1, SessionRelocationRouteAction.Abort);

    private static SessionActorRouteFenceRecord ProjectSessionActorFence(Pb.ActorRouteFence actor) =>
        new(new(actor.ActorId, actor.ActorObjectGeneration), RoutingId.From(actor.TargetNodeRid.Span),
            actor.TargetNodeGeneration, actor.ExpectedAuthorityOwnerGeneration, actor.ExpectedOwnerLeaseGeneration);

    private static Pb.ActorRouteFence ToWireActorRouteFence(string actorId, ulong generation, RoutingId nodeRid,
        ulong nodeGeneration, ulong authorityGeneration, ulong leaseGeneration) =>
        new()
        {
            ActorId = actorId,
            ActorObjectGeneration = generation,
            TargetNodeRid = ByteString.CopyFrom(nodeRid.ToBytes()),
            TargetNodeGeneration = nodeGeneration,
            ExpectedAuthorityOwnerGeneration = authorityGeneration,
            ExpectedOwnerLeaseGeneration = leaseGeneration,
        };

    private static byte[] EncodeInfrastructureRecord(Pb.ServiceRecord wire, Pb.MeshOperationKind? originalOperationKind = null)
    {
        var context = new ValidatorContext { FrameCount = 1, OriginalOperationKind = (int?)originalOperationKind };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentOutOfRangeException(nameof(wire), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }
}
