using Google.Protobuf;
using Wire = Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    /// <summary>
    /// The Actor authority fence carried by the one-way bound-session
    /// replacement notification. It authenticates the transport source; the
    /// receiver never uses it to locate its local Actor binding.
    /// </summary>
    internal readonly record struct BoundSessionReplacedActorAuthority(
        string ActorId,
        ulong ObjectGeneration,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong ExpectedAuthorityOwnerGeneration,
        ulong ExpectedOwnerLeaseGeneration
    );

    /// <summary>
    /// The exact retired session owner identity. Every field participates in
    /// the receiver lifecycle fence.
    /// </summary>
    internal readonly record struct BoundSessionReplacedRetiredSession(
        RoutingId SessionOwnerNodeRid,
        ulong SessionOwnerNodeGeneration,
        string SessionOwnerId,
        ulong SessionOwnerLeaseGeneration,
        RoutingId SessionRid,
        ulong RetiredBindingGeneration
    );

    internal readonly record struct BoundSessionReplacedRecord(
        BoundSessionReplacedActorAuthority ActorAuthority,
        BoundSessionReplacedRetiredSession RetiredSession
    );

    internal static byte[] EncodeBoundSessionReplaced(BoundSessionReplacedRecord record)
    {
        var actor = record.ActorAuthority;
        var session = record.RetiredSession;
        return EncodeInfrastructureRecord(new()
        {
            BoundSessionReplaced = new()
            {
                ActorAuthority = ToWireActorRouteFence(actor.ActorId, actor.ObjectGeneration, actor.TargetNodeRid,
                    actor.TargetNodeGeneration, actor.ExpectedAuthorityOwnerGeneration, actor.ExpectedOwnerLeaseGeneration),
                RetiredSession = ToWireRetiredSessionFence(session.SessionOwnerNodeRid, session.SessionOwnerNodeGeneration,
                    session.SessionOwnerId, session.SessionOwnerLeaseGeneration, session.SessionRid, session.RetiredBindingGeneration),
            },
        });
    }

    internal static bool TryDecodeBoundSessionReplaced(ReadOnlySpan<byte> bytes,
        out BoundSessionReplacedRecord record, out DecodeError error)
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.BoundSessionReplaced is not { } replaced)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectBoundSessionReplaced(replaced);
        return true;
    }

    internal static BoundSessionReplacedRecord ProjectBoundSessionReplaced(Pb.BoundSessionReplaced replaced)
    {
        var actor = replaced.ActorAuthority;
        var session = replaced.RetiredSession;
        return new(
            new(actor.ActorId, actor.ActorObjectGeneration, RoutingId.From(actor.TargetNodeRid.Span), actor.TargetNodeGeneration,
                actor.ExpectedAuthorityOwnerGeneration, actor.ExpectedOwnerLeaseGeneration),
            new(RoutingId.From(session.SessionOwnerNodeRid.Span), session.SessionOwnerNodeGeneration, session.SessionOwnerId,
                session.SessionOwnerLeaseGeneration, RoutingId.From(session.SessionRid.Span), session.RetiredBindingGeneration)
        );
    }

    private static Pb.RetiredBoundSessionRouteFence ToWireRetiredSessionFence(RoutingId ownerNode,
        ulong ownerNodeGeneration, string ownerId, ulong leaseGeneration, RoutingId session, ulong bindingGeneration) =>
        new()
        {
            SessionOwnerNodeRid = ByteString.CopyFrom(ownerNode.ToBytes()),
            SessionOwnerNodeGeneration = ownerNodeGeneration,
            SessionOwnerId = ownerId,
            SessionOwnerLeaseGeneration = leaseGeneration,
            SessionRid = ByteString.CopyFrom(session.ToBytes()),
            RetiredBindingGeneration = bindingGeneration,
        };

    internal static byte[] EncodeBoundSessionBind(Wire.BoundSessionBind38 request) =>
        EncodeInfrastructureRecord(new()
        {
            BoundSessionBind = new()
            {
                Correlation = request.Correlation.Value,
                Actor = ToWireActorRouteFence(request.Actor.Actor.ActorId.Value, request.Actor.Actor.ObjectGeneration.Value,
                    request.Actor.TargetNodeRid.RoutingId, request.Actor.TargetNodeGeneration.Value,
                    request.Actor.ExpectedAuthorityOwnerGeneration.Value, request.Actor.ExpectedOwnerLeaseGeneration.Value),
                SessionRid = ByteString.CopyFrom(request.SessionRid.Value),
                Binding = request.Binding switch
                {
                    Wire.BoundSessionBindingTransitionCase0 bound => new()
                    {
                        Case1 = new() { BindingGeneration = bound.BindingGeneration.Value },
                    },
                    Wire.BoundSessionBindingTransitionCase1 retired => new()
                    {
                        Case2 = new() { RetiredBindingGeneration = retired.RetiredBindingGeneration.Value },
                    },
                    _ => throw new ArgumentOutOfRangeException(nameof(request)),
                },
            },
        });

    internal static Wire.BoundSessionBind38 ProjectBoundSessionBind(Pb.BoundSessionBind request)
    {
        var actor = request.Actor;
        return new(0, new(request.Correlation),
            new(new(new(actor.ActorId), new(actor.ActorObjectGeneration)), new(RoutingId.From(actor.TargetNodeRid.Span)),
                new(actor.TargetNodeGeneration), new(actor.ExpectedAuthorityOwnerGeneration), new(actor.ExpectedOwnerLeaseGeneration)),
            new(RoutingId.From(request.SessionRid.Span)),
            request.Binding.Case1 is { } bound
                ? new Wire.BoundSessionBindingTransitionCase0(Wire.BoundSessionBindingState.Active, new(bound.BindingGeneration))
                : new Wire.BoundSessionBindingTransitionCase1(Wire.BoundSessionBindingState.Tombstone,
                    new(request.Binding.Case2.RetiredBindingGeneration))
        );
    }

    internal static byte[] EncodeBoundSessionClose(Wire.BoundSessionClose54 request)
    {
        var session = request.Session;
        return EncodeInfrastructureRecord(new()
        {
            BoundSessionClose = new()
            {
                Correlation = request.Correlation.Value,
                ActorId = request.Actor.ActorId.Value,
                ActorObjectGeneration = request.Actor.ObjectGeneration.Value,
                Session = ToWireRetiredSessionFence(session.SessionOwnerNodeRid.RoutingId, session.SessionOwnerNodeGeneration.Value,
                    session.SessionOwnerId.Value, session.SessionOwnerLeaseGeneration.Value, session.SessionRid.RoutingId,
                    session.RetiredBindingGeneration.Value),
            },
        });
    }

    internal static Wire.BoundSessionClose54 ProjectBoundSessionClose(Pb.BoundSessionClose request)
    {
        var session = request.Session;
        return new(0, new(request.Correlation), new(new(request.ActorId), new(request.ActorObjectGeneration)),
            new(new(RoutingId.From(session.SessionOwnerNodeRid.Span)), new(session.SessionOwnerNodeGeneration),
                new(session.SessionOwnerId), new(session.SessionOwnerLeaseGeneration), new(RoutingId.From(session.SessionRid.Span)),
                new(session.RetiredBindingGeneration)));
    }

    internal static Pb.MeshOperationKind BoundSessionOperationKind(Wire.BoundSessionBind38 request) =>
        request.Binding is Wire.BoundSessionBindingTransitionCase0
            ? Pb.MeshOperationKind.StreamBind
            : Pb.MeshOperationKind.StreamUnbind;

    internal static byte[] EncodeBoundSessionTerminal(Wire.Reply20 reply, Pb.MeshOperationKind originalOperationKind)
    {
        var terminal = new Pb.Reply
        {
            Correlation = reply.Correlation.Value,
            TerminalResult = (Pb.RequestTerminalResult)((int)reply.TerminalResult + 1),
            Tail = reply.Tail switch
            {
                Wire.RequestSpecificTailCase2 bound => new()
                {
                    Case3 = new()
                    {
                        BindingGeneration = bound.BindingGeneration.Value,
                        AuthorityOwnerGeneration = bound.AuthorityOwnerGeneration.Value,
                    },
                },
                Wire.RequestSpecificTailCase3 rejected =>
                    new() { Case4 = new() { RejectionMessage = rejected.RejectionMessage.Value } },
                Wire.RequestSpecificTailOtherwise => new() { OtherwiseCase = new() },
                _ => throw new ArgumentOutOfRangeException(nameof(reply)),
            },
        };
        if ((int)reply.FailureCode != 0)
            terminal.FailureCode = (Pb.FrameworkErrorCode)((int)reply.FailureCode + 1);
        return EncodeInfrastructureRecord(new() { Reply = terminal }, originalOperationKind);
    }

    internal static bool TryDecodeBoundSessionTerminal(
        ReadOnlySpan<byte> bytes, Pb.MeshOperationKind originalOperationKind, out Wire.Reply20 reply)
    {
        reply = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out _, originalOperationKind: originalOperationKind)
            || wire.Reply is not { } terminal)
            return false;
        reply = new(0, new(terminal.Correlation), (Wire.RequestTerminalResult)((int)terminal.TerminalResult - 1),
            terminal.HasFailureCode ? (Wire.FrameworkErrorCode)((int)terminal.FailureCode - 1) : default,
            terminal.Tail switch
            {
                { Case3: { } bound } => new Wire.RequestSpecificTailCase2(new(bound.BindingGeneration), new(bound.AuthorityOwnerGeneration)),
                { Case4: { } rejected } => new Wire.RequestSpecificTailCase3(new(rejected.RejectionMessage)),
                _ => new Wire.RequestSpecificTailOtherwise(),
            },
            null
        );
        return true;
    }
}
