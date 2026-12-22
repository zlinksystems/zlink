using Google.Protobuf;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal static byte[] EncodeUserSpotCreate(UserSpotCreateOperation operation)
    {
        if (
            !ZLinkSpotId.IsValid(operation.SpotId)
            || string.IsNullOrWhiteSpace(operation.StableType)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        return EncodeCreationRequest(
            new()
            {
                UserSpotCreate = new()
                {
                    Correlation = operation.Correlation,
                    Operation = new()
                    {
                        High = operation.OperationId.High,
                        Low = operation.OperationId.Low,
                    },
                    SourceNodeRid = ByteString.CopyFrom(operation.SourceNodeRid.ToBytes()),
                    SourceNodeGeneration = operation.SourceNodeGeneration,
                    SpotId = operation.SpotId,
                    StableType = operation.StableType,
                    Reservation = ToWireReservation(operation.Reservation),
                    DeadlineUnixMs = operation.DeadlineUnixMs,
                },
            }
        );
    }

    internal static byte[] EncodeUserSpotClose(UserSpotCloseOperation operation)
    {
        var target = operation.Target;
        if (
            !ZLinkSpotId.IsValid(target.SpotId)
            || string.IsNullOrWhiteSpace(target.ExpectedStoreVersion)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        return EncodeCreationRequest(
            new()
            {
                UserSpotClose = new()
                {
                    Correlation = operation.Correlation,
                    Operation = new()
                    {
                        High = operation.OperationId.High,
                        Low = operation.OperationId.Low,
                    },
                    SourceNodeRid = ByteString.CopyFrom(operation.SourceNodeRid.ToBytes()),
                    SourceNodeGeneration = operation.SourceNodeGeneration,
                    Target = new()
                    {
                        SpotId = target.SpotId,
                        SpotObjectGeneration = target.ObjectGeneration,
                        TargetNodeRid = ByteString.CopyFrom(target.TargetNodeRid.ToBytes()),
                        TargetNodeGeneration = target.TargetNodeGeneration,
                        ExpectedAuthorityOwnerGeneration = target.AuthorityOwnerGeneration,
                        ExpectedStoreVersion = target.ExpectedStoreVersion,
                    },
                    DeadlineUnixMs = operation.DeadlineUnixMs,
                },
            }
        );
    }

    internal static byte[] EncodeActorCreate(ActorCreateOperation operation)
    {
        if (
            string.IsNullOrEmpty(operation.ActorId)
            || string.IsNullOrWhiteSpace(operation.StableType)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
        return EncodeCreationRequest(
            new()
            {
                ActorCreate = new()
                {
                    Correlation = operation.Correlation,
                    Operation = new()
                    {
                        High = operation.OperationId.High,
                        Low = operation.OperationId.Low,
                    },
                    SourceNodeRid = ByteString.CopyFrom(operation.SourceNodeRid.ToBytes()),
                    SourceNodeGeneration = operation.SourceNodeGeneration,
                    ActorId = operation.ActorId,
                    StableType = operation.StableType,
                    Reservation = ToWireReservation(operation.Reservation),
                    DeadlineUnixMs = operation.DeadlineUnixMs,
                },
            }
        );
    }

    private static byte[] EncodeCreationRequest(Pb.ServiceRecord request)
    {
        if (ServiceWireValidator.Validate(request, new ValidatorContext()) is { } error)
            throw new ArgumentException(
                $"Invalid creation request at {error.Field} ({error.Rule})."
            );
        return request.ToByteArray();
    }

    internal static ActorCreateOperationRecord ProjectActorCreateOperation(Pb.ActorCreate body) =>
        new(
            new ActorCreateOperation(
                body.Correlation,
                new(body.Operation.High, body.Operation.Low),
                RoutingId.From(body.SourceNodeRid.Span),
                body.SourceNodeGeneration,
                body.ActorId,
                body.StableType,
                ProjectReservation(body.Reservation),
                body.DeadlineUnixMs
            )
        );

    internal static UserSpotOperationRecord ProjectUserSpotOperation(Pb.ServiceRecord wire)
    {
        if (wire.UserSpotCreate is { } create)
            return new(
                WireCommand.UserSpotCreate,
                new(
                    create.Correlation,
                    new(create.Operation.High, create.Operation.Low),
                    RoutingId.From(create.SourceNodeRid.Span),
                    create.SourceNodeGeneration,
                    create.SpotId,
                    create.StableType,
                    ProjectReservation(create.Reservation),
                    create.DeadlineUnixMs
                ),
                default
            );
        var close = wire.UserSpotClose!;
        return new(
            WireCommand.UserSpotClose,
            default,
            new(
                close.Correlation,
                new(close.Operation.High, close.Operation.Low),
                RoutingId.From(close.SourceNodeRid.Span),
                close.SourceNodeGeneration,
                new(
                    close.Target.SpotId,
                    close.Target.SpotObjectGeneration,
                    RoutingId.From(close.Target.TargetNodeRid.Span),
                    close.Target.TargetNodeGeneration,
                    close.Target.ExpectedAuthorityOwnerGeneration,
                    close.Target.ExpectedStoreVersion
                ),
                close.DeadlineUnixMs
            )
        );
    }

    private static Pb.ObjectReservationFence ToWireReservation(ObjectReservationFence value)
    {
        if (
            string.IsNullOrWhiteSpace(value.ReservationId)
            || string.IsNullOrWhiteSpace(value.ExpectedStoreVersion)
            || string.IsNullOrWhiteSpace(value.TargetOwnerId)
        )
            throw new ArgumentOutOfRangeException(nameof(value));
        return new()
        {
            ReservationId = value.ReservationId,
            ExpectedStoreVersion = value.ExpectedStoreVersion,
            ObjectGeneration = value.ObjectGeneration,
            AuthorityOwnerGeneration = value.AuthorityOwnerGeneration,
            TargetNodeRid = ByteString.CopyFrom(value.TargetNodeRid.ToBytes()),
            TargetNodeGeneration = value.TargetNodeGeneration,
            TargetOwnerId = value.TargetOwnerId,
            TargetOwnerLeaseGeneration = value.TargetOwnerLeaseGeneration,
            PendingCapacityDelta = value.PendingCapacityDelta,
        };
    }

    private static ObjectReservationFence ProjectReservation(Pb.ObjectReservationFence value) =>
        new(
            value.ReservationId,
            value.ExpectedStoreVersion,
            value.ObjectGeneration,
            value.AuthorityOwnerGeneration,
            RoutingId.From(value.TargetNodeRid.Span),
            value.TargetNodeGeneration,
            value.TargetOwnerId,
            value.TargetOwnerLeaseGeneration,
            value.PendingCapacityDelta
        );

    internal static byte[] EncodeUserSpotCreateReply(
        ulong correlation,
        RequestResult result,
        Pb.FrameworkErrorCode failureCode,
        UserSpotCreateCompletion? completion,
        long? payloadBytes = null
    )
    {
        if (completion is { } value && !ZLinkSpotId.IsValid(value.SpotId))
            throw new ArgumentOutOfRangeException(nameof(completion));
        return EncodeInstanceSpotReply(
            correlation,
            result,
            (uint)failureCode,
            payloadBytes,
            Pb.MeshOperationKind.UserSpotCreate,
            completion is { } created
                ? new()
                {
                    Case5 = new()
                    {
                        CreateResult = SpotCreationResults.ToWire(created.Result),
                        SpotId = created.SpotId,
                        SpotObjectGeneration = created.ObjectGeneration,
                    },
                }
                : null
        );
    }

    internal static byte[] EncodeUserSpotCloseReply(
        ulong correlation,
        RequestResult result,
        Pb.FrameworkErrorCode failureCode,
        UserSpotCloseCompletion? completion,
        long? payloadBytes = null
    ) =>
        EncodeInstanceSpotReply(
            correlation,
            result,
            (uint)failureCode,
            payloadBytes,
            Pb.MeshOperationKind.UserSpotClose,
            completion is { } value ? new() { Case6 = new() { Closed = value.Closed } } : null
        );

    internal static byte[] EncodeActorCreateReply(
        ulong correlation,
        RequestResult result,
        Pb.FrameworkErrorCode failureCode,
        ActorCreateCompletion? completion,
        long? payloadBytes = null
    )
    {
        if (
            completion is { } value
            && (value.Result == ActorCreateResult.Rejected) != (value.Actor == default)
        )
            throw new ArgumentOutOfRangeException(nameof(completion));
        return EncodeInstanceSpotReply(
            correlation,
            result,
            (uint)failureCode,
            payloadBytes,
            Pb.MeshOperationKind.ActorCreate,
            completion is { } created
                ? new()
                {
                    Case7 = new()
                    {
                        Creation = ZLinkActorCreationTerminalCodec.ToWireCompletion(created),
                    },
                }
                : null
        );
    }

    internal static bool TryDecodeCreationReply(
        IReadOnlyList<Message> parts,
        MeshOperationKind kind,
        string meshName,
        RoutingId targetNodeRid,
        out ReplyRecord reply,
        out MeshRecordPayload? completion,
        out DecodeError error
    ) =>
        TryDecodeCreationReply(
            parts,
            kind,
            meshName,
            targetNodeRid,
            out reply,
            out completion,
            out error,
            out _
        );

    internal static bool TryDecodeCreationReply(
        IReadOnlyList<Message> parts,
        MeshOperationKind kind,
        string meshName,
        RoutingId targetNodeRid,
        out ReplyRecord reply,
        out MeshRecordPayload? completion,
        out DecodeError error,
        out ZLinkRecordView record
    )
    {
        reply = default;
        completion = null;
        error = DecodeError.TruncatedField;
        var originalKind = kind switch
        {
            MeshOperationKind.UserSpotCreate => Pb.MeshOperationKind.UserSpotCreate,
            MeshOperationKind.UserSpotClose => Pb.MeshOperationKind.UserSpotClose,
            MeshOperationKind.ActorCreate => Pb.MeshOperationKind.ActorCreate,
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        };
        if (!TryDecodeWireRecord(parts, out var wire, out record, out error, originalKind))
            return false;
        if (
            wire.Reply is not { } body
            || (
                body.PayloadDescriptor is { } descriptor
                && !IsFrameworkMultipartDescriptor(descriptor)
            )
        )
        {
            error = DecodeError.InvalidField;
            return false;
        }

        try
        {
            completion = body.Tail switch
            {
                { Case5: { } created } => new UserSpotCreateCompletion(
                    SpotCreationResults.FromWire(created.CreateResult),
                    created.SpotId,
                    created.SpotObjectGeneration
                ),
                { Case6: { } closed } => new UserSpotCloseCompletion(closed.Closed),
                { Case7: { } actor } => ProjectActorCreateCompletion(
                    actor.Creation,
                    meshName,
                    targetNodeRid
                ),
                _ => null,
            };
        }
        catch (ArgumentException)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        reply = new(
            body.Correlation,
            (int)FromWireRequestResult(body.TerminalResult),
            (uint)body.FailureCode
        );
        record = record with { HasPayload = body.PayloadDescriptor is not null };
        return true;
    }

    private static ActorCreateCompletion ProjectActorCreateCompletion(
        Pb.ActorCreateTerminal wire,
        string meshName,
        RoutingId targetNodeRid
    )
    {
        var value = ZLinkActorCreationTerminalCodec.ProjectCompletion(wire)!;
        return new(
            value.Result,
            value.Result == ActorCreateResult.Rejected
                ? default
                : new ActorRef(value.ActorId, value.ObjectGeneration, meshName, targetNodeRid)
        );
    }
}
