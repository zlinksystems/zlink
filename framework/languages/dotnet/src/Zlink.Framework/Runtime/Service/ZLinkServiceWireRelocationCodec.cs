using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal readonly record struct RelocationWireId(ulong High, ulong Low)
    {
        internal bool IsEmpty => High == 0 && Low == 0;
    }

    internal readonly record struct RelocationCoordinatorFence(
        string OwnerId,
        ulong LeaseGeneration,
        RoutingId NodeRid,
        ulong NodeGeneration,
        string ExpectedAuthorityStoreVersion
    );

    internal readonly record struct RequestSourceFence(
        string OwnerId,
        ulong LeaseGeneration,
        RoutingId NodeRid,
        ulong NodeGeneration
    )
    {
        /// <summary>
        /// Session-Actor binding §4: the receiving Session owner compares the identity
        /// carried by command 42, 51 or 54 with its current values exactly.
        /// </summary>
        internal bool IdentifiesSessionOwner(
            RoutingId nodeRid,
            ulong nodeGeneration,
            string ownerId,
            ulong leaseGeneration
        ) =>
            NodeRid == nodeRid
            && NodeGeneration == nodeGeneration
            && string.Equals(OwnerId, ownerId, StringComparison.Ordinal)
            && LeaseGeneration == leaseGeneration;
    }

    internal readonly record struct ReplyRelayRecord(
        MeshOperationId OperationId,
        ulong ReplyRouteId,
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        ulong ParticipantId,
        ulong Sequence,
        uint TerminalResult,
        ServiceWireConstants.FrameworkErrorCode FailureCode
    );

    internal readonly record struct ReplyRelayAckRecord(
        RelocationWireId RelocationId,
        RelocationCoordinatorFence Coordinator,
        MeshOperationId OperationId,
        ulong ReplyRouteId,
        RequestSourceFence RequestSource,
        byte Status
    );

    internal static byte[] EncodeReplyRelay(ReplyRelayRecord record, long? payloadBytes = null)
    {
        var relay = new Pb.ReplyRelay
        {
            Operation = new() { High = record.OperationId.High, Low = record.OperationId.Low },
            ReplyRouteId = record.ReplyRouteId,
            Context = new()
            {
                Case2 = new()
                {
                    Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                    TargetAttemptGeneration = record.TargetAttemptGeneration,
                    Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                    ParticipantId = record.ParticipantId,
                    Sequence = record.Sequence,
                },
            },
            TerminalResult = (Pb.RequestTerminalResult)(record.TerminalResult + 1),
            PayloadDescriptor = payloadBytes.HasValue ? FrameworkMultipartDescriptor() : null,
        };
        if (record.FailureCode != ServiceWireConstants.FrameworkErrorCode.None)
            relay.FailureCode = (Pb.FrameworkErrorCode)((uint)record.FailureCode + 1);

        var wire = new Pb.ServiceRecord { ReplyRelay = relay };
        var context = new ValidatorContext
        {
            FrameCount = payloadBytes.HasValue ? 2 : 1,
            PayloadBytes = payloadBytes,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeReplyRelay(
        ReadOnlySpan<byte> bytes,
        out ReplyRelayRecord record,
        out DecodeError error,
        long? payloadBytes = null
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, payloadBytes.HasValue ? 2 : 1, out var wire, out error, payloadBytes))
            return false;
        if (wire.ReplyRelay is not { } relay || !TryProjectReplyRelay(relay, out record))
        {
            error = DecodeError.InvalidField;
            return false;
        }
        return true;
    }

    internal static bool TryProjectReplyRelay(Pb.ReplyRelay relay, out ReplyRelayRecord record)
    {
        record = default;
        if (relay.Context.Case2 is not { } context
            || (relay.PayloadDescriptor is { } descriptor && !IsFrameworkMultipartDescriptor(descriptor)))
            return false;

        record = new(
            new(relay.Operation.High, relay.Operation.Low),
            relay.ReplyRouteId,
            new(context.Relocation.High, context.Relocation.Low),
            context.TargetAttemptGeneration,
            ProjectRelocationCoordinator(context.Coordinator),
            context.ParticipantId,
            context.Sequence,
            (uint)relay.TerminalResult - 1,
            relay.HasFailureCode ? (ServiceWireConstants.FrameworkErrorCode)((uint)relay.FailureCode - 1) : default
        );
        return true;
    }

    internal static byte[] EncodeReplyRelayAck(ReplyRelayAckRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            ReplyRelayAck = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                Operation = new() { High = record.OperationId.High, Low = record.OperationId.Low },
                ReplyRouteId = record.ReplyRouteId,
                RequestSource = new()
                {
                    SourceOwnerId = record.RequestSource.OwnerId,
                    SourceOwnerLeaseGeneration = record.RequestSource.LeaseGeneration,
                    SourceNodeRid = ByteString.CopyFrom(record.RequestSource.NodeRid.ToBytes()),
                    SourceNodeGeneration = record.RequestSource.NodeGeneration,
                },
                Status = (Pb.ReplyRelayAckStatus)(record.Status + 1),
            },
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeReplyRelayAck(
        ReadOnlySpan<byte> bytes,
        out ReplyRelayAckRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.ReplyRelayAck is not { } ack)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectReplyRelayAck(ack);
        return true;
    }

    internal static ReplyRelayAckRecord ProjectReplyRelayAck(Pb.ReplyRelayAck ack) =>
        new(
            new(ack.Relocation.High, ack.Relocation.Low),
            ProjectRelocationCoordinator(ack.Coordinator),
            new(ack.Operation.High, ack.Operation.Low),
            ack.ReplyRouteId,
            new(
                ack.RequestSource.SourceOwnerId,
                ack.RequestSource.SourceOwnerLeaseGeneration,
                RoutingId.From(ack.RequestSource.SourceNodeRid.Span),
                ack.RequestSource.SourceNodeGeneration
            ),
            (byte)((int)ack.Status - 1)
        );

    private static ServiceWirePilotCodec.OperationId ToGenerated(MeshOperationId value) =>
        new(value.High, value.Low);

    private static MeshOperationId FromGenerated(ServiceWirePilotCodec.OperationId value) =>
        new(value.High, value.Low);

    private static ServiceWirePilotCodec.RelocationId ToGenerated(RelocationWireId value) =>
        new(value.High, value.Low);

    private static RelocationWireId FromGenerated(ServiceWirePilotCodec.RelocationId value) =>
        new(value.High, value.Low);

    private static ServiceWirePilotCodec.CoordinatorFence ToGenerated(
        RelocationCoordinatorFence value
    ) =>
        new(
            value.OwnerId,
            value.LeaseGeneration,
            value.NodeRid.ToBytes().ToArray(),
            value.NodeGeneration,
            value.ExpectedAuthorityStoreVersion
        );

    private static RelocationCoordinatorFence FromGenerated(
        ServiceWirePilotCodec.CoordinatorFence value
    ) =>
        new(
            value.CoordinatorOwnerId,
            value.CoordinatorLeaseGeneration,
            RoutingId.From(value.CoordinatorNodeRid),
            value.CoordinatorNodeGeneration,
            value.ExpectedAuthorityStoreVersion
        );

    private static ServiceWirePilotCodec.RequestSourceFence ToGenerated(RequestSourceFence value) =>
        new(
            value.OwnerId,
            value.LeaseGeneration,
            value.NodeRid.ToBytes().ToArray(),
            value.NodeGeneration
        );

    private static RequestSourceFence FromGenerated(
        ServiceWirePilotCodec.RequestSourceFence value
    ) =>
        new(
            value.SourceOwnerId,
            value.SourceOwnerLeaseGeneration,
            RoutingId.From(value.SourceNodeRid),
            value.SourceNodeGeneration
        );

    private static ServiceWirePilotCodec.TargetFence ToGenerated(RelocationTargetRecord value) =>
        new(
            value.NodeRid.ToBytes().ToArray(),
            value.NodeGeneration,
            value.OwnerId,
            value.OwnerLeaseGeneration
        );

    private static RelocationTargetRecord FromGenerated(ServiceWirePilotCodec.TargetFence value) =>
        new(
            RoutingId.From(value.TargetNodeRid),
            value.TargetNodeGeneration,
            value.TargetOwnerId,
            value.TargetOwnerLeaseGeneration
        );

    private static ServiceWirePilotCodec.RelocationObjectIdentity ToGenerated(
        RelocationObjectRecord value
    )
    {
        if (
            value.Kind is < 1 or > 3
            || value.ObjectGeneration == 0
            || string.IsNullOrEmpty(value.ObjectId)
            || value.Kind != 3 && value.ExpectedAuthorityOwnerGeneration == 0
            || value.Kind == 3
                && (
                    string.IsNullOrEmpty(value.StableType)
                    || value.ExpectedAuthorityOwnerGeneration != 0
                )
        )
            throw new ArgumentOutOfRangeException(nameof(value));
        return value.Kind switch
        {
            1 => new ServiceWirePilotCodec.RelocationActorIdentity(
                value.ObjectId,
                value.ObjectGeneration,
                value.ExpectedAuthorityOwnerGeneration
            ),
            2 => new ServiceWirePilotCodec.RelocationUserSpotIdentity(
                value.ObjectId,
                value.ObjectGeneration,
                value.ExpectedAuthorityOwnerGeneration
            ),
            3 => new ServiceWirePilotCodec.RelocationInstanceSpotIdentity(
                value.StableType,
                value.ObjectId,
                value.ObjectGeneration
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(value)),
        };
    }

    private static RelocationObjectRecord FromGenerated(
        ServiceWirePilotCodec.RelocationObjectIdentity value
    ) =>
        value switch
        {
            ServiceWirePilotCodec.RelocationActorIdentity actor => new(
                1,
                string.Empty,
                actor.ActorId,
                actor.ObjectGeneration,
                actor.ExpectedAuthorityOwnerGeneration
            ),
            ServiceWirePilotCodec.RelocationUserSpotIdentity spot => new(
                2,
                string.Empty,
                spot.SpotId,
                spot.ObjectGeneration,
                spot.ExpectedAuthorityOwnerGeneration
            ),
            ServiceWirePilotCodec.RelocationInstanceSpotIdentity spot => new(
                3,
                spot.InstanceType,
                spot.SpotId,
                spot.ObjectGeneration,
                0
            ),
            _ => throw new InvalidDataException("Unknown relocation object identity."),
        };

    private static ServiceWirePilotCodec.RelocationRole ToGeneratedRole(byte value) =>
        value switch
        {
            1 => ServiceWirePilotCodec.RelocationRole.Source,
            2 => ServiceWirePilotCodec.RelocationRole.Target,
            3 => ServiceWirePilotCodec.RelocationRole.Coordinator,
            _ => throw new ArgumentOutOfRangeException(nameof(value)),
        };

    private static byte FromGeneratedRole(ServiceWirePilotCodec.RelocationRole value) =>
        value switch
        {
            ServiceWirePilotCodec.RelocationRole.Source => 1,
            ServiceWirePilotCodec.RelocationRole.Target => 2,
            ServiceWirePilotCodec.RelocationRole.Coordinator => 3,
            _ => throw new InvalidDataException("Unknown relocation role."),
        };

    private static void ValidateOperation(MeshOperationId operation)
    {
        if (operation.High == 0 && operation.Low == 0)
            throw new ArgumentOutOfRangeException(nameof(operation));
    }

    private static bool IsTerminalFailureValid(
        uint terminalResult,
        ServiceWireConstants.FrameworkErrorCode failureCode
    ) => ServiceWireConstants.ValidTerminalFailure(terminalResult, (uint)failureCode);

    private static void ValidateCoordinator(RelocationCoordinatorFence fence)
    {
        ArgumentException.ThrowIfNullOrEmpty(fence.OwnerId);
        ArgumentException.ThrowIfNullOrEmpty(fence.ExpectedAuthorityStoreVersion);
        if (fence.LeaseGeneration == 0 || fence.NodeRid.IsEmpty || fence.NodeGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(fence));
    }

    private static void ValidateRequestSource(RequestSourceFence fence)
    {
        ArgumentException.ThrowIfNullOrEmpty(fence.OwnerId);
        if (fence.LeaseGeneration == 0 || fence.NodeRid.IsEmpty || fence.NodeGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(fence));
    }

    private static bool TryRelocationId(ref WireReader reader, out RelocationWireId relocation)
    {
        relocation = default;
        if (!reader.TryU64(out var high) || !reader.TryU64(out var low) || high == 0 && low == 0)
            return false;
        relocation = new RelocationWireId(high, low);
        return true;
    }
}
