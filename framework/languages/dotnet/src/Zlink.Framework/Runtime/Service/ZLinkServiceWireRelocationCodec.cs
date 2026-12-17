using Google.Protobuf;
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
        Pb.FrameworkErrorCode FailureCode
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
                    Relocation = new()
                    {
                        High = record.RelocationId.High,
                        Low = record.RelocationId.Low,
                    },
                    TargetAttemptGeneration = record.TargetAttemptGeneration,
                    Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                    ParticipantId = record.ParticipantId,
                    Sequence = record.Sequence,
                },
            },
            TerminalResult = ToWireRequestResult((RequestResult)record.TerminalResult),
            PayloadDescriptor = payloadBytes.HasValue ? FrameworkMultipartDescriptor() : null,
        };
        if (record.FailureCode != Pb.FrameworkErrorCode.Unspecified)
            relay.FailureCode = record.FailureCode;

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
        if (
            !TryDecodeServiceRecord(
                bytes,
                payloadBytes.HasValue ? 2 : 1,
                out var wire,
                out error,
                payloadBytes
            )
        )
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
        if (
            relay.Context.Case2 is not { } context
            || (
                relay.PayloadDescriptor is { } descriptor
                && !IsFrameworkMultipartDescriptor(descriptor)
            )
        )
            return false;

        record = new(
            new(relay.Operation.High, relay.Operation.Low),
            relay.ReplyRouteId,
            new(context.Relocation.High, context.Relocation.Low),
            context.TargetAttemptGeneration,
            ProjectRelocationCoordinator(context.Coordinator),
            context.ParticipantId,
            context.Sequence,
            (uint)FromWireRequestResult(relay.TerminalResult),
            relay.FailureCode
        );
        return true;
    }

    internal static byte[] EncodeReplyRelayAck(ReplyRelayAckRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            ReplyRelayAck = new()
            {
                Relocation = new()
                {
                    High = record.RelocationId.High,
                    Low = record.RelocationId.Low,
                },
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
                Status = RelayAcknowledgements.ToWire(
                    (ZLinkRelocationReplyCompletionState)record.Status
                ),
            },
        };
        if (
            ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is
            { } error
        )
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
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
            (byte)RelayAcknowledgements.FromWire(ack.Status)
        );
}
