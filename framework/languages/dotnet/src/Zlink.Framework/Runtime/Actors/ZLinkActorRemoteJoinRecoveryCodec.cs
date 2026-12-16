using System.Buffers.Binary;
using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal static class ZLinkActorRemoteJoinRecoveryCodec
{
    internal static ZLinkServiceWireCodec.FrozenRecord Create(
        ZLinkActorRelocationRecoveryRecord value
    )
    {
        ArgumentNullException.ThrowIfNull(value);
        var request = value.Request;
        var savedWork = new Pb.JoinRelocationSavedWork
        {
            Relocation = ToWireId(request.RelocationAggregateId),
            HandoffId = ToWireId(Guid.ParseExact(request.HandoffId, "N")),
            Operation = new() { High = value.OperationIdHigh, Low = value.OperationIdLow },
            Completion = value.CompletionRequested ? new() : null,
            PayloadDescriptor = new()
            {
                PacketName = ServiceWireValidator.CONSTANTS.joinRecoveryPacketName,
                ContentType = ServiceWireValidator.CONSTANTS.joinRecoveryContentType,
            },
        };
        var record = new Pb.FrozenRecord
        {
            Source = new()
            {
                Case1 = new()
                {
                    SourceNodeRid = ByteString.CopyFrom(request.SourceNodeRid),
                    SourceNodeGeneration = request.ActorNodeGeneration,
                    SourceOwnerId = request.RelocationCoordinatorOwnerId ?? "",
                    SourceOwnerLeaseGeneration = request.RelocationCoordinatorLeaseGeneration,
                },
            },
            Body = new() { JoinRelocationSavedWork = savedWork },
        };
        var attachment = new Pb.JoinRelocationSavedWorkPayload
        {
            Metadata = new()
            {
                ActorId = request.ActorId,
                ActorType = request.ActorType,
                SourceSpotId = request.SourceSpotId,
                ActorGeneration = request.ActorGeneration,
                ActorAuthorityOwnerGeneration = request.ActorAuthorityOwnerGeneration,
                ExpectedOwnerLeaseGeneration = request.ExpectedOwnerLeaseGeneration,
                RelocationContentType = request.RelocationContentType,
                RequestContentType = request.RequestContentType,
                ReservationToken = request.ReservationToken,
                ReservedPayloadBytes = checked((ulong)request.ReservedPayloadBytes),
                TargetSpotId = value.TargetSpotId,
                TargetNodeRid = ByteString.CopyFrom(value.TargetNodeRid),
                TargetNodeGeneration = value.TargetNodeGeneration,
                TargetSpotGeneration = value.TargetSpotGeneration,
                TargetAuthorityOwnerGeneration = value.TargetAuthorityOwnerGeneration,
                TargetSpotAuthorityOwnerGeneration = request.TargetSpotAuthorityOwnerGeneration,
                Coordinator = new()
                {
                    CoordinatorOwnerId = request.RelocationCoordinatorOwnerId ?? "",
                    CoordinatorLeaseGeneration = request.RelocationCoordinatorLeaseGeneration,
                    CoordinatorNodeRid = ByteString.CopyFrom(
                        request.RelocationCoordinatorNodeRid ?? []
                    ),
                    CoordinatorNodeGeneration = request.RelocationCoordinatorNodeGeneration,
                    ExpectedAuthorityStoreVersion =
                        request.RelocationCoordinatorExpectedAuthorityStoreVersion ?? "",
                },
                ActorNodeGeneration = request.ActorNodeGeneration,
            },
            Request = ByteString.CopyFrom(request.Request),
            Reply = ByteString.CopyFrom(value.Reply),
        };
        if (value.ReplyContentType is { } replyContentType)
            attachment.ReplyContentType = replyContentType;
        return new(record, attachment.ToByteArray());
    }

    internal static ZLinkActorRelocationRecoveryRecord Decode(ReadOnlySpan<byte> encoded) =>
        Decode(encoded, out _);

    internal static ZLinkActorRelocationRecoveryRecord Decode(
        ReadOnlySpan<byte> encoded,
        out ZLinkActorRelocationSourceFence source
    )
    {
        var (record, attachment) = ReadSavedWork(encoded);
        return Project(record.Head, attachment, out source);
    }

    internal static ZLinkActorRelocationRecoveryRecord Project(
        Pb.FrozenRecord record,
        Pb.JoinRelocationSavedWorkPayload attachment,
        out ZLinkActorRelocationSourceFence source
    )
    {
        var metadata = attachment.Metadata;
        var savedWork = record.Body.JoinRelocationSavedWork;
        var from = record.Source.Case1;
        var sourceRid = from.SourceNodeRid.ToByteArray();
        var targetRid = metadata.TargetNodeRid.ToByteArray();
        var relocation = FromWireId(savedWork.Relocation);
        var handoffId = FromWireId(savedWork.HandoffId).ToString("N");
        var request = new ZLinkRemoteActorJoinRequest(
            metadata.ActorId,
            metadata.ActorType,
            handoffId,
            null,
            null,
            metadata.RelocationContentType,
            ZLinkStandaloneActorRelocationPrecommitCoordinator.DirectTransferReference,
            0,
            relocation,
            1,
            new byte[32],
            metadata.RequestContentType,
            attachment.Request.ToByteArray(),
            [],
            metadata.SourceSpotId,
            sourceRid,
            metadata.ActorGeneration,
            metadata.ActorAuthorityOwnerGeneration,
            ReservationToken: metadata.ReservationToken,
            ReservedPayloadBytes: checked((long)metadata.ReservedPayloadBytes),
            TargetNodeRid: targetRid,
            TargetNodeGeneration: metadata.TargetNodeGeneration,
            TargetSpotGeneration: metadata.TargetSpotGeneration,
            TargetAuthorityOwnerGeneration: metadata.TargetAuthorityOwnerGeneration,
            TargetSpotAuthorityOwnerGeneration: metadata.TargetSpotAuthorityOwnerGeneration,
            RelocationCoordinatorOwnerId: metadata.Coordinator.CoordinatorOwnerId,
            RelocationCoordinatorLeaseGeneration: metadata.Coordinator.CoordinatorLeaseGeneration,
            RelocationCoordinatorNodeRid: metadata.Coordinator.CoordinatorNodeRid.ToByteArray(),
            RelocationCoordinatorNodeGeneration: metadata.Coordinator.CoordinatorNodeGeneration,
            RelocationCoordinatorExpectedAuthorityStoreVersion: metadata
                .Coordinator
                .ExpectedAuthorityStoreVersion,
            ActorNodeGeneration: metadata.ActorNodeGeneration,
            ExpectedOwnerLeaseGeneration: metadata.ExpectedOwnerLeaseGeneration
        );
        source = new(
            from.SourceOwnerId,
            from.SourceOwnerLeaseGeneration,
            RoutingId.From(sourceRid),
            from.SourceNodeGeneration
        );
        return new(
            request,
            metadata.TargetSpotId,
            targetRid,
            metadata.TargetNodeGeneration,
            metadata.TargetSpotGeneration,
            metadata.TargetAuthorityOwnerGeneration,
            savedWork.Operation.High,
            savedWork.Operation.Low,
            attachment.HasReplyContentType ? attachment.ReplyContentType : null,
            attachment.Reply.ToByteArray(),
            savedWork.Completion is not null
        );
    }

    internal static (
        ZLinkServiceWireCodec.FrozenRecord Record,
        Pb.JoinRelocationSavedWorkPayload Attachment
    ) ReadSavedWork(ReadOnlySpan<byte> encoded)
    {
        try
        {
            using var input = new CodedInputStream(encoded.ToArray());
            var headerLength = input.ReadLength();
            var offset = checked((int)input.Position);
            if (
                headerLength is <= 0 or > ServiceWireValidator.BOUNDS.relocationRecordHeaderBytes
                || headerLength > encoded.Length - offset
            )
                throw new InvalidDataException(
                    "Canonical Actor Join recovery record framing is invalid."
                );
            var header = Pb.RelocationRecordHeader.Parser.ParseFrom(
                encoded.Slice(offset, headerLength)
            );
            var payload = encoded[(offset + headerLength)..];
            if (header.SavedWork?.Record?.Body?.JoinRelocationSavedWork is null)
                throw new InvalidDataException("Canonical Actor Join recovery record is missing.");
            return (new(header.SavedWork.Record, payload.ToArray()), Validate(header, payload));
        }
        catch (InvalidProtocolBufferException error)
        {
            throw new InvalidDataException(
                "Canonical Actor Join recovery record framing is invalid.",
                error
            );
        }
    }

    private static Pb.JoinRelocationSavedWorkPayload Validate(
        Pb.RelocationRecordHeader header,
        ReadOnlySpan<byte> payload
    )
    {
        if (
            ServiceWireValidator.ValidateRelocationRecordPayload(
                header,
                payload,
                out var attachment
            ) is
            { } error
        )
            throw new InvalidDataException(
                $"Invalid Actor Join recovery at {error.Field} ({error.Rule})."
            );
        return attachment.JoinRelocationSavedWorkPayload!;
    }

    private static Pb.RelocationId ToWireId(Guid id)
    {
        Span<byte> bytes = stackalloc byte[16];
        id.TryWriteBytes(bytes, bigEndian: true, out _);
        return new()
        {
            High = BinaryPrimitives.ReadUInt64BigEndian(bytes),
            Low = BinaryPrimitives.ReadUInt64BigEndian(bytes[8..]),
        };
    }

    private static Guid FromWireId(Pb.RelocationId id)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, id.High);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], id.Low);
        return new Guid(bytes, bigEndian: true);
    }
}
