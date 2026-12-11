using System.Buffers.Binary;
using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal static class ZLinkActorRemoteJoinRecoveryCodec
{
    internal static byte[] Encode(ZLinkActorRelocationRecoveryRecord value)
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
                    CoordinatorNodeRid = ByteString.CopyFrom(request.RelocationCoordinatorNodeRid ?? []),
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
        var payload = attachment.ToByteArray();
        var header = new Pb.RelocationRecordHeader
        {
            PayloadLength = (ulong)payload.Length,
            SavedWork = new() { ParticipantId = 1, Order = 1, Record = record },
        };
        Validate(header, payload);
        using var output = new MemoryStream();
        ZLinkRelocationEnvelopeCodec.WriteStreamRecord(output, header, payload);
        return output.ToArray();
    }

    internal static ZLinkActorRelocationRecoveryRecord Decode(ReadOnlySpan<byte> encoded) =>
        Decode(encoded, out _);

    internal static ZLinkActorRelocationRecoveryRecord Decode(
        ReadOnlySpan<byte> encoded,
        out ZLinkActorRelocationSourceFence source
    )
    {
        source = default!;
        if (!TryReadSavedWork(encoded, out var header, out var payload))
            throw new InvalidDataException("Canonical Actor Join recovery record framing is invalid.");
        var attachment = Validate(header, payload);
        var metadata = attachment.Metadata;
        var record = header.SavedWork.Record;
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
            RelocationCoordinatorExpectedAuthorityStoreVersion:
                metadata.Coordinator.ExpectedAuthorityStoreVersion,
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

    internal static bool TryReadSavedWork(
        ReadOnlySpan<byte> encoded,
        out Pb.RelocationRecordHeader header,
        out ReadOnlySpan<byte> payload
    )
    {
        header = default!;
        payload = default;
        var headerLength = 0;
        for (var index = 0; index < Math.Min(encoded.Length, 3); index++)
        {
            var value = encoded[index];
            headerLength |= (value & 0x7f) << (index * 7);
            if ((value & 0x80) != 0)
                continue;
            var remainder = encoded[(index + 1)..];
            if (headerLength is 0 or > ServiceWireValidator.BOUNDS.relocationRecordHeaderBytes
                || remainder.Length < headerLength)
                return false;
            try
            {
                header = Pb.RelocationRecordHeader.Parser.ParseFrom(remainder[..headerLength]);
                payload = remainder[headerLength..];
                return header.SavedWork?.Record?.Body?.JoinRelocationSavedWork is not null
                    && header.PayloadLength == (ulong)payload.Length;
            }
            catch (InvalidProtocolBufferException)
            {
                return false;
            }
        }
        return false;
    }

    private static Pb.JoinRelocationSavedWorkPayload Validate(
        Pb.RelocationRecordHeader header,
        ReadOnlySpan<byte> payload
    )
    {
        if (ServiceWireValidator.ValidateRelocationRecordPayload(header, payload, out var attachment)
            is { } error)
            throw new InvalidDataException($"Invalid Actor Join recovery at {error.Field} ({error.Rule}).");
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

    internal static ZLinkActorRelocationRecoveryRecord Decode(
        ReadOnlySpan<byte> operationRecovery,
        ReadOnlySpan<byte> legacyJsonRecovery
    )
    {
        if (!operationRecovery.IsEmpty && !legacyJsonRecovery.IsEmpty)
            throw new InvalidDataException(
                "Actor Join recovery has conflicting durable representations."
            );
        if (!operationRecovery.IsEmpty)
            return Decode(operationRecovery);
        if (legacyJsonRecovery.IsEmpty)
            throw new InvalidDataException(
                "Canonical Actor Join recovery metadata is unavailable."
            );
        try
        {
            var value =
                JsonSerializer.Deserialize<ZLinkActorRelocationRecoveryRecord>(legacyJsonRecovery)
                ?? throw new InvalidDataException();
            ValidateLegacy(value);
            return value;
        }
        catch (Exception error)
            when (error is JsonException or NotSupportedException or ArgumentException)
        {
            throw new InvalidDataException(
                "Legacy Actor Join recovery payload is malformed.",
                error
            );
        }
    }

    private static void ValidateLegacy(ZLinkActorRelocationRecoveryRecord value)
    {
        if (
            value is null
            || value.Request is null
            || value.Request.Request is null
            || value.Request.HandoffFrames is null
            || value.Reply is null
        )
            throw new InvalidDataException("Canonical Actor Join recovery fields are missing.");
        var request = value.Request;
        if (
            string.IsNullOrWhiteSpace(request.ActorId)
            || string.IsNullOrWhiteSpace(request.ActorType)
            || string.IsNullOrWhiteSpace(request.HandoffId)
            || string.IsNullOrWhiteSpace(request.SourceSpotId)
            || request.SourceNodeRid is not { Length: > 0 }
            || request.ActorGeneration == 0
            || request.ActorAuthorityOwnerGeneration == 0
            || request.RelocationAggregateId == Guid.Empty
            || request.RelocationAggregateGeneration == 0
            || request.RelocationInventoryDigest is not { Length: 32 }
            || string.IsNullOrWhiteSpace(request.RequestContentType)
            || string.IsNullOrWhiteSpace(value.TargetSpotId)
            || value.TargetNodeRid is not { Length: > 0 }
            || value.TargetNodeGeneration == 0
            || value.TargetSpotGeneration == 0
            || value.TargetAuthorityOwnerGeneration == 0
            || request.TargetNodeRid is not { Length: > 0 }
            || !request.TargetNodeRid.AsSpan().SequenceEqual(value.TargetNodeRid)
            || request.TargetNodeGeneration != value.TargetNodeGeneration
            || request.TargetSpotGeneration != value.TargetSpotGeneration
            || request.TargetAuthorityOwnerGeneration != value.TargetAuthorityOwnerGeneration
            || request.ActorNodeGeneration == 0
            || request.ExpectedOwnerLeaseGeneration == 0
            || string.IsNullOrWhiteSpace(request.RelocationCoordinatorOwnerId)
            || request.RelocationCoordinatorLeaseGeneration == 0
            || request.RelocationCoordinatorNodeRid is not { Length: > 0 }
            || request.RelocationCoordinatorNodeGeneration == 0
            || string.IsNullOrWhiteSpace(request.RelocationCoordinatorExpectedAuthorityStoreVersion)
            || (value.OperationIdHigh | value.OperationIdLow) == 0
            || (!value.CompletionRequested && (value.ReplyContentType is not null || value.Reply.Length != 0))
            || (value.ReplyContentType is not null && string.IsNullOrWhiteSpace(value.ReplyContentType))
        )
            throw new InvalidDataException("Canonical Actor Join recovery identity is invalid.");

        try
        {
            _ = RoutingId.From(request.SourceNodeRid);
            _ = RoutingId.From(value.TargetNodeRid);
            _ = RoutingId.From(request.RelocationCoordinatorNodeRid);
        }
        catch (ArgumentException error)
        {
            throw new InvalidDataException(
                "Canonical Actor Join recovery route is invalid.",
                error
            );
        }
    }
}
