using Google.Protobuf;
using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkRelocationQueuedJob(
    ulong AcceptedSequence,
    ReadOnlyMemory<byte> Payload
)
{
    internal ZLinkCanonicalRequestSourceFence? RequestSource { get; init; }
    internal ZLinkCanonicalAcceptedRequest? CanonicalRequest { get; init; }
}

internal sealed record ZLinkCanonicalRequestSourceFence(
    string OwnerId,
    ulong OwnerLeaseGeneration,
    string NodeRid,
    ulong NodeGeneration
);

internal sealed record ZLinkCanonicalAcceptedRequest(
    ZLinkCanonicalRequestSourceFence Source,
    string? SourceSpotId,
    ulong OperationHigh,
    ulong OperationLow,
    ulong ReplyRouteId,
    string TargetSpotId,
    ulong TargetSpotGeneration,
    string TargetNodeRid,
    ulong TargetNodeGeneration,
    ulong TargetAuthorityOwnerGeneration,
    ulong TargetOwnerLeaseGeneration,
    ZLinkMessageMetadata Metadata,
    ZLinkCanonicalApplicationPayload ApplicationPayload,
    bool InstanceIntent = false
);

internal sealed record ZLinkRelocationLogicalTimer(
    string TimerId,
    long DueUnixTimeMilliseconds,
    long PeriodMilliseconds,
    ReadOnlyMemory<byte> Payload
)
{
    internal ulong PendingAcceptedSequence { get; init; }
    internal ZLinkCanonicalLogicalTimer? CanonicalTimer { get; init; }
}

internal sealed record ZLinkCanonicalLogicalTimer(
    string HandlerType,
    byte OverrunPolicy,
    ulong MaxCatchUpTicks,
    bool StopOnUnhandledException,
    ulong LastCompletedDeliveryIndex,
    ulong LastCompletedScheduledIndex,
    long NextScheduledAtUnixMilliseconds,
    ZLinkCanonicalPendingTimerTick? PendingTick
);

internal sealed record ZLinkCanonicalPendingTimerTick(
    ulong AcceptedSequence,
    ulong DeliveryIndex,
    ulong ScheduledIndex,
    long ScheduledAtUnixMilliseconds,
    ulong SkippedTicks
);

internal sealed record ZLinkCanonicalTerminalCompletion(
    ulong OperationHigh,
    ulong OperationLow,
    string SourceOwnerId,
    ulong SourceOwnerLeaseGeneration,
    string SourceNodeRid,
    ulong SourceNodeGeneration,
    ulong ParticipantId,
    ulong AcceptedSequence,
    uint TerminalResult,
    uint ErrorCode
)
{
    internal ZLinkCanonicalApplicationPayload? Payload { get; init; }
}

internal sealed record ZLinkCanonicalApplicationPayload(
    string PacketName,
    string ContentType,
    ReadOnlyMemory<byte> Payload
);

internal sealed record ZLinkRelocationParticipantEnvelope(
    ZLinkAuthorityKey AuthorityKey,
    ZLinkPlacementObjectKind ObjectKind,
    ulong ObjectGeneration,
    ulong AuthorityOwnerGeneration,
    ReadOnlyMemory<byte> ApplicationState,
    IReadOnlyList<ZLinkRelocationQueuedJob> AcceptedJobs,
    IReadOnlyList<ZLinkRelocationLogicalTimer> LogicalTimers,
    ReadOnlyMemory<byte> RecoveryPayload = default,
    ReadOnlyMemory<byte> CompletionPayload = default
)
{
    internal ulong CanonicalParticipantId { get; init; }
    internal ServiceWirePilotCodec.RelocationSessionBinding? SessionBinding { get; init; }
}

internal sealed record ZLinkRelocationEnvelope(
    Guid AggregateId,
    ulong AggregateGeneration,
    ReadOnlyMemory<byte> InventoryDigest,
    IReadOnlyList<ZLinkRelocationParticipantEnvelope> Participants
)
{
    // A decoded protocol-schema logical stream is retained byte-for-byte.  The
    // current runtime projection does not expose every frozen-record field yet,
    // so re-encoding the projection would silently discard durable information.
    internal ReadOnlyMemory<byte> CanonicalLogicalStream { get; init; }
    internal bool IsCanonicalStream => CanonicalApplicationVersion.HasValue;
    internal ulong CanonicalRelocationHigh { get; init; }
    internal ulong CanonicalRelocationLow { get; init; }
    internal long? CanonicalApplicationVersion { get; init; }
    internal ulong CanonicalSourceAuthorityOwnerGeneration { get; init; }
}

internal static class ZLinkRelocationEnvelopeCodec
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);
    private const uint Magic = 0x5a4c5231; // ZLR1
    private const ushort Version = 2;
    private const int MaxFieldBytes = 64 * 1024 * 1024;
    private const int MinEncodedParticipantBytes = 38;
    private const int MinEncodedAcceptedJobBytes = sizeof(ulong) + sizeof(int);
    private const int MaxTimerItems = 65_536;

    internal static byte[] Encode(ZLinkRelocationEnvelope envelope)
    {
        using var stream = new MemoryStream();
        EncodeTo(stream, envelope);
        return stream.ToArray();
    }

    internal static bool TryValidateCanonicalFrozenRecord(ReadOnlySpan<byte> encoded) =>
        TryValidateCanonicalFrozenRecord(encoded, out _);

    internal static bool TryValidateCanonicalFrozenRecord(
        ReadOnlySpan<byte> encoded,
        out bool truncated
    )
    {
        truncated = false;
        if (ZLinkActorRemoteJoinRecoveryCodec.TryReadSavedWork(encoded, out _, out _))
            return true;
        try
        {
            var bytes = encoded.ToArray();
            if (
                encoded.Length != 0
                && encoded[0] == (byte)ServiceWireCodec.MeshRecordKind.InstanceSpotActivation
            )
            {
                var record = ServiceWireCodec.DecodeFrozenRecord(
                    bytes,
                    FrozenWireContext(bytes.Length)
                );
                ValidateInstanceOperation(
                    record,
                    (ServiceWireCodec.FrozenRecordBodyCase13)record.Body
                );
                return true;
            }
            var reader = new CanonicalReader(bytes);
            var kind = reader.ReadByte();
            if (IsActorFrozenRecord(kind))
                ValidateActorFrozenRecord(ReadActorFrozenRecord(ref reader, kind));
            else
                ReadCanonicalFrozenRecord(ref reader, kind);
            reader.RequireEnd("relocation frozen record");
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
        catch (EndOfStreamException)
        {
            truncated = true;
            return false;
        }
    }

    internal static long MeasureEncodedLength(ZLinkRelocationEnvelope envelope)
    {
        using var stream = new CountingStream();
        EncodeTo(stream, envelope);
        return stream.Length;
    }

    internal static byte[] ComputeEncodedSha256(ZLinkRelocationEnvelope envelope)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        using var stream = new HashStream(hash);
        EncodeTo(stream, envelope);
        return hash.GetHashAndReset();
    }

    internal static ZLinkCanonicalTerminalCompletion CreateCanonicalTerminalCompletion(
        ulong operationHigh,
        ulong operationLow,
        string sourceOwnerId,
        ulong sourceOwnerLeaseGeneration,
        string sourceNodeRid,
        ulong sourceNodeGeneration,
        ulong participantId,
        ulong acceptedSequence,
        uint terminalResult,
        uint errorCode,
        ZLinkCanonicalApplicationPayload? payload
    )
    {
        if (
            operationHigh == 0 && operationLow == 0
            || sourceOwnerLeaseGeneration == 0
            || sourceNodeGeneration == 0
            || participantId == 0
            || acceptedSequence == 0
            || !IsCanonicalTerminalResult(terminalResult)
            //  Schema terminal-failure-integrity: the completion's
            //  terminal/failure pair must match the schema table, and a
            //  failure terminal carries no application payload.
            || !ServiceWireConstants.ValidTerminalFailure(terminalResult, errorCode)
            || terminalResult != 0 && payload is not null
            || !IsText8(sourceOwnerId)
            || !IsText8(sourceNodeRid)
            || payload is not null
                && (
                    !IsText8(payload.PacketName)
                    || !IsText8(payload.ContentType)
                    || payload.Payload.Length > MaxFieldBytes
                )
        )
            throw new ArgumentOutOfRangeException(nameof(operationLow));
        return new ZLinkCanonicalTerminalCompletion(
            operationHigh,
            operationLow,
            sourceOwnerId,
            sourceOwnerLeaseGeneration,
            sourceNodeRid,
            sourceNodeGeneration,
            participantId,
            acceptedSequence,
            terminalResult,
            errorCode
        )
        {
            Payload = payload,
        };

        static bool IsText8(string value)
        {
            var encoded = StrictUtf8.GetBytes(value);
            return encoded.Length is > 0 and <= byte.MaxValue
                && !encoded.AsSpan().Contains((byte)0);
        }
    }

    internal static void EncodeTo(Stream stream, ZLinkRelocationEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(envelope);
        if (!envelope.CanonicalLogicalStream.IsEmpty)
        {
            stream.Write(EncodeCanonical(envelope.CanonicalLogicalStream));
            return;
        }
        ValidateEnvelope(envelope);
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        writer.Write(Magic);
        writer.Write(Version);
        writer.Write(envelope.AggregateId.ToByteArray());
        writer.Write(envelope.AggregateGeneration);
        WriteBytes(writer, envelope.InventoryDigest.Span);
        writer.Write(envelope.Participants.Count);
        foreach (var participant in envelope.Participants)
        {
            WriteString(writer, participant.AuthorityKey.Value);
            writer.Write((byte)participant.ObjectKind);
            writer.Write(participant.ObjectGeneration);
            writer.Write(participant.AuthorityOwnerGeneration);
            WriteBytes(writer, participant.ApplicationState.Span);
            writer.Write(participant.AcceptedJobs.Count);
            foreach (var job in participant.AcceptedJobs)
            {
                writer.Write(job.AcceptedSequence);
                WriteBytes(writer, job.Payload.Span);
            }
            writer.Write(participant.LogicalTimers.Count);
            foreach (var timer in participant.LogicalTimers)
            {
                WriteString(writer, timer.TimerId);
                writer.Write(timer.DueUnixTimeMilliseconds);
                writer.Write(timer.PeriodMilliseconds);
                WriteBytes(writer, timer.Payload.Span);
            }
            WriteBytes(writer, participant.RecoveryPayload.Span);
            WriteBytes(writer, participant.CompletionPayload.Span);
        }
        writer.Flush();
    }

    internal static ZLinkRelocationEnvelope Decode(ReadOnlySpan<byte> encoded) =>
        DecodeOwned(encoded.ToArray());

    internal static ZLinkRelocationEnvelope DecodeOwned(
        ReadOnlyMemory<byte> encoded,
        ReadOnlyMemory<byte> inventoryDigest = default
    )
    {
        if (encoded.Length < sizeof(uint))
            throw new InvalidDataException("The relocation logical stream is truncated.");
        return BinaryPrimitives.ReadUInt32LittleEndian(encoded.Span) != Magic
            ? DecodeCanonical(encoded, inventoryDigest)
            : DecodeVersioned(encoded);
    }

    internal static ZLinkRelocationEnvelope Decode(
        Stream stream,
        ReadOnlyMemory<byte> inventoryDigest = default
    )
    {
        ArgumentNullException.ThrowIfNull(stream);
        if (!stream.CanSeek)
            return DecodeOwned(ReadNonSeekableOwnedMemory(stream), inventoryDigest);

        var start = stream.Position;
        Span<byte> header = stackalloc byte[sizeof(uint)];
        try
        {
            stream.ReadExactly(header);
        }
        catch (EndOfStreamException)
        {
            throw new InvalidDataException("The relocation logical stream is truncated.");
        }
        finally
        {
            stream.Position = start;
        }
        if (BinaryPrimitives.ReadUInt32LittleEndian(header) != Magic)
        {
            var remaining = stream.Length - start;
            if (remaining > int.MaxValue)
                throw new InvalidDataException(
                    "The canonical relocation logical stream exceeds its decode bound."
                );
            var bytes = new byte[checked((int)remaining)];
            stream.ReadExactly(bytes);
            return DecodeCanonical(bytes, inventoryDigest);
        }
        return DecodeVersioned(stream);
    }

    private static ReadOnlyMemory<byte> ReadNonSeekableOwnedMemory(Stream stream)
    {
        const int segmentBytes = 1024 * 1024;
        var segments = new List<(byte[] Buffer, int Count)>();
        long total = 0;
        try
        {
            while (true)
            {
                var buffer = ArrayPool<byte>.Shared.Rent(segmentBytes);
                var count = 0;
                while (count < buffer.Length)
                {
                    var read = stream.Read(buffer, count, buffer.Length - count);
                    if (read == 0)
                        break;
                    count += read;
                }
                if (count == 0)
                {
                    ArrayPool<byte>.Shared.Return(buffer);
                    break;
                }
                total = checked(total + count);
                if (total > int.MaxValue)
                    throw new InvalidDataException(
                        "The relocation logical stream exceeds its decode bound."
                    );
                segments.Add((buffer, count));
                if (count < buffer.Length)
                    break;
            }

            var owned = GC.AllocateUninitializedArray<byte>(checked((int)total));
            var offset = 0;
            foreach (var segment in segments)
            {
                segment.Buffer.AsSpan(0, segment.Count).CopyTo(owned.AsSpan(offset));
                offset += segment.Count;
            }
            return owned;
        }
        finally
        {
            foreach (var segment in segments)
                ArrayPool<byte>.Shared.Return(segment.Buffer);
        }
    }

    private static ZLinkRelocationEnvelope DecodeVersioned(ReadOnlyMemory<byte> encoded)
    {
        var reader = new VersionedMemoryReader(encoded);
        if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            throw new InvalidDataException("The relocation root header is invalid.");
        var aggregateId = new Guid(reader.ReadBytes(16).Span);
        var aggregateGeneration = reader.ReadUInt64();
        var decodedInventoryDigest = reader.ReadByteField(
            System.Security.Cryptography.SHA256.HashSizeInBytes
        );
        if (decodedInventoryDigest.Length != System.Security.Cryptography.SHA256.HashSizeInBytes)
            throw new InvalidDataException(
                $"The relocation inventory digest must contain {System.Security.Cryptography.SHA256.HashSizeInBytes} bytes."
            );
        var participantCount = reader.ReadCount(int.MaxValue, "participant");
        if (participantCount > reader.Remaining / MinEncodedParticipantBytes)
            throw new InvalidDataException(
                "The relocation participant count exceeds the remaining payload."
            );
        var participants = new ZLinkRelocationParticipantEnvelope[participantCount];
        for (var participantIndex = 0; participantIndex < participantCount; participantIndex++)
        {
            var key = new ZLinkAuthorityKey(reader.ReadString());
            var objectKind = (ZLinkPlacementObjectKind)reader.ReadByte();
            if (!Enum.IsDefined(objectKind))
                throw new InvalidDataException("The relocation object kind is invalid.");
            var objectGeneration = reader.ReadUInt64();
            var ownerGeneration = reader.ReadUInt64();
            if (objectGeneration == 0 || ownerGeneration == 0)
                throw new InvalidDataException(
                    "Relocation participant generations must be non-zero."
                );
            var state = reader.ReadByteField(MaxFieldBytes);
            var jobs = new ZLinkRelocationQueuedJob[
                reader.ReadCountWithinRemaining(MinEncodedAcceptedJobBytes, "accepted job")
            ];
            ulong previousSequence = 0;
            for (var jobIndex = 0; jobIndex < jobs.Length; jobIndex++)
            {
                var sequence = reader.ReadUInt64();
                if (sequence == 0 || sequence <= previousSequence)
                    throw new InvalidDataException(
                        "Accepted job sequences must be strictly increasing."
                    );
                previousSequence = sequence;
                jobs[jobIndex] = new ZLinkRelocationQueuedJob(
                    sequence,
                    reader.ReadByteField(MaxFieldBytes)
                );
            }
            var timers = new ZLinkRelocationLogicalTimer[
                reader.ReadCount(MaxTimerItems, "logical timer")
            ];
            var timerIds = new HashSet<string>(StringComparer.Ordinal);
            for (var timerIndex = 0; timerIndex < timers.Length; timerIndex++)
            {
                var timerId = reader.ReadString();
                if (!timerIds.Add(timerId))
                    throw new InvalidDataException($"Duplicate logical timer '{timerId}'.");
                var due = reader.ReadInt64();
                var period = reader.ReadInt64();
                if (period < 0)
                    throw new InvalidDataException("A logical timer period cannot be negative.");
                timers[timerIndex] = new ZLinkRelocationLogicalTimer(
                    timerId,
                    due,
                    period,
                    reader.ReadByteField(MaxFieldBytes)
                );
            }
            participants[participantIndex] = new ZLinkRelocationParticipantEnvelope(
                key,
                objectKind,
                objectGeneration,
                ownerGeneration,
                state,
                jobs,
                timers,
                reader.ReadByteField(MaxFieldBytes),
                reader.ReadByteField(MaxFieldBytes)
            );
        }
        reader.RequireEnd("relocation root");
        var envelope = HydrateCanonicalParticipantIdentity(
            new ZLinkRelocationEnvelope(
                aggregateId,
                aggregateGeneration,
                decodedInventoryDigest,
                participants
            )
        );
        ValidateEnvelope(envelope);
        return envelope;
    }

    private static ZLinkRelocationEnvelope DecodeVersioned(Stream input)
    {
        using var reader = new BinaryReader(input, Encoding.UTF8, leaveOpen: true);
        if (reader.ReadUInt32() != Magic || reader.ReadUInt16() != Version)
            throw new InvalidDataException("The relocation root header is invalid.");
        var aggregateId = new Guid(ReadExact(reader, 16));
        var aggregateGeneration = reader.ReadUInt64();
        var decodedInventoryDigest = ReadBytes(
            reader,
            System.Security.Cryptography.SHA256.HashSizeInBytes
        );
        if (decodedInventoryDigest.Length != System.Security.Cryptography.SHA256.HashSizeInBytes)
            throw new InvalidDataException(
                $"The relocation inventory digest must contain {System.Security.Cryptography.SHA256.HashSizeInBytes} bytes."
            );
        var participantCount = ReadCount(reader, int.MaxValue, "participant");
        if (participantCount > (input.Length - input.Position) / MinEncodedParticipantBytes)
            throw new InvalidDataException(
                "The relocation participant count exceeds the remaining payload."
            );
        var participants = new ZLinkRelocationParticipantEnvelope[participantCount];
        for (var participantIndex = 0; participantIndex < participantCount; participantIndex++)
        {
            var key = new ZLinkAuthorityKey(ReadString(reader));
            var objectKind = (ZLinkPlacementObjectKind)reader.ReadByte();
            if (!Enum.IsDefined(objectKind))
                throw new InvalidDataException("The relocation object kind is invalid.");
            var objectGeneration = reader.ReadUInt64();
            var ownerGeneration = reader.ReadUInt64();
            if (objectGeneration == 0 || ownerGeneration == 0)
                throw new InvalidDataException(
                    "Relocation participant generations must be non-zero."
                );
            var state = ReadBytes(reader, MaxFieldBytes);
            var jobs = new ZLinkRelocationQueuedJob[
                ReadCountWithinRemaining(reader, input, MinEncodedAcceptedJobBytes, "accepted job")
            ];
            ulong previousSequence = 0;
            for (var jobIndex = 0; jobIndex < jobs.Length; jobIndex++)
            {
                var sequence = reader.ReadUInt64();
                if (sequence == 0 || sequence <= previousSequence)
                    throw new InvalidDataException(
                        "Accepted job sequences must be strictly increasing."
                    );
                previousSequence = sequence;
                jobs[jobIndex] = new ZLinkRelocationQueuedJob(
                    sequence,
                    ReadBytes(reader, MaxFieldBytes)
                );
            }
            var timers = new ZLinkRelocationLogicalTimer[
                ReadCount(reader, MaxTimerItems, "logical timer")
            ];
            var timerIds = new HashSet<string>(StringComparer.Ordinal);
            for (var timerIndex = 0; timerIndex < timers.Length; timerIndex++)
            {
                var timerId = ReadString(reader);
                if (!timerIds.Add(timerId))
                    throw new InvalidDataException($"Duplicate logical timer '{timerId}'.");
                var due = reader.ReadInt64();
                var period = reader.ReadInt64();
                if (period < 0)
                    throw new InvalidDataException("A logical timer period cannot be negative.");
                timers[timerIndex] = new ZLinkRelocationLogicalTimer(
                    timerId,
                    due,
                    period,
                    ReadBytes(reader, MaxFieldBytes)
                );
            }
            participants[participantIndex] = new ZLinkRelocationParticipantEnvelope(
                key,
                objectKind,
                objectGeneration,
                ownerGeneration,
                state,
                jobs,
                timers,
                ReadBytes(reader, MaxFieldBytes),
                ReadBytes(reader, MaxFieldBytes)
            );
        }
        if (input.Position != input.Length)
            throw new InvalidDataException("The relocation root contains trailing bytes.");

        var envelope = HydrateCanonicalParticipantIdentity(
            new ZLinkRelocationEnvelope(
                aggregateId,
                aggregateGeneration,
                decodedInventoryDigest,
                participants
            )
        );
        ValidateEnvelope(envelope);
        return envelope;
    }

    private static ZLinkRelocationEnvelope HydrateCanonicalParticipantIdentity(
        ZLinkRelocationEnvelope envelope
    )
    {
        var participants = new ZLinkRelocationParticipantEnvelope[envelope.Participants.Count];
        for (var index = 0; index < participants.Length; index++)
        {
            var participant = envelope.Participants[index];
            try
            {
                _ = ZLinkCanonicalParticipantRecoveryCodec.Decode(participant.RecoveryPayload.Span);
            }
            catch (Exception error) when (error is InvalidDataException or EndOfStreamException)
            {
                return envelope;
            }
            participants[index] = participant with
            {
                CanonicalParticipantId = checked((ulong)index + 1),
            };
        }
        Span<byte> id = stackalloc byte[16];
        envelope.AggregateId.TryWriteBytes(id, bigEndian: true, out _);
        return envelope with
        {
            Participants = participants,
            CanonicalRelocationHigh = BinaryPrimitives.ReadUInt64BigEndian(id[..8]),
            CanonicalRelocationLow = BinaryPrimitives.ReadUInt64BigEndian(id[8..]),
        };
    }

    private static ZLinkRelocationEnvelope DecodeCanonical(
        ReadOnlyMemory<byte> encoded,
        ReadOnlyMemory<byte> inventoryDigest
    )
    {
        var projection = new CanonicalStreamProjection();
        ValidateCanonicalStream(encoded.Span, projection.Add);
        return projection.Complete(inventoryDigest) with { CanonicalLogicalStream = encoded };
    }

    internal sealed class CanonicalStreamProjection
    {
        private Pb.RelocationStreamRoot? _root;
        private ZLinkServiceWireCodec.RelocationObjectRecord? _identity;
        private readonly SortedDictionary<ulong, Participant> _participants = [];
        private readonly HashSet<CanonicalSavedWorkOperation> _operations = [];

        private sealed class Participant(ReadOnlyMemory<byte> state)
        {
            internal ReadOnlyMemory<byte> State { get; } = state;
            internal List<ZLinkRelocationQueuedJob> Jobs { get; } = [];
            internal Dictionary<string, CanonicalTimerProjection> Timers { get; } =
                new(StringComparer.Ordinal);
            internal ServiceWirePilotCodec.RelocationSessionBinding? Binding { get; set; }
        }

        private Participant GetParticipant(ulong id) =>
            _participants.TryGetValue(id, out var participant)
                ? participant
                : throw new InvalidDataException("The relocation record participant is outside its inventory.");

        internal void Add(
            Pb.RelocationRecordHeader header,
            ReadOnlySpan<byte> payload,
            ServiceWireValidator.RelocationAttachment attachment
        )
        {
            switch (header.RecordCase)
            {
                case Pb.RelocationRecordHeader.RecordOneofCase.Root:
                    _root = header.Root;
                    _identity = ZLinkServiceWireCodec.ProjectRelocationObject(_root.Object);
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.ApplicationState:
                    _participants.Add(header.ApplicationState.ParticipantId, new Participant(payload.ToArray()));
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.SavedWork:
                    var work = header.SavedWork;
                    var jobs = GetParticipant(work.ParticipantId).Jobs;
                    if (attachment.JoinRelocationSavedWorkPayload is not null)
                    {
                        // The durable recovery representation uses a standalone saved-work record.
                        var standalone = new Pb.RelocationRecordHeader
                        {
                            SavedWork = new() { ParticipantId = 1, Order = 1, Record = work.Record },
                        };
                        using var stream = new MemoryStream();
                        WriteStreamRecord(stream, standalone, payload);
                        jobs.Add(new(work.Order, stream.ToArray()));
                        break;
                    }
                    var wire = ZLinkFrozenRecordCodec.Decode(work.Record, payload);
                    var frozen = ZLinkFrozenRecordCodec.EncodeReplay(wire);
                    var job = DecodeCanonicalSavedWork(work.Order, frozen, wire, _identity!, out var operation);
                    if (operation is { } exactOperation && !_operations.Add(exactOperation))
                        throw new InvalidDataException("The relocation saved work contains a duplicate operation identity.");
                    jobs.Add(job);
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.TimerRegistration:
                    var timer = header.TimerRegistration;
                    GetParticipant(timer.ParticipantId).Timers.Add(timer.Name, new CanonicalTimerProjection(
                        timer.Name,
                        checked((long)timer.NextScheduledAtUnixMilliseconds),
                        checked((long)timer.PeriodMilliseconds),
                        timer.HandlerType,
                        checked((byte)(timer.OverrunPolicy - 1)),
                        timer.MaxCatchUpTicks,
                        timer.StopOnUnhandledException,
                        timer.LastCompletedDeliveryIndex,
                        timer.LastCompletedScheduledIndex,
                        checked((long)timer.NextScheduledAtUnixMilliseconds)
                    ));
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.PendingTimerTick:
                    var pending = header.PendingTimerTick;
                    if (!GetParticipant(pending.ParticipantId).Timers.TryGetValue(pending.TimerName, out var registration))
                        throw new InvalidDataException("The pending relocation timer registration is missing.");
                    registration.AppendPendingTick(new(
                        pending.Order,
                        pending.DeliveryIndex,
                        pending.ScheduledIndex,
                        checked((long)pending.ScheduledAtUnixMilliseconds),
                        pending.SkippedTicks
                    ));
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.SessionBinding:
                    var binding = header.SessionBinding;
                    GetParticipant(binding.ParticipantId).Binding = new(
                        binding.ParticipantId,
                        binding.SessionOwnerNodeRid.ToByteArray(),
                        binding.SessionOwnerNodeGeneration,
                        binding.SessionOwnerId,
                        binding.SessionOwnerLeaseGeneration,
                        binding.SessionRid.ToByteArray(),
                        binding.BindingGeneration
                    );
                    break;
            }
        }

        internal ZLinkRelocationEnvelope Complete(ReadOnlyMemory<byte> inventoryDigest)
        {
            if (_root is null || _identity is null || _participants.Count == 0)
                throw new InvalidDataException("The relocation envelope identity or inventory is empty.");

            var objectKind = (ZLinkPlacementObjectKind)_identity.Kind;
            // Instance roots carry their owner generation through the Store inventory.
            var ownerGeneration = objectKind == ZLinkPlacementObjectKind.InstanceSpot
                ? 1UL
                : _identity.ExpectedAuthorityOwnerGeneration;
            var authorityKey = objectKind switch
            {
                ZLinkPlacementObjectKind.Actor => ZLinkAuthorityKeyCodec.EncodeActor(_identity.ObjectId),
                ZLinkPlacementObjectKind.UserSpot or ZLinkPlacementObjectKind.InstanceSpot =>
                    ZLinkAuthorityKeyCodec.EncodeSpot(_identity.ObjectId),
                _ => throw new InvalidDataException("The relocation object kind is invalid."),
            };
            var participants = _participants.Select((entry, index) =>
                new ZLinkRelocationParticipantEnvelope(
                    index == 0 ? authorityKey : new($"{authorityKey.Value}#participant:{entry.Key}"),
                    objectKind,
                    _identity.ObjectGeneration,
                    ownerGeneration,
                    entry.Value.State,
                    entry.Value.Jobs,
                    entry.Value.Timers.Values.Select(static timer => timer.ToRelocationTimer()).ToArray(),
                    RecoveryPayload: ReadOnlyMemory<byte>.Empty,
                    CompletionPayload: ReadOnlyMemory<byte>.Empty
                )
                {
                    CanonicalParticipantId = entry.Key,
                    SessionBinding = entry.Value.Binding,
                }).ToArray();
            var digest = inventoryDigest.IsEmpty
                ? new byte[System.Security.Cryptography.SHA256.HashSizeInBytes]
                : inventoryDigest.ToArray();
            var relocation = _root.Relocation;
            var fence = ZLinkAggregateInventory.RelocationFence(RelocationGuid(relocation.High, relocation.Low));
            var result = new ZLinkRelocationEnvelope(fence.AggregateId, fence.AggregateGeneration, digest, participants)
            {
                CanonicalRelocationHigh = relocation.High,
                CanonicalRelocationLow = relocation.Low,
                CanonicalApplicationVersion = _root.ApplicationVersion,
                CanonicalSourceAuthorityOwnerGeneration = ownerGeneration,
            };
            ValidateEnvelope(result);
            return result;
        }
    }

    private static Guid RelocationGuid(ulong high, ulong low)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteUInt64BigEndian(bytes, high);
        BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], low);
        return new Guid(bytes, bigEndian: true);
    }

    internal static ServiceWireCodec.DecodeContext FrozenWireContext(int bytes) =>
        new(null, null, null, bytes, bytes);

    internal static byte[] EncodeCanonical(ReadOnlyMemory<byte> encoded)
    {
        ValidateCanonicalStream(encoded.Span);
        return encoded.ToArray();
    }

    private static void ValidateCanonicalStream(
        ReadOnlySpan<byte> encoded,
        ServiceWireValidator.RelocationRecordHandler? handler = null
    )
    {
        if ((ulong)encoded.Length > ServiceWireValidator.BOUNDS.relocationEnvelopeBytes)
            throw new InvalidDataException("The relocation logical stream exceeds its decode bound.");
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            (ulong)encoded.Length, ZLinkCrc32C.Compute(encoded), onRecord: handler
        );
        if ((validator.Push(encoded) ?? validator.Finish()) is { } error)
            throw new InvalidDataException($"Invalid relocation logical stream at {error.Field} ({error.Rule}).");
    }

    internal static void WriteStreamRecord(Stream stream, Pb.RelocationRecordHeader header, ReadOnlySpan<byte> payload)
    {
        header.PayloadLength = checked((ulong)payload.Length);
        header.WriteDelimitedTo(stream);
        stream.Write(payload);
    }

    internal static void WriteStreamRoot(
        Stream stream,
        Guid aggregateId,
        ZLinkServiceWireCodec.RelocationObjectRecord identity,
        long applicationVersion
    )
    {
        Span<byte> id = stackalloc byte[16];
        aggregateId.TryWriteBytes(id, bigEndian: true, out _);
        WriteStreamRecord(stream, new()
        {
            Root = new()
            {
                Relocation = new()
                {
                    High = BinaryPrimitives.ReadUInt64BigEndian(id[..8]),
                    Low = BinaryPrimitives.ReadUInt64BigEndian(id[8..]),
                },
                Object = ZLinkServiceWireCodec.ToWireRelocationObject(identity),
                ApplicationVersion = applicationVersion,
            },
        }, []);
    }

    internal static void WriteStreamBinding(Stream stream, ulong participantId, ServiceWirePilotCodec.RelocationSessionBinding binding) =>
        WriteStreamRecord(stream, new()
        {
            SessionBinding = new()
            {
                ParticipantId = participantId,
                SessionOwnerNodeRid = ByteString.CopyFrom(binding.SessionOwnerNodeRid),
                SessionOwnerNodeGeneration = binding.SessionOwnerNodeGeneration,
                SessionOwnerId = binding.SessionOwnerId,
                SessionOwnerLeaseGeneration = binding.SessionOwnerLeaseGeneration,
                SessionRid = ByteString.CopyFrom(binding.SessionRid),
                BindingGeneration = binding.BindingGeneration,
            },
        }, []);

    internal static void WriteStreamSavedWork(Stream stream, ulong participantId, ZLinkRelocationQueuedJob job)
    {
        if (ZLinkActorRemoteJoinRecoveryCodec.TryReadSavedWork(job.Payload.Span, out var header, out var payload))
        {
            header.SavedWork.ParticipantId = participantId;
            header.SavedWork.Order = job.AcceptedSequence;
            WriteStreamRecord(stream, header, payload);
            return;
        }
        WriteStreamSavedWork(stream, participantId, job.AcceptedSequence, ZLinkFrozenRecordCodec.Encode(job.Payload.Span));
    }

    internal static void WriteStreamSavedWork(
        Stream stream,
        ulong participantId,
        ulong order,
        (Pb.FrozenRecord Record, ReadOnlyMemory<byte>? Payload) work
    ) =>
        WriteStreamRecord(stream, new() { SavedWork = new() { ParticipantId = participantId, Order = order, Record = work.Record } },
            work.Payload.GetValueOrDefault().Span);

    internal static ZLinkRelocationQueuedJob DecodeCanonicalSavedWork(
        ulong order,
        byte[] encoded,
        ZLinkServiceWireCodec.RelocationObjectRecord identity
    ) =>
        DecodeCanonicalSavedWork(
            order,
            encoded,
            encoded.Length != 0
            && encoded[0] == (byte)ServiceWireCodec.MeshRecordKind.InstanceSpotActivation
                ? ServiceWireCodec.DecodeFrozenRecord(encoded, FrozenWireContext(encoded.Length))
                : null,
            identity,
            out _
        );

    private static ZLinkRelocationQueuedJob DecodeCanonicalSavedWork(
        ulong order,
        byte[] encoded,
        ServiceWireCodec.FrozenRecord? wire,
        ZLinkServiceWireCodec.RelocationObjectRecord identity,
        out CanonicalSavedWorkOperation? operation
    )
    {
        ZLinkCanonicalAcceptedRequest? projection;
        if (wire is { Body: ServiceWireCodec.FrozenRecordBodyCase13 instance } instanceRecord)
        {
            ValidateInstanceOperation(instanceRecord, instance);
            if (instance.Route is not ServiceWireCodec.InstanceRouteV1Case0 route)
                throw new InvalidDataException(
                    "Accepted Instance Spot work requires a Ready route."
                );
            if (
                identity.Kind != (byte)ServiceWireCodec.StatefulObjectKind.InstanceSpot
                || route.TargetSpotId.Value != identity.ObjectId
                || route.Authority.ObjectGeneration.Value != identity.ObjectGeneration
            )
                throw new InvalidDataException(
                    "The accepted Instance Spot work addresses another incarnation."
                );
            var (ownerId, lease, nodeRid, generation, sourceSpotId) = instanceRecord.Source switch
            {
                ServiceWireCodec.FrozenSourceIdentityCase0 node => (
                    node.SourceOwnerId.Value,
                    node.SourceOwnerLeaseGeneration.Value,
                    node.SourceNodeRid.RoutingId.ToHex(),
                    node.SourceNodeGeneration.Value,
                    (string?)null
                ),
                ServiceWireCodec.FrozenSourceIdentityCase1 spot => (
                    spot.SourceOwnerId.Value,
                    spot.SourceOwnerLeaseGeneration.Value,
                    spot.SourceNodeRid.RoutingId.ToHex(),
                    spot.SourceNodeGeneration.Value,
                    spot.SourceSpotId.Value
                ),
                ServiceWireCodec.FrozenSourceIdentityCase2 actor => (
                    actor.SourceOwnerId.Value,
                    actor.SourceOwnerLeaseGeneration.Value,
                    actor.SourceNodeRid.RoutingId.ToHex(),
                    actor.SourceNodeGeneration.Value,
                    (string?)null
                ),
                ServiceWireCodec.FrozenSourceIdentityCase3 session => (
                    session.SourceOwnerId.Value,
                    session.SourceOwnerLeaseGeneration.Value,
                    session.SourceNodeRid.RoutingId.ToHex(),
                    session.SourceNodeGeneration.Value,
                    (string?)null
                ),
                _ => throw new InvalidDataException(
                    "The relocation saved work source kind is invalid."
                ),
            };
            var high = instanceRecord.OperationId.High.Value;
            var low = instanceRecord.OperationId.Low.Value;
            operation =
                high == 0 && low == 0
                    ? null
                    : new CanonicalSavedWorkOperation(
                        ownerId,
                        lease,
                        nodeRid,
                        generation,
                        high,
                        low
                    );
            projection = new ZLinkCanonicalAcceptedRequest(
                new(ownerId, lease, nodeRid, generation),
                sourceSpotId,
                high,
                low,
                instanceRecord.ReplyRoute is ServiceWireCodec.FrozenReplyRouteCase4 reply
                    ? reply.ReplyRouteId.Value
                    : 0,
                route.TargetSpotId.Value,
                route.Authority.ObjectGeneration.Value,
                route.TargetNodeRid.RoutingId.ToHex(),
                route.TargetNodeGeneration.Value,
                route.Authority.AuthorityOwnerGeneration.Value,
                route.Authority.LeaseGeneration.Value,
                instanceRecord.Metadata is { } metadata
                    ? new ZLinkMessageMetadata(
                        metadata.Entries.ToDictionary(
                            static entry => entry.Key.Value,
                            static entry => entry.Value.Value,
                            StringComparer.Ordinal
                        )
                    )
                    : ZLinkMessageMetadata.Empty,
                new(
                    instance.Payload.PacketName.Value,
                    instance.Payload.ContentType.Value,
                    instance.Payload.Payload.Value
                ),
                route.InstanceIntent == ServiceWireCodec.Bool8.True
            );
        }
        else
        {
            var reader = new CanonicalReader(encoded);
            var kind = reader.ReadByte();
            projection = IsActorFrozenRecord(kind)
                ? ProjectActorFrozenRecord(ReadActorFrozenRecord(ref reader, kind), out operation)
                : ReadCanonicalFrozenRecordProjection(ref reader, kind, out operation);
            reader.RequireEnd("relocation frozen record");
        }
        return new ZLinkRelocationQueuedJob(order, encoded)
        {
            RequestSource = projection?.Source,
            CanonicalRequest = projection,
        };
    }

    private static void ValidateInstanceOperation(
        ServiceWireCodec.FrozenRecord wire,
        ServiceWireCodec.FrozenRecordBodyCase13 instance
    )
    {
        var hasId = wire.OperationId.High.Value != 0 || wire.OperationId.Low.Value != 0;
        if (
            instance.OperationKind == ServiceWireCodec.InstanceOperationKind.Send
                ? wire.OperationKind != ServiceWireCodec.MeshOperationKind.None || hasId
                : wire.OperationKind != ServiceWireCodec.MeshOperationKind.InstanceSpotRequest
                    || !hasId
        )
            throw new InvalidDataException("The Instance activation record is invalid.");
    }

    private static bool IsActorFrozenRecord(byte kind) =>
        kind
            is (byte)ServiceWireCodec.MeshRecordKind.ActorSend
                or (byte)ServiceWireCodec.MeshRecordKind.ActorRequest;

    internal readonly record struct ActorFrozenBoundSession(
        RoutingId SessionRid,
        ulong BindingGeneration,
        ulong SessionSequence
    );

    internal readonly record struct FrozenSourceActor(
        string ActorId,
        ulong ActorGeneration,
        ActorFrozenBoundSession? Session
    );

    internal readonly record struct FrozenRecordSource(
        ServiceWireCodec.FrozenSourceKind Kind,
        ReadOnlyMemory<byte> NodeRid,
        ulong NodeGeneration,
        string OwnerId,
        ulong LeaseGeneration,
        string? SpotId,
        FrozenSourceActor? Actor
    );

    internal readonly record struct ActorFrozenRecord(
        byte Kind,
        FrozenRecordSource Source,
        ZLinkMessageMetadata Metadata,
        MeshOperationId Operation,
        uint OperationKind,
        ulong? ReplyRoute,
        string TargetActorId,
        ulong TargetActorGeneration,
        ReadOnlyMemory<byte> TargetNodeRid,
        ulong TargetNodeGeneration,
        ulong TargetAuthorityOwnerGeneration,
        ulong TargetOwnerLeaseGeneration,
        ZLinkCanonicalApplicationPayload Payload
    );

    internal static ActorFrozenRecord DecodeActorFrozenRecord(ReadOnlySpan<byte> encoded)
    {
        if (!encoded.IsEmpty && !IsActorFrozenRecord(encoded[0]))
        {
            if (!TryValidateCanonicalFrozenRecord(encoded))
                throw new InvalidDataException("The accepted Actor frozen record is malformed.");
            throw new InvalidDataException("The accepted Actor record kind is invalid.");
        }

        try
        {
            var reader = new CanonicalReader(encoded.ToArray());
            var kind = reader.ReadByte();
            var record = ReadActorFrozenRecord(ref reader, kind);
            ValidateActorFrozenRecord(record);
            reader.RequireEnd("relocation frozen record");
            return record;
        }
        catch (Exception error) when (error is InvalidDataException or EndOfStreamException)
        {
            throw new InvalidDataException("The accepted Actor frozen record is malformed.");
        }
    }

    private static ServiceWireCodec.FrozenSourceKind ReadFrozenSourceKind(
        ref CanonicalReader reader
    )
    {
        var kind = (ServiceWireCodec.FrozenSourceKind)reader.ReadByte();
        if (
            kind
            is < ServiceWireCodec.FrozenSourceKind.Node
                or > ServiceWireCodec.FrozenSourceKind.BoundSession
        )
            throw new InvalidDataException("The relocation saved work source kind is invalid.");
        return kind;
    }

    private static FrozenRecordSource ReadFrozenSource(
        ref CanonicalReader reader,
        ServiceWireCodec.FrozenSourceKind sourceKind
    )
    {
        var source = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        var sourceRid = source.ReadRid8();
        var sourceGeneration = source.ReadNonzeroUInt64("source generation");
        var ownerId = source.ReadText8();
        var ownerLease = source.ReadNonzeroUInt64("source lease");
        string? sourceSpotId = null;
        FrozenSourceActor? sourceActor = null;
        if (sourceKind == ServiceWireCodec.FrozenSourceKind.Spot)
            sourceSpotId = source.ReadText8();
        else if (
            sourceKind
            is ServiceWireCodec.FrozenSourceKind.Actor
                or ServiceWireCodec.FrozenSourceKind.BoundSession
        )
        {
            var actorId = source.ReadText8();
            var actorGeneration = source.ReadNonzeroUInt64("Actor generation");
            ActorFrozenBoundSession? boundSession = null;
            if (sourceKind == ServiceWireCodec.FrozenSourceKind.BoundSession)
            {
                var sessionRid = RoutingId.From(source.ReadRid8().Span);
                var bindingGeneration = source.ReadNonzeroUInt64("binding");
                var sessionSequence = source.ReadNonzeroUInt64("binding");
                boundSession = new ActorFrozenBoundSession(
                    sessionRid,
                    bindingGeneration,
                    sessionSequence
                );
            }
            sourceActor = new FrozenSourceActor(actorId, actorGeneration, boundSession);
        }
        source.RequireEnd("relocation saved work source");
        return new FrozenRecordSource(
            sourceKind,
            sourceRid,
            sourceGeneration,
            ownerId,
            ownerLease,
            sourceSpotId,
            sourceActor
        );
    }

    private static ActorFrozenRecord ReadActorFrozenRecord(ref CanonicalReader reader, byte kind)
    {
        var sourceKind = ReadFrozenSourceKind(ref reader);
        var source = ReadFrozenSource(ref reader, sourceKind);
        var hasMetadata = reader.ReadByte();
        if (hasMetadata > 1)
            throw new InvalidDataException("The relocation saved work metadata flag is invalid.");
        var metadata =
            hasMetadata == 1
                ? ReadCanonicalMetadataProjection(ref reader)
                : ZLinkMessageMetadata.Empty;
        var operation = new MeshOperationId(reader.ReadUInt64(), reader.ReadUInt64());
        var operationKind = reader.ReadUInt32();
        if (operationKind > (uint)ServiceWireCodec.MeshOperationKind.ActorCreate)
            throw new InvalidDataException("The relocation saved work operation kind is invalid.");
        var reply = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        ulong? replyRoute = HasFrozenReplyRoute(operationKind) ? reply.ReadUInt64() : null;
        reply.RequireEnd("relocation reply route");

        var targetId = reader.ReadText8();
        var targetGeneration = reader.ReadUInt64();
        var targetRid = reader.ReadRid8();
        var targetNodeGeneration = reader.ReadUInt64();
        var targetAuthorityOwnerGeneration = reader.ReadUInt64();
        var targetOwnerLeaseGeneration = reader.ReadUInt64();
        var payload = ReadCanonicalApplicationPayloadProjection(ref reader);
        return new ActorFrozenRecord(
            kind,
            source,
            metadata,
            operation,
            operationKind,
            replyRoute,
            targetId,
            targetGeneration,
            targetRid,
            targetNodeGeneration,
            targetAuthorityOwnerGeneration,
            targetOwnerLeaseGeneration,
            payload
        );
    }

    // The saved-work projection retains operation and target fields even when wire validation rejects them.
    private static void ValidateActorFrozenRecord(in ActorFrozenRecord record)
    {
        if (
            !IsCanonicalFrozenOperation(
                record.Kind,
                record.OperationKind,
                record.Operation != default
            )
        )
            throw new InvalidDataException(
                "The relocation saved work operation identity is invalid."
            );
        if (record.ReplyRoute == 0)
            throw new InvalidDataException("The relocation reply route is invalid.");
        if (record.TargetActorGeneration == 0)
            throw new InvalidDataException("The Actor generation is invalid.");
        if (
            record.TargetNodeGeneration == 0
            || record.TargetAuthorityOwnerGeneration == 0
            || record.TargetOwnerLeaseGeneration == 0
        )
            throw new InvalidDataException("The Actor authority fence is invalid.");
    }

    private static ZLinkCanonicalAcceptedRequest ProjectActorFrozenRecord(
        in ActorFrozenRecord record,
        out CanonicalSavedWorkOperation? operation
    )
    {
        var source = record.Source;
        var sourceRid = Convert.ToHexString(source.NodeRid.Span).ToLowerInvariant();
        operation =
            record.Operation == default
                ? null
                : new CanonicalSavedWorkOperation(
                    source.OwnerId,
                    source.LeaseGeneration,
                    sourceRid,
                    source.NodeGeneration,
                    record.Operation.High,
                    record.Operation.Low
                );
        return new ZLinkCanonicalAcceptedRequest(
            new(source.OwnerId, source.LeaseGeneration, sourceRid, source.NodeGeneration),
            source.SpotId,
            record.Operation.High,
            record.Operation.Low,
            record.ReplyRoute.GetValueOrDefault(),
            record.TargetActorId,
            record.TargetActorGeneration,
            Convert.ToHexString(record.TargetNodeRid.Span).ToLowerInvariant(),
            record.TargetNodeGeneration,
            record.TargetAuthorityOwnerGeneration,
            record.TargetOwnerLeaseGeneration,
            record.Metadata,
            record.Payload
        );
    }

    private static bool HasFrozenReplyRoute(uint operationKind) =>
        operationKind
            is (uint)ServiceWireCodec.MeshOperationKind.NodeRequest
                or (uint)ServiceWireCodec.MeshOperationKind.ChannelRequest
                or (uint)ServiceWireCodec.MeshOperationKind.SpotRequest
                or (uint)ServiceWireCodec.MeshOperationKind.ActorRequest
                or (uint)ServiceWireCodec.MeshOperationKind.InstanceSpotRequest;

    private static void ReadCanonicalFrozenRecord(ref CanonicalReader reader, byte recordKind)
    {
        if (
            recordKind
            is < (byte)ServiceWireCodec.MeshRecordKind.NodeSend
                or > (byte)ServiceWireCodec.MeshRecordKind.InstanceSpotActivation
        )
            throw new InvalidDataException("The relocation saved work record kind is invalid.");
        var sourceKind = ReadFrozenSourceKind(ref reader);
        if (
            recordKind
                is (byte)ServiceWireCodec.MeshRecordKind.SpotControl
                    or (byte)ServiceWireCodec.MeshRecordKind.Completion
                    or (byte)ServiceWireCodec.MeshRecordKind.SendReady
                    or (byte)ServiceWireCodec.MeshRecordKind.RelocationControl
            && sourceKind != ServiceWireCodec.FrozenSourceKind.Node
        )
            throw new InvalidDataException(
                "Infrastructure relocation records require a node source."
            );
        _ = ReadFrozenSource(ref reader, sourceKind);
        var hasMetadata = reader.ReadByte();
        if (hasMetadata > 1)
            throw new InvalidDataException("The relocation saved work metadata flag is invalid.");
        if (
            hasMetadata == 1
            && recordKind
                is not (
                    (byte)ServiceWireCodec.MeshRecordKind.NodeSend
                    or (byte)ServiceWireCodec.MeshRecordKind.NodeRequest
                    or (byte)ServiceWireCodec.MeshRecordKind.ChannelSend
                    or (byte)ServiceWireCodec.MeshRecordKind.ChannelRequest
                    or (byte)ServiceWireCodec.MeshRecordKind.SpotSend
                    or (byte)ServiceWireCodec.MeshRecordKind.SpotRequest
                    or (byte)ServiceWireCodec.MeshRecordKind.SpotMulticast
                    or (byte)ServiceWireCodec.MeshRecordKind.InstanceSpotActivation
                )
        )
            throw new InvalidDataException(
                "The relocation saved work metadata is forbidden for this record kind."
            );
        if (hasMetadata == 1)
            ReadCanonicalMetadata(ref reader);
        var operationHigh = reader.ReadUInt64();
        var operationLow = reader.ReadUInt64();
        var operationKind = reader.ReadUInt32();
        if (operationKind > (uint)ServiceWireCodec.MeshOperationKind.ActorCreate)
            throw new InvalidDataException("The relocation saved work operation kind is invalid.");
        var operationNonzero = operationHigh != 0 || operationLow != 0;
        if (!IsCanonicalFrozenOperation(recordKind, operationKind, operationNonzero))
            throw new InvalidDataException(
                "The relocation saved work operation identity is invalid."
            );
        var replyRoute = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        if (HasFrozenReplyRoute(operationKind))
        {
            if (replyRoute.ReadUInt64() == 0)
                throw new InvalidDataException("The relocation reply route is invalid.");
        }
        replyRoute.RequireEnd("relocation reply route");
        ReadCanonicalFrozenRecordBody(ref reader, recordKind);
    }

    private static ZLinkCanonicalAcceptedRequest? ReadCanonicalFrozenRecordProjection(
        ref CanonicalReader reader,
        byte recordKind,
        out CanonicalSavedWorkOperation? operation
    )
    {
        if (
            recordKind
            is < (byte)ServiceWireCodec.MeshRecordKind.NodeSend
                or > (byte)ServiceWireCodec.MeshRecordKind.InstanceSpotActivation
        )
            throw new InvalidDataException("The relocation saved work record kind is invalid.");
        var sourceKind = ReadFrozenSourceKind(ref reader);
        var source = ReadFrozenSource(ref reader, sourceKind);
        // Ordinary Spot saved work still carries the journal's hex text representation.
        var sourceNodeRid = CanonicalReader.DecodeText(source.NodeRid.Span);
        var hasMetadata = reader.ReadByte();
        if (hasMetadata > 1)
            throw new InvalidDataException("The relocation saved work metadata flag is invalid.");
        var metadata =
            hasMetadata == 1
                ? ReadCanonicalMetadataProjection(ref reader)
                : ZLinkMessageMetadata.Empty;
        var operationHigh = reader.ReadUInt64();
        var operationLow = reader.ReadUInt64();
        operation =
            operationHigh == 0 && operationLow == 0
                ? null
                : new CanonicalSavedWorkOperation(
                    source.OwnerId,
                    source.LeaseGeneration,
                    sourceNodeRid,
                    source.NodeGeneration,
                    operationHigh,
                    operationLow
                );
        var operationKind = reader.ReadUInt32();
        if (operationKind > (uint)ServiceWireCodec.MeshOperationKind.ActorCreate)
            throw new InvalidDataException("The relocation saved work operation kind is invalid.");
        var replyRoute = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        var replyRouteId = HasFrozenReplyRoute(operationKind) ? replyRoute.ReadUInt64() : 0;
        replyRoute.RequireEnd("relocation reply route");
        if (
            recordKind
            is not (
                (byte)ServiceWireCodec.MeshRecordKind.SpotSend
                or (byte)ServiceWireCodec.MeshRecordKind.SpotRequest
            )
        )
        {
            ReadCanonicalFrozenRecordBody(ref reader, recordKind);
            return null;
        }
        var targetSpotId = reader.ReadText8();
        var targetSpotGeneration = reader.ReadUInt64();
        var targetNodeRid = reader.ReadText8();
        var targetNodeGeneration = reader.ReadUInt64();
        var targetAuthorityOwnerGeneration = reader.ReadUInt64();
        var targetOwnerLeaseGeneration = reader.ReadUInt64();
        var payload = ReadCanonicalApplicationPayloadProjection(ref reader);
        return new ZLinkCanonicalAcceptedRequest(
            new ZLinkCanonicalRequestSourceFence(
                source.OwnerId,
                source.LeaseGeneration,
                sourceNodeRid,
                source.NodeGeneration
            ),
            source.SpotId,
            operationHigh,
            operationLow,
            replyRouteId,
            targetSpotId,
            targetSpotGeneration,
            targetNodeRid,
            targetNodeGeneration,
            targetAuthorityOwnerGeneration,
            targetOwnerLeaseGeneration,
            metadata,
            payload
        );
    }

    private readonly record struct CanonicalSavedWorkOperation(
        string SourceOwnerId,
        ulong SourceOwnerLeaseGeneration,
        string SourceNodeRid,
        ulong SourceNodeGeneration,
        ulong OperationHigh,
        ulong OperationLow
    );

    private static void ReadCanonicalFrozenRecordBody(ref CanonicalReader reader, byte recordKind)
    {
        switch (recordKind)
        {
            case (byte)ServiceWireCodec.MeshRecordKind.NodeSend
            or (byte)ServiceWireCodec.MeshRecordKind.NodeRequest:
                ReadCanonicalApplicationPayload(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.ChannelSend
            or (byte)ServiceWireCodec.MeshRecordKind.ChannelRequest:
                _ = reader.ReadText8();
                ReadCanonicalApplicationPayload(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.SpotSend
            or (byte)ServiceWireCodec.MeshRecordKind.SpotRequest:
                ReadCanonicalSpotFence(ref reader);
                ReadCanonicalApplicationPayload(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.SpotMulticast:
                _ = reader.ReadText8();
                _ = reader.ReadText8();
                ReadCanonicalApplicationPayload(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.SpotControl:
                ReadCanonicalActorControl(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.Completion:
                //  Schema terminal-failure-integrity: the frozen completion's
                //  terminal/failure pair must match the schema table, and a
                //  failure terminal carries no application payload.
                var completionTerminal = reader.ReadUInt32();
                var completionFailure = reader.ReadUInt32();
                if (
                    !IsCanonicalTerminalResult(completionTerminal)
                    || !ServiceWireConstants.ValidTerminalFailure(
                        completionTerminal,
                        completionFailure
                    )
                )
                    throw new InvalidDataException("The saved-work terminal result is invalid.");
                var hasPayload = reader.ReadByte();
                if (hasPayload > 1)
                    throw new InvalidDataException("The saved-work payload flag is invalid.");
                if (hasPayload == 1)
                {
                    if (completionTerminal != 0)
                        throw new InvalidDataException(
                            "A failed saved-work completion cannot carry a payload."
                        );
                    ReadCanonicalApplicationPayload(ref reader);
                }
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.SendReady:
                ReadCanonicalSendReadyDestination(ref reader);
                return;
            case (byte)ServiceWireCodec.MeshRecordKind.RelocationControl:
                ReadCanonicalRelocationControl(ref reader);
                return;
            default:
                throw new InvalidDataException("The relocation saved work record kind is invalid.");
        }
    }

    private static bool IsCanonicalFrozenOperation(
        byte recordKind,
        uint operationKind,
        bool operationNonzero
    ) =>
        recordKind switch
        {
            (byte)ServiceWireCodec.MeshRecordKind.NodeSend
            or (byte)ServiceWireCodec.MeshRecordKind.ChannelSend
            or (byte)ServiceWireCodec.MeshRecordKind.SpotMulticast
            or (byte)ServiceWireCodec.MeshRecordKind.SendReady
            or (byte)ServiceWireCodec.MeshRecordKind.RelocationControl => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.None
                && !operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.NodeRequest => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.NodeRequest
                && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.ChannelRequest => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.ChannelRequest
                && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.SpotSend
            or (byte)ServiceWireCodec.MeshRecordKind.ActorSend => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.None
                && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.SpotRequest => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.SpotRequest
                && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.SpotControl => operationKind
            == (uint)ServiceWireCodec.MeshOperationKind.None
                ? !operationNonzero
                : operationKind
                    is (uint)ServiceWireCodec.MeshOperationKind.ActorDestroy
                        or (uint)ServiceWireCodec.MeshOperationKind.ActorJoin
                        or (uint)ServiceWireCodec.MeshOperationKind.ActorLeave
                    && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.ActorRequest => operationKind
                == (uint)ServiceWireCodec.MeshOperationKind.ActorRequest
                && operationNonzero,
            (byte)ServiceWireCodec.MeshRecordKind.Completion => operationKind
                is >= (uint)ServiceWireCodec.MeshOperationKind.NodeRequest
                    and <= (uint)ServiceWireCodec.MeshOperationKind.ActorCreate
                && operationNonzero,
            _ => false,
        };

    private static void ReadCanonicalActorControl(ref CanonicalReader reader)
    {
        var lifecycle = reader.ReadByte();
        if (lifecycle is < 1 or > 5)
            throw new InvalidDataException("The Actor lifecycle kind is invalid.");
        var body = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        if (lifecycle == 2)
        {
            ReadCanonicalOptionalActorMembership(ref body);
            ReadCanonicalActorMembership(ref body);
        }
        else if (lifecycle == 3)
        {
            ReadCanonicalActorMembership(ref body);
            ReadCanonicalActorMembership(ref body);
        }
        else
        {
            ReadCanonicalActorMembership(ref body);
        }
        body.RequireEnd("Actor lifecycle control");
    }

    private static void ReadCanonicalOptionalActorMembership(ref CanonicalReader reader)
    {
        var present = reader.ReadByte();
        if (present > 1)
            throw new InvalidDataException("The Actor membership presence flag is invalid.");
        var body = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        if (present == 1)
            ReadCanonicalActorMembership(ref body);
        body.RequireEnd("optional Actor membership");
    }

    private static void ReadCanonicalActorMembership(ref CanonicalReader reader)
    {
        ReadCanonicalActorRef(ref reader);
        ReadCanonicalSpotRef(ref reader);
    }

    private static void ReadCanonicalActorRef(ref CanonicalReader reader)
    {
        _ = reader.ReadText8();
        if (reader.ReadUInt64() == 0)
            throw new InvalidDataException("The Actor generation is invalid.");
    }

    private static void ReadCanonicalSpotRef(ref CanonicalReader reader)
    {
        _ = reader.ReadText8();
        if (reader.ReadUInt64() == 0)
            throw new InvalidDataException("The Spot generation is invalid.");
    }

    private static void ReadCanonicalActorFence(ref CanonicalReader reader)
    {
        ReadCanonicalActorRef(ref reader);
        _ = reader.ReadRid8();
        if (reader.ReadUInt64() == 0 || reader.ReadUInt64() == 0 || reader.ReadUInt64() == 0)
            throw new InvalidDataException("The Actor authority fence is invalid.");
    }

    private static void ReadCanonicalSendReadyDestination(ref CanonicalReader reader)
    {
        var kind = reader.ReadByte();
        if (kind is < 1 or > 5)
            throw new InvalidDataException("The send-ready destination kind is invalid.");
        var body = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        switch (kind)
        {
            case 1 or 2:
                _ = body.ReadText8();
                break;
            case 3:
                ReadCanonicalSpotFence(ref body);
                break;
            case 4:
                ReadCanonicalActorFence(ref body);
                break;
            case 5:
                ReadCanonicalActorFence(ref body);
                if (body.ReadUInt64() == 0)
                    throw new InvalidDataException("The session binding generation is invalid.");
                break;
        }
        body.RequireEnd("send-ready destination");
    }

    private static void ReadCanonicalRelocationControl(ref CanonicalReader reader)
    {
        if (
            reader.ReadByte() > (byte)ServiceWireCodec.RelocationPhase.Aborted
            || reader.ReadByte()
                is < (byte)ServiceWireCodec.RelocationRole.Source
                    or > (byte)ServiceWireCodec.RelocationRole.Coordinator
        )
            throw new InvalidDataException("The relocation control discriminator is invalid.");
        var relocationId = reader.ReadBytes(16);
        if (relocationId.Span.IndexOfAnyExcept((byte)0) < 0)
            throw new InvalidDataException("The relocation control id is invalid.");
        ReadCanonicalRelocationObject(ref reader);
        //  Schema terminal-failure-integrity: the relocation-control-data
        //  terminal/failure pair must match the schema table.
        var controlTerminal = reader.ReadUInt32();
        var controlFailure = reader.ReadUInt32();
        if (
            !IsCanonicalTerminalResult(controlTerminal)
            || !ServiceWireConstants.ValidTerminalFailure(controlTerminal, controlFailure)
        )
            throw new InvalidDataException("The relocation control result is invalid.");
    }

    private static void ReadCanonicalRelocationObject(ref CanonicalReader reader)
    {
        var kind = reader.ReadByte();
        if (kind is < 1 or > 3)
            throw new InvalidDataException("The relocation object kind is invalid.");
        var body = new CanonicalReader(reader.ReadBytes(reader.ReadUInt16()));
        if (kind == 1)
        {
            ReadCanonicalActorRef(ref body);
            if (body.ReadUInt64() == 0)
                throw new InvalidDataException("The Actor owner generation is invalid.");
        }
        else if (kind == 2)
        {
            ReadCanonicalSpotRef(ref body);
            if (body.ReadUInt64() == 0)
                throw new InvalidDataException("The Spot owner generation is invalid.");
        }
        else
        {
            _ = body.ReadText8();
            _ = body.ReadText8();
            if (body.ReadUInt64() == 0)
                throw new InvalidDataException("The Instance Spot generation is invalid.");
        }
        body.RequireEnd("relocation object identity");
    }

    private static void ReadCanonicalSpotFence(ref CanonicalReader reader)
    {
        _ = reader.ReadText8();
        if (reader.ReadUInt64() == 0)
            throw new InvalidDataException("The relocation Spot generation is invalid.");
        _ = reader.ReadText8();
        if (reader.ReadUInt64() == 0 || reader.ReadUInt64() == 0 || reader.ReadUInt64() == 0)
            throw new InvalidDataException("The relocation Spot authority fence is invalid.");
    }

    private static void ReadCanonicalApplicationPayload(ref CanonicalReader reader)
    {
        if (reader.ReadByte() != 1)
            throw new InvalidDataException(
                "The relocation application payload version is invalid."
            );
        var body = new CanonicalReader(reader.ReadBytes(checked((int)reader.ReadUInt32())));
        _ = body.ReadText8();
        _ = body.ReadText8();
        _ = body.ReadBytes(checked((int)body.ReadUInt32()));
        body.RequireEnd("relocation application payload");
    }

    private static ZLinkCanonicalApplicationPayload ReadCanonicalApplicationPayloadProjection(
        ref CanonicalReader reader
    )
    {
        if (reader.ReadByte() != 1)
            throw new InvalidDataException(
                "The relocation application payload version is invalid."
            );
        var body = new CanonicalReader(reader.ReadBytes(checked((int)reader.ReadUInt32())));
        var packetName = body.ReadText8();
        var contentType = body.ReadText8();
        var payload = body.ReadBytes(checked((int)body.ReadUInt32()));
        body.RequireEnd("relocation application payload");
        return new ZLinkCanonicalApplicationPayload(packetName, contentType, payload);
    }

    private static void ReadCanonicalMetadata(ref CanonicalReader reader)
    {
        if (reader.ReadByte() != 1)
            throw new InvalidDataException("The relocation metadata version is invalid.");
        var count = reader.ReadByte();
        var keys = new HashSet<string>(StringComparer.Ordinal);
        for (var index = 0; index < count; index++)
        {
            if (!keys.Add(reader.ReadText8()))
                throw new InvalidDataException("The relocation metadata contains a duplicate key.");
            _ = reader.ReadText16();
        }
    }

    private static ZLinkMessageMetadata ReadCanonicalMetadataProjection(ref CanonicalReader reader)
    {
        if (reader.ReadByte() != 1)
            throw new InvalidDataException("The relocation metadata version is invalid.");
        var count = reader.ReadByte();
        var values = new Dictionary<string, string>(count, StringComparer.Ordinal);
        for (var index = 0; index < count; index++)
            if (!values.TryAdd(reader.ReadText8(), reader.ReadText16()))
                throw new InvalidDataException("The relocation metadata contains a duplicate key.");
        return new ZLinkMessageMetadata(values);
    }

    private static bool IsCanonicalTerminalResult(uint value) =>
        value == (uint)ServiceWireCodec.RequestTerminalResult.Ok
        || value
            is >= (uint)ServiceWireCodec.RequestTerminalResult.TimedOut
                and <= (uint)ServiceWireCodec.RequestTerminalResult.Backpressured;

    private sealed class CanonicalTimerProjection(
        string timerId,
        long dueUnixTimeMilliseconds,
        long periodMilliseconds,
        string handlerType,
        byte overrunPolicy,
        ulong maxCatchUpTicks,
        bool stopOnUnhandledException,
        ulong lastCompletedDeliveryIndex,
        ulong lastCompletedScheduledIndex,
        long nextScheduledAtUnixMilliseconds
    )
    {
        private ZLinkCanonicalPendingTimerTick? _pendingTick;

        internal string TimerId { get; } = timerId;

        internal void AppendPendingTick(ZLinkCanonicalPendingTimerTick pendingTick)
        {
            _pendingTick = pendingTick;
        }

        internal ZLinkRelocationLogicalTimer ToRelocationTimer() =>
            new(TimerId, dueUnixTimeMilliseconds, periodMilliseconds, ReadOnlyMemory<byte>.Empty)
            {
                PendingAcceptedSequence = _pendingTick?.AcceptedSequence ?? 0,
                CanonicalTimer = new ZLinkCanonicalLogicalTimer(
                    handlerType,
                    overrunPolicy,
                    maxCatchUpTicks,
                    stopOnUnhandledException,
                    lastCompletedDeliveryIndex,
                    lastCompletedScheduledIndex,
                    nextScheduledAtUnixMilliseconds,
                    _pendingTick
                ),
            };
    }

    private ref struct VersionedMemoryReader(ReadOnlyMemory<byte> source)
    {
        private readonly ReadOnlyMemory<byte> _source = source;
        private int _offset;

        internal int Remaining => _source.Length - _offset;

        internal byte ReadByte() => ReadBytes(1).Span[0];

        internal ushort ReadUInt16() =>
            BinaryPrimitives.ReadUInt16LittleEndian(ReadBytes(sizeof(ushort)).Span);

        internal uint ReadUInt32() =>
            BinaryPrimitives.ReadUInt32LittleEndian(ReadBytes(sizeof(uint)).Span);

        internal ulong ReadUInt64() =>
            BinaryPrimitives.ReadUInt64LittleEndian(ReadBytes(sizeof(ulong)).Span);

        internal long ReadInt64() =>
            BinaryPrimitives.ReadInt64LittleEndian(ReadBytes(sizeof(long)).Span);

        internal int ReadInt32() =>
            BinaryPrimitives.ReadInt32LittleEndian(ReadBytes(sizeof(int)).Span);

        internal string ReadString()
        {
            var size = ReadUInt16();
            if (size == 0)
                throw new InvalidDataException("A relocation string is empty.");
            try
            {
                return StrictUtf8.GetString(ReadBytes(size).Span);
            }
            catch (DecoderFallbackException error)
            {
                throw new InvalidDataException(
                    "A relocation string contains invalid UTF-8.",
                    error
                );
            }
        }

        internal ReadOnlyMemory<byte> ReadByteField(int maximum)
        {
            var size = ReadInt32();
            if (size < 0 || size > maximum)
                throw new InvalidDataException("A relocation byte field exceeds its bound.");
            return ReadBytes(size);
        }

        internal int ReadCount(int maximum, string name)
        {
            var count = ReadInt32();
            if (count < 0 || count > maximum)
                throw new InvalidDataException($"The relocation {name} count exceeds its bound.");
            return count;
        }

        internal int ReadCountWithinRemaining(int minimumItemBytes, string name)
        {
            var count = ReadCount(int.MaxValue, name);
            if (count > Remaining / minimumItemBytes)
                throw new InvalidDataException(
                    $"The relocation {name} count exceeds the remaining payload."
                );
            return count;
        }

        internal ReadOnlyMemory<byte> ReadBytes(int length)
        {
            if (length < 0 || length > _source.Length - _offset)
                throw new EndOfStreamException();
            var value = _source.Slice(_offset, length);
            _offset += length;
            return value;
        }

        internal void RequireEnd(string field)
        {
            if (_offset != _source.Length)
                throw new InvalidDataException($"The {field} contains trailing bytes.");
        }
    }

    private ref struct CanonicalReader(ReadOnlyMemory<byte> source)
    {
        private readonly ReadOnlyMemory<byte> _source = source;
        private int _offset;

        internal byte ReadByte() => ReadBytes(1).Span[0];

        internal ushort ReadUInt16() =>
            BinaryPrimitives.ReadUInt16BigEndian(ReadBytes(sizeof(ushort)).Span);

        internal uint ReadUInt32() =>
            BinaryPrimitives.ReadUInt32BigEndian(ReadBytes(sizeof(uint)).Span);

        internal ulong ReadUInt64() =>
            BinaryPrimitives.ReadUInt64BigEndian(ReadBytes(sizeof(ulong)).Span);

        internal ulong ReadNonzeroUInt64(string field)
        {
            var value = ReadUInt64();
            if (value == 0)
                throw new InvalidDataException($"The relocation saved work {field} is invalid.");
            return value;
        }

        internal ReadOnlyMemory<byte> ReadRid8()
        {
            var length = ReadByte();
            if (length == 0)
                throw new InvalidDataException("A relocation RoutingId is empty.");
            return ReadBytes(length);
        }

        internal string ReadText8()
        {
            var length = ReadByte();
            if (length == 0)
                throw new InvalidDataException("A relocation string is empty.");
            return DecodeText(ReadBytes(length).Span);
        }

        internal string ReadText16()
        {
            var length = ReadUInt16();
            if (length == 0)
                throw new InvalidDataException("A relocation string is empty.");
            return DecodeText(ReadBytes(length).Span);
        }

        internal static string DecodeText(ReadOnlySpan<byte> encoded)
        {
            try
            {
                return StrictUtf8.GetString(encoded);
            }
            catch (DecoderFallbackException error)
            {
                throw new InvalidDataException(
                    "A relocation string contains invalid UTF-8.",
                    error
                );
            }
        }

        internal ReadOnlyMemory<byte> ReadBytes(int length)
        {
            if (length < 0 || length > _source.Length - _offset)
                throw new EndOfStreamException();
            var value = _source.Slice(_offset, length);
            _offset += length;
            return value;
        }

        internal void RequireEnd(string field)
        {
            if (_offset != _source.Length)
                throw new InvalidDataException($"The {field} contains trailing bytes.");
        }
    }

    private static void ValidateEnvelope(ZLinkRelocationEnvelope envelope)
    {
        if (envelope.AggregateId == Guid.Empty)
            throw new ArgumentException(
                "A relocation aggregate id must not be empty.",
                nameof(envelope)
            );
        if (envelope.AggregateGeneration is 0 or > long.MaxValue)
            throw new ArgumentOutOfRangeException(
                nameof(envelope),
                "A relocation aggregate generation must be a non-zero signed 63-bit value."
            );
        if (envelope.InventoryDigest.Length != System.Security.Cryptography.SHA256.HashSizeInBytes)
            throw new ArgumentException(
                $"A relocation inventory digest must contain {System.Security.Cryptography.SHA256.HashSizeInBytes} bytes.",
                nameof(envelope)
            );
        if (envelope.Participants.Count < 1)
            throw new ArgumentOutOfRangeException(
                nameof(envelope),
                "A relocation aggregate must contain at least one participant."
            );

        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var participant in envelope.Participants)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(participant.AuthorityKey.Value);
            if (!keys.Add(participant.AuthorityKey.Value))
                throw new ArgumentException(
                    $"Duplicate relocation participant '{participant.AuthorityKey.Value}'.",
                    nameof(envelope)
                );
            if (
                participant.ObjectGeneration is 0 or > long.MaxValue
                || participant.AuthorityOwnerGeneration is 0 or > long.MaxValue
            )
                throw new ArgumentOutOfRangeException(
                    nameof(envelope),
                    "Relocation participant generations must be non-zero signed 63-bit values."
                );
            if (participant.LogicalTimers.Count > MaxTimerItems)
                throw new ArgumentOutOfRangeException(
                    nameof(envelope),
                    "A relocation participant contains too many timers."
                );

            ulong previousSequence = 0;
            foreach (var job in participant.AcceptedJobs)
            {
                if (job.AcceptedSequence == 0 || job.AcceptedSequence <= previousSequence)
                    throw new ArgumentException(
                        "Accepted job sequences must be strictly increasing.",
                        nameof(envelope)
                    );
                previousSequence = job.AcceptedSequence;
            }
            var timerIds = new HashSet<string>(StringComparer.Ordinal);
            foreach (var timer in participant.LogicalTimers)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(timer.TimerId);
                if (!timerIds.Add(timer.TimerId))
                    throw new ArgumentException(
                        $"Duplicate logical timer '{timer.TimerId}'.",
                        nameof(envelope)
                    );
                if (timer.PeriodMilliseconds < 0)
                    throw new ArgumentOutOfRangeException(
                        nameof(envelope),
                        "A logical timer period cannot be negative."
                    );
            }
        }
    }

    private static void WriteString(BinaryWriter writer, string value)
    {
        var encoded = Encoding.UTF8.GetBytes(value);
        if (encoded.Length is < 1 or > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(
                nameof(value),
                $"Relocation strings must be non-empty UTF-8 byte sequences of at most {ushort.MaxValue} bytes."
            );
        writer.Write((ushort)encoded.Length);
        writer.Write(encoded);
    }

    private static string ReadString(BinaryReader reader)
    {
        var size = reader.ReadUInt16();
        if (size == 0)
            throw new InvalidDataException("A relocation string is empty.");
        return Encoding.UTF8.GetString(ReadExact(reader, size));
    }

    private static void WriteBytes(BinaryWriter writer, ReadOnlySpan<byte> value)
    {
        writer.Write(value.Length);
        writer.Write(value);
    }

    private static byte[] ReadBytes(BinaryReader reader, int maximum)
    {
        var size = reader.ReadInt32();
        if (size < 0 || size > maximum)
            throw new InvalidDataException("A relocation byte field exceeds its bound.");
        return ReadExact(reader, size);
    }

    private static int ReadCount(BinaryReader reader, int maximum, string name)
    {
        var count = reader.ReadInt32();
        if (count < 0 || count > maximum)
            throw new InvalidDataException($"The relocation {name} count exceeds its bound.");
        return count;
    }

    private static int ReadCountWithinRemaining(
        BinaryReader reader,
        Stream input,
        int minimumItemBytes,
        string name
    )
    {
        var count = ReadCount(reader, int.MaxValue, name);
        if (count > (input.Length - input.Position) / minimumItemBytes)
            throw new InvalidDataException(
                $"The relocation {name} count exceeds the remaining payload."
            );
        return count;
    }

    private static byte[] ReadExact(BinaryReader reader, int size)
    {
        var value = reader.ReadBytes(size);
        if (value.Length != size)
            throw new EndOfStreamException();
        return value;
    }

    private sealed class CountingStream : Stream
    {
        private long _length;

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => _length;
        public override long Position
        {
            get => Length;
            set => throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count) =>
            _length = checked(_length + count);

        public override void Write(ReadOnlySpan<byte> buffer) =>
            _length = checked(_length + buffer.Length);

        public override void Flush() { }

        public override int Read(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) =>
            throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }

    private sealed class HashStream(IncrementalHash hash) : Stream
    {
        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Write(byte[] buffer, int offset, int count) =>
            hash.AppendData(buffer, offset, count);

        public override void Write(ReadOnlySpan<byte> buffer) => hash.AppendData(buffer);

        public override void Flush() { }

        public override int Read(byte[] buffer, int offset, int count) =>
            throw new NotSupportedException();

        public override long Seek(long offset, SeekOrigin origin) =>
            throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();
    }
}

internal static class ZLinkCrc32C
{
    internal static uint Compute(ReadOnlySpan<byte> data)
    {
        var crc = uint.MaxValue;
        Append(ref crc, data);
        return ~crc;
    }

    internal static void Append(ref uint crc, ReadOnlySpan<byte> data)
    {
        foreach (var value in data)
        {
            crc ^= value;
            for (var bit = 0; bit < 8; bit++)
                crc = (crc >> 1) ^ (0x82f63b78u & (uint)-(int)(crc & 1));
        }
    }
}
