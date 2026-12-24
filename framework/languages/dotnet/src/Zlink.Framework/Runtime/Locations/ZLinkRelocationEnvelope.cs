using System.Buffers;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Text;
using Google.Protobuf;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkRelocationQueuedJob(
    ulong AcceptedSequence,
    ReadOnlyMemory<byte> Payload
)
{
    internal ZLinkRelocationQueuedJob(ulong sequence, ZLinkServiceWireCodec.FrozenRecord record)
        : this(sequence, record.Payload.GetValueOrDefault()) => FrozenRecord = record;

    internal ZLinkServiceWireCodec.FrozenRecord? FrozenRecord { get; init; }
    internal Pb.JoinRelocationSavedWorkPayload? JoinRecovery { get; init; }
    internal bool IsJoinRecovery => FrozenRecord?.Head.Body.JoinRelocationSavedWork is not null;

    internal ZLinkServiceWireCodec.FrozenRecord RequireFrozenRecord() =>
        FrozenRecord
        ?? throw new InvalidDataException("The queued relocation work has no frozen record.");

    internal ZLinkCanonicalRequestSourceFence? RequestSource { get; init; }
    internal ZLinkCanonicalAcceptedRequest? CanonicalRequest { get; init; }
    internal ZLinkCanonicalAcceptedPublish? CanonicalPublish { get; init; }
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
    Pb.MetadataFrame? Metadata,
    ZLinkCanonicalApplicationPayload ApplicationPayload,
    bool InstanceIntent = false,
    bool TargetsActor = false
);

internal sealed record ZLinkCanonicalAcceptedPublish(
    string ChannelName,
    string Topic,
    string? SourceSpotId,
    Pb.MetadataFrame? Metadata,
    ZLinkCanonicalApplicationPayload ApplicationPayload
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
    internal Pb.RelocationSessionBinding? SessionBinding { get; init; }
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
    internal ReadOnlySequence<byte> CanonicalLogicalStream { get; init; }
    internal bool IsCanonicalStream => !CanonicalLogicalStream.IsEmpty;
    internal ulong CanonicalRelocationHigh { get; init; }
    internal ulong CanonicalRelocationLow { get; init; }
    internal long CanonicalApplicationVersion { get; init; }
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

    internal static void EncodeTo(Stream stream, ZLinkRelocationEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(envelope);
        if (!envelope.CanonicalLogicalStream.IsEmpty)
        {
            foreach (var segment in envelope.CanonicalLogicalStream)
                stream.Write(segment.Span);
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

    internal static bool IsVersionedEnvelope(ReadOnlySpan<byte> encoded) =>
        encoded.Length >= sizeof(uint) && BinaryPrimitives.ReadUInt32LittleEndian(encoded) == Magic;

    internal static ZLinkRelocationEnvelope DecodeOwned(
        ReadOnlyMemory<byte> encoded,
        ReadOnlyMemory<byte> inventoryDigest = default,
        (ulong Length, uint Checksum)? expectedStream = null
    )
    {
        if (encoded.Length < sizeof(uint))
            throw new InvalidDataException("The relocation logical stream is truncated.");
        return !IsVersionedEnvelope(encoded.Span)
            ? DecodeCanonical(encoded, inventoryDigest, expectedStream)
            : DecodeVersioned(encoded);
    }

    internal static ZLinkRelocationEnvelope Decode(
        Stream stream,
        ReadOnlyMemory<byte> inventoryDigest = default,
        (ulong Length, uint Checksum)? expectedStream = null
    )
    {
        ArgumentNullException.ThrowIfNull(stream);
        if (!stream.CanSeek)
            return DecodeOwned(ReadNonSeekableOwnedMemory(stream), inventoryDigest, expectedStream);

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
        if (!IsVersionedEnvelope(header))
        {
            var remaining = stream.Length - start;
            if (remaining > int.MaxValue)
                throw new InvalidDataException(
                    "The canonical relocation logical stream exceeds its decode bound."
                );
            var bytes = new byte[checked((int)remaining)];
            stream.ReadExactly(bytes);
            return DecodeCanonical(bytes, inventoryDigest, expectedStream);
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
        ReadOnlyMemory<byte> inventoryDigest,
        (ulong Length, uint Checksum)? expectedStream
    )
    {
        if (expectedStream is not { } manifest)
            throw new InvalidDataException(
                "Canonical relocation requires its logical stream manifest."
            );
        var projection = new CanonicalStreamProjection();
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            manifest.Length,
            manifest.Checksum,
            onRecord: projection.Add
        );
        if ((validator.Push(encoded.Span) ?? validator.Finish()) is { } error)
            throw new InvalidDataException(
                $"Invalid relocation logical stream at {error.Field} ({error.Rule})."
            );
        return projection.Complete(inventoryDigest) with { CanonicalLogicalStream = new(encoded) };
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
            internal Pb.RelocationSessionBinding? Binding { get; set; }
        }

        private Participant GetParticipant(ulong id) =>
            _participants.TryGetValue(id, out var participant)
                ? participant
                : throw new InvalidDataException(
                    "The relocation record participant is outside its inventory."
                );

        internal void Add(
            Pb.RelocationRecordHeader header,
            ReadOnlySpan<byte> payload,
            ServiceWireValidator.RelocationAttachment attachment
        ) => AddOwned(header, payload.ToArray(), attachment);

        internal void AddOwned(
            Pb.RelocationRecordHeader header,
            ReadOnlyMemory<byte> payload,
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
                    _participants.Add(
                        header.ApplicationState.ParticipantId,
                        new Participant(payload)
                    );
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.SavedWork:
                    var work = header.SavedWork;
                    var frozen = new ZLinkServiceWireCodec.FrozenRecord(work.Record, payload);
                    var job = ProjectSavedWork(
                        work.Order,
                        frozen,
                        _identity!,
                        out var operation
                    ) with
                    {
                        JoinRecovery = attachment.JoinRelocationSavedWorkPayload,
                    };
                    if (operation is { } exactOperation && !_operations.Add(exactOperation))
                        throw new InvalidDataException(
                            "The relocation saved work contains a duplicate operation identity."
                        );
                    GetParticipant(work.ParticipantId).Jobs.Add(job);
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.TimerRegistration:
                    var timer = header.TimerRegistration;
                    GetParticipant(timer.ParticipantId)
                        .Timers.Add(
                            timer.Name,
                            new CanonicalTimerProjection(
                                timer.Name,
                                checked((long)timer.NextScheduledAtUnixMilliseconds),
                                checked((long)timer.PeriodMilliseconds),
                                timer.HandlerType,
                                (byte)
                                    ZLinkServiceWireCodec.FromWireTimerOverrunPolicy(
                                        timer.OverrunPolicy
                                    ),
                                timer.MaxCatchUpTicks,
                                timer.StopOnUnhandledException,
                                timer.LastCompletedDeliveryIndex,
                                timer.LastCompletedScheduledIndex,
                                checked((long)timer.NextScheduledAtUnixMilliseconds)
                            )
                        );
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.PendingTimerTick:
                    var pending = header.PendingTimerTick;
                    if (
                        !GetParticipant(pending.ParticipantId)
                            .Timers.TryGetValue(pending.TimerName, out var registration)
                    )
                        throw new InvalidDataException(
                            "The pending relocation timer registration is missing."
                        );
                    registration.AppendPendingTick(
                        new(
                            pending.Order,
                            pending.DeliveryIndex,
                            pending.ScheduledIndex,
                            checked((long)pending.ScheduledAtUnixMilliseconds),
                            pending.SkippedTicks
                        )
                    );
                    break;
                case Pb.RelocationRecordHeader.RecordOneofCase.SessionBinding:
                    var binding = header.SessionBinding;
                    GetParticipant(binding.ParticipantId).Binding = binding;
                    break;
            }
        }

        internal ZLinkRelocationEnvelope Complete(ReadOnlyMemory<byte> inventoryDigest)
        {
            if (_root is null || _identity is null || _participants.Count == 0)
                throw new InvalidDataException(
                    "The relocation envelope identity or inventory is empty."
                );

            var objectKind = (ZLinkPlacementObjectKind)_identity.Kind;
            // Instance roots carry their owner generation through the Store inventory.
            var ownerGeneration =
                objectKind == ZLinkPlacementObjectKind.InstanceSpot
                    ? 1UL
                    : _identity.ExpectedAuthorityOwnerGeneration;
            var authorityKey = objectKind switch
            {
                ZLinkPlacementObjectKind.Actor => ZLinkAuthorityKeyCodec.EncodeActor(
                    _identity.ObjectId
                ),
                ZLinkPlacementObjectKind.UserSpot or ZLinkPlacementObjectKind.InstanceSpot =>
                    ZLinkAuthorityKeyCodec.EncodeSpot(_identity.ObjectId),
                _ => throw new InvalidDataException("The relocation object kind is invalid."),
            };
            var participants = _participants
                .Select(
                    (entry, index) =>
                        new ZLinkRelocationParticipantEnvelope(
                            index == 0
                                ? authorityKey
                                : new($"{authorityKey.Value}#participant:{entry.Key}"),
                            objectKind,
                            _identity.ObjectGeneration,
                            ownerGeneration,
                            entry.Value.State,
                            entry.Value.Jobs,
                            entry
                                .Value.Timers.Values.Select(static timer =>
                                    timer.ToRelocationTimer()
                                )
                                .ToArray(),
                            RecoveryPayload: ReadOnlyMemory<byte>.Empty,
                            CompletionPayload: ReadOnlyMemory<byte>.Empty
                        )
                        {
                            CanonicalParticipantId = entry.Key,
                            SessionBinding = entry.Value.Binding,
                        }
                )
                .ToArray();
            var digest = inventoryDigest.IsEmpty
                ? new byte[System.Security.Cryptography.SHA256.HashSizeInBytes]
                : inventoryDigest.ToArray();
            var relocation = _root.Relocation;
            var fence = ZLinkAggregateInventory.RelocationFence(
                RelocationGuid(relocation.High, relocation.Low)
            );
            var result = new ZLinkRelocationEnvelope(
                fence.AggregateId,
                fence.AggregateGeneration,
                digest,
                participants
            )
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

    internal static void WriteStreamRecord(
        Stream stream,
        Pb.RelocationRecordHeader header,
        ReadOnlyMemory<byte> payload,
        CanonicalStreamProjection? projection = null
    )
    {
        header.PayloadLength = checked((ulong)payload.Length);
        if (projection is not null)
        {
            if (
                ServiceWireValidator.ValidateRelocationRecordPayload(
                    header,
                    payload.Span,
                    out var attachment
                ) is
                { } error
            )
                throw new InvalidDataException(
                    $"Invalid relocation record at {error.Field} ({error.Rule})."
                );
            projection.AddOwned(header, payload, attachment);
        }
        header.WriteDelimitedTo(stream);
        stream.Write(payload.Span);
    }

    internal static void WriteStreamRoot(
        Stream stream,
        Guid aggregateId,
        ZLinkServiceWireCodec.RelocationObjectRecord identity,
        long applicationVersion,
        CanonicalStreamProjection? projection = null
    )
    {
        Span<byte> id = stackalloc byte[16];
        aggregateId.TryWriteBytes(id, bigEndian: true, out _);
        WriteStreamRecord(
            stream,
            new()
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
            },
            default,
            projection
        );
    }

    internal static void WriteStreamBinding(
        Stream stream,
        ulong participantId,
        Pb.RelocationSessionBinding binding,
        CanonicalStreamProjection? projection = null
    ) =>
        WriteStreamRecord(
            stream,
            new()
            {
                SessionBinding = new()
                {
                    ParticipantId = participantId,
                    SessionOwnerNodeRid = binding.SessionOwnerNodeRid,
                    SessionOwnerNodeGeneration = binding.SessionOwnerNodeGeneration,
                    SessionOwnerId = binding.SessionOwnerId,
                    SessionOwnerLeaseGeneration = binding.SessionOwnerLeaseGeneration,
                    SessionRid = binding.SessionRid,
                    BindingGeneration = binding.BindingGeneration,
                },
            },
            default,
            projection
        );

    internal static void WriteStreamSavedWork(
        Stream stream,
        ulong participantId,
        ZLinkRelocationQueuedJob job,
        CanonicalStreamProjection? projection = null
    )
    {
        var work = job.RequireFrozenRecord();
        WriteStreamRecord(
            stream,
            new()
            {
                SavedWork = new()
                {
                    ParticipantId = participantId,
                    Order = job.AcceptedSequence,
                    Record = work.Head,
                },
            },
            work.Payload.GetValueOrDefault(),
            projection
        );
    }

    internal static ZLinkRelocationQueuedJob ProjectSavedWork(
        ulong order,
        ZLinkServiceWireCodec.FrozenRecord work,
        ZLinkServiceWireCodec.RelocationObjectRecord identity
    ) => ProjectSavedWork(order, work, identity, out _);

    private static ZLinkRelocationQueuedJob ProjectSavedWork(
        ulong order,
        ZLinkServiceWireCodec.FrozenRecord work,
        ZLinkServiceWireCodec.RelocationObjectRecord identity,
        out CanonicalSavedWorkOperation? operation
    )
    {
        var head = work.Head;
        var (owner, lease, rid, generation, sourceSpot) = head.Source switch
        {
            { Case1: { } source } => (
                source.SourceOwnerId,
                source.SourceOwnerLeaseGeneration,
                source.SourceNodeRid,
                source.SourceNodeGeneration,
                (string?)null
            ),
            { Case2: { } source } => (
                source.SourceOwnerId,
                source.SourceOwnerLeaseGeneration,
                source.SourceNodeRid,
                source.SourceNodeGeneration,
                source.SourceSpotId
            ),
            { Case3: { } source } => (
                source.SourceOwnerId,
                source.SourceOwnerLeaseGeneration,
                source.SourceNodeRid,
                source.SourceNodeGeneration,
                (string?)null
            ),
            { Case4: { } source } => (
                source.SourceOwnerId,
                source.SourceOwnerLeaseGeneration,
                source.SourceNodeRid,
                source.SourceNodeGeneration,
                (string?)null
            ),
            _ => throw new InvalidDataException(
                "The relocation saved work source kind is invalid."
            ),
        };
        var sourceNode = RoutingId.From(rid.Span).ToHex();
        var high = head.OperationId?.High ?? 0;
        var low = head.OperationId?.Low ?? 0;
        operation = (high | low) == 0 ? null : new(owner, lease, sourceNode, generation, high, low);
        var job = new ZLinkRelocationQueuedJob(order, work);
        var actor = head.Body.Case9?.TargetActor ?? head.Body.Case10?.TargetActor;
        var spot = head.Body.Case5?.TargetSpot ?? head.Body.Case6?.TargetSpot;
        var instance = head.Body.Case14;
        var ready = instance?.Route.Case1;
        if (
            instance is not null
            && (
                ready is null
                || identity.Kind != (byte)ZLinkPlacementObjectKind.InstanceSpot
                || ready.TargetSpotId != identity.ObjectId
                || ready.Authority.ObjectGeneration != identity.ObjectGeneration
            )
        )
            throw new InvalidDataException(
                "The accepted Instance Spot work addresses another incarnation."
            );
        // The Join recovery attachment is projected with the stream record that carries it.
        if (job.IsJoinRecovery)
            return job;
        var publish = head.Body.Case7;
        if (actor is null && spot is null && ready is null && publish is null && Environment.GetEnvironmentVariable("PUB_REVERT") == "late")
            return job;
        if (actor is null && spot is null && ready is null && publish is null)
            throw new InvalidDataException(
                $"The relocation saved work kind '{head.Body.SelectedCaseCase}' cannot be replayed."
            );

        var descriptor = ZLinkServiceWireCodec.FrozenPayloadDescriptor(head.Body)!;
        var applicationPayload = new ZLinkCanonicalApplicationPayload(
            descriptor.PacketName,
            descriptor.ContentType,
            work.Payload.GetValueOrDefault()
        );
        if (publish is not null)
            return job with
            {
                CanonicalPublish = new(
                    publish.ChannelName,
                    publish.Topic,
                    sourceSpot,
                    head.Metadata,
                    applicationPayload
                ),
            };
        var targetId = actor?.ActorId ?? spot?.SpotId ?? ready!.TargetSpotId;
        var targetGeneration =
            actor?.ActorObjectGeneration
            ?? spot?.SpotObjectGeneration
            ?? ready!.Authority.ObjectGeneration;
        var targetRid = actor?.TargetNodeRid ?? spot?.TargetNodeRid ?? ready!.TargetNodeRid;
        var targetNodeGeneration =
            actor?.TargetNodeGeneration
            ?? spot?.TargetNodeGeneration
            ?? ready!.TargetNodeGeneration;
        var targetOwnerGeneration =
            actor?.ExpectedAuthorityOwnerGeneration
            ?? spot?.ExpectedAuthorityOwnerGeneration
            ?? ready!.Authority.AuthorityOwnerGeneration;
        var targetLease =
            actor?.ExpectedOwnerLeaseGeneration
            ?? spot?.ExpectedOwnerLeaseGeneration
            ?? ready!.Authority.LeaseGeneration;
        var reply =
            head.ReplyRoute?.Case3?.ReplyRouteId
            ?? head.ReplyRoute?.Case4?.ReplyRouteId
            ?? head.ReplyRoute?.Case5?.ReplyRouteId
            ?? 0;
        var requestSource = new ZLinkCanonicalRequestSourceFence(
            owner,
            lease,
            sourceNode,
            generation
        );
        return job with
        {
            RequestSource = requestSource,
            CanonicalRequest = new(
                requestSource,
                sourceSpot,
                high,
                low,
                reply,
                targetId,
                targetGeneration,
                RoutingId.From(targetRid.Span).ToHex(),
                targetNodeGeneration,
                targetOwnerGeneration,
                targetLease,
                head.Metadata,
                applicationPayload,
                ready?.InstanceIntent ?? false,
                TargetsActor: actor is not null
            ),
        };
    }

    private readonly record struct CanonicalSavedWorkOperation(
        string SourceOwnerId,
        ulong SourceOwnerLeaseGeneration,
        string SourceNodeRid,
        ulong SourceNodeGeneration,
        ulong OperationHigh,
        ulong OperationLow
    );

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
