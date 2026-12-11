using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Service;

internal static partial class ZLinkServiceWireCodec
{
    internal sealed record RelocationTargetRecord(
        RoutingId NodeRid,
        ulong NodeGeneration,
        string OwnerId,
        ulong OwnerLeaseGeneration
    );

    internal sealed record RelocationObjectRecord(
        byte Kind,
        string StableType,
        string ObjectId,
        ulong ObjectGeneration,
        ulong ExpectedAuthorityOwnerGeneration
    );

    //  Schema bounds relocationLogicalBytes / relocationChunkCount /
    //  relocationChunkBytes (service-wire-v1.schema.json) — the payload
    //  manifest and state-chunk fields must stay within these limits.
    internal const uint RelocationChunkCountBound = Protocol.ServiceWire.ServiceWireValidator.BOUNDS.relocationChunkCount;
    internal const uint RelocationChunkBytesBound = Protocol.ServiceWire.ServiceWireValidator.BOUNDS.relocationChunkBytes;

    internal sealed record RelocationPrepareRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        RelocationTargetRecord Target,
        byte InitiatorRole,
        RelocationObjectRecord Object,
        RoutingId SourceNodeRid,
        ulong SourceNodeGeneration,
        ulong PayloadTotalLength,
        uint PayloadChunkCount,
        uint PayloadChecksumCrc32c,
        ulong ApplicationVersion,
        ulong DeadlineUnixMs
    );

    internal sealed record RelocationReadyRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        RelocationTargetRecord Target,
        RelocationObjectRecord Object,
        byte SenderRole
    );

    internal sealed record RelocationFailedRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        RelocationTargetRecord Target,
        RelocationObjectRecord Object,
        byte SenderRole,
        ServiceWireConstants.FrameworkErrorCode FailureCode
    );

    internal sealed record FrozenRecord(Pb.FrozenRecord Head, ReadOnlyMemory<byte>? Payload)
    {
        internal FrozenRecord(ReadOnlyMemory<byte> replay)
            : this(ZLinkFrozenRecordCodec.Encode(replay.Span)) { }

        private FrozenRecord((Pb.FrozenRecord Head, ReadOnlyMemory<byte>? Payload) record)
            : this(record.Head, record.Payload) { }

        internal ReadOnlyMemory<byte>? ReceivedBytes { get; init; }

        internal ReadOnlyMemory<byte> Encoded => ReceivedBytes ?? Head.ToByteArray();

        internal byte[] EncodeReplay() => ZLinkFrozenRecordCodec.EncodeReplay(Head, Payload.GetValueOrDefault().Span);
    }

    internal sealed record RelocationDataRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        byte SenderRole,
        RelocationObjectRecord Object,
        FrozenRecord FrozenRecord
    );

    internal sealed record RelocationCutoverRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        byte SenderRole,
        RelocationObjectRecord Object,
        ulong BoundaryRecordCount,
        uint BoundaryChecksumCrc32c
    );

    internal sealed record RelocationStateRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        byte SenderRole,
        RelocationObjectRecord Object,
        uint ChunkOrdinal,
        ReadOnlyMemory<byte> ChunkData
    );

    internal static byte[] EncodeRelocationPrepare(RelocationPrepareRecord record) =>
        CreateRelocationPrepare(record).ToByteArray();

    internal static Pb.ServiceRecord CreateRelocationPrepare(RelocationPrepareRecord record)
    {
        var prepare = new Pb.RelocationPrepare
        {
            Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
            TargetAttemptGeneration = record.TargetAttemptGeneration,
            Coordinator = ToWireRelocationCoordinator(record.Coordinator),
            Target = ToWireRelocationTarget(record.Target),
            InitiatorRole = record.InitiatorRole == 1 ? Pb.RelocationRole.Source : default,
            Object = ToWireRelocationObject(record.Object),
            SourceNodeRid = ByteString.CopyFrom(record.SourceNodeRid.ToBytes()),
            SourceNodeGeneration = record.SourceNodeGeneration,
            PayloadTotalLength = record.PayloadTotalLength,
            PayloadChunkCount = record.PayloadChunkCount,
            PayloadChecksumCrc32C = record.PayloadChecksumCrc32c,
            ApplicationVersion = unchecked((long)record.ApplicationVersion),
            DeadlineUnixMs = record.DeadlineUnixMs,
        };
        var wire = new Pb.ServiceRecord { RelocationPrepare = prepare };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire;
    }

    internal static Pb.RelocationCoordinatorFence ToWireRelocationCoordinator(RelocationCoordinatorFence value) => new()
    {
        CoordinatorOwnerId = value.OwnerId,
        CoordinatorLeaseGeneration = value.LeaseGeneration,
        CoordinatorNodeRid = ByteString.CopyFrom(value.NodeRid.ToBytes()),
        CoordinatorNodeGeneration = value.NodeGeneration,
        ExpectedAuthorityStoreVersion = value.ExpectedAuthorityStoreVersion,
    };

    internal static Pb.RelocationObjectIdentity ToWireRelocationObject(RelocationObjectRecord value) =>
        value.Kind switch
        {
            1 => new()
            {
                Case1 = new()
                {
                    ActorId = value.ObjectId,
                    ActorObjectGeneration = value.ObjectGeneration,
                    ExpectedAuthorityOwnerGeneration = value.ExpectedAuthorityOwnerGeneration,
                },
            },
            2 => new()
            {
                Case2 = new()
                {
                    SpotId = value.ObjectId,
                    SpotObjectGeneration = value.ObjectGeneration,
                    ExpectedAuthorityOwnerGeneration = value.ExpectedAuthorityOwnerGeneration,
                },
            },
            3 when value.ExpectedAuthorityOwnerGeneration == 0 => new()
            {
                Case3 = new()
                {
                    InstanceType = value.StableType,
                    SpotId = value.ObjectId,
                    ObjectGeneration = value.ObjectGeneration,
                },
            },
            _ => throw new ArgumentOutOfRangeException(nameof(value)),
        };

    private static Pb.RelocationTargetFence ToWireRelocationTarget(RelocationTargetRecord target) =>
        new()
        {
            TargetNodeRid = ByteString.CopyFrom(target.NodeRid.ToBytes()),
            TargetNodeGeneration = target.NodeGeneration,
            TargetOwnerId = target.OwnerId,
            TargetOwnerLeaseGeneration = target.OwnerLeaseGeneration,
        };

    internal static byte[] EncodeRelocationReady(RelocationReadyRecord record) =>
        EncodeRelocationTerminal(new()
        {
            RelocationReady = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                Target = ToWireRelocationTarget(record.Target),
                Object = ToWireRelocationObject(record.Object),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
            },
        });

    internal static byte[] EncodeRelocationFailed(RelocationFailedRecord record) =>
        EncodeRelocationTerminal(new()
        {
            RelocationFailed = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                Target = ToWireRelocationTarget(record.Target),
                Object = ToWireRelocationObject(record.Object),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
                FailureCode = (Pb.FrameworkErrorCode)((uint)record.FailureCode + 1),
            },
        });

    private static byte[] EncodeRelocationTerminal(Pb.ServiceRecord wire)
    {
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(wire), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static IReadOnlyList<ReadOnlyMemory<byte>> EncodeRelocationData(RelocationDataRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            RelocationData = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
                Object = ToWireRelocationObject(record.Object),
                Record = record.FrozenRecord.Head,
            },
        };
        var payload = record.FrozenRecord.Payload;
        var context = new ValidatorContext
        {
            FrameCount = payload.HasValue ? 2 : 1,
            PayloadBytes = payload?.Length,
        };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        var head = wire.ToByteArray();
        return payload is { } bytes ? [head, bytes] : [head];
    }

    internal static ServiceWireCodec.RelocationObjectIdentity ToCanonicalObject(
        RelocationObjectRecord value
    ) =>
        (ServiceWireCodec.StatefulObjectKind)value.Kind switch
        {
            ServiceWireCodec.StatefulObjectKind.Actor =>
                new ServiceWireCodec.RelocationObjectIdentityCase0(
                    ServiceWireCodec.StatefulObjectKind.Actor,
                    new(new(value.ObjectId), new(value.ObjectGeneration)),
                    new(value.ExpectedAuthorityOwnerGeneration)
                ),
            ServiceWireCodec.StatefulObjectKind.UserSpot =>
                new ServiceWireCodec.RelocationObjectIdentityCase1(
                    ServiceWireCodec.StatefulObjectKind.UserSpot,
                    new(new(value.ObjectId), new(value.ObjectGeneration)),
                    new(value.ExpectedAuthorityOwnerGeneration)
                ),
            ServiceWireCodec.StatefulObjectKind.InstanceSpot =>
                new ServiceWireCodec.RelocationObjectIdentityCase2(
                    ServiceWireCodec.StatefulObjectKind.InstanceSpot,
                    new(value.StableType),
                    new(value.ObjectId),
                    new(value.ObjectGeneration)
                ),
            _ => throw new InvalidDataException("Unknown relocation object identity."),
        };

    internal static RelocationObjectRecord FromCanonicalObject(
        ServiceWireCodec.RelocationObjectIdentity value
    ) =>
        value switch
        {
            ServiceWireCodec.RelocationObjectIdentityCase0 actor => new(
                (byte)actor.ObjectKind,
                string.Empty,
                actor.Actor.ActorId.Value,
                actor.Actor.ObjectGeneration.Value,
                actor.ExpectedAuthorityOwnerGeneration.Value
            ),
            ServiceWireCodec.RelocationObjectIdentityCase1 spot => new(
                (byte)spot.ObjectKind,
                string.Empty,
                spot.Spot.SpotId.Value,
                spot.Spot.ObjectGeneration.Value,
                spot.ExpectedAuthorityOwnerGeneration.Value
            ),
            ServiceWireCodec.RelocationObjectIdentityCase2 spot => new(
                (byte)spot.ObjectKind,
                spot.InstanceType.Value,
                spot.SpotId.Value,
                spot.ObjectGeneration.Value,
                0
            ),
            _ => throw new InvalidDataException("Unknown relocation object identity."),
        };

    internal static byte[] EncodeRelocationCutover(RelocationCutoverRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            RelocationCutover = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = (Pb.RelocationRole)(record.SenderRole + 1),
                Object = ToWireRelocationObject(record.Object),
                BoundaryRecordCount = record.BoundaryRecordCount,
                BoundaryChecksumCrc32C = record.BoundaryChecksumCrc32c,
            },
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static byte[] EncodeRelocationState(RelocationStateRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            RelocationState = new()
            {
                Relocation = new() { High = record.RelocationId.High, Low = record.RelocationId.Low },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = record.SenderRole == 1 ? Pb.RelocationRole.Source : default,
                Object = ToWireRelocationObject(record.Object),
                ChunkOrdinal = record.ChunkOrdinal,
                ChunkData = UnsafeByteOperations.UnsafeWrap(record.ChunkData),
            },
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = 1 }) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static bool TryDecodeRelocationPrepare(
        ReadOnlySpan<byte> bytes,
        out RelocationPrepareRecord record,
        out DecodeError error
    ) => TryDecodeRelocationPrepare(bytes, 1, out record, out error);

    internal static bool TryDecodeRelocationPrepare(
        ReadOnlySpan<byte> bytes,
        int frameCount,
        out RelocationPrepareRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, frameCount, out var wire, out error))
            return false;
        if (wire.RelocationPrepare is not { } prepare)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationPrepare(prepare);
        return true;
    }

    internal static RelocationPrepareRecord ProjectRelocationPrepare(Pb.RelocationPrepare prepare) =>
        new(
            new(prepare.Relocation.High, prepare.Relocation.Low),
            prepare.TargetAttemptGeneration,
            ProjectRelocationCoordinator(prepare.Coordinator),
            ProjectRelocationTarget(prepare.Target),
            1,
            ProjectRelocationObject(prepare.Object),
            RoutingId.From(prepare.SourceNodeRid.Span),
            prepare.SourceNodeGeneration,
            prepare.PayloadTotalLength,
            prepare.PayloadChunkCount,
            prepare.PayloadChecksumCrc32C,
            checked((ulong)prepare.ApplicationVersion),
            prepare.DeadlineUnixMs
        );

    internal static RelocationCoordinatorFence ProjectRelocationCoordinator(Pb.RelocationCoordinatorFence value) =>
        new(
            value.CoordinatorOwnerId,
            value.CoordinatorLeaseGeneration,
            RoutingId.From(value.CoordinatorNodeRid.Span),
            value.CoordinatorNodeGeneration,
            value.ExpectedAuthorityStoreVersion
        );

    internal static RelocationObjectRecord ProjectRelocationObject(Pb.RelocationObjectIdentity value) =>
        value switch
        {
            { Case1: { } actor } => new(1, string.Empty, actor.ActorId,
                actor.ActorObjectGeneration, actor.ExpectedAuthorityOwnerGeneration),
            { Case2: { } spot } => new(2, string.Empty, spot.SpotId,
                spot.SpotObjectGeneration, spot.ExpectedAuthorityOwnerGeneration),
            { Case3: { } instance } => new(3, instance.InstanceType, instance.SpotId,
                instance.ObjectGeneration, 0),
            _ => throw new InvalidDataException("Unknown relocation object identity."),
        };

    private static RelocationTargetRecord ProjectRelocationTarget(Pb.RelocationTargetFence target) =>
        new(
            RoutingId.From(target.TargetNodeRid.Span),
            target.TargetNodeGeneration,
            target.TargetOwnerId,
            target.TargetOwnerLeaseGeneration
        );

    internal static bool TryDecodeRelocationReady(
        ReadOnlySpan<byte> bytes,
        out RelocationReadyRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
        {
            if (wire?.CommandCase == Pb.ServiceRecord.CommandOneofCase.None)
                error = DecodeError.UnknownCommand;
            return false;
        }
        if (wire.RelocationReady is not { } ready)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationReady(ready);
        return true;
    }

    internal static RelocationReadyRecord ProjectRelocationReady(Pb.RelocationReady ready) =>
        new(
            new(ready.Relocation.High, ready.Relocation.Low),
            ready.TargetAttemptGeneration,
            ProjectRelocationCoordinator(ready.Coordinator),
            ProjectRelocationTarget(ready.Target),
            ProjectRelocationObject(ready.Object),
            (byte)((int)ready.SenderRole - 1)
        );

    internal static bool TryDecodeRelocationFailed(
        ReadOnlySpan<byte> bytes,
        out RelocationFailedRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationFailed is not { } failed)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationFailed(failed);
        return true;
    }

    internal static RelocationFailedRecord ProjectRelocationFailed(Pb.RelocationFailed failed) =>
        new(
            new(failed.Relocation.High, failed.Relocation.Low),
            failed.TargetAttemptGeneration,
            ProjectRelocationCoordinator(failed.Coordinator),
            ProjectRelocationTarget(failed.Target),
            ProjectRelocationObject(failed.Object),
            (byte)((int)failed.SenderRole - 1),
            (ServiceWireConstants.FrameworkErrorCode)((uint)failed.FailureCode - 1)
        );

    internal static bool TryDecodeRelocationData(
        IReadOnlyList<ReadOnlyMemory<byte>> frames,
        out RelocationDataRecord record,
        out DecodeError error
    )
    {
        record = null!;
        error = DecodeError.InvalidField;
        if (frames.Count == 0 || !TryDecodeServiceRecord(
            frames[0].Span, frames.Count, out var wire, out error,
            frames.Count == 2 ? frames[1].Length : null
        ))
            return false;
        if (wire.RelocationData is not { } data)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationData(data, frames.Count == 2 ? frames[1] : null, frames[0]);
        return true;
    }

    internal static RelocationDataRecord ProjectRelocationData(
        Pb.RelocationData data, ReadOnlyMemory<byte>? payload, ReadOnlyMemory<byte> receivedHead
    ) =>
        new(
            new(data.Relocation.High, data.Relocation.Low),
            data.TargetAttemptGeneration,
            ProjectRelocationCoordinator(data.Coordinator),
            (byte)((int)data.SenderRole - 1),
            ProjectRelocationObject(data.Object),
            new(data.Record, payload) { ReceivedBytes = ReadReceivedFrozenRecord(receivedHead) }
        );

    private static ReadOnlyMemory<byte> ReadReceivedFrozenRecord(ReadOnlyMemory<byte> head)
    {
        ReadOnlyMemory<byte> first = default;
        System.Buffers.ArrayBufferWriter<byte>? merged = null;
        foreach (var data in LengthDelimitedFields(head, Pb.ServiceRecord.RelocationDataFieldNumber))
        {
            foreach (var record in LengthDelimitedFields(data, Pb.RelocationData.RecordFieldNumber))
            {
                if (first.IsEmpty)
                {
                    first = record;
                    continue;
                }
                if (merged is null)
                {
                    merged = new(first.Length + record.Length);
                    first.Span.CopyTo(merged.GetSpan(first.Length));
                    merged.Advance(first.Length);
                }
                record.Span.CopyTo(merged.GetSpan(record.Length));
                merged.Advance(record.Length);
            }
        }
        return merged?.WrittenMemory ?? first;
    }

    private static IEnumerable<ReadOnlyMemory<byte>> LengthDelimitedFields(
        ReadOnlyMemory<byte> message,
        int fieldNumber
    )
    {
        if (!System.Runtime.InteropServices.MemoryMarshal.TryGetArray(message, out var bytes))
            bytes = new ArraySegment<byte>(message.ToArray());

        var tag = WireFormat.MakeTag(fieldNumber, WireFormat.WireType.LengthDelimited);
        while (bytes.Count != 0)
        {
            using var input = new CodedInputStream(bytes.Array!, bytes.Offset, bytes.Count);
            var field = input.ReadTag();
            while (field != 0 && field != tag)
            {
                input.SkipLastField();
                field = input.ReadTag();
            }
            if (field == 0)
                yield break;

            var length = input.ReadLength();
            var offset = checked((int)input.Position);
            yield return bytes.Array!.AsMemory(offset, length);
            bytes = new(bytes.Array, offset + length, bytes.Offset + bytes.Count - offset - length);
        }
    }

    internal static bool TryDecodeRelocationCutover(
        ReadOnlySpan<byte> bytes,
        out RelocationCutoverRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationCutover is not { } cutover)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationCutover(cutover);
        return true;
    }

    internal static RelocationCutoverRecord ProjectRelocationCutover(Pb.RelocationCutover cutover) =>
        new(
            new(cutover.Relocation.High, cutover.Relocation.Low),
            cutover.TargetAttemptGeneration,
            ProjectRelocationCoordinator(cutover.Coordinator),
            (byte)((int)cutover.SenderRole - 1),
            ProjectRelocationObject(cutover.Object),
            cutover.BoundaryRecordCount,
            cutover.BoundaryChecksumCrc32C
        );

    internal static bool TryDecodeRelocationState(
        ReadOnlySpan<byte> bytes,
        out RelocationStateRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (!TryDecodeServiceRecord(bytes, 1, out var wire, out error))
            return false;
        if (wire.RelocationState is not { } state)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        record = ProjectRelocationState(state);
        return true;
    }

    internal static RelocationStateRecord ProjectRelocationState(Pb.RelocationState state) =>
        new(
            new(state.Relocation.High, state.Relocation.Low),
            state.TargetAttemptGeneration,
            ProjectRelocationCoordinator(state.Coordinator),
            1,
            ProjectRelocationObject(state.Object),
            state.ChunkOrdinal,
            state.ChunkData.Memory
        );

}
