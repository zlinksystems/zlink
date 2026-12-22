using Google.Protobuf;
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
    internal const uint RelocationChunkCountBound = Protocol
        .ServiceWire
        .ServiceWireValidator
        .BOUNDS
        .relocationChunkCount;
    internal const uint RelocationChunkBytesBound = Protocol
        .ServiceWire
        .ServiceWireValidator
        .BOUNDS
        .relocationChunkBytes;

    internal sealed record RelocationPrepareRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        RelocationTargetRecord Target,
        ZLinkRelocationRole InitiatorRole,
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
        ZLinkRelocationRole SenderRole
    );

    internal sealed record RelocationFailedRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        RelocationTargetRecord Target,
        RelocationObjectRecord Object,
        ZLinkRelocationRole SenderRole,
        Pb.FrameworkErrorCode FailureCode
    );

    internal sealed record FrozenRecord(Pb.FrozenRecord Head, ReadOnlyMemory<byte>? Payload)
    {
        internal ReadOnlyMemory<byte>? ReceivedBytes { get; init; }

        internal int MeasureLength() =>
            checked(Head.CalculateSize() + Payload.GetValueOrDefault().Length);
    }

    internal sealed record RelocationDataRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        ZLinkRelocationRole SenderRole,
        RelocationObjectRecord Object,
        FrozenRecord FrozenRecord
    )
    {
        internal IReadOnlyList<ReadOnlyMemory<byte>>? EncodedParts { get; init; }
    }

    internal sealed record RelocationCutoverRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        ZLinkRelocationRole SenderRole,
        RelocationObjectRecord Object,
        ulong BoundaryRecordCount,
        uint BoundaryChecksumCrc32c
    );

    internal sealed record RelocationStateRecord(
        RelocationWireId RelocationId,
        ulong TargetAttemptGeneration,
        RelocationCoordinatorFence Coordinator,
        ZLinkRelocationRole SenderRole,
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
            InitiatorRole = RelocationRoles.ToWire(record.InitiatorRole),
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
        if (ServiceWireValidator.Validate(wire, new ValidatorContext()) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire;
    }

    internal static Pb.RelocationCoordinatorFence ToWireRelocationCoordinator(
        RelocationCoordinatorFence value
    ) =>
        new()
        {
            CoordinatorOwnerId = value.OwnerId,
            CoordinatorLeaseGeneration = value.LeaseGeneration,
            CoordinatorNodeRid = ByteString.CopyFrom(value.NodeRid.ToBytes()),
            CoordinatorNodeGeneration = value.NodeGeneration,
            ExpectedAuthorityStoreVersion = value.ExpectedAuthorityStoreVersion,
        };

    internal static Pb.RelocationObjectIdentity ToWireRelocationObject(
        RelocationObjectRecord value
    ) =>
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
        EncodeRelocationTerminal(
            new()
            {
                RelocationReady = new()
                {
                    Relocation = new()
                    {
                        High = record.RelocationId.High,
                        Low = record.RelocationId.Low,
                    },
                    TargetAttemptGeneration = record.TargetAttemptGeneration,
                    Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                    Target = ToWireRelocationTarget(record.Target),
                    Object = ToWireRelocationObject(record.Object),
                    SenderRole = RelocationRoles.ToWire(record.SenderRole),
                },
            }
        );

    internal static byte[] EncodeRelocationFailed(RelocationFailedRecord record) =>
        EncodeRelocationTerminal(
            new()
            {
                RelocationFailed = new()
                {
                    Relocation = new()
                    {
                        High = record.RelocationId.High,
                        Low = record.RelocationId.Low,
                    },
                    TargetAttemptGeneration = record.TargetAttemptGeneration,
                    Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                    Target = ToWireRelocationTarget(record.Target),
                    Object = ToWireRelocationObject(record.Object),
                    SenderRole = RelocationRoles.ToWire(record.SenderRole),
                    FailureCode = record.FailureCode,
                },
            }
        );

    private static byte[] EncodeRelocationTerminal(Pb.ServiceRecord wire)
    {
        if (ServiceWireValidator.Validate(wire, new ValidatorContext()) is { } error)
            throw new ArgumentOutOfRangeException(nameof(wire), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static IReadOnlyList<ReadOnlyMemory<byte>> EncodeRelocationData(
        RelocationDataRecord record
    )
    {
        if (record.EncodedParts is { } encoded)
            return encoded;
        var wire = new Pb.ServiceRecord
        {
            RelocationData = new()
            {
                Relocation = new()
                {
                    High = record.RelocationId.High,
                    Low = record.RelocationId.Low,
                },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = RelocationRoles.ToWire(record.SenderRole),
                Object = ToWireRelocationObject(record.Object),
                Record = record.FrozenRecord.Head,
            },
        };
        var payload = record.FrozenRecord.Payload;
        var context = new ValidatorContext { PayloadBytes = payload?.Length ?? 0 };
        if (ServiceWireValidator.Validate(wire, context) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        var head = wire.ToByteArray();
        return payload is { } bytes ? [head, bytes] : [head];
    }

    internal static byte[] EncodeRelocationCutover(RelocationCutoverRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            RelocationCutover = new()
            {
                Relocation = new()
                {
                    High = record.RelocationId.High,
                    Low = record.RelocationId.Low,
                },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = RelocationRoles.ToWire(record.SenderRole),
                Object = ToWireRelocationObject(record.Object),
                BoundaryRecordCount = record.BoundaryRecordCount,
                BoundaryChecksumCrc32C = record.BoundaryChecksumCrc32c,
            },
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext()) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static byte[] EncodeRelocationState(RelocationStateRecord record)
    {
        var wire = new Pb.ServiceRecord
        {
            RelocationState = new()
            {
                Relocation = new()
                {
                    High = record.RelocationId.High,
                    Low = record.RelocationId.Low,
                },
                TargetAttemptGeneration = record.TargetAttemptGeneration,
                Coordinator = ToWireRelocationCoordinator(record.Coordinator),
                SenderRole = RelocationRoles.ToWire(record.SenderRole),
                Object = ToWireRelocationObject(record.Object),
                ChunkOrdinal = record.ChunkOrdinal,
                ChunkData = UnsafeByteOperations.UnsafeWrap(record.ChunkData),
            },
        };
        if (ServiceWireValidator.Validate(wire, new ValidatorContext()) is { } error)
            throw new ArgumentOutOfRangeException(nameof(record), $"{error.Rule}: {error.Field}");
        return wire.ToByteArray();
    }

    internal static RelocationPrepareRecord ProjectRelocationPrepare(
        Pb.RelocationPrepare prepare
    ) =>
        new(
            new(prepare.Relocation.High, prepare.Relocation.Low),
            prepare.TargetAttemptGeneration,
            ProjectRelocationCoordinator(prepare.Coordinator),
            ProjectRelocationTarget(prepare.Target),
            RelocationRoles.FromWire(prepare.InitiatorRole),
            ProjectRelocationObject(prepare.Object),
            RoutingId.From(prepare.SourceNodeRid.Span),
            prepare.SourceNodeGeneration,
            prepare.PayloadTotalLength,
            prepare.PayloadChunkCount,
            prepare.PayloadChecksumCrc32C,
            checked((ulong)prepare.ApplicationVersion),
            prepare.DeadlineUnixMs
        );

    internal static RelocationCoordinatorFence ProjectRelocationCoordinator(
        Pb.RelocationCoordinatorFence value
    ) =>
        new(
            value.CoordinatorOwnerId,
            value.CoordinatorLeaseGeneration,
            RoutingId.From(value.CoordinatorNodeRid.Span),
            value.CoordinatorNodeGeneration,
            value.ExpectedAuthorityStoreVersion
        );

    internal static RelocationObjectRecord ProjectRelocationObject(
        Pb.RelocationObjectIdentity value
    ) =>
        value switch
        {
            { Case1: { } actor } => new(
                1,
                string.Empty,
                actor.ActorId,
                actor.ActorObjectGeneration,
                actor.ExpectedAuthorityOwnerGeneration
            ),
            { Case2: { } spot } => new(
                2,
                string.Empty,
                spot.SpotId,
                spot.SpotObjectGeneration,
                spot.ExpectedAuthorityOwnerGeneration
            ),
            { Case3: { } instance } => new(
                3,
                instance.InstanceType,
                instance.SpotId,
                instance.ObjectGeneration,
                0
            ),
            _ => throw new InvalidDataException("Unknown relocation object identity."),
        };

    private static RelocationTargetRecord ProjectRelocationTarget(
        Pb.RelocationTargetFence target
    ) =>
        new(
            RoutingId.From(target.TargetNodeRid.Span),
            target.TargetNodeGeneration,
            target.TargetOwnerId,
            target.TargetOwnerLeaseGeneration
        );

    internal static RelocationReadyRecord ProjectRelocationReady(Pb.RelocationReady ready) =>
        new(
            new(ready.Relocation.High, ready.Relocation.Low),
            ready.TargetAttemptGeneration,
            ProjectRelocationCoordinator(ready.Coordinator),
            ProjectRelocationTarget(ready.Target),
            ProjectRelocationObject(ready.Object),
            RelocationRoles.FromWire(ready.SenderRole)
        );

    internal static RelocationFailedRecord ProjectRelocationFailed(Pb.RelocationFailed failed) =>
        new(
            new(failed.Relocation.High, failed.Relocation.Low),
            failed.TargetAttemptGeneration,
            ProjectRelocationCoordinator(failed.Coordinator),
            ProjectRelocationTarget(failed.Target),
            ProjectRelocationObject(failed.Object),
            RelocationRoles.FromWire(failed.SenderRole),
            failed.FailureCode
        );

    internal static Pb.PayloadDescriptor? FrozenPayloadDescriptor(Pb.FrozenRecordBody body) =>
        body.Case5?.PayloadDescriptor
        ?? body.Case6?.PayloadDescriptor
        ?? body.Case7?.PayloadDescriptor
        ?? body.Case9?.PayloadDescriptor
        ?? body.Case10?.PayloadDescriptor
        ?? body.Case11?.PayloadDescriptor
        ?? body.Case14?.PayloadDescriptor;

    internal static RelocationDataRecord ProjectRelocationData(
        Pb.RelocationData data,
        ReadOnlyMemory<byte>? payload,
        ReadOnlyMemory<byte> receivedHead
    ) =>
        new(
            new(data.Relocation.High, data.Relocation.Low),
            data.TargetAttemptGeneration,
            ProjectRelocationCoordinator(data.Coordinator),
            RelocationRoles.FromWire(data.SenderRole),
            ProjectRelocationObject(data.Object),
            new(data.Record, payload) { ReceivedBytes = ReadFrozenRecordField(receivedHead) }
        );

    internal static ReadOnlyMemory<byte> ReadFrozenRecordField(ReadOnlyMemory<byte> head)
    {
        ReadOnlyMemory<byte> first = default;
        System.Buffers.ArrayBufferWriter<byte>? merged = null;
        foreach (
            var data in LengthDelimitedFields(head, Pb.ServiceRecord.RelocationDataFieldNumber)
        )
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

    internal static RelocationCutoverRecord ProjectRelocationCutover(
        Pb.RelocationCutover cutover
    ) =>
        new(
            new(cutover.Relocation.High, cutover.Relocation.Low),
            cutover.TargetAttemptGeneration,
            ProjectRelocationCoordinator(cutover.Coordinator),
            RelocationRoles.FromWire(cutover.SenderRole),
            ProjectRelocationObject(cutover.Object),
            cutover.BoundaryRecordCount,
            cutover.BoundaryChecksumCrc32C
        );

    internal static RelocationStateRecord ProjectRelocationState(Pb.RelocationState state) =>
        new(
            new(state.Relocation.High, state.Relocation.Low),
            state.TargetAttemptGeneration,
            ProjectRelocationCoordinator(state.Coordinator),
            RelocationRoles.FromWire(state.SenderRole),
            ProjectRelocationObject(state.Object),
            state.ChunkOrdinal,
            state.ChunkData.Memory
        );
}
