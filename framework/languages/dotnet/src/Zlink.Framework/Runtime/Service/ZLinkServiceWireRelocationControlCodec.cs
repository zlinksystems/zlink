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

    internal sealed record FrozenRelocationControlRecord(
        RequestSourceFence Source,
        MeshOperationId OperationId,
        byte Phase,
        byte Role,
        RelocationWireId RelocationId,
        RelocationObjectRecord Object,
        uint TerminalResult,
        ServiceWireConstants.FrameworkErrorCode FailureCode
    );

    internal sealed record FrozenRecord(Pb.FrozenRecord Head, ReadOnlyMemory<byte>? Payload)
    {
        internal FrozenRecord(ReadOnlyMemory<byte> replay)
            : this(ZLinkFrozenRecordCodec.Encode(replay.Span)) { }

        private FrozenRecord((Pb.FrozenRecord Head, ReadOnlyMemory<byte>? Payload) record)
            : this(record.Head, record.Payload) { }

        internal ReadOnlyMemory<byte> Encoded => Head.ToByteArray();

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
            Target = new()
            {
                TargetNodeRid = ByteString.CopyFrom(record.Target.NodeRid.ToBytes()),
                TargetNodeGeneration = record.Target.NodeGeneration,
                TargetOwnerId = record.Target.OwnerId,
                TargetOwnerLeaseGeneration = record.Target.OwnerLeaseGeneration,
            },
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

    internal static byte[] EncodeRelocationReady(RelocationReadyRecord record)
    {
        ValidateRelocationCommon(
            record.RelocationId,
            record.TargetAttemptGeneration,
            record.Coordinator
        );
        ValidateTarget(record.Target);
        if (record.SenderRole != 2)
            throw new ArgumentOutOfRangeException(nameof(record));
        _ = ToGenerated(record.Object);
        return ServiceWirePilotCodec.EncodeRelocationReady30(
            new(
                ToGenerated(record.RelocationId),
                record.TargetAttemptGeneration,
                ToGenerated(record.Coordinator),
                ToGenerated(record.Target),
                ToGenerated(record.Object),
                ServiceWirePilotCodec.RelocationRole.Target
            )
        );
    }

    internal static byte[] EncodeRelocationFailed(RelocationFailedRecord record)
    {
        ValidateRelocationCommon(
            record.RelocationId,
            record.TargetAttemptGeneration,
            record.Coordinator
        );
        ValidateTarget(record.Target);
        if (
            record.SenderRole != 2
            || record.FailureCode == ServiceWireConstants.FrameworkErrorCode.None
        )
            throw new ArgumentOutOfRangeException(nameof(record));
        _ = ToGenerated(record.Object);
        try
        {
            return ServiceWirePilotCodec.EncodeRelocationFailed53(
                new(
                    ToGenerated(record.RelocationId),
                    record.TargetAttemptGeneration,
                    ToGenerated(record.Coordinator),
                    ToGenerated(record.Target),
                    ToGenerated(record.Object),
                    ServiceWirePilotCodec.RelocationRole.Target,
                    (uint)record.FailureCode
                )
            );
        }
        catch (InvalidDataException error)
        {
            throw new ArgumentOutOfRangeException(nameof(record), error);
        }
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
        ToGenerated(value) switch
        {
            ServiceWirePilotCodec.RelocationActorIdentity actor =>
                new ServiceWireCodec.RelocationObjectIdentityCase0(
                    ServiceWireCodec.StatefulObjectKind.Actor,
                    new(new(actor.ActorId), new(actor.ObjectGeneration)),
                    new(actor.ExpectedAuthorityOwnerGeneration)
                ),
            ServiceWirePilotCodec.RelocationUserSpotIdentity spot =>
                new ServiceWireCodec.RelocationObjectIdentityCase1(
                    ServiceWireCodec.StatefulObjectKind.UserSpot,
                    new(new(spot.SpotId), new(spot.ObjectGeneration)),
                    new(spot.ExpectedAuthorityOwnerGeneration)
                ),
            ServiceWirePilotCodec.RelocationInstanceSpotIdentity spot =>
                new ServiceWireCodec.RelocationObjectIdentityCase2(
                    ServiceWireCodec.StatefulObjectKind.InstanceSpot,
                    new(spot.InstanceType),
                    new(spot.SpotId),
                    new(spot.ObjectGeneration)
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
            new(
                RoutingId.From(prepare.Target.TargetNodeRid.Span),
                prepare.Target.TargetNodeGeneration,
                prepare.Target.TargetOwnerId,
                prepare.Target.TargetOwnerLeaseGeneration
            ),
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

    internal static bool TryDecodeRelocationReady(
        ReadOnlySpan<byte> bytes,
        out RelocationReadyRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (
            !TryDecodeGenerated(
                bytes,
                ServiceWireConstants.Command.RelocationReady,
                ServiceWirePilotCodec.DecodeRelocationReady30,
                out var generated,
                out error
            )
        )
            return false;
        record = new RelocationReadyRecord(
            FromGenerated(generated.Relocation),
            generated.TargetAttemptGeneration,
            FromGenerated(generated.Coordinator),
            FromGenerated(generated.Target),
            FromGenerated(generated.Object),
            FromGeneratedRole(generated.SenderRole)
        );
        return true;
    }

    internal static bool TryDecodeRelocationFailed(
        ReadOnlySpan<byte> bytes,
        out RelocationFailedRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (
            !TryDecodeGenerated(
                bytes,
                ServiceWireConstants.Command.RelocationFailed,
                ServiceWirePilotCodec.DecodeRelocationFailed53,
                out var generated,
                out error
            )
        )
            return false;
        record = new RelocationFailedRecord(
            FromGenerated(generated.Relocation),
            generated.TargetAttemptGeneration,
            FromGenerated(generated.Coordinator),
            FromGenerated(generated.Target),
            FromGenerated(generated.Object),
            FromGeneratedRole(generated.SenderRole),
            (ServiceWireConstants.FrameworkErrorCode)generated.FailureCode
        );
        return true;
    }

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
        record = ProjectRelocationData(data, frames.Count == 2 ? frames[1] : null);
        return true;
    }

    internal static RelocationDataRecord ProjectRelocationData(
        Pb.RelocationData data, ReadOnlyMemory<byte>? payload
    ) =>
        new(
            new(data.Relocation.High, data.Relocation.Low),
            data.TargetAttemptGeneration,
            ProjectRelocationCoordinator(data.Coordinator),
            (byte)((int)data.SenderRole - 1),
            ProjectRelocationObject(data.Object),
            new(data.Record, payload)
        );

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

    private static void WriteRelocationId(WireWriter writer, RelocationWireId id)
    {
        if (id.IsEmpty)
            throw new ArgumentOutOfRangeException(nameof(id));
        writer.U64(id.High);
        writer.U64(id.Low);
    }

    private static void WriteRelocationObject(WireWriter writer, RelocationObjectRecord value)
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
        var body = new WireWriter();
        if (value.Kind == 3)
        {
            body.Text8(value.StableType);
            body.Text8(value.ObjectId);
            body.U64(value.ObjectGeneration);
        }
        else
        {
            body.Text8(value.ObjectId);
            body.U64(value.ObjectGeneration);
            body.U64(value.ExpectedAuthorityOwnerGeneration);
        }
        writer.U8(value.Kind);
        writer.U16(checked((ushort)body.Count));
        writer.Bytes(body.ToArray());
    }

    private static bool TryRelocationObject(ref WireReader reader, out RelocationObjectRecord value)
    {
        value = null!;
        if (
            !reader.TryU8(out var kind)
            || kind is < 1 or > 3
            || !reader.TryU16(out var length)
            || !reader.TrySlice(length, out var bytes)
        )
            return false;
        var body = new WireReader(bytes);
        string stable = string.Empty;
        string id;
        ulong generation;
        ulong expected = 0;
        if (kind == 3)
        {
            if (
                !body.TryText8(out stable)
                || !body.TryText8(out id)
                || string.IsNullOrEmpty(stable)
                || string.IsNullOrEmpty(id)
                || !body.TryU64(out generation)
                || generation == 0
            )
                return false;
        }
        else if (
            !body.TryText8(out id)
            || string.IsNullOrEmpty(id)
            || !body.TryU64(out generation)
            || generation == 0
            || !body.TryU64(out expected)
            || expected == 0
        )
        {
            return false;
        }
        if (body.Remaining != 0)
            return false;
        value = new RelocationObjectRecord(kind, stable, id, generation, expected);
        return true;
    }

    private static void WriteFrozenRelocationControl(
        WireWriter writer,
        FrozenRelocationControlRecord record
    )
    {
        ValidateRequestSource(record.Source);
        if (
            record.OperationId.High != 0
            || record.OperationId.Low != 0
            || record.Phase > (byte)ServiceWireCodec.RelocationPhase.Aborted
            || !IsRole(record.Role)
            || !IsTerminalFailureValid(record.TerminalResult, record.FailureCode)
        )
            throw new ArgumentOutOfRangeException(nameof(record));
        writer.U8((byte)ServiceWireCodec.MeshRecordKind.RelocationControl);
        var source = new WireWriter();
        source.Rid(record.Source.NodeRid);
        source.U64(record.Source.NodeGeneration);
        source.Text8(record.Source.OwnerId);
        source.U64(record.Source.LeaseGeneration);
        writer.U8((byte)ServiceWireCodec.FrozenSourceKind.Node);
        writer.U16(checked((ushort)source.Count));
        writer.Bytes(source.ToArray());
        writer.U8(0);
        WriteOperationId(writer, record.OperationId);
        writer.U32((uint)ServiceWireCodec.MeshOperationKind.None);
        writer.U16(0);
        writer.U8(record.Phase);
        writer.U8(record.Role);
        WriteRelocationId(writer, record.RelocationId);
        WriteRelocationObject(writer, record.Object);
        writer.U32(record.TerminalResult);
        writer.U32((uint)record.FailureCode);
    }

    internal static FrozenRecord EncodeFrozenRelocationControl(FrozenRelocationControlRecord record)
    {
        var writer = new WireWriter();
        WriteFrozenRelocationControl(writer, record);
        return new FrozenRecord(writer.ToArray());
    }

    internal static bool TryDecodeFrozenRelocationControl(
        FrozenRecord frozen,
        out FrozenRelocationControlRecord record
    )
    {
        var reader = new WireReader(frozen.Encoded.Span);
        return TryFrozenRelocationControl(ref reader, out record) && reader.Remaining == 0;
    }

    private static bool TryFrozenRelocationControl(
        ref WireReader reader,
        out FrozenRelocationControlRecord record
    )
    {
        record = null!;
        if (
            !reader.TryU8(out var recordKind)
            || recordKind != (byte)ServiceWireCodec.MeshRecordKind.RelocationControl
            || !reader.TryU8(out var sourceKind)
            || sourceKind != (byte)ServiceWireCodec.FrozenSourceKind.Node
            || !reader.TryU16(out var sourceLength)
            || !reader.TrySlice(sourceLength, out var sourceBytes)
        )
            return false;
        var sourceReader = new WireReader(sourceBytes);
        if (
            !sourceReader.TryRid(out var sourceRid)
            || sourceRid.IsEmpty
            || !sourceReader.TryU64(out var sourceGeneration)
            || sourceGeneration == 0
            || !sourceReader.TryText8(out var sourceOwner)
            || string.IsNullOrEmpty(sourceOwner)
            || !sourceReader.TryU64(out var sourceLease)
            || sourceLease == 0
            || sourceReader.Remaining != 0
            || !reader.TryU8(out var metadata)
            || metadata != 0
            || !reader.TryU64(out var operationHigh)
            || !reader.TryU64(out var operationLow)
            || operationHigh != 0
            || operationLow != 0
            || !reader.TryU32(out var operationKind)
            || operationKind != (uint)ServiceWireCodec.MeshOperationKind.None
            || !reader.TryU16(out var replyLength)
            || replyLength != 0
            || !reader.TryU8(out var phase)
            || phase > (byte)ServiceWireCodec.RelocationPhase.Aborted
            || !reader.TryU8(out var role)
            || !IsRole(role)
            || !TryRelocationId(ref reader, out var id)
            || !TryRelocationObject(ref reader, out var relocationObject)
            || !reader.TryU32(out var terminal)
            || !reader.TryU32(out var failureValue)
            || !IsTerminalFailureValid(
                terminal,
                (ServiceWireConstants.FrameworkErrorCode)failureValue
            )
        )
            return false;
        record = new FrozenRelocationControlRecord(
            new RequestSourceFence(sourceOwner, sourceLease, sourceRid, sourceGeneration),
            new MeshOperationId(operationHigh, operationLow),
            phase,
            role,
            id,
            relocationObject,
            terminal,
            (ServiceWireConstants.FrameworkErrorCode)failureValue
        );
        return true;
    }

    private static bool End(ref WireReader reader, out DecodeError error)
    {
        if (reader.Remaining != 0)
        {
            error = DecodeError.TrailingByte;
            return false;
        }
        error = DecodeError.None;
        return true;
    }

    private static bool DecodeFailure(ref WireReader reader, out DecodeError error)
    {
        error = reader.Truncated ? DecodeError.TruncatedField : DecodeError.InvalidField;
        return false;
    }

    private static void ValidateRelocationCommon(
        RelocationWireId id,
        ulong attempt,
        RelocationCoordinatorFence coordinator
    )
    {
        if (id.IsEmpty || attempt == 0)
            throw new ArgumentOutOfRangeException(nameof(id));
        ValidateCoordinator(coordinator);
    }

    private static void ValidateTarget(RelocationTargetRecord target)
    {
        ArgumentNullException.ThrowIfNull(target);
        ArgumentException.ThrowIfNullOrEmpty(target.OwnerId);
        if (
            target.NodeRid.IsEmpty
            || target.NodeGeneration == 0
            || target.OwnerLeaseGeneration == 0
        )
            throw new ArgumentOutOfRangeException(nameof(target));
    }

    private static bool IsRole(byte role) =>
        role
            is >= (byte)ServiceWireCodec.RelocationRole.Source
                and <= (byte)ServiceWireCodec.RelocationRole.Coordinator;
}
