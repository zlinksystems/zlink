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
    internal const ulong RelocationLogicalBytesBound = ServiceWireValidator.BOUNDS.relocationEnvelopeBytes;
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

    internal sealed record FrozenRecord(ReadOnlyMemory<byte> Encoded);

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
            Coordinator = new()
            {
                CoordinatorOwnerId = record.Coordinator.OwnerId,
                CoordinatorLeaseGeneration = record.Coordinator.LeaseGeneration,
                CoordinatorNodeRid = ByteString.CopyFrom(record.Coordinator.NodeRid.ToBytes()),
                CoordinatorNodeGeneration = record.Coordinator.NodeGeneration,
                ExpectedAuthorityStoreVersion = record.Coordinator.ExpectedAuthorityStoreVersion,
            },
            Target = new()
            {
                TargetNodeRid = ByteString.CopyFrom(record.Target.NodeRid.ToBytes()),
                TargetNodeGeneration = record.Target.NodeGeneration,
                TargetOwnerId = record.Target.OwnerId,
                TargetOwnerLeaseGeneration = record.Target.OwnerLeaseGeneration,
            },
            InitiatorRole = record.InitiatorRole == 1 ? Pb.RelocationRole.Source : default,
            Object = record.Object.Kind switch
            {
                1 => new()
                {
                    Case1 = new()
                    {
                        ActorId = record.Object.ObjectId,
                        ActorObjectGeneration = record.Object.ObjectGeneration,
                        ExpectedAuthorityOwnerGeneration = record.Object.ExpectedAuthorityOwnerGeneration,
                    },
                },
                2 => new()
                {
                    Case2 = new()
                    {
                        SpotId = record.Object.ObjectId,
                        SpotObjectGeneration = record.Object.ObjectGeneration,
                        ExpectedAuthorityOwnerGeneration = record.Object.ExpectedAuthorityOwnerGeneration,
                    },
                },
                3 when record.Object.ExpectedAuthorityOwnerGeneration == 0 => new()
                {
                    Case3 = new()
                    {
                        InstanceType = record.Object.StableType,
                        SpotId = record.Object.ObjectId,
                        ObjectGeneration = record.Object.ObjectGeneration,
                    },
                },
                _ => throw new ArgumentOutOfRangeException(nameof(record)),
            },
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

    internal static byte[] EncodeRelocationData(RelocationDataRecord record)
    {
        ValidateRelocationCommon(
            record.RelocationId,
            record.TargetAttemptGeneration,
            record.Coordinator
        );
        if (record.SenderRole != 1)
            throw new ArgumentOutOfRangeException(nameof(record));
        var frozen = record.FrozenRecord.Encoded;
        if (!ZLinkRelocationEnvelopeCodec.TryValidateCanonicalFrozenRecord(frozen.Span))
            throw new ArgumentOutOfRangeException(nameof(record));
        var context = ZLinkRelocationEnvelopeCodec.FrozenWireContext(int.MaxValue);
        return ServiceWireCodec.EncodeRelocationData31Header(
            new(
                0,
                new(new(record.RelocationId.High), new(record.RelocationId.Low)),
                new(record.TargetAttemptGeneration),
                new(
                    new(record.Coordinator.OwnerId),
                    new(record.Coordinator.LeaseGeneration),
                    new(record.Coordinator.NodeRid),
                    new(record.Coordinator.NodeGeneration),
                    new(record.Coordinator.ExpectedAuthorityStoreVersion)
                ),
                ServiceWireCodec.RelocationRole.Source,
                ToCanonicalObject(record.Object),
                ServiceWireCodec.DecodeFrozenRecord(frozen.ToArray(), context)
            ),
            context
        );
    }

    private static ServiceWireCodec.RelocationObjectIdentity ToCanonicalObject(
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
        ValidateRelocationCommon(
            record.RelocationId,
            record.TargetAttemptGeneration,
            record.Coordinator
        );
        if (record.SenderRole != 1)
            throw new ArgumentOutOfRangeException(nameof(record));
        _ = ToGenerated(record.Object);
        if (record.BoundaryRecordCount > long.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(record));
        return ServiceWirePilotCodec.EncodeRelocationCutover34(
            new(
                ToGenerated(record.RelocationId),
                record.TargetAttemptGeneration,
                ToGenerated(record.Coordinator),
                ServiceWirePilotCodec.RelocationRole.Source,
                ToGenerated(record.Object),
                record.BoundaryRecordCount,
                record.BoundaryChecksumCrc32c
            )
        );
    }

    internal static byte[] EncodeRelocationState(RelocationStateRecord record)
    {
        ValidateRelocationCommon(
            record.RelocationId,
            record.TargetAttemptGeneration,
            record.Coordinator
        );
        if (record.SenderRole != 1)
            throw new ArgumentOutOfRangeException(nameof(record));
        _ = ToGenerated(record.Object);
        if (record.ChunkData.Length > RelocationChunkBytesBound)
            throw new ArgumentOutOfRangeException(nameof(record));
        return ServiceWirePilotCodec.EncodeRelocationState52(
            new(
                ToGenerated(record.RelocationId),
                record.TargetAttemptGeneration,
                ToGenerated(record.Coordinator),
                ServiceWirePilotCodec.RelocationRole.Source,
                ToGenerated(record.Object),
                record.ChunkOrdinal,
                record.ChunkData.ToArray()
            )
        );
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
        Pb.ServiceRecord wire;
        try
        {
            wire = Pb.ServiceRecord.Parser.ParseFrom(bytes);
        }
        catch (InvalidProtocolBufferException)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        if (wire.RelocationPrepare is not { } prepare)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (ServiceWireValidator.Validate(wire, new ValidatorContext { FrameCount = frameCount }) is not null)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        record = new RelocationPrepareRecord(
            new(prepare.Relocation.High, prepare.Relocation.Low),
            prepare.TargetAttemptGeneration,
            new(
                prepare.Coordinator.CoordinatorOwnerId,
                prepare.Coordinator.CoordinatorLeaseGeneration,
                RoutingId.From(prepare.Coordinator.CoordinatorNodeRid.Span),
                prepare.Coordinator.CoordinatorNodeGeneration,
                prepare.Coordinator.ExpectedAuthorityStoreVersion
            ),
            new(
                RoutingId.From(prepare.Target.TargetNodeRid.Span),
                prepare.Target.TargetNodeGeneration,
                prepare.Target.TargetOwnerId,
                prepare.Target.TargetOwnerLeaseGeneration
            ),
            1,
            prepare.Object switch
            {
                { Case1: { } actor } => new(1, string.Empty, actor.ActorId,
                    actor.ActorObjectGeneration, actor.ExpectedAuthorityOwnerGeneration),
                { Case2: { } spot } => new(2, string.Empty, spot.SpotId,
                    spot.SpotObjectGeneration, spot.ExpectedAuthorityOwnerGeneration),
                { Case3: { } instance } => new(3, instance.InstanceType, instance.SpotId,
                    instance.ObjectGeneration, 0),
                _ => throw new InvalidDataException("Unknown relocation object identity."),
            },
            RoutingId.From(prepare.SourceNodeRid.Span),
            prepare.SourceNodeGeneration,
            prepare.PayloadTotalLength,
            prepare.PayloadChunkCount,
            prepare.PayloadChecksumCrc32C,
            checked((ulong)prepare.ApplicationVersion),
            prepare.DeadlineUnixMs
        );
        error = DecodeError.None;
        return true;
    }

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
        ReadOnlySpan<byte> bytes,
        out RelocationDataRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (
            !TryDecodeGenerated(
                bytes,
                ServiceWireConstants.Command.RelocationData,
                static frame =>
                    ServiceWireCodec.DecodeRelocationData31Header(
                        frame,
                        ZLinkRelocationEnvelopeCodec.FrozenWireContext(frame.Length)
                    ),
                out var generated,
                out error
            )
        )
        {
            if (error == DecodeError.TrailingByte)
                error = DecodeError.InvalidField;
            return false;
        }
        var relocation = new RelocationWireId(
            generated.Relocation.High.Value,
            generated.Relocation.Low.Value
        );
        if (relocation.IsEmpty || generated.SenderRole != ServiceWireCodec.RelocationRole.Source)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        var coordinator = generated.Coordinator;
        record = new RelocationDataRecord(
            relocation,
            generated.TargetAttemptGeneration.Value,
            new RelocationCoordinatorFence(
                coordinator.CoordinatorOwnerId.Value,
                coordinator.CoordinatorLeaseGeneration.Value,
                coordinator.CoordinatorNodeRid.RoutingId,
                coordinator.CoordinatorNodeGeneration.Value,
                coordinator.ExpectedAuthorityStoreVersion.Value
            ),
            (byte)generated.SenderRole,
            FromCanonicalObject(generated.Object),
            new FrozenRecord(
                ServiceWireCodec.EncodeFrozenRecord(
                    generated.Record,
                    ZLinkRelocationEnvelopeCodec.FrozenWireContext(bytes.Length)
                )
            )
        );
        return true;
    }

    internal static bool TryDecodeRelocationCutover(
        ReadOnlySpan<byte> bytes,
        out RelocationCutoverRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (
            !TryDecodeGenerated(
                bytes,
                ServiceWireConstants.Command.RelocationCutover,
                ServiceWirePilotCodec.DecodeRelocationCutover34,
                out var generated,
                out error
            )
        )
            return false;
        record = new RelocationCutoverRecord(
            FromGenerated(generated.Relocation),
            generated.TargetAttemptGeneration,
            FromGenerated(generated.Coordinator),
            FromGeneratedRole(generated.SenderRole),
            FromGenerated(generated.Object),
            generated.BoundaryRecordCount,
            generated.BoundaryChecksumCrc32c
        );
        return true;
    }

    internal static bool TryDecodeRelocationState(
        ReadOnlySpan<byte> bytes,
        out RelocationStateRecord record,
        out DecodeError error
    )
    {
        record = null!;
        if (
            !TryDecodeGenerated(
                bytes,
                ServiceWireConstants.Command.RelocationState,
                ServiceWirePilotCodec.DecodeRelocationState52,
                out var generated,
                out error
            )
        )
            return false;
        record = new RelocationStateRecord(
            FromGenerated(generated.Relocation),
            generated.TargetAttemptGeneration,
            FromGenerated(generated.Coordinator),
            FromGeneratedRole(generated.SenderRole),
            FromGenerated(generated.Object),
            generated.ChunkOrdinal,
            generated.ChunkData
        );
        return true;
    }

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
