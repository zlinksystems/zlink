using System.Reflection;
using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests;

public sealed class ServiceWireRelocationCodecTests
{
    [Fact]
    public void RelocationDataBoundaryUsesTheReceivedFrozenRecordBytes()
    {
        var frames = ReadRelocationControlV2("canonical", "relocationDataPostCaptureIngress");
        // Repeat the existing operation-kind scalar inside FrozenRecord. Protobuf
        // reads the same value, but the wire body contributes two additional bytes.
        byte[] repeatedScalar = [.. frames[0], 0x20, 0x04];
        repeatedScalar[2] = 0xcd; // Delimited RelocationData size, previously 203.
        repeatedScalar[88] = 120; // Delimited FrozenRecord size, previously 118.

        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [frames[0], frames[1]],
                out var canonical,
                out _
            )
        );
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [repeatedScalar, frames[1]],
                out var received,
                out _
            )
        );
        Assert.Equal(canonical.FrozenRecord.Head, received.FrozenRecord.Head);
        Assert.Equal(repeatedScalar[89..], received.FrozenRecord.ReceivedBytes!.Value.ToArray());
        // CRC-32C constants were calculated from the two wire bodies using
        // the reflected Castagnoli polynomial and no Framework codec.
        Assert.Equal(
            0x1b9eec58U,
            ZLinkRelocationBoundaryBatch.ComputeChecksum([
                canonical.FrozenRecord.ReceivedBytes!.Value,
            ])
        );
        Assert.Equal(
            0xbac58ba6U,
            ZLinkRelocationBoundaryBatch.ComputeChecksum([
                received.FrozenRecord.ReceivedBytes!.Value,
            ])
        );
    }

    [Fact]
    public void Durable_chunk_accepts_exactly_64_mib_of_data()
    {
        const int maximumDataBytes = 64 * 1024 * 1024;
        var data = new byte[maximumDataBytes];
        data[^1] = 0xad;

        var format = ServiceWireValidator.DURABLE.RelocationDataChunkV2;
        var chunk = new Pb.RelocationDataChunkV2
        {
            Order = 3,
            Data = UnsafeByteOperations.UnsafeWrap(data),
        };
        Assert.Null(ServiceWireValidator.Validate(chunk));
        var encoded = ZLinkServiceDurableEnvelope.Encode(format, chunk);
        var decoded = ZLinkServiceDurableEnvelope.Decode(
            format,
            encoded,
            Pb.RelocationDataChunkV2.Parser
        );

        Assert.Equal(maximumDataBytes + 22, encoded.Length);
        Assert.Equal(3U, decoded.Order);
        Assert.True(data.AsSpan().SequenceEqual(decoded.Data.Span));
        chunk.Data = UnsafeByteOperations.UnsafeWrap(new byte[maximumDataBytes + 1]);
        Assert.Equal("durable-blob", ServiceWireValidator.Validate(chunk)?.Rule);
    }

    [Theory]
    [InlineData(4, "a", 2UL, "value", null)]
    [InlineData(
        1,
        "a",
        0UL,
        "record",
        "nonzero-u64: relocationPrepare.object.case_1.expectedAuthorityOwnerGeneration"
    )]
    [InlineData(3, "", 0UL, "record", "text8: relocationPrepare.object.case_3.spotId")]
    public void V2_relocation_prepare_sender_rejects_invalid_identity(
        byte kind,
        string objectId,
        ulong ownerGeneration,
        string parameter,
        string? expectedRule
    )
    {
        var record = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(4, 5),
            6,
            Coordinator(),
            Target(),
            ZLinkRelocationRole.Source,
            new(1, string.Empty, "a", 1, 2),
            RoutingId.From("node-a"),
            11,
            0,
            0,
            0,
            1,
            1
        );
        var accepted = Pb.ServiceRecord.Parser.ParseFrom(
            ZLinkServiceWireCodec.EncodeRelocationPrepare(record)
        );
        Assert.Equal(
            Convert.FromHexString("0a070a016110011802"),
            accepted.RelocationPrepare.Object.ToByteArray()
        );

        var invalid = record with
        {
            Object = new(kind, kind == 3 ? "t" : "", objectId, 1, ownerGeneration),
        };
        var error = Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeRelocationPrepare(invalid)
        );
        Assert.Equal(parameter, error.ParamName);
        if (expectedRule is not null)
            Assert.Contains(expectedRule, error.Message);
    }

    [Theory]
    [InlineData(1UL)]
    [InlineData((ulong)long.MaxValue)]
    public void Command_40_deadline_is_a_required_unsigned_wire_field(ulong deadline)
    {
        var record = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new(4, 5),
            6,
            Coordinator(),
            Target(),
            ZLinkRelocationRole.Source,
            Object(),
            RoutingId.From("node-a"),
            11,
            0,
            0,
            0,
            1,
            deadline
        );
        var encoded = ZLinkServiceWireCodec.EncodeRelocationPrepare(record);
        var wire = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        Assert.Equal(deadline, wire.RelocationPrepare.DeadlineUnixMs);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                encoded,
                out var decoded,
                out _
            )
        );
        Assert.Equal(record, decoded);
        foreach (var invalidDeadline in new[] { 0UL, ulong.MaxValue })
        {
            Assert.Throws<ArgumentOutOfRangeException>(() =>
                ZLinkServiceWireCodec.EncodeRelocationPrepare(
                    record with
                    {
                        DeadlineUnixMs = invalidDeadline,
                    }
                )
            );
            wire.RelocationPrepare.DeadlineUnixMs = invalidDeadline;
            var invalid = wire.ToByteArray();
            Assert.Equal(
                invalidDeadline,
                Pb.ServiceRecord.Parser.ParseFrom(invalid).RelocationPrepare.DeadlineUnixMs
            );
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                    invalid,
                    out _,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, error);
        }
    }

    [Fact]
    public void Commands_30_31_34_and_40_match_the_shared_golden_vectors()
    {
        var relocation = new ZLinkServiceWireCodec.RelocationWireId(4, 5);
        var coordinator = Coordinator();
        var target = Target();
        var objectRecord = Object();

        AssertGoldenRoundTrip(
            "relocationReady",
            new ZLinkServiceWireCodec.RelocationReadyRecord(
                relocation,
                6,
                coordinator,
                target,
                objectRecord,
                ZLinkRelocationRole.Target
            ),
            ZLinkServiceWireCodec.EncodeRelocationReady,
            ServiceWireIngressTestDecoders.TryDecodeRelocationReady
        );

        var data = AssertRelocationDataGolden("relocationDataPostCaptureIngress");
        var second = AssertRelocationDataGolden("relocationDataSecondBoundaryRecord");
        Assert.Equal(relocation, data.RelocationId);
        Assert.Equal(6UL, data.TargetAttemptGeneration);
        Assert.Equal(coordinator, data.Coordinator);
        Assert.Equal(ZLinkRelocationRole.Source, data.SenderRole);
        Assert.Equal(objectRecord, data.Object);
        Assert.NotNull(data.FrozenRecord.Head.Body.Case6);
        var goldenCutover = ReadRelocationControlV2("canonical", "relocationCutover")[0];
        var expectedCutover = new ZLinkServiceWireCodec.RelocationCutoverRecord(
            relocation,
            6,
            coordinator,
            ZLinkRelocationRole.Source,
            objectRecord,
            2,
            0x4E0E20D7U
        );
        Assert.Equal(
            0x4E0E20D7U,
            ZLinkRelocationBoundaryBatch.ComputeChecksum([
                data.FrozenRecord.ReceivedBytes!.Value,
                second.FrozenRecord.ReceivedBytes!.Value,
            ])
        );
        Assert.Equal(goldenCutover, ZLinkServiceWireCodec.EncodeRelocationCutover(expectedCutover));
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationCutover(
                goldenCutover,
                out var cutover,
                out var cutoverError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, cutoverError);
        Assert.Equal(expectedCutover, cutover);
        Assert.Equal(goldenCutover, ZLinkServiceWireCodec.EncodeRelocationCutover(cutover));
        Assert.NotEqual(
            cutover.BoundaryChecksumCrc32c,
            ZLinkRelocationBoundaryBatch.ComputeChecksum([
                second.FrozenRecord.ReceivedBytes!.Value,
                data.FrozenRecord.ReceivedBytes!.Value,
            ])
        );
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationCutover(
                goldenCutover[..^1],
                out _,
                out var truncatedCutover
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncatedCutover);
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationCutover(
                [.. goldenCutover, 0],
                out _,
                out var trailingCutover
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailingCutover);
        var invalidCutover = Pb.ServiceRecord.Parser.ParseFrom(goldenCutover);
        invalidCutover.RelocationCutover.ClearBoundaryRecordCount();
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationCutover(
                invalidCutover.ToByteArray(),
                out _,
                out var missingCount
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, missingCount);
        using (var cutoverHead = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, goldenCutover))
        using (var unexpected = Message.From(new byte[] { 1 }))
            Assert.False(
                ZLinkManagedMeshNode.TryDecodeIngressRecord([cutoverHead, unexpected], out _)
            );

        var goldenPrepare = ReadRelocationControlV2("canonical", "relocationPrepareRestore")[0];
        var expected = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            relocation,
            6,
            coordinator,
            target,
            ZLinkRelocationRole.Source,
            objectRecord,
            RoutingId.From("node-a"),
            11,
            24,
            2,
            0x29BC8795,
            1,
            Pb.ServiceRecord.Parser.ParseFrom(goldenPrepare).RelocationPrepare.DeadlineUnixMs
        );
        Assert.Equal(goldenPrepare, ZLinkServiceWireCodec.EncodeRelocationPrepare(expected));
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                goldenPrepare,
                out var decoded,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(expected, decoded);
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                ReadRelocationControlGolden("relocationPrepareRestore"),
                out _,
                out _
            )
        );
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                goldenPrepare[..^1],
                out _,
                out var truncated
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                [.. goldenPrepare, 0],
                out _,
                out _
            )
        );

        var withFrame = ReadRelocationControlV2("reject", "relocationPrepareWithFrame");
        using var head = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, withFrame[0]);
        using var payload = Message.From(withFrame[1]);
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([head], out var command));
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.RelocationPrepare, command.CommandCase);
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([head, payload], out _));
    }

    [Fact]
    public void Command_52_relocation_state_matches_the_shared_golden_vectors()
    {
        var relocation = new ZLinkServiceWireCodec.RelocationWireId(4, 5);
        var coordinator = Coordinator();
        var objectRecord = Object();

        foreach (
            var (name, ordinal, dataLength, firstByte) in new[]
            {
                ("relocationStateChunk", 0u, 16, (byte)0x00),
                ("relocationStateFinalChunk", 1u, 8, (byte)0x10),
            }
        )
        {
            var golden = ReadRelocationControlV2("canonical", name)[0];
            Assert.True(
                ServiceWireIngressTestDecoders.TryDecodeRelocationState(
                    golden,
                    out var decoded,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
            Assert.Equal(relocation, decoded.RelocationId);
            Assert.Equal(6UL, decoded.TargetAttemptGeneration);
            Assert.Equal(coordinator, decoded.Coordinator);
            Assert.Equal(ZLinkRelocationRole.Source, decoded.SenderRole);
            Assert.Equal(objectRecord, decoded.Object);
            Assert.Equal(ordinal, decoded.ChunkOrdinal);
            Assert.Equal(dataLength, decoded.ChunkData.Length);
            Assert.Equal(firstByte, decoded.ChunkData.Span[0]);
            Assert.Equal(golden, ZLinkServiceWireCodec.EncodeRelocationState(decoded));
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeRelocationState(
                    golden[..^1],
                    out _,
                    out var truncated
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeRelocationState(
                    [.. golden, 0],
                    out _,
                    out var trailing
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailing);
        }

        foreach (
            var (name, expected) in new[]
            {
                (
                    "relocationStateZeroTargetAttemptGeneration",
                    ZLinkServiceWireCodec.DecodeError.InvalidField
                ),
                (
                    "relocationStateTruncatedChunkData",
                    ZLinkServiceWireCodec.DecodeError.TruncatedField
                ),
                ("relocationStateTrailingByte", ZLinkServiceWireCodec.DecodeError.TruncatedField),
            }
        )
        {
            var malformed = ReadRelocationControlV2("reject", name)[0];
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeRelocationState(
                    malformed,
                    out _,
                    out var error
                )
            );
            Assert.Equal(expected, error);
        }
    }

    [Fact]
    public void Command_52_allows_inline_chunks_above_the_control_head_bound()
    {
        var chunk = new byte[256 * 1024 + 1];
        chunk[^1] = 0xad;
        var encoded = ZLinkServiceWireCodec.EncodeRelocationState(
            new(new(4, 5), 6, Coordinator(), ZLinkRelocationRole.Source, Object(), 0, chunk)
        );
        using var head = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded);
        using var extra = Message.From(new byte[] { 1 });
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([head], out var command));
        Assert.Equal(Pb.ServiceRecord.CommandOneofCase.RelocationState, command.CommandCase);
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([head, extra], out _));
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationState(encoded, out var decoded, out _)
        );
        Assert.True(chunk.AsSpan().SequenceEqual(decoded.ChunkData.Span));
    }

    [Fact]
    public void Command_53_explicit_target_failure_round_trips_exact_fence()
    {
        var record = new ZLinkServiceWireCodec.RelocationFailedRecord(
            new ZLinkServiceWireCodec.RelocationWireId(4, 5),
            6,
            Coordinator(),
            Target(),
            Object(),
            ZLinkRelocationRole.Target,
            Pb.FrameworkErrorCode.RelocationDataLost
        );

        var encoded = ZLinkServiceWireCodec.EncodeRelocationFailed(record);
        Assert.Equal(ReadRelocationControlV2("canonical", "relocationFailed")[0], encoded);
        Assert.Equal(
            Pb.ServiceRecord.CommandOneofCase.RelocationFailed,
            Pb.ServiceRecord.Parser.ParseFrom(encoded).CommandCase
        );
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationFailed(
                encoded,
                out var decoded,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(record, decoded);
        var invalidFailure = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        invalidFailure.RelocationFailed.FailureCode = (Pb.FrameworkErrorCode)0;
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationFailed(
                invalidFailure.ToByteArray(),
                out _,
                out var invalid
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, invalid);
    }

    [Fact]
    public void Relocation_command_DTOs_expose_only_the_canonical_fields()
    {
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "Target",
                "Object",
                "SenderRole",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationReadyRecord>()
        );
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "Target",
                "Object",
                "SenderRole",
                "FailureCode",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationFailedRecord>()
        );
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "SenderRole",
                "Object",
                "FrozenRecord",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationDataRecord>()
        );
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "SenderRole",
                "Object",
                "BoundaryRecordCount",
                "BoundaryChecksumCrc32c",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationCutoverRecord>()
        );
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "SenderRole",
                "Object",
                "ChunkOrdinal",
                "ChunkData",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationStateRecord>()
        );
        Assert.Equal(
            new[]
            {
                "RelocationId",
                "TargetAttemptGeneration",
                "Coordinator",
                "Target",
                "InitiatorRole",
                "Object",
                "SourceNodeRid",
                "SourceNodeGeneration",
                "PayloadTotalLength",
                "PayloadChunkCount",
                "PayloadChecksumCrc32c",
                "ApplicationVersion",
                "DeadlineUnixMs",
            },
            PublicPropertyNames<ZLinkServiceWireCodec.RelocationPrepareRecord>()
        );
    }

    [Fact]
    public void Reserved_command_ids_are_not_accepted_as_relocation_ready()
    {
        var ready = Pb
            .ServiceRecord.Parser.ParseFrom(
                ReadRelocationControlV2("canonical", "relocationReady")[0]
            )
            .RelocationReady;
        foreach (var reserved in new[] { 32, 35, 41 })
        {
            using var frame = new MemoryStream();
            using (var output = new CodedOutputStream(frame, leaveOpen: true))
            {
                output.WriteTag(reserved, WireFormat.WireType.LengthDelimited);
                output.WriteMessage(ready);
            }
            Assert.False(
                ServiceWireIngressTestDecoders.TryDecodeRelocationReady(
                    frame.ToArray(),
                    out _,
                    out var error
                )
            );
            Assert.Equal(ZLinkServiceWireCodec.DecodeError.UnknownCommand, error);
        }
    }

    [Fact]
    public void Relocation_data_rejects_unknown_frozen_record_kinds()
    {
        var record = AssertRelocationDataGolden("relocationDataPostCaptureIngress");
        var invalid = record.FrozenRecord.Head.Clone();
        invalid.Body = Pb.FrozenRecordBody.Parser.ParseFrom(new byte[] { 0x82, 0x01, 0x00 });

        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeRelocationData(
                record with
                {
                    FrozenRecord = new(invalid, record.FrozenRecord.Payload),
                }
            )
        );
    }

    [Fact]
    public void Instance_spot_prepare_uses_the_schema_normalized_object_shape()
    {
        var prepare = new ZLinkServiceWireCodec.RelocationPrepareRecord(
            new ZLinkServiceWireCodec.RelocationWireId(4, 5),
            6,
            Coordinator(),
            Target(),
            ZLinkRelocationRole.Source,
            new ZLinkServiceWireCodec.RelocationObjectRecord(
                3,
                "Game.Instance",
                "instance-1",
                9,
                0
            ),
            RoutingId.From("node-a"),
            11,
            0,
            0,
            0,
            0,
            checked((ulong)DateTimeOffset.UtcNow.AddMinutes(1).ToUnixTimeMilliseconds())
        );

        var encoded = ZLinkServiceWireCodec.EncodeRelocationPrepare(prepare);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(
                encoded,
                out var decoded,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(prepare, decoded);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeRelocationPrepare(
                prepare with
                {
                    Object = prepare.Object with { ExpectedAuthorityOwnerGeneration = 10 },
                }
            )
        );
    }

    [Fact]
    public void Reply_relay_command_33_preserves_the_exact_maintenance_fence()
    {
        var coordinator = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
            "coordinator",
            7,
            RoutingId.From("node-a"),
            11,
            "store-3"
        );
        var expected = new ZLinkServiceWireCodec.ReplyRelayRecord(
            new MeshOperationId(1, 2),
            3,
            new ZLinkServiceWireCodec.RelocationWireId(4, 5),
            6,
            coordinator,
            8,
            9,
            101,
            Pb.FrameworkErrorCode.Unspecified
        );

        var encoded = ZLinkServiceWireCodec.EncodeReplyRelay(expected);
        var golden = ReadReplyRelayGolden("maintenanceReplyRelay");

        Assert.Equal(golden, encoded);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeReplyRelay(encoded, out var actual, out var error)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(expected, actual);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeReplyRelay(encoded[..^1], out _, out var truncated)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeReplyRelay([.. encoded, 0], out _, out var trailing)
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailing);

        var successful = expected with { TerminalResult = 0 };
        var payload = new byte[] { 0, 0, 0, 1, 0, 0, 0, 1, 9 };
        var withPayload = ZLinkServiceWireCodec.EncodeReplyRelay(successful, payload.Length);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeReplyRelay(
                withPayload,
                out var decoded,
                out _,
                payload.Length
            )
        );
        Assert.Equal(successful, decoded);
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeReplyRelay(
                withPayload,
                out var empty,
                out var emptyError
            )
        );
        Assert.Equal(successful, empty);
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, emptyError);
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeReplyRelay(encoded, out _, out _, payload.Length)
        );
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeReplyRelay(expected, payload.Length)
        );
    }

    [Fact]
    public void Reply_relay_ack_command_46_requires_a_closed_terminal_status()
    {
        var coordinator = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
            "coordinator",
            7,
            RoutingId.From("node-a"),
            11,
            "store-3"
        );
        var expected = new ZLinkServiceWireCodec.ReplyRelayAckRecord(
            new ZLinkServiceWireCodec.RelocationWireId(4, 5),
            coordinator,
            new MeshOperationId(1, 2),
            3,
            new ZLinkServiceWireCodec.RequestSourceFence(
                "source",
                13,
                RoutingId.From("node-s"),
                17
            ),
            2
        );

        var encoded = ZLinkServiceWireCodec.EncodeReplyRelayAck(expected);
        Assert.Equal(ReadReplyRelayGolden("replyRelayAlreadyTerminalAck"), encoded);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeReplyRelayAck(
                encoded,
                out var actual,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(expected, actual);

        var invalid = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        invalid.ReplyRelayAck.Status = (Pb.ReplyRelayAckStatus)0;
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeReplyRelayAck(
                invalid.ToByteArray(),
                out _,
                out var invalidStatus
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, invalidStatus);
    }

    private delegate bool TryDecode<T>(
        ReadOnlySpan<byte> bytes,
        out T record,
        out ZLinkServiceWireCodec.DecodeError error
    );

    private static void AssertGoldenRoundTrip<T>(
        string name,
        T value,
        Func<T, byte[]> encode,
        TryDecode<T> decode
    )
    {
        var encoded = encode(value);
        Assert.Equal(ReadRelocationControlV2("canonical", name)[0], encoded);
        Assert.True(decode(encoded, out var decoded, out var error));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        Assert.Equal(value, decoded);
        Assert.Equal(encoded, encode(decoded));
        Assert.False(decode(encoded[..^1], out _, out var truncated));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
        Assert.False(decode([.. encoded, 0], out _, out var trailing));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailing);

        var invalidSender = Pb.ServiceRecord.Parser.ParseFrom(encoded);
        invalidSender.RelocationReady.SenderRole = Pb.RelocationRole.Source;
        Assert.False(decode(invalidSender.ToByteArray(), out _, out var senderError));
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.InvalidField, senderError);
        using var head = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, encoded);
        using var unexpected = Message.From(new byte[] { 1 });
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([head, unexpected], out _));
    }

    private static ZLinkServiceWireCodec.RelocationDataRecord AssertRelocationDataGolden(
        string name
    )
    {
        var frames = ReadRelocationControlV2("canonical", name);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [frames[0], frames[1]],
                out var decoded,
                out var error
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, error);
        var encoded = ZLinkServiceWireCodec.EncodeRelocationData(decoded);
        Assert.Equal(2, encoded.Count);
        Assert.Equal(frames[0], encoded[0].ToArray());
        Assert.Equal(frames[1], encoded[1].ToArray());
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [frames[0][..^1], frames[1]],
                out _,
                out var truncated
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, truncated);
        byte[] withTrailingByte = [.. frames[0], 0];
        Assert.False(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [withTrailingByte, frames[1]],
                out _,
                out var trailing
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.TruncatedField, trailing);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationData(
                [frames[0]],
                out var empty,
                out var emptyError
            )
        );
        Assert.Equal(ZLinkServiceWireCodec.DecodeError.None, emptyError);
        Assert.True(empty.FrozenRecord.Payload!.Value.IsEmpty);
        return decoded;
    }

    private static string[] PublicPropertyNames<T>() =>
        typeof(T)
            .GetProperties(BindingFlags.Instance | BindingFlags.Public)
            .Select(static property => property.Name)
            .ToArray();

    private static ZLinkServiceWireCodec.RelocationCoordinatorFence Coordinator() =>
        new("coordinator", 7, RoutingId.From("node-a"), 11, "store-3");

    private static ZLinkServiceWireCodec.RelocationTargetRecord Target() =>
        new(RoutingId.From("node-b"), 12, "target-owner", 8);

    private static ZLinkServiceWireCodec.RelocationObjectRecord Object() =>
        new(2, string.Empty, "spot-1", 9, 10);

    private static byte[] ReadReplyRelayGolden(string name) =>
        ReadServiceFramesGolden("reply-relay-v2.json", "canonical", name)[0];

    private static byte[][] ReadRelocationControlV2(string section, string name) =>
        ReadServiceFramesGolden("relocation-control-v2.json", section, name);

    private static byte[][] ReadServiceFramesGolden(string file, string section, string name)
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath($"golden/{file}");
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));
        return document
            .RootElement.GetProperty(section)
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name)
            .GetProperty("framesHex")
            .EnumerateArray()
            .Select(frame => Convert.FromHexString(frame.GetString()!))
            .ToArray();
    }

    private static byte[] ReadRelocationControlGolden(string name) =>
        ReadGolden("relocation-control-v1.json", "canonical", name);

    private static byte[] ReadGolden(string file, string section, string name)
    {
        var fixturePath = Common.FrameworkTestEnvironment.GetWirePath($"golden/{file}");
        using var document = JsonDocument.Parse(File.ReadAllText(fixturePath));
        var fixture = document
            .RootElement.GetProperty(section)
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);
        return Convert.FromHexString(fixture.GetProperty("hex").GetString()!);
    }
}
