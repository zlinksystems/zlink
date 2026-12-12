using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using MeshOperationKind = Zlink.Framework.Runtime.Protocol.ServiceWireV1.MeshOperationKind;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class ServiceWireV1ProtoTests
{
    public static IEnumerable<object[]> RawProtobufVectors()
    {
        var goldenPath = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/service-decoder-fixtures-v2.json"
        );
        foreach (
            var file in Directory.EnumerateFiles(
                Path.GetDirectoryName(goldenPath)!, "*-v2.json"
            ).Order(StringComparer.Ordinal)
        )
        {
            using var fixture = JsonDocument.Parse(File.ReadAllText(file));
            foreach (var section in new[] { "canonical", "reject" })
            {
                if (!fixture.RootElement.TryGetProperty(section, out var cases))
                    continue;
                foreach (var vector in cases.EnumerateArray())
                {
                    if (!vector.TryGetProperty("framesHex", out var frames))
                        continue;
                    var (name, message, encoded, layer, rule, validation) =
                        ReadProtobufGoldenVector(vector, frames, section == "reject");
                    yield return [name, message, encoded, layer!, rule!, validation];
                }
            }
        }
    }

    private static (
        string Name, string Message, string[] Frames, string? Layer, string? Rule, string Validation
    ) ReadProtobufGoldenVector(JsonElement vector, JsonElement frames, bool reject) =>
    (
        vector.GetProperty("name").GetString()!,
        vector.GetProperty("message").GetString()!,
        frames.EnumerateArray().Select(frame => frame.GetString()!).ToArray(),
        reject ? vector.GetProperty("layer").GetString() : null,
        vector.TryGetProperty("rule", out var rule) ? rule.GetString() : null,
        vector.TryGetProperty("validation", out var validation) ? validation.GetRawText() : "{}"
    );

    internal static void AssertProtobufGoldenVector(JsonElement vector, bool reject)
    {
        var (name, message, frames, layer, rule, validation) =
            ReadProtobufGoldenVector(vector, vector.GetProperty("framesHex"), reject);
        AssertProtobufGoldenVector(name, message, frames, layer, rule, validation);
    }

    [Theory]
    [MemberData(nameof(RawProtobufVectors))]
    public void Generated_message_conforms_at_the_protobuf_boundary(
        string vectorName,
        string messageType,
        string[] frames,
        string? layer,
        string? rule,
        string validation
    ) => AssertProtobufGoldenVector(vectorName, messageType, frames, layer, rule, validation);

    private static void AssertProtobufGoldenVector(
        string vectorName,
        string messageType,
        string[] frames,
        string? layer,
        string? rule,
        string validation
    )
    {
        MessageParser parser = messageType switch
        {
            nameof(ServiceRecord) => ServiceRecord.Parser,
            nameof(CreationOperationTerminalV2) => CreationOperationTerminalV2.Parser,
            nameof(DescriptorExtension) => DescriptorExtension.Parser,
            nameof(RelocationRecordHeader) => RelocationRecordHeader.Parser,
            nameof(RelocationTimerRegistration) => RelocationTimerRegistration.Parser,
            nameof(SortedText8Vector) => SortedText8Vector.Parser,
            nameof(ActorRouteFence) => ActorRouteFence.Parser,
            nameof(OperationId) => OperationId.Parser,
            nameof(MetadataFrame) => MetadataFrame.Parser,
            _ => throw new InvalidDataException($"Unknown protobuf type for {vectorName}: {messageType}"),
        };
        var encoded = Convert.FromHexString(frames[0]);
        if (layer == "parse")
        {
            Assert.Throws<InvalidProtocolBufferException>(() => parser.ParseFrom(encoded.AsSpan()));
            return;
        }

        using var contextDocument = JsonDocument.Parse(validation);
        var context = contextDocument.RootElement;
        var validatorContext = new ValidatorContext
        {
            FrameCount = frames.Length,
            PayloadBytes = frames.Length > 1 ? frames[1].Length / 2 : null,
            MaxPayloadBytes = context.TryGetProperty("maxPayloadBytes", out var maximum)
                ? maximum.GetInt64()
                : null,
            OriginalOperationKind = context.TryGetProperty("contexts", out var runtime)
                ? runtime.GetProperty("originalOperationKind").GetString() switch
                {
                    "MESH_OPERATION_KIND_ACTOR_JOIN" => (int)MeshOperationKind.ActorJoin,
                    "MESH_OPERATION_KIND_NODE_REQUEST" => (int)MeshOperationKind.NodeRequest,
                    var name => throw new InvalidDataException($"Unknown operation kind {name}."),
                }
                : null,
        };
        var message = parser.ParseFrom(encoded.AsSpan());
        var error = message switch
        {
            ServiceRecord record => ServiceWireValidator.Validate(record, validatorContext),
            CreationOperationTerminalV2 record => ServiceWireValidator.Validate(record, validatorContext),
            DescriptorExtension record => ServiceWireValidator.Validate(record, validatorContext),
            RelocationRecordHeader record => ValidateRelocationRecord(record, frames, validatorContext),
            RelocationTimerRegistration record => ServiceWireValidator.Validate(record, validatorContext),
            SortedText8Vector record => ServiceWireValidator.Validate(record, validatorContext),
            ActorRouteFence record => ServiceWireValidator.Validate(record, validatorContext),
            OperationId record => ServiceWireValidator.Validate(record, validatorContext),
            MetadataFrame record => ServiceWireValidator.Validate(record, validatorContext),
            _ => throw new InvalidDataException($"Missing validator for {messageType}."),
        };

        if (layer == "validator")
        {
            Assert.NotNull(error);
            if (rule is not null)
                Assert.Equal(rule, error.Value.Rule);
            return;
        }

        Assert.Null(error);
        Assert.Equal(encoded.Length, message.CalculateSize());
        Assert.Equal(encoded, message.ToByteArray());
    }

    private static ValidationError? ValidateRelocationRecord(
        RelocationRecordHeader record,
        string[] frames,
        ValidatorContext context
    )
    {
        var payload = Convert.FromHexString(frames[1]);
        var error = ServiceWireValidator.ValidateRelocationRecordPayload(
            record, payload, out var attachment, context
        );
        if (error is null && attachment.JoinRelocationSavedWorkPayload is { } join)
        {
            Assert.Equal(payload, join.ToByteArray());
            Assert.NotNull(record.SavedWork.Record.Body.JoinRelocationSavedWork.Operation);
        }
        return error;
    }

    [Theory]
    [InlineData("instance-activation-recovery-v2")]
    [InlineData("relocation-data-chunk-v2")]
    [InlineData("relocation-manifest-v2")]
    public void Durable_golden_envelopes_match_generated_framing(string name) =>
        AssertDurableGoldenEnvelope(name);

    internal static void AssertDurableGoldenEnvelope(string name)
    {
        using var document = ReadGolden(name);
        var format = name switch
        {
            "instance-activation-recovery-v2" => ServiceWireValidator.DURABLE.InstanceActivationRecoveryV2,
            "relocation-data-chunk-v2" => ServiceWireValidator.DURABLE.RelocationDataChunkV2,
            "relocation-manifest-v2" => ServiceWireValidator.DURABLE.RelocationManifestV2,
            _ => throw new ArgumentOutOfRangeException(nameof(name)),
        };
        foreach (var vector in document.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("hex").GetString()!);
            Assert.Null(ServiceWireValidator.OpenDurable(format, bytes, out var body));
            IMessage parsed;
            ValidationError? error;
            switch (name)
            {
                case "instance-activation-recovery-v2":
                    var recovery = ZLinkInstanceActivationRecoveryCodec.Decode(bytes);
                    Assert.Equal(bytes, ZLinkInstanceActivationRecoveryCodec.Encode(recovery));
                    parsed = recovery;
                    error = null;
                    break;
                case "relocation-data-chunk-v2":
                    var chunk = RelocationDataChunkV2.Parser.ParseFrom(body);
                    parsed = chunk;
                    error = ServiceWireValidator.Validate(chunk);
                    break;
                default:
                    var manifest = RelocationManifestV2.Parser.ParseFrom(body);
                    parsed = manifest;
                    error = ServiceWireValidator.Validate(manifest);
                    break;
            }
            Assert.Null(error);
            Assert.Equal(bytes, ZLinkServiceDurableEnvelope.Encode(format, parsed));
        }
        foreach (var vector in document.RootElement.GetProperty("reject").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("hex").GetString()!);
            var error = ServiceWireValidator.OpenDurable(format, bytes, out _);
            Assert.Equal(vector.GetProperty("rule").GetString(), error?.Rule);
            Assert.Equal(vector.GetProperty("field").GetString(), error?.Field);
        }
    }

    [Fact]
    public void Relocation_stream_validation_is_independent_of_chunk_boundaries()
    {
        using var document = ReadGolden("relocation-envelope-v2");
        foreach (var vector in document.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var stream = Convert.FromHexString(vector.GetProperty("streamHex").GetString()!);
            var length = vector.GetProperty("streamLength").GetUInt64();
            var crc = vector.GetProperty("streamCrc32c").GetUInt64();
            for (var split = 0; split <= stream.Length; split++)
            {
                var count = 0;
                using var validator = new ServiceWireValidator.RelocationStreamValidator(
                    length, crc, onRecord: (_, _, _) => count++
                );
                Assert.Null(validator.Push(stream.AsSpan(0, split)));
                Assert.Null(validator.Push(stream.AsSpan(split)));
                Assert.Null(validator.Finish());
                Assert.Equal(vector.GetProperty("records").GetInt32(), count);
            }
        }
        foreach (var vector in document.RootElement.GetProperty("reject").EnumerateArray())
        {
            var stream = Convert.FromHexString(vector.GetProperty("streamHex").GetString()!);
            using var validator = new ServiceWireValidator.RelocationStreamValidator(
                vector.GetProperty("declaredBytes").GetUInt64(),
                vector.GetProperty("expectedCrc32c").GetUInt64()
            );
            var error = validator.Push(stream) ?? validator.Finish();
            Assert.Equal(vector.GetProperty("rule").GetString(), error?.Rule);
            stream.AsSpan().Clear();
            Assert.Equal(error, validator.Push([]));
            Assert.Equal(error, validator.Finish());
        }
    }

    [Fact]
    public void V2_relocation_stream_checks_binding_record_order_and_boundaries()
    {
        using var document = ReadGolden("relocation-envelope-v2");
        var golden = document.RootElement.GetProperty("canonical")[0];
        var bytes = Convert.FromHexString(golden.GetProperty("streamHex").GetString()!);
        const int bindingOffset = 283;
        const int bindingParticipantOffset = 4;
        const int timerOverrunPolicyOffset = 236;
        var withoutBinding = bytes[..bindingOffset];
        var binding = bytes[bindingOffset..];
        var secondBinding = binding.ToArray();
        secondBinding[bindingParticipantOffset] = 2;
        var invalidTimer = bytes.ToArray();
        Assert.Equal(2, invalidTimer[timerOverrunPolicyOffset]);
        invalidTimer[timerOverrunPolicyOffset] = 1;

        // CRC-32C values are for the independent mutations of the golden stream.
        Check(withoutBinding, 0x5cdafc23, null);
        Check([.. bytes, .. binding], 0xcd79a45b, "relocation-stream-participant-order-unique");
        Check([.. withoutBinding, .. secondBinding, .. binding], 0xcbbc7043,
            "relocation-session-binding-stream-order");
        Check([.. withoutBinding, 0x80], 0xe33acfff, "relocation-record-incomplete");
        Check(invalidTimer, 0xae4b659a, "timer-overrun-policy-kind");

        static void Check(byte[] input, uint crc, string? expectedRule)
        {
            using var validator = new ServiceWireValidator.RelocationStreamValidator((ulong)input.Length, crc);
            var error = validator.Push(input) ?? validator.Finish();
            Assert.Equal(expectedRule, error?.Rule);
        }
    }

    [Fact]
    public void V2_relocation_stream_accepts_large_strictly_ordered_saved_work()
    {
        using var document = ReadGolden("relocation-envelope-v2");
        var canonical = document.RootElement.GetProperty("canonical")[0];
        var golden = Convert.FromHexString(canonical.GetProperty("streamHex").GetString()!);
        using var stream = new MemoryStream();
        stream.Write(golden.AsSpan(0, 62));
        using (var bytes = new CodedOutputStream(stream, leaveOpen: true))
        {
            for (ulong order = 1; order <= 4096; order++)
            {
                var orderSize = CodedOutputStream.ComputeUInt64Size(order);
                bytes.WriteUInt32((uint)(127 + orderSize));
                bytes.WriteRawTag(8, 8, 34);
                bytes.WriteUInt32((uint)(123 + orderSize));
                bytes.WriteRawTag(8, 2, 16);
                bytes.WriteUInt64(order);
                bytes.Flush();
                stream.Write(golden.AsSpan(72, 128));
            }
        }

        ulong seen = 0;
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            569_279, 0x2b1e7019, onRecord: (header, _, _) =>
            {
                if (header.SavedWork is { } work)
                    Assert.Equal(++seen, work.Order);
            }
        );
        Assert.Null(validator.Push(stream.ToArray()));
        Assert.Null(validator.Finish());
        Assert.Equal(4096UL, seen);
    }

    [Fact]
    public void V2_operation_boundaries_keep_route_and_vector_validation()
    {
        // Independent ActorRouteFence with actor "a" and generations 1, 2, 3, 4.
        const string prefix = "0a01611001";
        const string suffix = "21020000000000000028033004";
        var maximumRid = Convert.FromHexString(prefix + "1aff01" + new string('a', 510) + suffix);
        var valid = ActorRouteFence.Parser.ParseFrom(maximumRid);
        Assert.Null(ServiceWireValidator.Validate(valid));
        Assert.Equal(maximumRid, valid.ToByteArray());
        var overlongRid = Convert.FromHexString(prefix + "1a8002" + new string('a', 512) + suffix);
        Assert.Equal("rid", ServiceWireValidator.Validate(
            ActorRouteFence.Parser.ParseFrom(overlongRid))?.Rule);
        Assert.Throws<InvalidProtocolBufferException>(() =>
            ActorRouteFence.Parser.ParseFrom(Convert.FromHexString(prefix + "1a0261")));

        // The vector has two identical one-byte entries.
        var duplicateText = SortedText8Vector.Parser.ParseFrom(Convert.FromHexString("0a01610a0161"));
        Assert.NotNull(ServiceWireValidator.Validate(duplicateText));

        // One metadata entry, key "a", value "b". The rejected input cuts the value.
        var metadata = Convert.FromHexString("0a060a0161120162");
        var accepted = MetadataFrame.Parser.ParseFrom(metadata);
        Assert.Null(ServiceWireValidator.Validate(accepted));
        Assert.Equal(metadata, accepted.ToByteArray());
        Assert.Throws<InvalidProtocolBufferException>(() =>
            MetadataFrame.Parser.ParseFrom(metadata.AsSpan(0, metadata.Length - 1)));
    }

    [Theory]
    [InlineData("0a070a016110011802", "Case1")]
    [InlineData("12070a017310011802", "Case2")]
    [InlineData("1a080a01741201731801", "Case3")]
    public void V2_relocation_identity_round_trips_each_discriminator(
        string hex, string selectedCase)
    {
        var expected = Convert.FromHexString(hex);
        var identity = RelocationObjectIdentity.Parser.ParseFrom(expected);
        Assert.Equal(selectedCase, identity.SelectedCaseCase.ToString());
        Assert.Null(ServiceWireValidator.Validate(identity));
        Assert.Equal(expected, identity.ToByteArray());
    }

    [Theory]
    [InlineData("2200", "relocation-object-identity")]
    [InlineData("0a050a01611001", "nonzero-u64")]
    [InlineData("1a050a01741801", "text8")]
    public void V2_relocation_identity_rejects_unknown_or_incomplete_case(string hex, string rule)
    {
        var identity = RelocationObjectIdentity.Parser.ParseFrom(Convert.FromHexString(hex));
        Assert.Equal(rule, ServiceWireValidator.Validate(identity)?.Rule);
    }

    [Fact]
    public void V2_stream_bind_rejection_round_trips_its_required_message()
    {
        // A Reply for correlation 77, REJECTED, REQUEST_REJECTED, and Case4 text "no".
        var expected = Convert.FromHexString("a2010e084d106b1810220622040a026e6f");
        Assert.True(ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
            expected, MeshOperationKind.StreamBind, out var reply));
        Assert.Equal("no", reply.Tail.Case4.RejectionMessage);
        Assert.Equal(expected, ZLinkServiceWireCodec.EncodeBoundSessionTerminal(
            reply.Correlation, ZLinkServiceWireCodec.FromWireRequestResult(reply.TerminalResult),
            (uint)reply.FailureCode, reply.Tail, MeshOperationKind.StreamBind));
        var missingMessage = Convert.FromHexString("a2010a084d106b181022022200");
        Assert.False(ZLinkServiceWireCodec.TryDecodeBoundSessionTerminal(
            missingMessage, MeshOperationKind.StreamBind, out _));
    }

    [Fact]
    public void V2_payload_descriptor_rejects_truncation_and_metadata_without_entries()
    {
        // NodeSend metadata is an in-head message, and the descriptor names the raw frame.
        var expected = Convert.FromHexString("8201140a080a060a016112016212080a01501203782f79");
        var payload = new byte[] { 0x5a };
        using var head = Message.From(expected);
        using var body = Message.From(payload);
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([head, body], out var record));
        var outgoing = ZLinkServiceWireCodec.EncodeApplicationFrames(record, body.AsReadOnlyMemory());
        Assert.Equal(expected, outgoing[0].ToArray());
        Assert.Equal(payload, outgoing[1].ToArray());
        using var truncatedDescriptor = Message.From(expected.AsSpan(0, expected.Length - 1));
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([truncatedDescriptor, body], out _));
        using var emptyMetadata = Message.From(Convert.FromHexString("82010c0a0012080a01501203782f79"));
        Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([emptyMetadata, body], out _));
    }

    [Fact]
    public void V2_application_sender_rejects_a_lone_surrogate_and_absolute_payload_overflow()
    {
        // NodeSend with descriptor packet P, content type x/y.
        var head = Convert.FromHexString("82010a12080a01501203782f79");
        var wire = ServiceRecord.Parser.ParseFrom(head);
        const long beyondAbsoluteLimit = 4_294_966_775;
        Assert.Equal(head, ZLinkServiceWireCodec.EncodeApplicationRecord(wire, 4));
        Assert.Equal(head, ZLinkServiceWireCodec.EncodeApplicationRecord(wire, 4, beyondAbsoluteLimit));
        var overflow = Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(wire, beyondAbsoluteLimit, beyondAbsoluteLimit));
        Assert.Contains("(payload-frame-size)", overflow.Message);
        Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            head, 2, out _, out _, beyondAbsoluteLimit));

        wire.NodeSend.Metadata = new MetadataFrame
        {
            Items = { new MetadataEntry { Key = "\ud800", Value = "value" } },
        };
        var surrogate = Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(wire, 4));
        Assert.Contains("(text8)", surrogate.Message);
    }

    [Theory]
    [InlineData(65_536)]
    [InlineData(16_777_216)]
    public void V2_application_payload_preserves_independent_large_raw_frames(int length)
    {
        using var fixture = ReadGolden("protobuf-operation-boundaries-v2");
        var vector = fixture.RootElement.GetProperty("canonical").EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == "boundary-payload-accept");
        var head = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
        var expected = new byte[length];
        expected.AsSpan().Fill(0xa5);
        var wire = ServiceRecord.Parser.ParseFrom(head);
        using var receivedHead = Message.From(head);
        using var receivedPayload = Message.From(expected);
        Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord(
            [receivedHead, receivedPayload], out var incoming));
        Assert.Equal(wire, incoming);
        var outgoing = ZLinkServiceWireCodec.EncodeApplicationFrames(incoming, receivedPayload.AsReadOnlyMemory());
        Assert.Equal(2, outgoing.Length);
        Assert.Equal(head, outgoing[0].ToArray());
        Assert.True(outgoing[1].Span.SequenceEqual(expected));
    }

    [Fact]
    public void Metadata_and_checksum_golden_vectors_match()
    {
        using var boundaries = ReadGolden("protobuf-validator-boundaries-v2");
        foreach (var vector in boundaries.RootElement.GetProperty("metadata").EnumerateArray())
        {
            var metadata = new MetadataFrame
            {
                Items =
                {
                    new MetadataEntry
                    {
                        Key = vector.GetProperty("key").GetString()!,
                        Value = string.Concat(Enumerable.Repeat(
                            vector.GetProperty("unit").GetString(),
                            vector.GetProperty("repeat").GetInt32()
                        )),
                    },
                },
            };
            Assert.Equal(vector.GetProperty("error").GetString(), ServiceWireValidator.Validate(metadata)?.Rule);
            // The metadata budget omits the explicit empty value tag.
            if (metadata.Items[0].Value.Length == 0)
                metadata.Items[0].ClearValue();
            Assert.Equal(vector.GetProperty("encodedBytes").GetInt32(), metadata.CalculateSize());
        }

        var utf8 = new System.Text.UTF8Encoding(false, true);
        foreach (var vector in boundaries.RootElement.GetProperty("wireUtf8").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("hex").GetString()!);
            if (vector.GetProperty("value").GetString() is { } expected)
                Assert.Equal(expected, SortedText8Vector.Parser.ParseFrom(bytes).Items[0]);
            else
                Assert.Throws<System.Text.DecoderFallbackException>(() => utf8.GetString(bytes.AsSpan(2)));
        }

        using var regressions = ReadGolden("canonical-wire-regressions-v2");
        var canonical = regressions.RootElement.GetProperty("canonical").EnumerateArray()
            .Single(vector => vector.TryGetProperty("crc32c", out _));
        Assert.Equal(
            canonical.GetProperty("expectedCrc32c").GetUInt32(),
            ServiceWireValidator.Crc32C(Convert.FromHexString(canonical.GetProperty("inputHex").GetString()!))
        );
        foreach (var vector in regressions.RootElement.GetProperty("reject").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("inputHex").GetString()!);
            var computed = ServiceWireValidator.Crc32C(bytes);
            Assert.Equal(vector.GetProperty("crc32c").GetUInt32(), computed);
            Assert.NotEqual(vector.GetProperty("expectedCrc32c").GetUInt32(), computed);
        }
    }

    private static JsonDocument ReadGolden(string name) =>
        JsonDocument.Parse(File.ReadAllText(Common.FrameworkTestEnvironment.GetWirePath($"golden/{name}.json")));
}
