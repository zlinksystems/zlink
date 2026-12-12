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
        }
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
