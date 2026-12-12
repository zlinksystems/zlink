using System.Text.Json;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class GeneratedServiceWireCommandCodecConformanceTests(
    Xunit.Abstractions.ITestOutputHelper output
)
{
    private static readonly ServiceWireCodec.DecodeContext Context = new(
        null,
        null,
        null,
        4294966774L,
        uint.MaxValue
    );

    [Fact]
    public void Canonical_wire_regressions_preserve_target_version_and_capture_phases()
    {
        using var fixture = ReadRegressionJson();
        var root = fixture.RootElement;
        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/canonical-wire-regressions-v2.json"
        );
        using var protobufFixture = JsonDocument.Parse(File.ReadAllText(path));
        var target = protobufFixture.RootElement.GetProperty("canonical").EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == "A.relocationPrepareApplicationVersion8");
        var bytes = Convert.FromHexString(target.GetProperty("framesHex")[0].GetString()!);
        Assert.True(ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(bytes, out var decoded, out _));
        Assert.Equal(8UL, decoded.ApplicationVersion);
        Assert.Equal(
            bytes,
            ZLinkServiceWireCodec.EncodeRelocationPrepare(decoded)
        );

        var records = root.GetProperty("B").GetProperty("records");
        Assert.Equal(2, records.GetArrayLength());
        ServiceWireCodec.AuthorityRelocationStateCase1? preparing = null;
        for (var index = 0; index < records.GetArrayLength(); index++)
        {
            var record = records[index];
            var encoded = Convert.FromHexString(record.GetProperty("payloadHex").GetString()!);
            var state = Assert.IsType<ServiceWireCodec.AuthorityRelocationStateCase1>(
                ServiceWireCodec.DecodeAuthorityRelocationState(encoded, Context)
            );
            Assert.Equal(
                index == 0
                    ? ServiceWireCodec.RelocationPhase.Preparing
                    : ServiceWireCodec.RelocationPhase.Captured,
                state.Phase
            );
            Assert.Equal(
                root.GetProperty("B")
                    .GetProperty("expected")
                    .GetProperty("relocationChecksumCrc32c")
                    .GetUInt32(),
                state.RelocationChecksumCrc32c.Value
            );
            if (preparing is null)
                preparing = state;
            else
            {
                Assert.Equal(preparing.Relocation, state.Relocation);
                Assert.Equal(preparing.AggregateGeneration, state.AggregateGeneration);
                Assert.Equal(preparing.RelocationChecksumCrc32c, state.RelocationChecksumCrc32c);
            }
            Assert.Equal(encoded, ServiceWireCodec.EncodeAuthorityRelocationState(state, Context));
        }
    }

    [Fact]
    public void Cutover_checksum_uses_only_ordered_frozen_records()
    {
        using var fixture = ReadRegressionJson();
        var vector = fixture.RootElement.GetProperty("H");
        var records = vector
            .GetProperty("frozenRecordHex")
            .EnumerateArray()
            .Select(value => Convert.FromHexString(value.GetString()!))
            .ToArray();
        var input = records.SelectMany(value => value).ToArray();
        Assert.Equal(
            Convert.FromHexString(vector.GetProperty("checksumInputHex").GetString()!),
            input
        );
        Assert.Equal(
            vector.GetProperty("expected").GetProperty("boundaryRecordCount").GetInt32(),
            records.Length
        );
        Assert.Equal(
            vector.GetProperty("expected").GetProperty("boundaryChecksumCrc32c").GetUInt32(),
            Zlink.Framework.Runtime.Locations.ZLinkCrc32C.Compute(input)
        );
        var rejected = vector.GetProperty("rejected");
        Assert.NotEqual(
            Zlink.Framework.Runtime.Locations.ZLinkCrc32C.Compute(input),
            Zlink.Framework.Runtime.Locations.ZLinkCrc32C.Compute(
                Convert.FromHexString(
                    rejected.GetProperty("reorderedChecksumInputHex").GetString()!
                )
            )
        );
    }

    // Golden H through the production boundary checksum: every .NET cutover sender
    // (Spot retire, remote Actor join, standalone Actor) and the standalone Actor
    // target compute boundaryChecksumCrc32c with ZLinkRelocationBoundaryBatch.
    [Fact]
    public void Cutover_boundary_batch_checksum_matches_golden()
    {
        using var fixture = ReadRegressionJson();
        var vector = fixture.RootElement.GetProperty("H");
        var records = vector
            .GetProperty("frozenRecordHex")
            .EnumerateArray()
            .Select(value => (ReadOnlyMemory<byte>)Convert.FromHexString(value.GetString()!))
            .ToArray();
        Assert.Equal(
            vector.GetProperty("expected").GetProperty("boundaryChecksumCrc32c").GetUInt32(),
            Zlink.Framework.Runtime.Locations.ZLinkRelocationBoundaryBatch.ComputeChecksum(records)
        );
    }

    [Fact]
    public void Bounded_generation_rejects_high_bit_after_optimized_decode()
    {
        using var fixture = ReadJson("golden/stateful-message-v2.json");
        var vector = fixture.RootElement.GetProperty("canonical").EnumerateArray()
            .Single(row => row.GetProperty("name").GetString() == "spotSend-plain");
        var frames = vector.GetProperty("framesHex").EnumerateArray()
            .Select(value => Convert.FromHexString(value.GetString()!))
            .ToArray();
        var validHead = frames[0];
        var badRecord = Pb.ServiceRecord.Parser.ParseFrom(validHead);
        badRecord.SpotSend.TargetSpot.SpotObjectGeneration = 0x8000000000000000UL;
        var invalidHead = badRecord.ToByteArray();

        for (var index = 0; index < 100000; index++)
        {
            if (index % 2 == 0)
            {
                Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    validHead, 2, out var wire, out _, frames[1].Length
                ));
                Assert.Equal(5UL, wire.SpotSend.TargetSpot.SpotObjectGeneration);
            }
            else
                Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    invalidHead, 2, out _, out _, frames[1].Length
                ));
        }
    }

    [Theory]
    [InlineData(0UL, false)]
    [InlineData(1UL, true)]
    [InlineData(9223372036854775807UL, true)]
    [InlineData(9223372036854775808UL, false)]
    [InlineData(18446744073709551615UL, false)]
    public void Bounded_generation_validates_both_directions(ulong value, bool valid)
    {
        var bytes = new byte[sizeof(ulong)];
        System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(bytes, value);
        if (valid)
        {
            Assert.Equal(value, ServiceWireCodec.DecodeNonzeroU64(bytes, Context).Value);
            Assert.Equal(bytes, ServiceWireCodec.EncodeNonzeroU64(new(value), Context));
        }
        else
        {
            Assert.Throws<InvalidDataException>(() =>
                ServiceWireCodec.DecodeNonzeroU64(bytes, Context)
            );
            Assert.Throws<InvalidDataException>(() =>
                ServiceWireCodec.EncodeNonzeroU64(new(value), Context)
            );
        }
        Assert.Equal(value, ServiceWireCodec.DecodeU64(bytes, Context).Value);
        Assert.Equal(bytes, ServiceWireCodec.EncodeU64(new(value), Context));
    }

    [Theory]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotRequest)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorRequest)]
    public void Stateful_wire_codec_stays_within_allocation_budget(int command)
    {
        var vectors = StatefulWireSchemaConformanceTests.ReadCanonical(command).ToArray();
        Assert.NotEmpty(vectors);
        Assert.All(vectors, vector =>
        {
            var (header, payloadLength, name) = vector;
            var (encode, decode, encodeOutput) =
                StatefulWireSchemaConformanceTests.MeasureCanonicalHeader(header, payloadLength, 1000, 1000);
            var decodeLimit = StatefulWireSchemaConformanceTests.CanonicalDecodeBudget(name);
            output.WriteLine(
                $"{name}: encode {encode / 1000}/{encodeOutput / 1000} B, decode {decode / 1000}/{decodeLimit} B");
            Assert.True(encode <= encodeOutput, $"{name}: encode={encode}, output={encodeOutput}");
            Assert.True(decode <= (long)decodeLimit * 1000, $"{name}: decode={decode}, budget={decodeLimit * 1000}");
        });
    }

    [Fact]
    public void Metadata_encoder_allocates_output_and_one_uniqueness_set()
    {
        var (header, payloadLength, _) = StatefulWireSchemaConformanceTests.ReadCanonical()
            .Single(vector => vector.Name == "actorSend-source-metadata");
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            header, 2, out var wire, out _, payloadLength));
        var metadata = wire.ActorSend.Metadata;
        var expected = Allocated(() => new byte[header.Length])
            + Allocated(() => new HashSet<string>(metadata.Items.Count, StringComparer.Ordinal));
        var actual = Allocated(() => ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength));
        Assert.True(actual <= expected, $"metadata encode={actual}, output and set={expected}");
        Assert.Equal(header, ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength));

        var duplicate = wire.Clone();
        duplicate.ActorSend.Metadata.Items.Add(metadata.Items[0].Clone());
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(duplicate, payloadLength));
    }

    [Theory]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotRequest)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorRequest)]
    public void Stateful_mesh_header_stays_within_allocation_budget(int command)
    {
        Assert.All(StatefulWireSchemaConformanceTests.ReadCanonical(command), vector =>
        {
            var (header, payloadLength, name) = vector;
            var (encode, decode, encodeOutput) =
                StatefulWireSchemaConformanceTests.MeasureCanonicalHeader(header, payloadLength, 1000, 1000);
            var decodeLimit = StatefulWireSchemaConformanceTests.CanonicalDecodeBudget(name);
            output.WriteLine(
                $"{name}: encode {encode / 1000}/{encodeOutput / 1000} B, decode {decode / 1000}/{decodeLimit} B");
            Assert.True(encode <= encodeOutput, $"{name}: encode={encode}, output={encodeOutput}");
            Assert.True(decode <= (long)decodeLimit * 1000, $"{name}: decode={decode}, budget={decodeLimit * 1000}");
        });
    }

    [Fact]
    public void Stateful_header_preserves_maximum_utf8_fields()
    {
        var source = new string('é', 127);
        var target = new string('가', 85);
        var rid = RoutingId.From(new byte[byte.MaxValue]);
        var header = ZLinkServiceWireCodec.EncodeSpotRecord(
            false, 0, new(2, 3), source, target, 5, rid, 6, 7, 8, 0, 2
        );
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            header, 2, out var wire, out _, payloadBytes: 2
        ));
        var value = ZLinkServiceWireCodec.ProjectStateful(wire, "mesh");
        Assert.Equal(source, value.SourceSpotId);
        Assert.Equal(target, value.TargetSpotId);
        Assert.Equal(rid, value.TargetNodeRid);
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeSpotRecord(
                false, 0, new(2, 3), source + "é", target, 5, rid, 6, 7, 8, 0, 2
            )
        );
    }

    private static long Allocated<T>(Func<T> action)
    {
        const int iterations = 1000;
        for (var index = 0; index < iterations; index++)
            action();

        T last = default!;
        var minimum = PerCallAllocation.MinWindow(() => last = action(), iterations, windows: 5);
        GC.KeepAlive(last);
        return minimum;
    }

    [Fact]
    public void Stateful_messages_use_shared_schema_bytes()
    {
        using var fixture = ReadJson("golden/stateful-message-v1.json");
        Assert.Equal(8, fixture.RootElement.GetProperty("valid").GetArrayLength());
        Assert.Equal(4, fixture.RootElement.GetProperty("invalid").GetArrayLength());
        foreach (var vector in fixture.RootElement.GetProperty("valid").EnumerateArray())
        {
            var frames = vector
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(value => Convert.FromHexString(value.GetString()!))
                .ToArray();
            Assert.Equal(
                frames,
                GeneratedCommandRoundTrip(vector.GetProperty("commandId").GetInt32(), frames)
            );
        }
        foreach (var vector in fixture.RootElement.GetProperty("invalid").EnumerateArray())
        {
            var frames = vector
                .GetProperty("framesHex")
                .EnumerateArray()
                .Select(value => Convert.FromHexString(value.GetString()!))
                .ToArray();
            Assert.NotNull(
                Record.Exception(() =>
                    GeneratedStatefulDecode(vector.GetProperty("commandId").GetInt32(), frames)
                )
            );
        }
    }

    [Fact]
    public void Bound_session_close_uses_the_shared_cross_language_bytes()
    {
        using var fixture = ReadJson("golden/bound-session-close-v2.json");
        var bytes = Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical")[0].GetProperty("framesHex")[0].GetString()!
        );
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(bytes, 1, out var wire, out _));
        var decoded = wire.BoundSessionClose;
        Assert.NotNull(decoded);
        Assert.Equal("player", decoded.ActorId);
        Assert.Equal(bytes, ZLinkServiceWireCodec.EncodeBoundSessionClose(decoded));
        foreach (var malformed in fixture.RootElement.GetProperty("reject").EnumerateArray())
            Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(
                Convert.FromHexString(malformed.GetProperty("framesHex")[0].GetString()!),
                1, out _, out _
            ));

        // The legacy flags byte has no protobuf field. Reject the old header at ingress.
        using var legacy = ReadJson("golden/bound-session-close-v1.json");
        var unknownFlag = legacy.RootElement.GetProperty("malformed").EnumerateArray()
            .Single(row => row.GetProperty("name").GetString() == "unknown-flag");
        Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(
            Convert.FromHexString(unknownFlag.GetProperty("hex").GetString()!), 1, out _, out _
        ));
        Assert.False(ZLinkServiceWireCodec.TryDecodeServiceRecord(bytes, 2, out _, out _, payloadBytes: 0));
    }

    [Fact]
    public void Generated_codec_conforms_to_every_indexed_vector()
    {
        using var index = ReadJson("generated/fixtures/index.json");
        Assert.Equal(4, index.RootElement.GetProperty("version").GetInt32());
        Assert.Equal(10, index.RootElement.GetProperty("fixtures").GetArrayLength());

        var cases = new List<ConformanceCase>();
        foreach (var indexed in index.RootElement.GetProperty("fixtures").EnumerateArray())
        {
            using var fixture = ReadJson(indexed.GetProperty("goldenFixture").GetString()!);
            var fixtureRoot = fixture.RootElement.Clone();
            var surface = indexed.GetProperty("surface").Clone();
            var kind = indexed.GetProperty("kind").GetString()!;

            foreach (var canonical in indexed.GetProperty("canonical").EnumerateArray())
            {
                var vector = canonical.Clone();
                var label =
                    $"canonical:{surface.GetProperty("format").GetString()}:"
                    + vector.GetProperty("name").GetString();
                cases.Add(
                    new(
                        label,
                        "accept",
                        () => AssertCanonical(kind, surface, fixtureRoot, vector, label)
                    )
                );
            }

            foreach (var malformed in indexed.GetProperty("malformed").EnumerateArray())
            {
                var vector = malformed.Clone();
                var label =
                    $"malformed:{surface.GetProperty("format").GetString()}:"
                    + vector.GetProperty("name").GetString();
                cases.Add(
                    new(label, "reject", () => DecodeMalformed(surface, fixtureRoot, vector))
                );
            }
        }

        var operationCases = index.RootElement.GetProperty("operationCases")
            .EnumerateArray()
            .Where(item => item.GetProperty("surface").GetProperty("type").GetString() != "descriptor-extension")
            .ToArray();
        foreach (var operationCase in operationCases)
        {
            var vector = operationCase.Clone();
            var label =
                $"operation:{vector.GetProperty("operation").GetString()}:"
                + vector.GetProperty("name").GetString();
            cases.Add(
                new(
                    label,
                    vector.GetProperty("expect").GetString()!,
                    () => ExerciseOperation(vector)
                )
            );
        }

        Assert.Equal(123, cases.Count);
        Assert.Equal(
            32,
            operationCases.Count(item => item.GetProperty("expect").GetString() == "accept")
        );
        Assert.Equal(
            58,
            operationCases.Count(item => item.GetProperty("expect").GetString() == "reject")
        );
        Assert.Equal(
            23,
            operationCases
                .Select(item => item.GetProperty("operation").GetString())
                .Distinct()
                .Count()
        );
        foreach (
            var operation in operationCases.GroupBy(item =>
                item.GetProperty("operation").GetString()!
            )
        )
        {
            var boundary = operation
                .Where(item => item.TryGetProperty("boundaryPair", out _))
                .ToArray();
            Assert.Contains(boundary, item => item.GetProperty("expect").GetString() == "accept");
            Assert.Contains(boundary, item => item.GetProperty("expect").GetString() == "reject");
        }
        foreach (var testCase in cases)
        {
            Assert.True(testCase.Expect is "accept" or "reject", testCase.Label);
            var exception = Record.Exception(testCase.Exercise);
            Assert.False(
                exception is ConformanceHarnessException,
                $"{testCase.Label}: {exception}"
            );
            Assert.True(
                testCase.Expect == "reject" ? exception is not null : exception is null,
                $"{testCase.Label}: {exception}"
            );
        }
    }

    [Fact]
    public void RouteMesh_admission_decodes_all_indexed_descriptor_v2_cases()
    {
        // Independent ServiceRecord vectors emitted by protoc. For unknown-field vectors,
        // an independent fixture schema declares field 13 as bytes on DescriptorExtension.
        const string descriptorRequiredPresent =
            "12690A670A650A630A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A2D080210001A00220032170A156672616D65776F726B2D736572766963652D763135380140014801500058006000";
        const string descriptorEmpty =
            "123C0A3A0A380A360A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A00";
        const string descriptorRuntimeStateMissing =
            "12670A650A630A610A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A2B10001A00220032170A156672616D65776F726B2D736572766963652D763135380140014801500058006000";
        const string descriptorCapabilityMissing =
            "12520A500A4E0A4C0A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A16080110001A0022003200380140014801500058006000";
        const string descriptorWeightOverflow =
            "126A0A680A660A640A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A2E080110001A00220032170A156672616D65776F726B2D736572766963652D763135380140914E4801500058006000";
        const string descriptorUnknownPresent =
            "126C0A6A0A680A660A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A30080210001A00220032170A156672616D65776F726B2D736572766963652D7631353801400148015000580060006A017F";
        const string descriptorUnknownWithMissingPending =
            "126A0A680A660A640A046D6573681209706C61696E7465787419010000000000000020012A147463703A2F2F3132372E302E302E313A3434343432003A2E080210001A00220032170A156672616D65776F726B2D736572766963652D763135380140014801500058006A017F";

        const int headLimit = 256 * 1024;
        var baseline = Convert.FromHexString(descriptorRequiredPresent);
        var cases = new Dictionary<string, byte[]>(StringComparer.Ordinal)
        {
            ["boundary-tlv32-accept"] = baseline,
            ["boundary-tlv32-reject"] = Convert.FromHexString(descriptorEmpty),
            ["boundary-encoded-limit-accept"] = PadUnknownField(baseline, headLimit),
            ["boundary-encoded-limit-reject"] = PadUnknownField(baseline, headLimit + 1),
            ["tlv-encode-required-missing"] = Convert.FromHexString(descriptorRuntimeStateMissing),
            ["tlv-encode-capability-missing"] = Convert.FromHexString(descriptorCapabilityMissing),
            ["tlv-encode-field-range"] = Convert.FromHexString(descriptorWeightOverflow),
            ["tlv-unknown-non-empty-skip"] = Convert.FromHexString(descriptorUnknownPresent),
            ["tlv-required-field-presence"] = Convert.FromHexString(descriptorEmpty),
            ["tlv-unknown-with-missing-required"] = Convert.FromHexString(descriptorUnknownWithMissingPending),
        };

        using var index = ReadJson("generated/fixtures/index.json");
        var indexed = index.RootElement.GetProperty("operationCases").EnumerateArray().Where(item =>
            item.GetProperty("surface").GetProperty("type").GetString() == "descriptor-extension").ToArray();
        Assert.Equal(10, indexed.Length);
        Assert.Equal(3, indexed.Count(item => item.GetProperty("expect").GetString() == "accept"));
        Assert.Equal(7, indexed.Count(item => item.GetProperty("expect").GetString() == "reject"));

        using var golden = ReadJson("golden/protobuf-operation-boundaries-v2.json");
        foreach (var item in golden.RootElement.GetProperty("reject").EnumerateArray()
            .Where(item => item.GetProperty("message").GetString() == "DescriptorExtension"
                && cases.ContainsKey(item.GetProperty("name").GetString()!)))
        {
            var name = item.GetProperty("name").GetString()!;
            var expected = Convert.FromHexString(item.GetProperty("framesHex")[0].GetString()!);
            Assert.True(cases[name].AsSpan().EndsWith(expected), name);
        }

        foreach (var item in indexed)
        {
            var name = item.GetProperty("name").GetString()!;
            Assert.True(cases.Remove(name, out var bytes), name);
            using var message = Message.From(bytes!);
            var accepted = ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out var wire);
            Assert.True(
                accepted == (item.GetProperty("expect").GetString() == "accept"), name);
            if (accepted)
            {
                Assert.True(ZLinkServiceWireCodec.TryProjectRouteAdmission(wire, out var admission));
                Assert.Equal("mesh", admission.MeshName);
                Assert.Equal(1UL, admission.DescriptorRevision);
                Assert.Equal(0L, admission.ApplicationVersion);
                Assert.Equal(0U, admission.PendingCapacityUsed);
            }

            if (item.TryGetProperty("directions", out var directions)
                && directions.EnumerateArray().Any(direction => direction.GetString() == "encode"))
            {
                var descriptor = wire.Admit.Admission.Case1.RouteMesh;
                var admission = default(ZLinkServiceWireCodec.AdmissionRecord) with { Descriptor = descriptor };
                if (accepted)
                    Assert.Equal(bytes, ZLinkServiceWireCodec.EncodeRouteAdmission(
                        Pb.ServiceRecord.CommandOneofCase.Admit, admission));
                else
                    Assert.Throws<ArgumentException>(() => ZLinkServiceWireCodec.EncodeRouteAdmission(
                        Pb.ServiceRecord.CommandOneofCase.Admit, admission));
            }
        }
        Assert.Empty(cases);

        static byte[] PadUnknownField(byte[] head, int bytes)
        {
            // Protobuf skips unknown fields. Test the head frame size at the ingress boundary.
            const int unknownField = 127;
            int remaining = bytes - head.Length - CodedOutputStream.ComputeTagSize(unknownField);
            int padding = remaining - CodedOutputStream.ComputeLengthSize(remaining);
            var result = new byte[bytes];
            head.CopyTo(result, 0);
            using var stream = new MemoryStream(result, head.Length, bytes - head.Length, writable: true);
            using var output = new CodedOutputStream(stream);
            output.WriteTag(unknownField, WireFormat.WireType.LengthDelimited);
            output.WriteBytes(ByteString.CopyFrom(new byte[padding]));
            output.Flush();
            Assert.Equal(stream.Length, stream.Position);
            return result;
        }
    }

    [Theory]
    [InlineData("user-spot-create", (int)Pb.ServiceRecord.CommandOneofCase.UserSpotCreate)]
    [InlineData("user-spot-close", (int)Pb.ServiceRecord.CommandOneofCase.UserSpotClose)]
    [InlineData("actor-create", (int)Pb.ServiceRecord.CommandOneofCase.ActorCreate)]
    public void Creation_ingress_and_encoder_match_independent_protobuf_vectors(string name, int command)
    {
        using var golden = ReadJson($"golden/{name}-v2.json");
        foreach (var vector in golden.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            using var message = Message.From(bytes);
            Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out var wire));
            Assert.Equal(command, (int)wire.CommandCase);
            var encoded = wire.CommandCase switch
            {
                Pb.ServiceRecord.CommandOneofCase.UserSpotCreate => ZLinkServiceWireCodec.EncodeUserSpotCreate(
                    ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Create),
                Pb.ServiceRecord.CommandOneofCase.UserSpotClose => ZLinkServiceWireCodec.EncodeUserSpotClose(
                    ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Close),
                Pb.ServiceRecord.CommandOneofCase.ActorCreate => ZLinkServiceWireCodec.EncodeActorCreate(
                    ZLinkServiceWireCodec.ProjectActorCreateOperation(wire.ActorCreate).Operation),
                _ => throw new InvalidDataException($"Unexpected creation command {wire.CommandCase}."),
            };
            Assert.Equal(bytes, encoded);
        }

        foreach (var vector in golden.RootElement.GetProperty("reject").EnumerateArray())
        {
            using var message = Message.From(Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!));
            Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out _));
        }

        if (command == (int)Pb.ServiceRecord.CommandOneofCase.UserSpotClose)
        {
            // The pinned close record with the target fence shortened by one byte.
            using var truncatedTarget = Message.From(Convert.FromHexString(
                "8203420801120b09020000000000000010031a037372632104000000000000002a240a0673706f742d6110051a036473742107000000000000002806320873746f72652d76"));
            Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([truncatedTarget], out _));
        }
    }

    private static void AssertCanonical(
        string kind,
        JsonElement surface,
        JsonElement fixture,
        JsonElement vector,
        string label
    )
    {
        if (kind == "command")
        {
            var frames = Frames(fixture, vector);
            var commandId = surface.GetProperty("commandId").GetInt32();
            if (commandId == 36)
            {
                var header = Assert.Single(frames);
                Assert.Equal(
                    header,
                    ServiceWireCodec.EncodeBoundSessionSend36Header(
                        ServiceWireCodec.DecodeBoundSessionSend36Header(header, Context),
                        Context
                    )
                );
                return;
            }
            Assert.Equal(frames, GeneratedCommandRoundTrip(commandId, frames));
            return;
        }

        var property = kind == "logical" ? "logicalHex" : "encodedHex";
        var bytes = Convert.FromHexString(
            Pointer(fixture, vector.GetProperty("pointers").GetProperty(property)).GetString()!
        );
        Assert.True(bytes.AsSpan().SequenceEqual(
            GeneratedFormatRoundTrip(surface.GetProperty("format").GetString()!, bytes)), label);
    }

    private static void DecodeMalformed(
        JsonElement surface,
        JsonElement fixture,
        JsonElement vector
    )
    {
        var commandId = surface.GetProperty("commandId").GetInt32();
        var frames = Frames(fixture, vector);
        if (commandId == 36)
        {
            var header = Assert.Single(frames);
            _ = ServiceWireCodec.DecodeBoundSessionSend36Header(header, Context);
            return;
        }
        _ = GeneratedCommandRoundTrip(commandId, frames);
    }

    private static void ExerciseOperation(JsonElement vector)
    {
        var expect = vector.GetProperty("expect").GetString()!;
        if (vector.GetProperty("operation").GetString() == "logical-stream")
        {
            var exception = Record.Exception(() => ExerciseLogicalStream(vector));
            if (expect == "accept" && exception is not null)
                throw new ConformanceHarnessException($"logical stream rejected: {exception}");
            if (expect == "reject" && exception is null)
                throw new ConformanceHarnessException("logical stream accepted");
            if (expect == "reject")
            {
                if (exception is not ServiceWireCodec.LogicalDecodeException logical)
                    throw new ConformanceHarnessException($"wrong logical failure: {exception}");
                if (
                    vector.GetProperty("failureKind").GetString()
                        != logical.Kind.ToString().ToLowerInvariant()
                    || logical.Offset != vector.GetProperty("failureOffset").GetInt64()
                )
                    throw new ConformanceHarnessException(
                        $"logical failure taxonomy/offset mismatch: {logical}"
                    );
                throw new InvalidDataException("logical stream rejected", exception);
            }
            return;
        }
        var directions = vector.TryGetProperty("directions", out var declared)
            ? declared.EnumerateArray().Select(item => item.GetString()!).ToArray()
            : ["decode"];
        var wire = OperationWire(vector);
        foreach (var direction in directions)
        {
            var exception = Record.Exception(() => ExerciseDirection(vector, direction, wire));
            if (expect == "accept" && exception is not null)
                throw new ConformanceHarnessException($"{direction} rejected: {exception}");
            if (expect == "reject" && exception is null)
                throw new ConformanceHarnessException($"{direction} accepted");
            if (exception is ConformanceHarnessException)
                throw exception;
            if (
                expect == "reject"
                && vector.TryGetProperty("expectedFailure", out var expectedFailure)
                && !exception!.Message.Contains(
                    expectedFailure.GetProperty("dotnetMessage").GetString()!,
                    StringComparison.Ordinal
                )
            )
                throw new ConformanceHarnessException($"{direction} failure changed: {exception}");
        }

        if (expect == "reject")
            throw new InvalidDataException("all declared directions rejected");
    }

    private static void ExerciseLogicalStream(JsonElement vector)
    {
        var decoder = new ServiceWireCodec.LogicalRelocationEnvelopeV1Decoder(ContextFor(vector));
        if (vector.TryGetProperty("syntheticPriorInputByteCount", out var synthetic))
            decoder.SetSyntheticPriorInputByteCountForTest(synthetic.GetInt64());
        ServiceWireCodec.RelocationEnvelopeV1? complete = null;
        var chunks = vector.GetProperty("chunksHex").EnumerateArray().ToArray();
        var outcomes = vector.GetProperty("chunkOutcomes").EnumerateArray().ToArray();
        long supplied = 0;
        for (var index = 0; index < chunks.Length; index++)
        {
            var chunk = Convert.FromHexString(chunks[index].GetString()!);
            ServiceWireCodec.LogicalDecodeStep<ServiceWireCodec.RelocationEnvelopeV1> step;
            try
            {
                step = decoder.Push(
                    chunk,
                    index == vector.GetProperty("finalChunkIndex").GetInt32()
                );
            }
            catch (ServiceWireCodec.LogicalDecodeException failure)
            {
                Assert.Equal(vector.GetProperty("failureChunkIndex").GetInt32(), index);
                Assert.Equal(
                    vector.GetProperty("failureKind").GetString(),
                    outcomes[index].GetString()
                );
                var failureKind = failure.Kind;
                var failureOffset = failure.Offset;
                chunk.AsSpan().Clear();
                Assert.Equal(failureKind, failure.Kind);
                Assert.Equal(failureOffset, failure.Offset);
                if (
                    vector.TryGetProperty("assertChunkReleasedAfterFailure", out var release)
                    && release.GetBoolean()
                )
                {
                    Assert.Throws<InvalidOperationException>(() => decoder.Push([], false));
                    Assert.Equal(failureKind, failure.Kind);
                    Assert.Equal(failureOffset, failure.Offset);
                }
                throw;
            }
            Assert.True(
                !vector.TryGetProperty("failureChunkIndex", out var failureChunk)
                    || failureChunk.GetInt32() != index,
                "expected logical failure was not raised"
            );
            supplied += chunk.LongLength;
            chunk.AsSpan().Clear();
            Assert.True(
                step.BufferedInputByteCount
                    <= vector.GetProperty("maximumBufferedInputBytes").GetInt32()
            );
            if (
                vector.TryGetProperty("expectedBufferedInputByteCounts", out var expectedBuffered)
                && expectedBuffered.EnumerateArray().ElementAt(index).ValueKind
                    == JsonValueKind.Number
            )
                Assert.Equal(
                    expectedBuffered.EnumerateArray().ElementAt(index).GetInt32(),
                    step.BufferedInputByteCount
                );
            Assert.Equal(supplied, step.ConsumedByteCount);
            Assert.True(
                step.ContinuationDepth
                    <= ServiceWireCodec.LogicalRelocationEnvelopeV1Decoder.MaximumContinuationDepth
            );
            Assert.Equal(
                outcomes[index].GetString(),
                step.Progress == ServiceWireCodec.LogicalDecodeProgress.NeedMore
                    ? "need-more"
                    : "complete"
            );
            if (step.Progress == ServiceWireCodec.LogicalDecodeProgress.Complete)
                complete = step.Value;
        }
        Assert.NotNull(complete);
        Assert.Throws<InvalidOperationException>(() =>
        {
            decoder.Push([], true);
        });
        Assert.Equal(
            chunks.SelectMany(item => Convert.FromHexString(item.GetString()!)).ToArray(),
            ServiceWireCodec.EncodeLogicalRelocationEnvelopeV1(complete.Value, ContextFor(vector))
        );
    }

    private static void ExerciseDirection(JsonElement vector, string direction, object wire)
    {
        var name = vector.GetProperty("name").GetString()!;
        if (vector.GetProperty("surface").GetProperty("format").GetString() == "semantic")
        {
            var input = vector.GetProperty("input");
            ServiceWireCodec.ValidateTerminalFailure(
                Enum.Parse<ServiceWireCodec.RequestTerminalResult>(
                    Pascal(input.GetProperty("terminalResult").GetString()!)
                ),
                Enum.Parse<ServiceWireCodec.FrameworkErrorCode>(
                    Pascal(input.GetProperty("failureCode").GetString()!)
                )
            );
            return;
        }

        var context = ContextFor(vector);
        var seedContext =
            vector.GetProperty("operation").GetString() == "negotiated-bound" ? Context : context;
        if (direction == "decode")
        {
            DecodeSurface(vector, wire, context);
            return;
        }
        if (direction != "encode")
            throw new ConformanceHarnessException($"unknown direction {name}:{direction}");

        object value;
        if (vector.TryGetProperty("input", out _))
            value = InputValue(vector);
        else if (vector.TryGetProperty("encodeInputHex", out var encodeInputHex))
        {
            if (vector.GetProperty("encodeMutation").GetString() != "duplicate-first-item")
                throw new ConformanceHarnessException("unknown encode mutation");
            var seed = (ServiceWireCodec.SavedWorkVector)DecodeType(
                vector.GetProperty("surface").GetProperty("type").GetString()!,
                Convert.FromHexString(encodeInputHex.GetString()!),
                seedContext
            );
            value = new ServiceWireCodec.SavedWorkVector([seed.Items[0], seed.Items[0]]);
        }
        else
            value = DecodeSurface(vector, wire, seedContext);
        var encoded = EncodeSurface(vector, value, context);
        if (vector.GetProperty("expect").GetString() == "accept")
            AssertWireEqual(wire, encoded, name);
    }

    private static object DecodeSurface(
        JsonElement vector,
        object wire,
        ServiceWireCodec.DecodeContext context
    )
    {
        var surface = vector.GetProperty("surface");
        if (surface.GetProperty("format").GetString() == "command")
            return surface.GetProperty("commandId").GetInt32() switch
            {
                16 => ServiceWireCodec.DecodeNodeSend16((byte[][])wire, context),
                20 => ServiceWireCodec.DecodeReply20((byte[][])wire, context),
                24 => ServiceWireCodec.DecodeActorSend24((byte[][])wire, context),
                _ => throw new ConformanceHarnessException("operation command surface"),
            };
        return surface.GetProperty("format").GetString() switch
        {
            "authority-payload-v1" => ServiceWireCodec.DecodeDurableAuthorityPayloadV1(
                (byte[])wire,
                context
            ),
            "relocation-envelope-v1" => ServiceWireCodec.DecodeLogicalRelocationEnvelopeV1(
                (byte[])wire,
                context
            ),
            "type" => DecodeType(surface.GetProperty("type").GetString()!, (byte[])wire, context),
            _ => throw new ConformanceHarnessException("operation decode surface"),
        };
    }

    private static object EncodeSurface(
        JsonElement vector,
        object value,
        ServiceWireCodec.DecodeContext context
    )
    {
        var surface = vector.GetProperty("surface");
        if (surface.GetProperty("format").GetString() == "command")
            return surface.GetProperty("commandId").GetInt32() switch
            {
                16 => ServiceWireCodec.EncodeNodeSend16(
                    (ServiceWireCodec.NodeSend16)value,
                    context
                ),
                20 => ServiceWireCodec.EncodeReply20((ServiceWireCodec.Reply20)value, context),
                24 => ServiceWireCodec.EncodeActorSend24(
                    (ServiceWireCodec.ActorSend24)value,
                    context
                ),
                _ => throw new ConformanceHarnessException("operation command surface"),
            };
        return surface.GetProperty("format").GetString() switch
        {
            "authority-payload-v1" => ServiceWireCodec.EncodeDurableAuthorityPayloadV1(
                (ServiceWireCodec.AuthorityPayloadV1)value,
                context
            ),
            "relocation-envelope-v1" => ServiceWireCodec.EncodeLogicalRelocationEnvelopeV1(
                (ServiceWireCodec.RelocationEnvelopeV1)value,
                context
            ),
            "type" => EncodeType(surface.GetProperty("type").GetString()!, value, context),
            _ => throw new ConformanceHarnessException("operation encode surface"),
        };
    }

    private static object DecodeType(
        string type,
        byte[] bytes,
        ServiceWireCodec.DecodeContext context
    ) =>
        type switch
        {
            "application-version" => ServiceWireCodec.DecodeApplicationVersion(bytes, context),
            "bool8" => ServiceWireCodec.DecodeBool8(bytes, context),
            "rid" => ServiceWireCodec.DecodeRid(bytes, context),
            "text8" => ServiceWireCodec.DecodeText8(bytes, context),
            "optional-actor-ref" => ServiceWireCodec.DecodeOptionalActorRef(bytes, context),
            "actor-ref" => ServiceWireCodec.DecodeActorRef(bytes, context),
            "sorted-text8-vector" => ServiceWireCodec.DecodeSortedText8Vector(bytes, context),
            "metadata-frame" => ServiceWireCodec.DecodeMetadataFrame(bytes, context),
            "application-payload-envelope-v1" =>
                ServiceWireCodec.DecodeApplicationPayloadEnvelopeV1(bytes, context),
            "relocation-object-identity" => ServiceWireCodec.DecodeRelocationObjectIdentity(
                bytes,
                context
            ),
            "aggregate-participant-vector" => ServiceWireCodec.DecodeAggregateParticipantVector(
                bytes,
                context
            ),
            "saved-work-vector" => ServiceWireCodec.DecodeSavedWorkVector(bytes, context),
            "application-payload-bytes" => ServiceWireCodec.DecodeApplicationPayloadBytes(
                bytes,
                context
            ),
            "creation-operation-terminal-v1" => ServiceWireCodec.DecodeCreationOperationTerminalV1(
                bytes,
                context
            ),
            _ => throw new ConformanceHarnessException($"operation type decode {type}"),
        };

    private static byte[] EncodeType(
        string type,
        object value,
        ServiceWireCodec.DecodeContext context
    ) =>
        type switch
        {
            "application-version" => ServiceWireCodec.EncodeApplicationVersion(
                (ServiceWireCodec.ApplicationVersion)value,
                context
            ),
            "bool8" => ServiceWireCodec.EncodeBool8((ServiceWireCodec.Bool8)value, context),
            "rid" => ServiceWireCodec.EncodeRid((ServiceWireCodec.Rid)value, context),
            "text8" => ServiceWireCodec.EncodeText8((ServiceWireCodec.Text8)value, context),
            "optional-actor-ref" => ServiceWireCodec.EncodeOptionalActorRef(
                (ServiceWireCodec.OptionalActorRef)value,
                context
            ),
            "actor-ref" => ServiceWireCodec.EncodeActorRef(
                (ServiceWireCodec.ActorRef)value,
                context
            ),
            "sorted-text8-vector" => ServiceWireCodec.EncodeSortedText8Vector(
                (ServiceWireCodec.SortedText8Vector)value,
                context
            ),
            "metadata-frame" => ServiceWireCodec.EncodeMetadataFrame(
                (ServiceWireCodec.MetadataFrame)value,
                context
            ),
            "application-payload-envelope-v1" =>
                ServiceWireCodec.EncodeApplicationPayloadEnvelopeV1(
                    (ServiceWireCodec.ApplicationPayloadEnvelopeV1)value,
                    context
                ),
            "relocation-object-identity" => ServiceWireCodec.EncodeRelocationObjectIdentity(
                (ServiceWireCodec.RelocationObjectIdentity)value,
                context
            ),
            "aggregate-participant-vector" => ServiceWireCodec.EncodeAggregateParticipantVector(
                (ServiceWireCodec.AggregateParticipantVector)value,
                context
            ),
            "saved-work-vector" => ServiceWireCodec.EncodeSavedWorkVector(
                (ServiceWireCodec.SavedWorkVector)value,
                context
            ),
            "application-payload-bytes" => ServiceWireCodec.EncodeApplicationPayloadBytes(
                (ServiceWireCodec.ApplicationPayloadBytes)value,
                context
            ),
            "creation-operation-terminal-v1" => ServiceWireCodec.EncodeCreationOperationTerminalV1(
                (ServiceWireCodec.CreationOperationTerminalV1)value,
                context
            ),
            _ => throw new ConformanceHarnessException($"operation type encode {type}"),
        };

    private static object InputValue(JsonElement vector)
    {
        var name = vector.GetProperty("name").GetString()!;
        var input = vector.GetProperty("input");
        var type = vector.GetProperty("surface").GetProperty("type").GetString();
        if (name == "text-lone-surrogate")
            return new ServiceWireCodec.Text8("\ud800");
        if (type == "optional-actor-ref")
            return new ServiceWireCodec.OptionalActorRef(
                new ServiceWireCodec.OptionalText8(
                    input.GetProperty("actorId").ValueKind == JsonValueKind.Null
                        ? null
                        : input.GetProperty("actorId").GetString()
                ),
                input.GetProperty("generation").ValueKind == JsonValueKind.Null
                    ? null
                    : new ServiceWireCodec.NonzeroU64(input.GetProperty("generation").GetUInt64())
            );
        if (type == "relocation-object-identity")
            return new ServiceWireCodec.RelocationObjectIdentityCase0(
                Enum.Parse<ServiceWireCodec.StatefulObjectKind>(
                    Pascal(input.GetProperty("objectKind").GetString()!)
                ),
                new ServiceWireCodec.ActorRef(
                    new ServiceWireCodec.Text8(
                        input.GetProperty("actor").GetProperty("actorId").GetString()!
                    ),
                    new ServiceWireCodec.NonzeroU64(
                        input.GetProperty("actor").GetProperty("objectGeneration").GetUInt64()
                    )
                ),
                new ServiceWireCodec.NonzeroU64(
                    input.GetProperty("expectedAuthorityOwnerGeneration").GetUInt64()
                )
            );
        if (type == "aggregate-participant-vector")
            return AggregateParticipants(input);
        if (type == "sorted-text8-vector")
            return new ServiceWireCodec.SortedText8Vector(
                input
                    .EnumerateArray()
                    .Select(item => new ServiceWireCodec.Text8(item.GetString()!))
                    .ToArray()
            );
        if (type == "application-payload-bytes")
        {
            var bytes = GC.AllocateUninitializedArray<byte>(input.GetProperty("count").GetInt32());
            bytes.AsSpan().Fill((byte)input.GetProperty("repeatByte").GetInt32());
            return new ServiceWireCodec.ApplicationPayloadBytes(bytes);
        }
        if (type == "creation-operation-terminal-v1")
            return new ServiceWireCodec.CreationOperationTerminalV1(
                Enum.Parse<ServiceWireCodec.RequestTerminalResult>(
                    Pascal(input.GetProperty("terminalResult").GetString()!)
                ),
                Enum.Parse<ServiceWireCodec.FrameworkErrorCode>(
                    Pascal(input.GetProperty("failureCode").GetString()!)
                ),
                Enum.Parse<ServiceWireCodec.Bool8>(
                    Pascal(input.GetProperty("hasCreation").GetString()!)
                ),
                null,
                Enum.Parse<ServiceWireCodec.Bool8>(
                    Pascal(input.GetProperty("hasApplicationPayload").GetString()!)
                ),
                null
            );
        throw new ConformanceHarnessException($"operation input {name}");
    }

    private static ServiceWireCodec.AggregateParticipantVector AggregateParticipants(
        JsonElement input
    ) =>
        new(
            input
                .EnumerateArray()
                .Select(item =>
                {
                    var actor = item.GetProperty("object").GetProperty("actor");
                    var identity = new ServiceWireCodec.RelocationObjectIdentityCase0(
                        ServiceWireCodec.StatefulObjectKind.Actor,
                        new ServiceWireCodec.ActorRef(
                            new ServiceWireCodec.Text8(actor.GetProperty("actorId").GetString()!),
                            new ServiceWireCodec.NonzeroU64(
                                actor.GetProperty("objectGeneration").GetUInt64()
                            )
                        ),
                        new ServiceWireCodec.NonzeroU64(
                            item.GetProperty("object")
                                .GetProperty("expectedAuthorityOwnerGeneration")
                                .GetUInt64()
                        )
                    );
                    return new ServiceWireCodec.MaintenanceAggregateParticipantV1(
                        identity,
                        new ServiceWireCodec.AuthorityStoreVersion(
                            item.GetProperty("expectedStoreVersion").GetString()!
                        ),
                        new ServiceWireCodec.AggregateParticipantMutationBytes(
                            Convert.FromHexString(item.GetProperty("mutationHex").GetString()!)
                        )
                    );
                })
                .ToArray()
        );

    private static ServiceWireCodec.DecodeContext ContextFor(JsonElement vector)
    {
        if (!vector.TryGetProperty("context", out var values))
            return vector.GetProperty("operation").GetString() == "negotiated-bound"
                ? ServiceWireCodec.DecodeContext.Empty
                : Context;

        var payloadMaximum = values.TryGetProperty(
            "effectiveCompleteMessageBytesMinusActualEnvelopeOverhead",
            out var payload
        )
            ? payload.GetInt64()
            : (long?)null;
        long? envelopeMaximum = values.TryGetProperty(
            "effectiveCompleteMessageBytes",
            out var envelope
        )
            ? envelope.GetInt64()
            : null;
        ServiceWireCodec.MeshOperationKind? operationKind = values.TryGetProperty(
            "originalOperationKind",
            out var operation
        )
            ? Enum.Parse<ServiceWireCodec.MeshOperationKind>(Pascal(operation.GetString()!))
            : null;
        return new(operationKind, null, null, payloadMaximum, envelopeMaximum);
    }

    private static object OperationWire(JsonElement vector)
    {
        if (vector.TryGetProperty("framesHex", out var frames))
            return frames
                .EnumerateArray()
                .Select(item => Convert.FromHexString(item.GetString()!))
                .ToArray();
        if (vector.TryGetProperty("byteRecipe", out var recipe))
        {
            var result = GC.AllocateUninitializedArray<byte>(
                recipe.GetProperty("encodedBytes").GetInt32()
            );
            var offset = 0;
            foreach (var segment in recipe.GetProperty("segments").EnumerateArray())
                if (segment.TryGetProperty("hex", out var hex))
                {
                    var bytes = Convert.FromHexString(hex.GetString()!);
                    bytes.CopyTo(result, offset);
                    offset += bytes.Length;
                }
                else
                {
                    var count = segment.GetProperty("count").GetInt32();
                    result
                        .AsSpan(offset, count)
                        .Fill((byte)segment.GetProperty("repeatByte").GetInt32());
                    offset += count;
                }
            Assert.Equal(result.Length, offset);
            return result;
        }
        return Convert.FromHexString(vector.GetProperty("hex").GetString()!);
    }

    private static void AssertWireEqual(object expected, object actual, string name)
    {
        if (expected is byte[] bytes && actual is byte[] encoded)
            Assert.True(bytes.SequenceEqual(encoded), name);
        else if (expected is byte[][] frames && actual is byte[][] encodedFrames)
            Assert.Equal(frames, encodedFrames);
        else
            throw new ConformanceHarnessException($"wire shape {name}");
    }

    private static object GeneratedStatefulDecode(int commandId, byte[][] frames) =>
        commandId switch
        {
            21 => ServiceWireCodec.DecodeSpotSend21(frames, Context),
            22 => ServiceWireCodec.DecodeSpotRequest22(frames, Context),
            24 => ServiceWireCodec.DecodeActorSend24(frames, Context),
            25 => ServiceWireCodec.DecodeActorRequest25(frames, Context),
            _ => throw new InvalidDataException($"unhandled stateful command {commandId}"),
        };

    private static byte[][] GeneratedCommandRoundTrip(int commandId, byte[][] frames) =>
        commandId switch
        {
            21 => ServiceWireCodec.EncodeSpotSend21(
                ServiceWireCodec.DecodeSpotSend21(frames, Context),
                Context
            ),
            22 => ServiceWireCodec.EncodeSpotRequest22(
                ServiceWireCodec.DecodeSpotRequest22(frames, Context),
                Context
            ),
            24 => ServiceWireCodec.EncodeActorSend24(
                ServiceWireCodec.DecodeActorSend24(frames, Context),
                Context
            ),
            25 => ServiceWireCodec.EncodeActorRequest25(
                ServiceWireCodec.DecodeActorRequest25(frames, Context),
                Context
            ),
            28 => ServiceWireCodec.EncodeActorJoin28(
                ServiceWireCodec.DecodeActorJoin28(frames, Context),
                Context
            ),
            47 => ServiceWireCodec.EncodeUserSpotCreate47(
                ServiceWireCodec.DecodeUserSpotCreate47(frames, Context),
                Context
            ),
            48 => ServiceWireCodec.EncodeUserSpotClose48(
                ServiceWireCodec.DecodeUserSpotClose48(frames, Context),
                Context
            ),
            49 => ServiceWireCodec.EncodeActorCreate49(
                ServiceWireCodec.DecodeActorCreate49(frames, Context),
                Context
            ),
            _ => throw new InvalidDataException($"unhandled command {commandId}"),
        };

    private static byte[] GeneratedFormatRoundTrip(string format, byte[] bytes) =>
        format switch
        {
            "authority-payload-v1" => ServiceWireCodec.EncodeDurableAuthorityPayloadV1(
                ServiceWireCodec.DecodeDurableAuthorityPayloadV1(bytes, Context),
                Context
            ),
            "instance-activation-recovery-v1" =>
                ServiceWireCodec.EncodeDurableInstanceActivationRecoveryV1(
                    ServiceWireCodec.DecodeDurableInstanceActivationRecoveryV1(bytes, Context),
                    Context
                ),
            "relocation-data-chunk-v1" => ServiceWireCodec.EncodeDurableRelocationDataChunkV1(
                ServiceWireCodec.DecodeDurableRelocationDataChunkV1(bytes, Context),
                Context
            ),
            "relocation-manifest-v1" => ServiceWireCodec.EncodeDurableRelocationManifestV1(
                ServiceWireCodec.DecodeDurableRelocationManifestV1(bytes, Context),
                Context
            ),
            "relocation-envelope-v1" => ServiceWireCodec.EncodeLogicalRelocationEnvelopeV1(
                ServiceWireCodec.DecodeLogicalRelocationEnvelopeV1(bytes, Context),
                Context
            ),
            _ => throw new InvalidDataException($"unhandled format {format}"),
        };

    private static byte[][] Frames(JsonElement fixture, JsonElement vector)
    {
        var pointers = vector.GetProperty("pointers");
        var pointer = pointers.TryGetProperty("framesHex", out var framesHex)
            ? framesHex
            : pointers.GetProperty("hex");
        var value = Pointer(fixture, pointer);
        return value.ValueKind == JsonValueKind.Array
            ? value
                .EnumerateArray()
                .Select(item => Convert.FromHexString(item.GetString()!))
                .ToArray()
            : [Convert.FromHexString(value.GetString()!)];
    }

    private static JsonElement Pointer(JsonElement root, JsonElement pointer)
    {
        var current = root;
        foreach (var segment in pointer.GetString()!.Split('/').Skip(1))
        {
            var decoded = segment.Replace("~1", "/").Replace("~0", "~");
            current =
                current.ValueKind == JsonValueKind.Array
                    ? current[int.Parse(decoded)]
                    : current.GetProperty(decoded);
        }
        return current;
    }

    private static string Pascal(string value) => char.ToUpperInvariant(value[0]) + value[1..];

    private static JsonDocument ReadJson(string relativePath)
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(relativePath);
        return JsonDocument.Parse(File.ReadAllText(path));
    }

    private static JsonDocument ReadRegressionJson()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/canonical-wire-regressions-v1.json"
        );
        return JsonDocument.Parse(File.ReadAllText(path));
    }

    private sealed record ConformanceCase(string Label, string Expect, Action Exercise);

    private sealed class ConformanceHarnessException(string message) : Exception(message);
}
