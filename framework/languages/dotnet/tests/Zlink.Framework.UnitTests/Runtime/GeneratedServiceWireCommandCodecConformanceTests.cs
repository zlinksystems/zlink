using System.Text.Json;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.LocationProvider;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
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
        var target = protobufFixture
            .RootElement.GetProperty("canonical")
            .EnumerateArray()
            .Single(item =>
                item.GetProperty("name").GetString() == "A.relocationPrepareApplicationVersion8"
            );
        var bytes = Convert.FromHexString(target.GetProperty("framesHex")[0].GetString()!);
        Assert.True(
            ServiceWireIngressTestDecoders.TryDecodeRelocationPrepare(bytes, out var decoded, out _)
        );
        Assert.Equal(8UL, decoded.ApplicationVersion);
        Assert.Equal(bytes, ZLinkServiceWireCodec.EncodeRelocationPrepare(decoded));

        // The B vectors contain the historical authority slot bytes for the ZLAU layout.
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
        var vector = fixture
            .RootElement.GetProperty("canonical")
            .EnumerateArray()
            .Single(row => row.GetProperty("name").GetString() == "spotSend-plain");
        var frames = vector
            .GetProperty("framesHex")
            .EnumerateArray()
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
                Assert.True(
                    ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        validHead,
                        out var wire,
                        out _,
                        frames[1].Length
                    )
                );
                Assert.Equal(5UL, wire.SpotSend.TargetSpot.SpotObjectGeneration);
            }
            else
                Assert.False(
                    ZLinkServiceWireCodec.TryDecodeServiceRecord(
                        invalidHead,
                        out _,
                        out _,
                        frames[1].Length
                    )
                );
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
        Assert.All(
            vectors,
            vector =>
            {
                var (header, payloadLength, name) = vector;
                var (encode, decode, encodeOutput) =
                    StatefulWireSchemaConformanceTests.MeasureCanonicalHeader(
                        header,
                        payloadLength,
                        1000,
                        1000
                    );
                var decodeLimit = StatefulWireSchemaConformanceTests.CanonicalDecodeBudget(name);
                output.WriteLine(
                    $"{name}: encode {encode / 1000}/{encodeOutput / 1000} B, decode {decode / 1000}/{decodeLimit} B"
                );
                Assert.True(
                    encode <= encodeOutput,
                    $"{name}: encode={encode}, output={encodeOutput}"
                );
                Assert.True(
                    decode <= (long)decodeLimit * 1000,
                    $"{name}: decode={decode}, budget={decodeLimit * 1000}"
                );
            }
        );
    }

    [Fact]
    public void Metadata_encoder_allocates_output_and_one_uniqueness_set()
    {
        var (header, payloadLength, _) = StatefulWireSchemaConformanceTests
            .ReadCanonical()
            .Single(vector => vector.Name == "actorSend-source-metadata");
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(header, out var wire, out _, payloadLength)
        );
        var metadata = wire.ActorSend.Metadata;
        var expected =
            Allocated(() => new byte[header.Length])
            + Allocated(() => new HashSet<string>(metadata.Items.Count, StringComparer.Ordinal));
        var actual = Allocated(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength)
        );
        Assert.True(actual <= expected, $"metadata encode={actual}, output and set={expected}");
        Assert.Equal(header, ZLinkServiceWireCodec.EncodeApplicationRecord(wire, payloadLength));

        var duplicate = wire.Clone();
        duplicate.ActorSend.Metadata.Items.Add(metadata.Items[0].Clone());
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeApplicationRecord(duplicate, payloadLength)
        );
    }

    [Theory]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.SpotRequest)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorSend)]
    [InlineData((int)Pb.ServiceRecord.CommandOneofCase.ActorRequest)]
    public void Stateful_mesh_header_stays_within_allocation_budget(int command)
    {
        Assert.All(
            StatefulWireSchemaConformanceTests.ReadCanonical(command),
            vector =>
            {
                var (header, payloadLength, name) = vector;
                var (encode, decode, encodeOutput) =
                    StatefulWireSchemaConformanceTests.MeasureCanonicalHeader(
                        header,
                        payloadLength,
                        1000,
                        1000
                    );
                var decodeLimit = StatefulWireSchemaConformanceTests.CanonicalDecodeBudget(name);
                output.WriteLine(
                    $"{name}: encode {encode / 1000}/{encodeOutput / 1000} B, decode {decode / 1000}/{decodeLimit} B"
                );
                Assert.True(
                    encode <= encodeOutput,
                    $"{name}: encode={encode}, output={encodeOutput}"
                );
                Assert.True(
                    decode <= (long)decodeLimit * 1000,
                    $"{name}: decode={decode}, budget={decodeLimit * 1000}"
                );
            }
        );
    }

    [Fact]
    public void Stateful_header_preserves_maximum_utf8_fields()
    {
        var source = new string('é', 127);
        var target = new string('가', 85);
        var rid = RoutingId.From(new byte[byte.MaxValue]);
        var header = ZLinkServiceWireCodec.EncodeSpotRecord(
            false,
            0,
            new(2, 3),
            source,
            target,
            5,
            rid,
            6,
            7,
            8,
            0,
            2
        );
        Assert.True(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                header,
                out var wire,
                out _,
                payloadBytes: 2
            )
        );
        var value = ZLinkServiceWireCodec.ProjectStateful(wire, "mesh");
        Assert.Equal(source, value.SourceSpotId);
        Assert.Equal(target, value.TargetSpotId);
        Assert.Equal(rid, value.TargetNodeRid);
        Assert.Throws<ArgumentException>(() =>
            ZLinkServiceWireCodec.EncodeSpotRecord(
                false,
                0,
                new(2, 3),
                source + "é",
                target,
                5,
                rid,
                6,
                7,
                8,
                0,
                2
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
        using var fixture = ReadJson("golden/stateful-message-v2.json");
        var canonical = fixture.RootElement.GetProperty("canonical");
        var reject = fixture.RootElement.GetProperty("reject");
        Assert.Equal(7, canonical.GetArrayLength());
        Assert.Equal(2, reject.GetArrayLength());
        foreach (var vector in canonical.EnumerateArray())
            AssertCanonicalCommand(
                ReadProtobufFrames(vector),
                vector.GetProperty("name").GetString()!
            );
        foreach (var vector in reject.EnumerateArray())
            AssertRejectedCommand(ReadProtobufFrames(vector));
    }

    [Fact]
    public void Stateful_messages_require_a_descriptor_and_allow_an_empty_payload()
    {
        using var fixture = ReadJson("golden/stateful-message-v2.json");
        foreach (var name in new[] { "spotRequest-plain", "actorRequest-plain" })
        {
            var vector = fixture
                .RootElement.GetProperty("canonical")
                .EnumerateArray()
                .Single(item => item.GetProperty("name").GetString() == name);
            var frames = ReadProtobufFrames(vector);
            AssertRejectedCommand([frames[0][..^1], frames[1]]);
            Assert.True(TryDecodeProtobufCommand([frames[0]], out var wire));
            if (wire.SpotRequest is { } spot)
                spot.PayloadDescriptor = null;
            else
                wire.ActorRequest.PayloadDescriptor = null;
            AssertRejectedCommand([wire.ToByteArray(), frames[1]]);
        }
    }

    [Fact]
    public void Bound_session_close_uses_the_shared_cross_language_bytes()
    {
        using var fixture = ReadJson("golden/bound-session-close-v2.json");
        var bytes = Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical")[0].GetProperty("framesHex")[0].GetString()!
        );
        Assert.True(ZLinkServiceWireCodec.TryDecodeServiceRecord(bytes, out var wire, out _));
        var decoded = wire.BoundSessionClose;
        Assert.NotNull(decoded);
        Assert.Equal("player", decoded.ActorId);
        Assert.Equal(bytes, ZLinkServiceWireCodec.EncodeBoundSessionClose(decoded));
        foreach (var malformed in fixture.RootElement.GetProperty("reject").EnumerateArray())
            Assert.False(
                ZLinkServiceWireCodec.TryDecodeServiceRecord(
                    Convert.FromHexString(malformed.GetProperty("framesHex")[0].GetString()!),
                    out _,
                    out _
                )
            );

        // The legacy flags byte has no protobuf field. Reject the old header at ingress.
        using var legacy = ReadJson("golden/bound-session-close-v1.json");
        var unknownFlag = legacy
            .RootElement.GetProperty("malformed")
            .EnumerateArray()
            .Single(row => row.GetProperty("name").GetString() == "unknown-flag");
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(
                Convert.FromHexString(unknownFlag.GetProperty("hex").GetString()!),
                out _,
                out _
            )
        );
        Assert.False(
            ZLinkServiceWireCodec.TryDecodeServiceRecord(bytes, out _, out _, payloadBytes: 1)
        );
    }

    [Fact]
    public void Generated_codec_conforms_to_indexed_v2_and_persisted_authority_vectors()
    {
        using var index = ReadJson("generated/fixtures/index.json");
        Assert.Equal(4, index.RootElement.GetProperty("version").GetInt32());
        Assert.Equal(10, index.RootElement.GetProperty("fixtures").GetArrayLength());

        var cases = new List<Action>();
        foreach (var indexed in index.RootElement.GetProperty("fixtures").EnumerateArray())
        {
            var surface = indexed.GetProperty("surface").Clone();
            if (indexed.GetProperty("kind").GetString() == "command")
            {
                AddProtobufCommandCases(cases, surface.GetProperty("format").GetString()!);
                continue;
            }

            var format = surface.GetProperty("format").GetString()!;
            foreach (var canonical in indexed.GetProperty("canonical").EnumerateArray())
            {
                if (format == "authority-payload-v1")
                {
                    // The Location Store still persists this ZLAU envelope (§3.4).
                    using var fixture = ReadJson(indexed.GetProperty("goldenFixture").GetString()!);
                    var bytes = Convert.FromHexString(
                        Pointer(
                                fixture.RootElement,
                                canonical.GetProperty("pointers").GetProperty("encodedHex")
                            )
                            .GetString()!
                    );
                    cases.Add(() =>
                        Assert.Equal(
                            bytes,
                            ServiceWireCodec.EncodeDurableAuthorityPayloadV1(
                                ServiceWireCodec.DecodeDurableAuthorityPayloadV1(bytes, Context),
                                Context
                            )
                        )
                    );
                    continue;
                }

                var protobufFormat = format[..^2] + "v2";
                if (format == "relocation-envelope-v1")
                    cases.Add(AssertProtobufRelocationStreamRoundTrip);
                else
                    cases.Add(() =>
                        ServiceWireV1ProtoTests.AssertDurableGoldenEnvelope(protobufFormat)
                    );
            }
            Assert.Empty(indexed.GetProperty("malformed").EnumerateArray());
        }

        var operationCases = index
            .RootElement.GetProperty("operationCases")
            .EnumerateArray()
            .Where(item =>
                item.GetProperty("surface").GetProperty("type").GetString()
                != "descriptor-extension"
            )
            .ToArray();
        using var protobufBoundaries = ReadJson("golden/protobuf-operation-boundaries-v2.json");
        var protobufOperations = protobufBoundaries
            .RootElement.GetProperty("canonical")
            .EnumerateArray()
            .Select(vector => (Vector: vector, Reject: false))
            .Concat(
                protobufBoundaries
                    .RootElement.GetProperty("reject")
                    .EnumerateArray()
                    .Select(vector => (Vector: vector, Reject: true))
            )
            .ToDictionary(
                item => item.Vector.GetProperty("name").GetString()!,
                StringComparer.Ordinal
            );
        foreach (var operationCase in operationCases)
        {
            var name = operationCase.GetProperty("name").GetString()!;
            if (protobufOperations.TryGetValue(name, out var protobuf))
            {
                Assert.Equal(
                    operationCase.GetProperty("expect").GetString() == "reject",
                    protobuf.Reject
                );
                // Canonical cases check both parse/validation and the emitted bytes.
                // Both directions use the same generated validator for semantic rejection.
                Assert.Equal(
                    $"operationCases.{name}",
                    protobuf.Vector.GetProperty("legacy").GetString()
                );
                cases.Add(() =>
                {
                    ServiceWireV1ProtoTests.AssertProtobufGoldenVector(
                        protobuf.Vector,
                        protobuf.Reject
                    );
                    if (name is "boundary-payload-accept" or "boundary-negotiated-bound-accept")
                        AssertCanonicalCommand(
                            ReadProtobufFrames(protobuf.Vector),
                            name,
                            name == "boundary-negotiated-bound-accept"
                                ? protobuf
                                    .Vector.GetProperty("validation")
                                    .GetProperty("maxPayloadBytes")
                                    .GetInt64()
                                : null
                        );
                });
                continue;
            }

            if (name is "boundary-constraint-accept" or "boundary-constraint-reject")
                cases.Add(() =>
                    AssertParticipantInventoryWriter(name == "boundary-constraint-reject")
                );

            if (
                operationCase.GetProperty("surface").GetProperty("format").GetString()
                == "authority-payload-v1"
            )
                cases.Add(() => AssertPersistedAuthorityVector(operationCase));
        }

        Assert.Equal(69, cases.Count);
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
            testCase();
    }

    // The canonical length component sorts lexically: "10" precedes "2".
    private const string TenByteActorKey = "zla1:a:10:aaaaaaaaaa";
    private const string TwoByteActorKey = "zla1:a:2:zz";
    private const string OrderedInventoryDigest =
        "24af5c71ca071b6c71a6d461cb8e4453ccfcafa68311e8c13eee9822e27ff982";

    private static void AssertParticipantInventoryWriter(bool reversed)
    {
        var participants = new[]
        {
            new ZLinkAggregateInventory.Participant(
                InventoryEntry(reversed ? TwoByteActorKey : TenByteActorKey, 0),
                ReadOnlyMemory<byte>.Empty,
                "[]"u8.ToArray()
            ),
            new ZLinkAggregateInventory.Participant(
                InventoryEntry(reversed ? TenByteActorKey : TwoByteActorKey, 1),
                ReadOnlyMemory<byte>.Empty,
                "[]"u8.ToArray()
            ),
        };
        if (reversed)
        {
            var failure = Assert.Throws<ArgumentException>(() =>
                ZLinkAggregateInventory.PlanPrepared(participants)
            );
            Assert.Contains("authority keys must be strictly ordered", failure.Message);
        }
        else
            Assert.Equal(
                OrderedInventoryDigest,
                ZLinkAggregateInventory.PlanPrepared(participants).Digest
            );
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task V2_participant_inventory_preserves_lexical_authority_key_order(bool reversed)
    {
        const string prefix = "";
        var fence = new ZLinkAggregateFence(new Guid("01a94ba7-16a8-463a-a651-1b614fa06236"), 1);
        var store = new ZLinkInMemoryProviderLocationStore();
        var root = ZLinkAggregateInventory.RootKey(prefix, fence);
        var page = ZLinkAggregateInventory.PageKey(prefix, fence, 0, 0);
        var digest = reversed
            ? "9f74a8133c7d22bf454459e245a50ffad3510a1049e75ec9a0a09b637c546fa8"
            : OrderedInventoryDigest;
        var hash = reversed
            ? "862af4047f21bf4313eb9826113649312bd0cbd90ee83673f0b8a7dae247640a"
            : "c7253af6ac09d982828a249e30498b60570b208e900e58c8e84349d4687352d7";
        var rootJson =
            $$"""{"digestSha256":"{{digest}}","topLevel":0,"topPages":[{"entryCount":2,"index":0,"level":0,"sha256":"{{hash}}","startIndex":0}],"totalCount":2}""";
        var first = EntryJson(reversed ? TwoByteActorKey : TenByteActorKey, 0);
        var second = EntryJson(reversed ? TenByteActorKey : TwoByteActorKey, 1);
        var pageJson =
            $$"""{"children":[],"entries":[{{first}},{{second}}],"entryCount":2,"index":0,"level":0,"startIndex":0}""";
        Assert.IsType<ZLinkStoreWriteResult.Applied>(
            await store.WriteAsync(
                new(
                    [],
                    [
                        new ZLinkStoreMutation.Put(
                            root,
                            System.Text.Encoding.UTF8.GetBytes(rootJson),
                            null
                        ),
                        new ZLinkStoreMutation.Put(
                            page,
                            System.Text.Encoding.UTF8.GetBytes(pageJson),
                            null
                        ),
                    ]
                )
            )
        );

        if (reversed)
        {
            var failure = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(async () =>
                await ZLinkAggregateInventory.ReadEntriesAsync(
                    store,
                    prefix,
                    fence,
                    digest,
                    default
                )
            );
            Assert.Contains(page.Value, failure.Message);
            return;
        }

        var entries = await ZLinkAggregateInventory.ReadEntriesAsync(
            store,
            prefix,
            fence,
            digest,
            default
        );
        Assert.Collection(
            entries,
            entry => Assert.Equal((TenByteActorKey, 0), (entry.AuthorityKey, entry.Index)),
            entry => Assert.Equal((TwoByteActorKey, 1), (entry.AuthorityKey, entry.Index))
        );

        static string EntryJson(string key, int index) =>
            $$"""{"authorityKey":"{{key}}","authorityPayloadSha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855","expectedStoreVersion":"v","index":{{index}},"membershipMutationSha256":"4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945","ownerTransition":"preserve"}""";
    }

    private static ZLinkAggregateInventory.Entry InventoryEntry(string key, int index) =>
        new(
            key,
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            "v",
            index,
            "4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945",
            "preserve"
        );

    private static void AssertPersistedAuthorityVector(JsonElement vector)
    {
        var name = vector.GetProperty("name").GetString()!;
        var bytes = Convert.FromHexString(vector.GetProperty("hex").GetString()!);
        if (vector.GetProperty("expect").GetString() == "reject")
        {
            Assert.Throws<InvalidDataException>(() =>
                ServiceWireCodec.DecodeDurableAuthorityPayloadV1(bytes, Context)
            );
            return;
        }

        var decoded = ServiceWireCodec.DecodeDurableAuthorityPayloadV1(bytes, Context);
        if (
            vector
                .GetProperty("directions")
                .EnumerateArray()
                .Any(item => item.GetString() == "encode")
        )
            Assert.True(
                bytes.SequenceEqual(
                    ServiceWireCodec.EncodeDurableAuthorityPayloadV1(decoded, Context)
                ),
                name
            );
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
            ["tlv-unknown-with-missing-required"] = Convert.FromHexString(
                descriptorUnknownWithMissingPending
            ),
        };

        using var index = ReadJson("generated/fixtures/index.json");
        var indexed = index
            .RootElement.GetProperty("operationCases")
            .EnumerateArray()
            .Where(item =>
                item.GetProperty("surface").GetProperty("type").GetString()
                == "descriptor-extension"
            )
            .ToArray();
        Assert.Equal(10, indexed.Length);
        Assert.Equal(3, indexed.Count(item => item.GetProperty("expect").GetString() == "accept"));
        Assert.Equal(7, indexed.Count(item => item.GetProperty("expect").GetString() == "reject"));

        using var golden = ReadJson("golden/protobuf-operation-boundaries-v2.json");
        foreach (
            var item in golden
                .RootElement.GetProperty("reject")
                .EnumerateArray()
                .Where(item =>
                    item.GetProperty("message").GetString() == "DescriptorExtension"
                    && cases.ContainsKey(item.GetProperty("name").GetString()!)
                )
        )
        {
            var name = item.GetProperty("name").GetString()!;
            var expected = Convert.FromHexString(item.GetProperty("framesHex")[0].GetString()!);
            Assert.True(cases[name].AsSpan().EndsWith(expected), name);
        }

        foreach (var item in indexed)
        {
            var name = item.GetProperty("name").GetString()!;
            Assert.True(cases.Remove(name, out var bytes), name);
            using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, bytes!);
            var accepted = ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out var wire);
            Assert.True(accepted == (item.GetProperty("expect").GetString() == "accept"), name);
            if (accepted)
            {
                Assert.True(
                    ZLinkServiceWireCodec.TryProjectRouteAdmission(wire, out var admission)
                );
                Assert.Equal("mesh", admission.MeshName);
                Assert.Equal(1UL, admission.DescriptorRevision);
                Assert.Equal(0L, admission.ApplicationVersion);
                Assert.Equal(0U, admission.PendingCapacityUsed);
            }

            if (
                item.TryGetProperty("directions", out var directions)
                && directions.EnumerateArray().Any(direction => direction.GetString() == "encode")
            )
            {
                var descriptor = wire.Admit.Admission.Case1.RouteMesh;
                var admission = default(ZLinkServiceWireCodec.AdmissionRecord) with
                {
                    Descriptor = descriptor,
                };
                if (accepted)
                    Assert.Equal(
                        bytes,
                        ZLinkServiceWireCodec.EncodeRouteAdmission(
                            Pb.ServiceRecord.CommandOneofCase.Admit,
                            admission
                        )
                    );
                else
                    Assert.Throws<ArgumentException>(() =>
                        ZLinkServiceWireCodec.EncodeRouteAdmission(
                            Pb.ServiceRecord.CommandOneofCase.Admit,
                            admission
                        )
                    );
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
            using var stream = new MemoryStream(
                result,
                head.Length,
                bytes - head.Length,
                writable: true
            );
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
    public void Creation_ingress_and_encoder_match_independent_protobuf_vectors(
        string name,
        int command
    )
    {
        using var golden = ReadJson($"golden/{name}-v2.json");
        foreach (var vector in golden.RootElement.GetProperty("canonical").EnumerateArray())
        {
            var bytes = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            using var message = ZLinkRecordCodec.Encode(ZLinkRecordKind.Service, bytes);
            Assert.True(ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out var wire));
            Assert.Equal(command, (int)wire.CommandCase);
            var encoded = wire.CommandCase switch
            {
                Pb.ServiceRecord.CommandOneofCase.UserSpotCreate =>
                    ZLinkServiceWireCodec.EncodeUserSpotCreate(
                        ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Create
                    ),
                Pb.ServiceRecord.CommandOneofCase.UserSpotClose =>
                    ZLinkServiceWireCodec.EncodeUserSpotClose(
                        ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Close
                    ),
                Pb.ServiceRecord.CommandOneofCase.ActorCreate =>
                    ZLinkServiceWireCodec.EncodeActorCreate(
                        ZLinkServiceWireCodec
                            .ProjectActorCreateOperation(wire.ActorCreate)
                            .Operation
                    ),
                _ => throw new InvalidDataException(
                    $"Unexpected creation command {wire.CommandCase}."
                ),
            };
            Assert.Equal(bytes, encoded);
        }

        foreach (var vector in golden.RootElement.GetProperty("reject").EnumerateArray())
        {
            using var message = Message.From(
                Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!)
            );
            Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([message], out _));
        }

        if (command == (int)Pb.ServiceRecord.CommandOneofCase.UserSpotClose)
        {
            // The pinned close record with the target fence shortened by one byte.
            using var truncatedTarget = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                Convert.FromHexString(
                    "8203420801120b09020000000000000010031a037372632104000000000000002a240a0673706f742d6110051a036473742107000000000000002806320873746f72652d76"
                )
            );
            Assert.False(ZLinkManagedMeshNode.TryDecodeIngressRecord([truncatedTarget], out _));
        }
    }

    [Theory]
    [InlineData("field-absent-with-internal-generation")]
    [InlineData("boundary-negotiated-bound-reject")]
    [InlineData("client-server-negotiated-payload-bound")]
    [InlineData("client-server-negotiated-context-negative")]
    [InlineData("boundary-runtime-predicate-reject")]
    [InlineData("terminal-taxonomy-boundary-failure")]
    public void Protobuf_boundary_vectors_are_rejected_by_production_encoders(string name)
    {
        using var fixture = ReadJson("golden/protobuf-operation-boundaries-v2.json");
        var vector = fixture
            .RootElement.GetProperty("reject")
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == name);
        var frames = ReadProtobufFrames(vector);
        if (name == "terminal-taxonomy-boundary-failure")
        {
            var terminal = Pb.CreationOperationTerminalV2.Parser.ParseFrom(frames[0]);
            var failure = Assert.Throws<ZLinkFrameworkException>(() =>
                ZLinkActorCreationTerminalCodec.Encode(terminal)
            );
            Assert.Equal(ZLinkFrameworkErrorKind.ProtocolError, failure.Kind);
            return;
        }

        var wire = Pb.ServiceRecord.Parser.ParseFrom(frames[0]);
        ArgumentException error;
        if (wire.Reply is { } reply)
        {
            var operation = vector
                .GetProperty("validation")
                .GetProperty("contexts")
                .GetProperty("originalOperationKind")
                .GetString();
            Assert.Equal("MESH_OPERATION_KIND_NODE_REQUEST", operation);
            error = Assert.Throws<ArgumentException>(() =>
                ZLinkServiceWireCodec.EncodeInstanceSpotReply(
                    reply.Correlation,
                    ZLinkServiceWireCodec.FromWireRequestResult(reply.TerminalResult),
                    (uint)reply.FailureCode,
                    null,
                    Pb.MeshOperationKind.NodeRequest,
                    reply.Tail
                )
            );
        }
        else
        {
            var maximum = vector.TryGetProperty("validation", out var validation)
                ? validation.GetProperty("maxPayloadBytes").GetInt64()
                : (long?)null;
            error = Assert.Throws<ArgumentException>(() =>
                ZLinkServiceWireCodec.EncodeApplicationFrames(wire, frames[1], maximum)
            );
        }

        Assert.Contains($"({vector.GetProperty("rule").GetString()})", error.Message);
    }

    [Theory]
    [InlineData("truncated-descriptor")]
    [InlineData("extra-frame")]
    public void Actor_join_rejects_malformed_payload_envelope_and_extra_frame(string fault)
    {
        using var fixture = ReadJson("golden/actor-join-request-v2.json");
        var valid = fixture
            .RootElement.GetProperty("canonical")
            .EnumerateArray()
            .Single(item => item.GetProperty("name").GetString() == "json-payload");
        var frames = ReadProtobufFrames(valid);
        Assert.True(TryDecodeProtobufCommand(frames, out _));
        var malformed =
            fault == "truncated-descriptor"
                ? new[] { frames[0][..^1], frames[1] }
                : new[] { frames[0], frames[1], new byte[] { 0 } };
        AssertRejectedCommand(malformed);
    }

    private static void AddProtobufCommandCases(List<Action> cases, string legacyFormat)
    {
        var format = legacyFormat.Replace("-v1", "-v2", StringComparison.Ordinal);
        using var fixture = ReadJson($"golden/{format}.json");
        var canonical = fixture.RootElement.GetProperty("canonical");
        foreach (var vector in canonical.EnumerateArray())
        {
            var frames = ReadProtobufFrames(vector);
            var label = $"{format}:{vector.GetProperty("name").GetString()}";
            cases.Add(() => AssertCanonicalCommand(frames, label));
        }

        foreach (var vector in fixture.RootElement.GetProperty("reject").EnumerateArray())
        {
            var name = vector.GetProperty("name").GetString()!;
            var frames = ReadProtobufFrames(vector);
            if (format == "bound-session-send-v2" && name == "zeroExpectedBindingGeneration")
            {
                var reliable = ReadProtobufFrames(canonical[0]);
                cases.Add(() =>
                {
                    Assert.True(TryDecodeProtobufCommand(reliable, out _));
                    Assert.False(TryDecodeProtobufCommand([frames[0], reliable[1]], out _), name);
                });
            }
            else if (name == "descriptorWithoutPayloadFrame")
                cases.Add(() =>
                {
                    Assert.True(TryDecodeProtobufCommand(frames, out var wire), name);
                    Assert.NotNull(wire.ActorJoin.PayloadDescriptor);
                });
            else
                AddReject(name, frames);
        }

        // Protobuf replaced the legacy flags and target-length prefix. Exercise
        // malformed v2 framing for the command cases whose legacy fields were removed.
        if (format == "bound-session-send-v2")
        {
            var reliable = ReadProtobufFrames(canonical[0]);
            var unreliable = ReadProtobufFrames(canonical[1]);
            AddReject("reliable-missing-descriptor", [RemovePayloadDescriptor(reliable[0])]);
            AddReject("unreliable-missing-descriptor", [RemovePayloadDescriptor(unreliable[0])]);
            AddReject("unreliable-extra-frame", [.. unreliable, [0]]);
            AddReject("unreliable-truncated-head", [unreliable[0][..^1], unreliable[1]]);
        }
        if (format == "user-spot-close-v2")
        {
            var close = ReadProtobufFrames(canonical[0]);
            AddReject("truncated-target-record", [close[0][..^1]]);
        }

        void AddReject(string label, byte[][] frames) =>
            cases.Add(() =>
                Assert.False(TryDecodeProtobufCommand(frames, out _), $"{format}:{label}")
            );
    }

    private static byte[] RemovePayloadDescriptor(byte[] head)
    {
        var wire = Pb.ServiceRecord.Parser.ParseFrom(head);
        wire.BoundSessionSend.PayloadDescriptor = null;
        return wire.ToByteArray();
    }

    private static byte[][] ReadProtobufFrames(JsonElement vector) =>
        vector
            .GetProperty("framesHex")
            .EnumerateArray()
            .Select(frame => Convert.FromHexString(frame.GetString()!))
            .ToArray();

    private static bool TryDecodeProtobufCommand(byte[][] frames, out Pb.ServiceRecord wire)
    {
        if (frames.Length is 1 or 2)
        {
            using var record = ZLinkRecordCodec.Encode(
                ZLinkRecordKind.Service,
                frames[0],
                frames.Length == 2 ? frames[1] : default
            );
            return ZLinkManagedMeshNode.TryDecodeIngressRecord([record], out wire);
        }

        var parts = frames.Select(frame => Message.From(frame)).ToArray();
        try
        {
            return ZLinkManagedMeshNode.TryDecodeIngressRecord(parts, out wire);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static void AssertRejectedCommand(byte[][] frames) =>
        Assert.False(TryDecodeProtobufCommand(frames, out _));

    private static void AssertCanonicalCommand(
        byte[][] frames,
        string label,
        long? maxPayloadBytes = null
    )
    {
        Assert.True(TryDecodeProtobufCommand(frames, out var wire), label);
        byte[][] encoded = wire.CommandCase switch
        {
            Pb.ServiceRecord.CommandOneofCase.ActorJoin => RoundTripActorJoin(frames),
            Pb.ServiceRecord.CommandOneofCase.UserSpotCreate =>
            [
                ZLinkServiceWireCodec.EncodeUserSpotCreate(
                    ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Create
                ),
            ],
            Pb.ServiceRecord.CommandOneofCase.UserSpotClose =>
            [
                ZLinkServiceWireCodec.EncodeUserSpotClose(
                    ZLinkServiceWireCodec.ProjectUserSpotOperation(wire).Close
                ),
            ],
            Pb.ServiceRecord.CommandOneofCase.ActorCreate =>
            [
                ZLinkServiceWireCodec.EncodeActorCreate(
                    ZLinkServiceWireCodec.ProjectActorCreateOperation(wire.ActorCreate).Operation
                ),
            ],
            _ => RoundTripRawApplication(
                wire,
                frames.Length == 2 ? frames[1] : [],
                maxPayloadBytes
            ),
        };
        Assert.Equal(frames[0], encoded[0]);
        Assert.Equal(frames.Length == 2 ? frames[1] : [], encoded.Length == 2 ? encoded[1] : []);
    }

    private static byte[][] RoundTripRawApplication(
        Pb.ServiceRecord wire,
        byte[] rawPayload,
        long? maxPayloadBytes
    )
    {
        using var receivedPayload = Message.From(rawPayload);
        return ZLinkServiceWireCodec
            .EncodeApplicationFrames(wire, receivedPayload.AsReadOnlyMemory(), maxPayloadBytes)
            .Select(frame => frame.ToArray())
            .ToArray();
    }

    private static byte[][] RoundTripActorJoin(byte[][] frames)
    {
        using var record = ZLinkRecordCodec.Encode(
            ZLinkRecordKind.Service,
            frames[0],
            frames.Length == 2 ? frames[1] : default
        );
        IReadOnlyList<Message> received = [record];
        try
        {
            var join = ZLinkMeshRecordAdapters.TryDecodeCanonicalActorJoin(received, "mesh");
            Assert.NotNull(join);
            var sent = ZLinkMeshRecordAdapters.EncodeCanonicalActorJoinFrames(
                join.Request.Request,
                join.Payload
            );
            try
            {
                return sent.Select(frame => frame.AsReadOnlySpan().ToArray()).ToArray();
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(sent);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(received);
        }
    }

    private static void AssertProtobufRelocationStreamRoundTrip()
    {
        using var fixture = ReadJson("golden/relocation-envelope-v2.json");
        var vector = Assert.Single(fixture.RootElement.GetProperty("canonical").EnumerateArray());
        var stream = Convert.FromHexString(vector.GetProperty("streamHex").GetString()!);
        using var encoded = new MemoryStream();
        var count = 0;
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            vector.GetProperty("streamLength").GetUInt64(),
            vector.GetProperty("streamCrc32c").GetUInt64(),
            onRecord: (header, payload, _) =>
            {
                ZLinkRelocationEnvelopeCodec.WriteStreamRecord(encoded, header, payload.ToArray());
                count++;
            }
        );
        Assert.Null(validator.Push(stream));
        Assert.Null(validator.Finish());
        Assert.Equal(vector.GetProperty("records").GetInt32(), count);
        Assert.Equal(stream, encoded.ToArray());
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
}
