using System.Text.Json;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Runtime.Service;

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
        var target = root.GetProperty("A");
        var bytes = Convert.FromHexString(target.GetProperty("hex").GetString()!);
        var decoded = ServiceWireCodec.DecodeRelocationPrepare40(bytes, Context);
        Assert.Equal(8L, decoded.ApplicationVersion.Value);
        Assert.Equal(
            bytes,
            Assert.Single(ServiceWireCodec.EncodeRelocationPrepare40(decoded, Context))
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
        using var fixture = ReadJson("golden/stateful-message-v1.json");
        var frames = fixture
            .RootElement.GetProperty("valid")[0]
            .GetProperty("framesHex")
            .EnumerateArray()
            .Select(value => Convert.FromHexString(value.GetString()!))
            .ToArray();
        for (var index = 0; index < 100000; index++)
        {
            var generation = index % 2 == 0 ? 5UL : 0x8000000000000000UL;
            System.Buffers.Binary.BinaryPrimitives.WriteUInt64BigEndian(
                frames[0].AsSpan(frames[0].Length - 36),
                generation
            );
            try
            {
                var decoded = ServiceWireCodec.DecodeSpotSend21(frames, Context);
                Assert.Equal(5UL, decoded.TargetSpot.Spot.ObjectGeneration.Value);
                Assert.Equal(5UL, generation);
            }
            catch (InvalidDataException)
            {
                Assert.NotEqual(5UL, generation);
            }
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
    [InlineData(21)]
    [InlineData(22)]
    [InlineData(24)]
    [InlineData(25)]
    public void Stateful_generated_codec_allocates_only_retained_header_storage(int command)
    {
        using var fixture = ReadJson("golden/stateful-message-v1.json");
        var matched = 0;
        foreach (var vector in fixture.RootElement.GetProperty("valid").EnumerateArray())
        {
            if (vector.GetProperty("commandId").GetInt32() != command)
                continue;

            matched++;
            var header = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            switch (command)
            {
                case 21:
                {
                    var value = ServiceWireCodec.DecodeSpotSend21Header(header, Context);
                    var retained =
                        Allocated(() => new byte[value.TargetSpot.TargetNodeRid.Value.Length])
                        + Allocated(() => new string('x', value.SourceSpotId.Value.Length))
                        + Allocated(() =>
                            new string('x', value.TargetSpot.Spot.SpotId.Value.Length)
                        );
                    AssertGeneratedHeaderAllocations(
                        command,
                        header,
                        () => ServiceWireCodec.DecodeSpotSend21Header(header, Context),
                        decoded => ServiceWireCodec.EncodeSpotSend21Header(decoded, Context),
                        retained
                    );
                    break;
                }
                case 22:
                {
                    var value = ServiceWireCodec.DecodeSpotRequest22Header(header, Context);
                    var retained =
                        Allocated(() => new byte[value.TargetSpot.TargetNodeRid.Value.Length])
                        + Allocated(() => new string('x', value.SourceSpotId.Value.Length))
                        + Allocated(() =>
                            new string('x', value.TargetSpot.Spot.SpotId.Value.Length)
                        );
                    AssertGeneratedHeaderAllocations(
                        command,
                        header,
                        () => ServiceWireCodec.DecodeSpotRequest22Header(header, Context),
                        decoded => ServiceWireCodec.EncodeSpotRequest22Header(decoded, Context),
                        retained
                    );
                    break;
                }
                case 24:
                {
                    var value = ServiceWireCodec.DecodeActorSend24Header(header, Context);
                    var retained = ActorHeaderRetainedBytes(
                        value.TargetActor.TargetNodeRid.Value.Length,
                        value.SourceActor.ActorId.Value,
                        value.TargetActor.Actor.ActorId.Value,
                        value.BoundSessionTail?.SourceSessionRid.Value.Length
                    );
                    AssertGeneratedHeaderAllocations(
                        command,
                        header,
                        () => ServiceWireCodec.DecodeActorSend24Header(header, Context),
                        decoded => ServiceWireCodec.EncodeActorSend24Header(decoded, Context),
                        retained
                    );
                    break;
                }
                case 25:
                {
                    var value = ServiceWireCodec.DecodeActorRequest25Header(header, Context);
                    var retained = ActorHeaderRetainedBytes(
                        value.TargetActor.TargetNodeRid.Value.Length,
                        value.SourceActor.ActorId.Value,
                        value.TargetActor.Actor.ActorId.Value,
                        value.BoundSessionTail?.SourceSessionRid.Value.Length
                    );
                    AssertGeneratedHeaderAllocations(
                        command,
                        header,
                        () => ServiceWireCodec.DecodeActorRequest25Header(header, Context),
                        decoded => ServiceWireCodec.EncodeActorRequest25Header(decoded, Context),
                        retained
                    );
                    break;
                }
                default:
                    throw new ArgumentOutOfRangeException(nameof(command));
            }
        }

        Assert.True(matched > 0, $"no golden vectors for command={command}");
    }

    private static long ActorHeaderRetainedBytes(
        int targetNodeRidLength,
        string? sourceActorId,
        string targetActorId,
        int? sourceSessionRidLength
    )
    {
        var sourceActorBytes = sourceActorId is { } sourceId
            ? Allocated(() => new string('x', sourceId.Length))
            : 0;
        var sourceSessionRidBytes = sourceSessionRidLength is { } ridLength
            ? Allocated(() => new byte[ridLength])
            : 0;
        return Allocated(() => new byte[targetNodeRidLength])
            + sourceActorBytes
            + Allocated(() => new string('x', targetActorId.Length))
            + sourceSessionRidBytes;
    }

    private void AssertGeneratedHeaderAllocations<T>(
        int command,
        byte[] header,
        Func<T> decode,
        Func<T, byte[]> encode,
        long decodeOutputBytes
    )
    {
        var value = decode();
        Assert.Equal(header, encode(value));

        var encodeOutputBytes = Allocated(() => new byte[header.Length]);
        var encodeBytes = Allocated(() => encode(value));
        var decodeBytes = Allocated(decode);
        output.WriteLine(
            $"command={command}, encode={encodeBytes / 1000} B/call "
                + $"(output={encodeOutputBytes / 1000} B), "
                + $"decode={decodeBytes / 1000} B/call "
                + $"(retained={decodeOutputBytes / 1000} B)"
        );

        Assert.True(
            encodeBytes <= encodeOutputBytes,
            $"command={command}, encode={encodeBytes}, output={encodeOutputBytes}"
        );
        Assert.True(
            decodeBytes <= decodeOutputBytes,
            $"command={command}, decode={decodeBytes}, retained={decodeOutputBytes}"
        );
    }

    [Fact]
    public void Metadata_encoder_allocates_output_and_one_uniqueness_set()
    {
        using var fixture = ReadJson("golden/stateful-message-v1.json");
        var bytes = Convert.FromHexString(
            fixture.RootElement.GetProperty("valid")[1].GetProperty("framesHex")[1].GetString()!
        );
        var value = ServiceWireCodec.DecodeMetadataFrame(bytes, Context);
        var expected =
            Allocated(() => new byte[bytes.Length])
            + Allocated(() => new HashSet<string>(value.Entries.Count, StringComparer.Ordinal));
        var actual = Allocated(() => ServiceWireCodec.EncodeMetadataFrame(value, Context));
        Assert.True(actual <= expected, $"metadata encode={actual}, output and set={expected}");
        Assert.Equal(bytes, ServiceWireCodec.EncodeMetadataFrame(value, Context));
        Assert.Throws<InvalidDataException>(() =>
            ServiceWireCodec.EncodeMetadataFrame(new([value.Entries[0], value.Entries[0]]), Context)
        );
    }

    [Theory]
    [InlineData(21)]
    [InlineData(22)]
    [InlineData(24)]
    [InlineData(25)]
    public void Stateful_runtime_header_allocates_only_retained_storage(int command)
    {
        using var fixture = ReadJson("golden/stateful-message-v1.json");
        foreach (var vector in fixture.RootElement.GetProperty("valid").EnumerateArray())
        {
            if (vector.GetProperty("commandId").GetInt32() != command)
                continue;
            var header = Convert.FromHexString(vector.GetProperty("framesHex")[0].GetString()!);
            Assert.True(
                ZLinkServiceWireCodec.TryDecodeStateful(header, "mesh", out var record, out _)
            );
            byte[] Encode() =>
                command < 24
                    ? ZLinkServiceWireCodec.EncodeSpot(
                        record.Command,
                        record.Correlation,
                        record.OperationId,
                        record.SourceSpotId,
                        record.TargetSpotId,
                        record.TargetSpotGeneration,
                        record.TargetNodeRid,
                        record.TargetNodeGeneration,
                        record.AuthorityOwnerGeneration,
                        record.OwnerLeaseGeneration,
                        record.HasMetadata,
                        record.MessageFollowHopCount
                    )
                    : ZLinkServiceWireCodec.EncodeActor(
                        record.Command,
                        record.Correlation,
                        record.OperationId,
                        record.TargetActor,
                        record.TargetNodeRid,
                        record.TargetNodeGeneration,
                        record.AuthorityOwnerGeneration,
                        record.OwnerLeaseGeneration,
                        record.HasMetadata,
                        record.MessageFollowHopCount,
                        record.SourceActor
                    );
            Assert.Equal(header, Encode());
            var encodeOutput = Allocated(() => new byte[header.Length]);
            var encode = Allocated(Encode);
            var source =
                command < 24 ? record.SourceSpotId : record.SourceActor?.ActorId ?? string.Empty;
            var target = command < 24 ? record.TargetSpotId : record.TargetActor.ActorId;
            var decodeOutput =
                Allocated(() => new byte[record.TargetNodeRid.Size])
                + Allocated(() => new string('x', source.Length))
                + Allocated(() => new string('x', target.Length));
            var decode = Allocated(() =>
            {
                ZLinkServiceWireCodec.TryDecodeStateful(header, "mesh", out var value, out _);
                return value;
            });
            Assert.True(
                encode <= encodeOutput,
                $"command={command}, encode={encode}, output={encodeOutput}"
            );
            Assert.True(
                decode <= decodeOutput,
                $"command={command}, decode={decode}, output={decodeOutput}"
            );
        }
    }

    [Fact]
    public void Stateful_header_preserves_maximum_utf8_fields()
    {
        var source = new string('é', 127);
        var target = new string('가', 85);
        var rid = RoutingId.From(new byte[byte.MaxValue]);
        var header = ZLinkServiceWireCodec.EncodeSpot(
            ServiceWireConstants.Command.SpotSend,
            0,
            new(2, 3),
            source,
            target,
            5,
            rid,
            6,
            7,
            8,
            false
        );
        Assert.True(ZLinkServiceWireCodec.TryDecodeStateful(header, "mesh", out var value, out _));
        Assert.Equal(source, value.SourceSpotId);
        Assert.Equal(target, value.TargetSpotId);
        Assert.Equal(rid, value.TargetNodeRid);
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            ZLinkServiceWireCodec.EncodeSpot(
                ServiceWireConstants.Command.SpotSend,
                0,
                new(2, 3),
                source + "é",
                target,
                5,
                rid,
                6,
                7,
                8,
                false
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
        using var fixture = ReadJson("golden/bound-session-close-v1.json");
        var bytes = Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical").GetProperty("hex").GetString()!
        );
        var decoded = ServiceWireCodec.DecodeBoundSessionClose54([bytes], Context);
        Assert.Equal("player", decoded.Actor.ActorId.Value);
        Assert.Equal(bytes, ServiceWireCodec.EncodeBoundSessionClose54(decoded, Context)[0]);
        foreach (var malformed in fixture.RootElement.GetProperty("malformed").EnumerateArray())
            Assert.NotNull(
                Record.Exception(() =>
                    ServiceWireCodec.DecodeBoundSessionClose54(
                        [Convert.FromHexString(malformed.GetProperty("hex").GetString()!)],
                        Context
                    )
                )
            );
        Assert.NotNull(
            Record.Exception(() => ServiceWireCodec.DecodeBoundSessionClose54([bytes, []], Context))
        );
    }

    [Fact]
    public void Generated_codec_conforms_to_every_indexed_vector()
    {
        using var index = ReadJson("generated/fixtures/index.json");
        Assert.Equal(4, index.RootElement.GetProperty("version").GetInt32());
        var fixtures = index.RootElement.GetProperty("fixtures");
        Assert.Equal(10, fixtures.GetArrayLength());
        using var actorJoin = ReadJson("golden/actor-join-request-v1.json");
        var applicationPayload = Convert.FromHexString(
            actorJoin.RootElement.GetProperty("valid")[1].GetProperty("framesHex")[1].GetString()!
        );

        var fixturesExercised = 0;
        var cases = new List<ConformanceCase>();
        foreach (var indexed in fixtures.EnumerateArray())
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
                        () =>
                            AssertCanonical(
                                kind,
                                surface,
                                fixtureRoot,
                                vector,
                                label,
                                applicationPayload
                            )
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
                    new(
                        label,
                        "reject",
                        () => DecodeMalformed(surface, fixtureRoot, vector, applicationPayload)
                    )
                );
            }
            fixturesExercised++;
        }

        foreach (
            var operationCase in index.RootElement.GetProperty("operationCases").EnumerateArray()
        )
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

        Assert.Equal(133, cases.Count);
        var operationCases = index
            .RootElement.GetProperty("operationCases")
            .EnumerateArray()
            .ToArray();
        Assert.Equal(
            35,
            operationCases.Count(item => item.GetProperty("expect").GetString() == "accept")
        );
        Assert.Equal(
            65,
            operationCases.Count(item => item.GetProperty("expect").GetString() == "reject")
        );
        Assert.Equal(
            25,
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
        Assert.Equal(fixtures.GetArrayLength(), fixturesExercised);
        output.WriteLine(
            $"Service-wire conformance exercised {fixturesExercised} indexed fixtures (command 36 head and payload)"
        );
    }

    private static void AssertCanonical(
        string kind,
        JsonElement surface,
        JsonElement fixture,
        JsonElement vector,
        string label,
        byte[] applicationPayload
    )
    {
        if (kind == "command")
        {
            var commandId = surface.GetProperty("commandId").GetInt32();
            var frames = Frames(fixture, vector, commandId, applicationPayload);
            Assert.Equal(frames, GeneratedCommandRoundTrip(commandId, frames));
            // The wire module supplies no pilot codec for command 36.
            if (commandId != (int)ServiceWireConstants.Command.BoundSessionSend)
                Assert.Equal(frames, PilotCommandRoundTrip(commandId, frames));
            return;
        }

        var property = kind == "logical" ? "logicalHex" : "encodedHex";
        var bytes = Convert.FromHexString(
            Pointer(fixture, vector.GetProperty("pointers").GetProperty(property)).GetString()!
        );
        Assert.Equal(
            bytes,
            GeneratedFormatRoundTrip(surface.GetProperty("format").GetString()!, bytes)
        );

        var oracle = PilotFormatRoundTrip(surface.GetProperty("format").GetString()!, bytes);
        if (oracle is not null)
            Assert.True(bytes.SequenceEqual(oracle), $"{label}:oracle");
    }

    private static void DecodeMalformed(
        JsonElement surface,
        JsonElement fixture,
        JsonElement vector,
        byte[] applicationPayload
    )
    {
        var commandId = surface.GetProperty("commandId").GetInt32();
        var frames = Frames(fixture, vector, commandId, applicationPayload);
        if (commandId == 36)
        {
            ServiceWireCodec.DecodeBoundSessionSend36(frames, Context);
            return;
        }

        var generatedRejected =
            Record.Exception(() => GeneratedCommandRoundTrip(commandId, frames)) is not null;
        var pilotRejected =
            Record.Exception(() => PilotCommandRoundTrip(commandId, frames)) is not null;
        if (generatedRejected && pilotRejected)
            throw new InvalidDataException("generated and pilot codecs rejected the vector");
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
            "descriptor-extension" => ServiceWireCodec.DecodeDescriptorExtension(bytes, context),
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
            "descriptor-extension" => ServiceWireCodec.EncodeDescriptorExtension(
                (ServiceWireCodec.DescriptorExtension)value,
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
        if (type == "descriptor-extension")
            return Descriptor(input);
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

    private static ServiceWireCodec.DescriptorExtension Descriptor(JsonElement input)
    {
        T? Optional<T>(string name, Func<JsonElement, T> create)
            where T : struct =>
            input.TryGetProperty(name, out var value) && value.ValueKind != JsonValueKind.Null
                ? create(value)
                : null;
        ServiceWireCodec.RuntimeState? runtimeState =
            input.TryGetProperty("runtimeState", out var runtime)
            && runtime.ValueKind != JsonValueKind.Null
                ? Enum.Parse<ServiceWireCodec.RuntimeState>(Pascal(runtime.GetString()!))
                : null;
        ServiceWireCodec.ObjectRole? objectRole =
            input.TryGetProperty("objectRole", out var role) && role.ValueKind != JsonValueKind.Null
                ? Enum.Parse<ServiceWireCodec.ObjectRole>(Pascal(role.GetString()!))
                : null;
        return new(
            runtimeState,
            Optional(
                "applicationVersion",
                value => new ServiceWireCodec.ApplicationVersion(value.GetInt64())
            ),
            null,
            null,
            null,
            Optional(
                "protocolCapabilities",
                value => new ServiceWireCodec.SortedText8Vector(
                    value
                        .EnumerateArray()
                        .Select(item => new ServiceWireCodec.Text8(item.GetString()!))
                        .ToArray()
                )
            ),
            objectRole,
            Optional("placementWeight", value => new ServiceWireCodec.U32(value.GetUInt32())),
            Optional(
                "activeCapacityLimit",
                value => new ServiceWireCodec.ObjectCapacityLimit(value.GetUInt32())
            ),
            Optional(
                "pendingCapacityLimit",
                value => new ServiceWireCodec.ObjectPendingCapacityLimit(value.GetUInt32())
            ),
            Optional("activeCapacityUsed", value => new ServiceWireCodec.U32(value.GetUInt32())),
            Optional("pendingCapacityUsed", value => new ServiceWireCodec.U32(value.GetUInt32()))
        );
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
            36 => ServiceWireCodec.EncodeBoundSessionSend36(
                ServiceWireCodec.DecodeBoundSessionSend36(frames, Context),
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

    private static byte[][] PilotCommandRoundTrip(int commandId, byte[][] frames) =>
        commandId switch
        {
            28 => ServiceWirePilotCodec.EncodeActorJoin28(
                ServiceWirePilotCodec.DecodeActorJoin28(frames)
            ),
            47 =>
            [
                ServiceWirePilotCodec.EncodeUserSpotCreate47(
                    ServiceWirePilotCodec.DecodeUserSpotCreate47(frames.Single())
                ),
            ],
            48 =>
            [
                ServiceWirePilotCodec.EncodeUserSpotClose48(
                    ServiceWirePilotCodec.DecodeUserSpotClose48(frames.Single())
                ),
            ],
            49 =>
            [
                ServiceWirePilotCodec.EncodeActorCreate49(
                    ServiceWirePilotCodec.DecodeActorCreate49(frames.Single())
                ),
            ],
            _ => throw new InvalidDataException($"unhandled command oracle {commandId}"),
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

    private static byte[]? PilotFormatRoundTrip(string format, byte[] bytes) =>
        format switch
        {
            "relocation-data-chunk-v1" => ServiceWirePilotCodec.EncodeRelocationDataChunkV1(
                ServiceWirePilotCodec.DecodeRelocationDataChunkV1(bytes)
            ),
            "relocation-manifest-v1" => ServiceWirePilotCodec.EncodeRelocationManifestV1(
                ServiceWirePilotCodec.DecodeRelocationManifestV1(bytes)
            ),
            "relocation-envelope-v1" => ServiceWirePilotCodec.EncodeRelocationEnvelopeV1(
                ServiceWirePilotCodec.DecodeRelocationEnvelopeV1(bytes)
            ),
            _ => null,
        };

    private static byte[][] Frames(
        JsonElement fixture,
        JsonElement vector,
        int commandId,
        byte[] applicationPayload
    )
    {
        var pointers = vector.GetProperty("pointers");
        var pointer = pointers.TryGetProperty("framesHex", out var framesHex)
            ? framesHex
            : pointers.GetProperty("hex");
        var value = Pointer(fixture, pointer);
        byte[][] frames =
            value.ValueKind == JsonValueKind.Array
                ? value
                    .EnumerateArray()
                    .Select(item => Convert.FromHexString(item.GetString()!))
                    .ToArray()
                : [Convert.FromHexString(value.GetString()!)];
        // The command 36 golden supplies only the head.
        return commandId == 36 ? [.. frames, applicationPayload] : frames;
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
