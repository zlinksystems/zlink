using System.Buffers;
using System.Text.Json;
using Google.Protobuf;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class GeneratedRelocationCodecConformanceTests
{
    internal static readonly (ulong Length, uint Checksum) LogicalGoldenManifest = (
        322,
        0x3A09A84E
    );

    internal static ZLinkRelocationEnvelope DecodeWriterOutput(ZLinkRelocationEnvelope envelope)
    {
        var transfer = ZLinkRelocationTransferPayload.Create(envelope, 1024);
        return ZLinkRelocationEnvelopeCodec.DecodeOwned(
            transfer.Encoded,
            expectedStream: (checked((ulong)transfer.TotalLength), transfer.ChecksumCrc32c)
        );
    }

    [Fact]
    public void RelocationEnvelope_RuntimeAndGeneratedCodecsMatchGoldenBytes()
    {
        var golden = ReadLogicalGolden();
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            (ulong)golden.Length,
            ReferenceCrc32C(golden)
        );
        Assert.Null(validator.Push(golden));
        Assert.Null(validator.Finish());

        var runtime = ZLinkRelocationEnvelopeCodec.DecodeOwned(
            golden,
            expectedStream: LogicalGoldenManifest
        );
        Assert.Equal(golden, ZLinkRelocationEnvelopeCodec.Encode(runtime));
    }

    [Fact]
    public void RelocationEnvelope_RejectsAdjudicatedCrossSectionMutations()
    {
        var membershipMutation = RewriteLogicalGolden(
            (header, payload) =>
            {
                if (header.SavedWork is { } work)
                    work.ParticipantId = 4;
                return payload;
            }
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                membershipMutation,
                expectedStream: (
                    (ulong)membershipMutation.Length,
                    ReferenceCrc32C(membershipMutation)
                )
            )
        );

        var timerReferenceMutation = RewriteLogicalGolden(
            (header, payload) =>
            {
                if (header.PendingTimerTick is { } tick)
                    tick.TimerName = "xeartbeat";
                return payload;
            }
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                timerReferenceMutation,
                expectedStream: (
                    (ulong)timerReferenceMutation.Length,
                    ReferenceCrc32C(timerReferenceMutation)
                )
            )
        );

        var emptyApplicationStates = RewriteLogicalGolden(
            (header, payload) => header.ApplicationState is null ? payload : null
        );
        Assert.Throws<InvalidDataException>(() =>
            ZLinkRelocationEnvelopeCodec.DecodeOwned(
                emptyApplicationStates,
                expectedStream: (
                    (ulong)emptyApplicationStates.Length,
                    ReferenceCrc32C(emptyApplicationStates)
                )
            )
        );
    }

    [Fact]
    public async Task DirectTree_PublishesOnlyAfterValidatingTheLastChunk()
    {
        var bytes = ReadLogicalGolden();
        var checksum = ReferenceCrc32C(bytes);
        using var accepted = new ZLinkRelocationChunkAssembler(
            (ulong)bytes.Length,
            (uint)bytes.Length,
            checksum
        );
        using var rejected = new ZLinkRelocationChunkAssembler(
            (ulong)bytes.Length,
            (uint)bytes.Length,
            checksum ^ 1U
        );
        for (var index = 0; index < bytes.Length - 1; index++)
        {
            accepted.Append((uint)index, bytes.AsMemory(index, 1));
            rejected.Append((uint)index, bytes.AsMemory(index, 1));
        }
        Assert.False(accepted.Completed.IsCompleted);
        Assert.False(rejected.Completed.IsCompleted);

        var ordinal = (uint)(bytes.Length - 1);
        accepted.Append(ordinal, bytes.AsMemory(bytes.Length - 1));
        var envelope = await accepted.Completed;
        Assert.True(envelope.IsCanonicalStream);
        Assert.False(envelope.CanonicalLogicalStream.IsSingleSegment);
        Assert.Equal(bytes, ZLinkRelocationEnvelopeCodec.Encode(envelope));
        Assert.Equal(3, envelope.Participants.Count);

        var error = Assert.Throws<ZLinkRelocationDataLostException>(() =>
            rejected.Append(ordinal, bytes.AsMemory(bytes.Length - 1))
        );
        Assert.Contains("relocation-stream-crc32c", error.Message, StringComparison.Ordinal);
        Assert.False(rejected.Completed.IsCompleted);
    }

    [Fact]
    public async Task DurableTree_WritesProtobufEnvelopeAndRejectsV1Manifest()
    {
        var logicalStream = ReadLogicalGolden();
        var inventory = Enumerable.Range(0, 32).Select(static value => (byte)value).ToArray();
        var chunk = ReadCanonicalDurableGolden("relocation-data-chunk-v2");
        var manifest = ReadCanonicalDurableGolden("relocation-manifest-v2");

        var writer = new GoldenTreeStore();
        var envelope = ZLinkRelocationEnvelopeCodec.DecodeOwned(
            logicalStream,
            inventory,
            LogicalGoldenManifest
        );
        _ = await ZLinkRelocationTreeStore.PutAsync(
            writer,
            envelope with
            {
                Participants = [envelope.Participants[0]],
            },
            TimeSpan.FromHours(24),
            CancellationToken.None
        );
        Assert.Equal(chunk, writer.Payloads["chunk-0"]);
        Assert.Equal(manifest, writer.Payloads["manifest"]);

        var reader = new GoldenTreeStore();
        reader.Seed("chunk-0", chunk);
        reader.Seed("manifest", manifest);
        var decoded = await ZLinkRelocationTreeStore.ReadAsync(
            reader,
            "manifest",
            ReferenceCrc32C(manifest),
            CancellationToken.None
        );
        Assert.Equal(logicalStream, decoded.Envelope.CanonicalLogicalStream.ToArray());
        Assert.Equal(inventory, decoded.Envelope.InventoryDigest.ToArray());

        var legacy = new GoldenTreeStore();
        var oldManifest = ReadGolden("relocation-manifest-v1", "encodedHex");
        legacy.Seed("manifest", oldManifest);
        var failure = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            ZLinkRelocationTreeStore
                .ReadAsync(legacy, "manifest", ReferenceCrc32C(oldManifest), CancellationToken.None)
                .AsTask()
        );
        Assert.IsType<InvalidDataException>(failure.InnerException);
        Assert.Contains("formatVersion", failure.InnerException.Message, StringComparison.Ordinal);
    }

    internal static uint ReferenceCrc32C(ReadOnlySpan<byte> bytes)
    {
        const uint polynomial = 0x82f63b78;
        var remainder = uint.MaxValue;
        foreach (var value in bytes)
        {
            remainder ^= value;
            for (var bit = 0; bit < 8; bit++)
                remainder = (remainder >> 1) ^ ((remainder & 1) == 0 ? 0U : polynomial);
        }
        return ~remainder;
    }

    internal static byte[] ReadCanonicalDurableGolden(string name)
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath($"golden/{name}.json");
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        return Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical")[0].GetProperty("hex").GetString()!
        );
    }

    private static byte[] ReadGolden(string name, string property) =>
        ReadFixture($"golden/{name}.json", property);

    internal static byte[] ReadLogicalGolden()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(
            "golden/relocation-envelope-v2.json"
        );
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        return Convert.FromHexString(
            fixture.RootElement.GetProperty("canonical")[0].GetProperty("streamHex").GetString()!
        );
    }

    internal static byte[] RewriteLogicalGolden(
        Func<Pb.RelocationRecordHeader, byte[], byte[]?> rewrite
    )
    {
        using var source = new MemoryStream(ReadLogicalGolden(), writable: false);
        using var output = new MemoryStream();
        while (source.Position < source.Length)
        {
            var header = Pb.RelocationRecordHeader.Parser.ParseDelimitedFrom(source);
            var payload = new byte[checked((int)header.PayloadLength)];
            source.ReadExactly(payload);
            if (rewrite(header, payload) is not { } rewritten)
                continue;
            header.PayloadLength = (ulong)rewritten.Length;
            header.WriteDelimitedTo(output);
            output.Write(rewritten);
        }
        return output.ToArray();
    }

    private static byte[] ReadFixture(string relativePath, string property)
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath(relativePath);
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        return Convert.FromHexString(fixture.RootElement.GetProperty(property).GetString()!);
    }

    private sealed class GoldenTreeStore : IZLinkRelocationRepository
    {
        internal Dictionary<string, byte[]> Payloads { get; } = new(StringComparer.Ordinal);

        internal void Seed(string reference, byte[] payload) => Payloads.Add(reference, payload);

        public ValueTask<ZLinkRelocationStored> PutRelocationAsync(
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var bytes = payload.ToArray();
            var reference =
                bytes.AsSpan(0, 4).SequenceEqual("ZLTC"u8) ? "chunk-0"
                : bytes.AsSpan(0, 4).SequenceEqual("ZLTM"u8) ? "manifest"
                : throw new InvalidDataException("Unexpected durable frame.");
            Payloads[reference] = bytes;
            var now = DateTimeOffset.UtcNow;
            return ValueTask.FromResult(
                new ZLinkRelocationStored(reference, ReferenceCrc32C(bytes), now + retention, now)
            );
        }

        public ValueTask<ZLinkRelocationStored> PutRelocationAtAsync(
            string reference,
            ReadOnlyMemory<byte> payload,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();

        public ValueTask<ZLinkRelocationReadResult> GetRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult<ZLinkRelocationReadResult>(
                Payloads.TryGetValue(reference, out var payload)
                    ? new ZLinkRelocationReadResult.Found(payload)
                    : new ZLinkRelocationReadResult.Missing()
            );
        }

        public ValueTask<ZLinkRelocationRenewResult> RenewRelocationAsync(
            string reference,
            TimeSpan retention,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();

        public ValueTask<ZLinkRelocationDeleteResult> DeleteRelocationAsync(
            string reference,
            CancellationToken cancellationToken = default
        ) => throw new NotSupportedException();
    }
}
