using System.Buffers;
using Google.Protobuf;
using System.Text.Json;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.UnitTests.Runtime;

public sealed class GeneratedRelocationCodecConformanceTests
{
    [Fact]
    public void RelocationEnvelope_RuntimeAndGeneratedCodecsMatchGoldenBytes()
    {
        var golden = ReadLogicalGolden();
        using var validator = new ServiceWireValidator.RelocationStreamValidator(
            (ulong)golden.Length, ZLinkCrc32C.Compute(golden)
        );
        Assert.Null(validator.Push(golden));
        Assert.Null(validator.Finish());

        var runtime = ZLinkRelocationEnvelopeCodec.Decode(golden);
        Assert.Equal(golden, ZLinkRelocationEnvelopeCodec.Encode(runtime));
    }

    [Fact]
    public void RelocationEnvelope_RejectsAdjudicatedCrossSectionMutations()
    {
        var membershipMutation = RewriteLogicalGolden((header, payload) =>
        {
            if (header.SavedWork is { } work)
                work.ParticipantId = 4;
            return payload;
        });
        Assert.Throws<InvalidDataException>(() => ZLinkRelocationEnvelopeCodec.Decode(membershipMutation));

        var timerReferenceMutation = RewriteLogicalGolden((header, payload) =>
        {
            if (header.PendingTimerTick is { } tick)
                tick.TimerName = "xeartbeat";
            return payload;
        });
        Assert.Throws<InvalidDataException>(() => ZLinkRelocationEnvelopeCodec.Decode(timerReferenceMutation));

        var emptyApplicationStates = RewriteLogicalGolden((header, payload) =>
            header.ApplicationState is null ? payload : null);
        Assert.Throws<InvalidDataException>(() => ZLinkRelocationEnvelopeCodec.Decode(emptyApplicationStates));
    }

    [Fact]
    public async Task DirectTree_PublishesOnlyAfterValidatingTheLastChunk()
    {
        var bytes = ReadLogicalGolden();
        var checksum = ZLinkCrc32C.Compute(bytes);
        using var accepted = new ZLinkRelocationChunkAssembler((ulong)bytes.Length, (uint)bytes.Length, checksum);
        using var rejected = new ZLinkRelocationChunkAssembler((ulong)bytes.Length, (uint)bytes.Length, checksum ^ 1U);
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
        var checksum = ZLinkCrc32C.Compute(logicalStream);
        var chunk = ZLinkServiceDurableEnvelope.Encode(
            ServiceWireValidator.DURABLE.RelocationDataChunkV2,
            new Pb.RelocationDataChunkV2
            {
                Order = 0,
                Data = ByteString.CopyFrom(logicalStream),
            }
        );
        var manifest = ZLinkServiceDurableEnvelope.Encode(
            ServiceWireValidator.DURABLE.RelocationManifestV2,
            new Pb.RelocationManifestV2
            {
                TotalLength = (ulong)logicalStream.Length,
                TotalChecksumCrc32C = checksum,
                InventoryDigestSha256 = ByteString.CopyFrom(inventory),
                Chunks = new()
                {
                    Items =
                    {
                        new Pb.RelocationChunkEntryV1
                        {
                            Order = 0,
                            Reference = "chunk-0",
                            Length = (ulong)logicalStream.Length,
                            ChecksumCrc32C = checksum,
                        },
                    },
                },
            }
        );

        var writer = new GoldenTreeStore();
        var envelope = ZLinkRelocationEnvelopeCodec.DecodeOwned(logicalStream, inventory);
        _ = await ZLinkRelocationTreeStore.PutAsync(
            writer,
            envelope with { Participants = [envelope.Participants[0]] },
            TimeSpan.FromHours(24),
            CancellationToken.None
        );
        Assert.Equal(chunk, writer.Payloads["chunk-0"]);
        Assert.Equal(manifest, writer.Payloads["manifest"]);

        var decoded = await ZLinkRelocationTreeStore.ReadAsync(
            writer, "manifest", ZLinkCrc32C.Compute(manifest), CancellationToken.None
        );
        Assert.Equal(logicalStream, decoded.Envelope.CanonicalLogicalStream.ToArray());
        Assert.Equal(inventory, decoded.Envelope.InventoryDigest.ToArray());

        var legacy = new GoldenTreeStore();
        var oldManifest = ReadGolden("relocation-manifest-v1", "encodedHex");
        legacy.Seed("manifest", oldManifest);
        var failure = await Assert.ThrowsAsync<ZLinkRelocationDataLostException>(() =>
            ZLinkRelocationTreeStore.ReadAsync(
                legacy, "manifest", ZLinkCrc32C.Compute(oldManifest), CancellationToken.None
            ).AsTask()
        );
        Assert.IsType<InvalidDataException>(failure.InnerException);
        Assert.Contains("formatVersion", failure.InnerException.Message, StringComparison.Ordinal);
    }

    private static byte[] ReadGolden(string name, string property) =>
        ReadFixture($"golden/{name}.json", property);

    internal static byte[] ReadLogicalGolden()
    {
        var path = Common.FrameworkTestEnvironment.GetWirePath("golden/relocation-envelope-v2.json");
        using var fixture = JsonDocument.Parse(File.ReadAllText(path));
        return Convert.FromHexString(fixture.RootElement.GetProperty("canonical")[0]
            .GetProperty("streamHex").GetString()!);
    }

    internal static byte[] RewriteLogicalGolden(Func<Pb.RelocationRecordHeader, byte[], byte[]?> rewrite)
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
                new ZLinkRelocationStored(
                    reference,
                    ZLinkCrc32C.Compute(bytes),
                    now + retention,
                    now
                )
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
