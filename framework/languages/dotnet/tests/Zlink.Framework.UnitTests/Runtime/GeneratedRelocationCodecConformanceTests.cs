using Google.Protobuf;
using System.Text.Json;
using Systems.Zlink.Framework.Runtime.Protocol;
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
        var golden = ReadGolden("relocation-envelope-v1", "logicalHex");
        Assert.Equal(golden, ReadProjection("relocation-envelope-v1", "hex"));

        var runtime = ZLinkRelocationEnvelopeCodec.Decode(golden);
        var generated = ServiceWirePilotCodec.DecodeRelocationEnvelopeV1(golden);

        Assert.Equal(golden, ZLinkRelocationEnvelopeCodec.Encode(runtime));
        Assert.Equal(golden, ServiceWirePilotCodec.EncodeRelocationEnvelopeV1(generated));
    }

    [Fact]
    public void RelocationEnvelope_BothCodecsRejectAdjudicatedCrossSectionMutations()
    {
        var membershipMutation = ReadGolden("relocation-envelope-v1", "logicalHex");
        membershipMutation[132] = 4;
        AssertRejectedByBoth(membershipMutation);

        var timerReferenceMutation = ReadGolden("relocation-envelope-v1", "logicalHex");
        timerReferenceMutation[402] = (byte)'x';
        AssertRejectedByBoth(timerReferenceMutation);

        var golden = ReadGolden("relocation-envelope-v1", "logicalHex");
        var emptyApplicationStates = new byte[64];
        golden.AsSpan(0, 48).CopyTo(emptyApplicationStates);
        AssertRejectedByBoth(emptyApplicationStates);
    }

    [Fact]
    public async Task DurableTree_WritesProtobufEnvelopeAndRejectsV1Manifest()
    {
        var logicalStream = ReadGolden("relocation-envelope-v1", "logicalHex");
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

    private static void AssertRejectedByBoth(byte[] encoded)
    {
        Assert.ThrowsAny<Exception>(() => ZLinkRelocationEnvelopeCodec.Decode(encoded));
        Assert.ThrowsAny<Exception>(() =>
            ServiceWirePilotCodec.DecodeRelocationEnvelopeV1(encoded)
        );
    }

    private static byte[] ReadGolden(string name, string property) =>
        ReadFixture($"golden/{name}.json", property);

    private static byte[] ReadProjection(string name, string property) =>
        ReadFixture($"generated/fixtures/{name}-pilot.json", property);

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
