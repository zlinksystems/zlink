using System.Buffers.Binary;
using System.Text;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed record ZLinkRelocationPublicationRequest(
    ZLinkAuthorityKey AuthorityKey,
    string ExpectedStoreVersion,
    ReadOnlyMemory<byte> ApplicationAuthorityPayload,
    ZLinkRelocationEnvelope Envelope,
    ZLinkAuthorityRelocation.CoordinatorFence Source,
    ZLinkAuthorityRelocation.TargetFence Target
);

internal sealed record ZLinkPublishedRelocation(
    ZLinkAuthoritySnapshot Authority,
    ZLinkRelocationStored Relocation,
    ZLinkRelocationEnvelope Envelope
);

internal sealed record ZLinkPreparedRelocation(
    ZLinkRelocationStored Relocation,
    ZLinkRelocationEnvelope Envelope
)
{
    /// <summary>Total length of the encoded logical payload stream.</summary>
    internal long LogicalLength { get; init; }

    /// <summary>CRC-32C over the complete encoded logical payload.</summary>
    internal uint LogicalChecksumCrc32c { get; init; }

    /// <summary>Chunk count of the persisted logical payload stream.</summary>
    internal int ChunkCount { get; init; }

    internal ZLinkRelocationManifestReference Reference =>
        new(
            Relocation.Reference,
            Relocation.ChecksumCrc32c,
            Envelope.AggregateId,
            Envelope.AggregateGeneration,
            Envelope.InventoryDigest
        );
}

internal sealed record ZLinkRelocationManifestReference(
    string Reference,
    uint ChecksumCrc32c,
    Guid AggregateId,
    ulong AggregateGeneration,
    ReadOnlyMemory<byte> InventoryDigest
);

internal sealed class ZLinkRelocationDataLostException(
    string message,
    Exception? innerException = null
) : IOException(message, innerException)
{
    internal bool IsMissingInventoryRecord { get; init; }
}

internal sealed class ZLinkRelocationPublicationConflictException(ZLinkAuthorityReadResult current)
    : InvalidOperationException("The relocation authority publication conflicted.")
{
    internal ZLinkAuthorityReadResult Current { get; } = current;
}

internal sealed record ZLinkRelocationAuthorityPayload(
    string Reference,
    uint ChecksumCrc32c,
    Guid AggregateId,
    ulong AggregateGeneration,
    ReadOnlyMemory<byte> InventoryDigest,
    string TargetOwnerId,
    long TargetOwnerLeaseGeneration,
    ReadOnlyMemory<byte> ApplicationPayload
)
{
    internal bool IsCanonical { get; init; }
    internal long ApplicationVersion { get; init; }
}

internal static class ZLinkRelocationAuthorityPayloadCodec
{
    // The compatibility wrapper uses the authority payload bound for existing Store records.
    private const uint Magic = 0x5a4c4152; // ZLAR
    private const ushort Version = 1;

    internal static byte[] Encode(ZLinkRelocationAuthorityPayload payload)
    {
        using var stream = new MemoryStream();
        using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
        writer.Write(Magic);
        writer.Write(Version);
        WriteString(writer, payload.Reference);
        writer.Write(payload.ChecksumCrc32c);
        writer.Write(payload.AggregateId.ToByteArray());
        writer.Write(payload.AggregateGeneration);
        WriteBytes(writer, payload.InventoryDigest.Span);
        WriteString(writer, payload.TargetOwnerId);
        writer.Write(payload.TargetOwnerLeaseGeneration);
        WriteBytes(writer, payload.ApplicationPayload.Span);
        writer.Flush();
        if (stream.Length > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new InvalidOperationException(
                $"The authority relocation payload cannot exceed {ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes} bytes."
            );
        return stream.ToArray();
    }

    internal static ReadOnlySpan<byte> ApplicationPayloadOrOriginal(ReadOnlySpan<byte> encoded)
    {
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(encoded, out var canonical))
            encoded = canonical.SteadyAuthorityPayload.Span;
        return TryDecode(encoded, out var publication)
            ? publication.ApplicationPayload.Span
            : encoded;
    }

    internal static bool TryDecode(
        ReadOnlySpan<byte> encoded,
        out ZLinkRelocationAuthorityPayload payload
    )
    {
        payload = null!;
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(encoded, out var canonical))
        {
            if (canonical.AggregateGeneration == 0)
                return false;
            Span<byte> id = stackalloc byte[16];
            BinaryPrimitives.WriteUInt64BigEndian(id, canonical.RelocationHigh);
            BinaryPrimitives.WriteUInt64BigEndian(id[8..], canonical.RelocationLow);
            payload = new ZLinkRelocationAuthorityPayload(
                canonical.RelocationReference,
                canonical.RelocationChecksumCrc32c,
                new Guid(id, bigEndian: true),
                canonical.AggregateGeneration,
                new byte[32],
                canonical.TargetOwnerId,
                checked((long)canonical.TargetOwnerLeaseGeneration),
                canonical.SteadyAuthorityPayload
            )
            {
                IsCanonical = true,
                ApplicationVersion = canonical.ApplicationVersion,
            };
            return true;
        }
        return TryDecodeLegacyPublication(encoded, out payload);
    }

    private static bool TryDecodeLegacyPublication(
        ReadOnlySpan<byte> encoded,
        out ZLinkRelocationAuthorityPayload payload
    )
    {
        payload = null!;
        if (
            encoded.Length < sizeof(uint)
            || BinaryPrimitives.ReadUInt32LittleEndian(encoded) != Magic
        )
            return false;
        try
        {
            using var stream = new MemoryStream(encoded.ToArray(), writable: false);
            using var reader = new BinaryReader(stream, Encoding.UTF8, leaveOpen: true);
            _ = reader.ReadUInt32();
            if (reader.ReadUInt16() != Version)
                return false;
            var reference = ReadString(reader);
            var checksum = reader.ReadUInt32();
            var aggregateId = new Guid(ReadExact(reader, 16));
            var aggregateGeneration = reader.ReadUInt64();
            var inventoryDigest = ReadBytes(reader);
            var targetOwnerId = ReadString(reader);
            var targetLeaseGeneration = reader.ReadInt64();
            var applicationPayload = ReadBytes(reader);
            if (
                aggregateId == Guid.Empty
                || aggregateGeneration is 0 or > long.MaxValue
                || inventoryDigest.Length != 32
                || targetLeaseGeneration <= 0
                || stream.Position != stream.Length
            )
                return false;
            payload = new ZLinkRelocationAuthorityPayload(
                reference,
                checksum,
                aggregateId,
                aggregateGeneration,
                inventoryDigest,
                targetOwnerId,
                targetLeaseGeneration,
                applicationPayload
            );
            return true;
        }
        catch (Exception error)
            when (error is IOException or ArgumentException or OverflowException)
        {
            return false;
        }
    }

    private static void WriteString(BinaryWriter writer, string value)
    {
        var encoded = Encoding.UTF8.GetBytes(value);
        if (encoded.Length is < 1 or > ushort.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        writer.Write((ushort)encoded.Length);
        writer.Write(encoded);
    }

    private static string ReadString(BinaryReader reader)
    {
        var size = reader.ReadUInt16();
        if (size == 0)
            throw new InvalidDataException();
        return Encoding.UTF8.GetString(ReadExact(reader, size));
    }

    private static void WriteBytes(BinaryWriter writer, ReadOnlySpan<byte> value)
    {
        writer.Write(value.Length);
        writer.Write(value);
    }

    private static byte[] ReadBytes(BinaryReader reader)
    {
        var size = reader.ReadInt32();
        if (size < 0 || size > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new InvalidDataException();
        return ReadExact(reader, size);
    }

    private static byte[] ReadExact(BinaryReader reader, int size)
    {
        var value = reader.ReadBytes(size);
        if (value.Length != size)
            throw new EndOfStreamException();
        return value;
    }
}
