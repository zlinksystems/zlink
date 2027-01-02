using System.Buffers.Binary;
using System.Security.Cryptography;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>The random identity of one Location Store namespace (Location Store §8.1).</summary>
internal readonly record struct ZLinkStoreId(UInt128 Value)
{
    internal const int Size = 16;

    internal static ZLinkStoreId Create() => Read(RandomNumberGenerator.GetBytes(Size));

    internal static ZLinkStoreId Read(ReadOnlySpan<byte> bytes) =>
        bytes.Length == Size
            ? new(BinaryPrimitives.ReadUInt128BigEndian(bytes))
            : throw new ArgumentException($"A Store ID has {Size} bytes.", nameof(bytes));

    internal byte[] ToBytes()
    {
        var bytes = new byte[Size];
        BinaryPrimitives.WriteUInt128BigEndian(bytes, Value);
        return bytes;
    }
}

/// <summary>
/// Identifies one joined membership of a Store. Rejoining a restored Store that carries the same
/// <see cref="ZLinkStoreId"/> creates a new membership with a larger sequence number.
/// </summary>
internal sealed class ZLinkStoreMembership(ZLinkStoreId storeId)
{
    private static long _nextSequence;

    internal long Sequence { get; } = Interlocked.Increment(ref _nextSequence);

    internal ZLinkStoreId StoreId { get; } = storeId;
}
