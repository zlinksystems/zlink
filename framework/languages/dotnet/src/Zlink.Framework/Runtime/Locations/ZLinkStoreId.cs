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
