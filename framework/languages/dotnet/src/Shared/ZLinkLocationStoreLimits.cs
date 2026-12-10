using System.Text;

namespace Zlink.Framework.Internal;

internal static class ZLinkLocationStoreLimits
{
    internal const long MaximumUnixTimeMilliseconds = 9_223_372_036_854;
    internal const int MaximumReferenceBytes = 4096;
    internal const int MaximumKeyBytes = 1024;

    internal const int MaximumSpiValueBytes = 1024 * 1024;

    // Checklist C-2b: the authority record collapsed to one opaque row
    // (21-location-runtime.md#2.4) now embeds its payload as base64 inside
    // the same JSON value instead of a separate 1 MiB payload key. Spec §6
    // caps the underlying creation/authority payload at 1 MiB; base64
    // inflates that by ~4/3 plus JSON envelope overhead, so the per-key
    // value bound must be raised above the old 1 MiB to keep admitting a
    // maximum-size payload. This stays well under §8's 4 MiB whole-batch
    // bound.
    internal const int MaximumValueBytes = 2 * MaximumSpiValueBytes;
    internal const int MaximumVersionBytes = 4096;
    internal const int MaximumCursorBytes = 4096;
    internal const int MaximumUniqueKeys = 2048;
    internal const int MaximumEncodedBatchBytes = 4 * 1024 * 1024;
    internal const int MaximumEncodedPageBytes = 4 * 1024 * 1024;
    internal const int MaximumPageItems = 1000;
    internal const int PageItemOverheadBytes = 128;
    internal const int MaximumEncodedBlobBytes = 64 * 1024 * 1024 + 23;

    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static void ValidateReference(string reference)
    {
        ArgumentNullException.ThrowIfNull(reference);
        ValidateReferenceLength(StrictUtf8.GetByteCount(reference));
    }

    internal static byte[] EncodeReference(string reference)
    {
        ArgumentNullException.ThrowIfNull(reference);
        // The bounded destination rejects oversized UTF-8 while encoding it in one pass.
        Span<byte> bytes = stackalloc byte[MaximumReferenceBytes];
        var length = StrictUtf8.GetBytes(reference, bytes);
        ValidateReferenceLength(length);
        return bytes[..length].ToArray();
    }

    private static void ValidateReferenceLength(int length)
    {
        if (length is < 1 or > MaximumReferenceBytes)
            throw new ArgumentException(
                "Relocation reference exceeds its UTF-8 bounds.",
                "reference"
            );
    }

    internal static int PageItemSize(int keyBytes, int valueBytes) =>
        keyBytes + valueBytes + PageItemOverheadBytes;
}
