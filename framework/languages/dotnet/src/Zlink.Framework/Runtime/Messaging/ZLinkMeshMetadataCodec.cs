using System.Buffers;
using System.Text;
using Google.Protobuf;
using Systems.Zlink.Framework.Runtime.Protocol;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Protocol.ChannelHeaderV1;

using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Messaging;

// RouteMesh 10.0.0 send/receive application-metadata wire codec (S8-06A).
//
// Core forwards the application metadata frame as an opaque byte blob
// (mesh_wire.cpp copies zlink_mesh_metadata_view_t.data verbatim) and both
// validates it on ingress and rejects over-limit frames via
// mesh_runtime.cpp:validate_metadata. The framework owns the encoding, which
// MUST match that validator byte-for-byte so a snapshot produced by one language
// decodes on every other:
//
//   byte 0        : version, always 1
//   byte 1        : entry count (uint8, 0..255)
//   per entry     : key_len (uint8, 1..255)
//                   key bytes (UTF-8, no NUL)
//                   value_len (uint16, big-endian, 0..65535)
//                   value bytes (UTF-8, no NUL)
//
// The receive-side frame bound limits allocation. The application metadata
// limit is measured using the ChannelHeader field 13 encoding in both directions.
// The immutable dictionary guarantees unique keys on encode.
internal static class ZLinkMeshMetadataCodec
{
    internal static readonly UTF8Encoding StrictUtf8 = new(false, true);
    internal static readonly IComparer<string> Utf8ByteComparer = Comparer<string>.Create(
        CompareUtf8CodePoints
    );

    internal static Pb.MetadataFrame? CreateWireMetadata(ZLinkMessageMetadata metadata)
    {
        if (metadata.Values.Count == 0)
            return null;
        var frame = new Pb.MetadataFrame();
        frame.Items.AddRange(
            metadata.Values.OrderBy(static pair => pair.Key, Utf8ByteComparer)
                .Select(static pair => new Pb.MetadataEntry { Key = pair.Key, Value = pair.Value })
        );
        return frame;
    }

    private static int CompareUtf8CodePoints(string left, string right)
    {
        var leftSpan = left.AsSpan();
        var rightSpan = right.AsSpan();
        while (!leftSpan.IsEmpty && !rightSpan.IsEmpty)
        {
            var leftStatus = Rune.DecodeFromUtf16(leftSpan, out var leftRune, out var leftConsumed);
            var rightStatus = Rune.DecodeFromUtf16(
                rightSpan,
                out var rightRune,
                out var rightConsumed
            );
            if (leftStatus != OperationStatus.Done || rightStatus != OperationStatus.Done)
                throw new EncoderFallbackException("Metadata keys must contain valid Unicode.");
            var comparison = leftRune.Value.CompareTo(rightRune.Value);
            if (comparison != 0)
                return comparison;
            leftSpan = leftSpan[leftConsumed..];
            rightSpan = rightSpan[rightConsumed..];
        }
        return leftSpan.Length.CompareTo(rightSpan.Length);
    }

    private const byte Version = 1;
    private const int MaxEntries = 255;
    private const int MaxKeyLength = 255;
    private const int MaxValueLength = ushort.MaxValue;

    internal static bool TryAddChannelHeaderEntry(ref int remaining, int keyBytes, int valueBytes)
    {
        var entryBodySize =
            (long)CodedOutputStream.ComputeTagSize(MetadataEntry.KeyFieldNumber)
            + CodedOutputStream.ComputeLengthSize(keyBytes)
            + keyBytes;
        // MetadataEntry.value is a proto3 string with implicit presence.
        if (valueBytes != 0)
            entryBodySize +=
                (long)CodedOutputStream.ComputeTagSize(MetadataEntry.ValueFieldNumber)
                + CodedOutputStream.ComputeLengthSize(valueBytes)
                + valueBytes;
        var fieldSize =
            CodedOutputStream.ComputeTagSize(ChannelHeader.MetadataFieldNumber)
            + CodedOutputStream.ComputeUInt64Size((ulong)entryBodySize)
            + entryBodySize;
        if (fieldSize > remaining)
            return false;
        remaining -= (int)fieldSize;
        return true;
    }

    // Snapshots the metadata into the canonical wire frame. Returns an empty
    // buffer when there is nothing to send (no metadata frame is attached), so
    // the binding metadata submitter treats it as "no application metadata".
    // Throws when a caller-provided key/value cannot be represented (over the
    // 1024-byte boundary, too many entries, empty key, non-UTF8, or embedded
    // NUL) so an invalid outbound snapshot fails fast at send time.
    public static ReadOnlyMemory<byte> Encode(ZLinkMessageMetadata? metadata)
    {
        var totalSize = MeasureEncodedLength(metadata);
        if (totalSize == 0)
            return ReadOnlyMemory<byte>.Empty;
        var values = metadata!.Values;

        var buffer = new byte[totalSize];
        buffer[0] = Version;
        buffer[1] = (byte)values.Count;
        var offset = 2;
        foreach (var (key, value) in values)
        {
            var keyLength = Encoding.UTF8.GetBytes(key, 0, key.Length, buffer, offset + 1);
            buffer[offset] = (byte)keyLength;
            offset += 1 + keyLength;

            var valueLength = Encoding.UTF8.GetBytes(value, 0, value.Length, buffer, offset + 2);
            buffer[offset] = (byte)(valueLength >> 8);
            buffer[offset + 1] = (byte)(valueLength & 0xFF);
            offset += 2 + valueLength;
        }

        return buffer;
    }

    internal static int MeasureEncodedLength(ZLinkMessageMetadata? metadata)
    {
        var values = metadata?.Values;
        if (values is null || values.Count == 0)
            return 0;
        if (values.Count > MaxEntries)
            throw new ArgumentException(
                $"Application metadata may carry at most {MaxEntries} entries, but {values.Count} were provided.",
                nameof(metadata)
            );

        var totalSize = 2;
        var remaining = ServiceWireConstants.MetadataBytes;
        foreach (var (key, value) in values)
        {
            var keyLength = ValidateKey(key);
            var valueLength = ValidateValue(key, value);
            if (!TryAddChannelHeaderEntry(ref remaining, keyLength, valueLength))
                throw new ArgumentException(
                    $"Encoded application metadata exceeds the {ServiceWireConstants.MetadataBytes}-byte limit.",
                    nameof(metadata)
                );
            totalSize += 1 + keyLength + 2 + valueLength;
        }
        return totalSize;
    }

    // Decodes a received metadata frame into an immutable handler-facing view.
    // Returns true and the decoded snapshot for a well-formed frame (including
    // the empty/absent frame, which yields ZLinkMessageMetadata.Empty). Returns
    // false for any malformed frame so the dispatch pump can reject the ingress
    // as a protocol error and NOT deliver it to a handler (spec 03 §3).
    public static bool TryDecode(ReadOnlySpan<byte> frame, out ZLinkMessageMetadata metadata)
    {
        metadata = ZLinkMessageMetadata.Empty;
        if (frame.Length == 0)
            return true;

        if (frame.Length > ServiceWireConstants.MetadataBytes || frame.Length < 2)
            return false;
        if (frame[0] != Version)
            return false;

        int count = frame[1];
        var offset = 2;
        var remaining = ServiceWireConstants.MetadataBytes;
        Dictionary<string, string>? values = null;
        for (var entry = 0; entry < count; entry++)
        {
            if (offset + 1 > frame.Length)
                return false;
            int keyLength = frame[offset];
            offset += 1;
            if (keyLength == 0 || offset + keyLength > frame.Length)
                return false;
            var keySpan = frame.Slice(offset, keyLength);
            if (!TryDecodeUtf8(keySpan, out var key))
                return false;
            offset += keyLength;

            if (offset + 2 > frame.Length)
                return false;
            int valueLength = (frame[offset] << 8) | frame[offset + 1];
            offset += 2;
            if (offset + valueLength > frame.Length)
                return false;
            if (!TryAddChannelHeaderEntry(ref remaining, keyLength, valueLength))
                return false;
            var valueSpan = frame.Slice(offset, valueLength);
            if (!TryDecodeUtf8(valueSpan, out var value))
                return false;
            offset += valueLength;

            values ??= new Dictionary<string, string>(count, StringComparer.Ordinal);
            if (!values.TryAdd(key, value))
                return false;
        }

        if (offset != frame.Length)
            return false;

        metadata = values is null ? ZLinkMessageMetadata.Empty : new ZLinkMessageMetadata(values);
        return true;
    }

    // Validates a received metadata frame with the same rules as TryDecode
    // (version, bounds, non-NUL strict UTF-8, unique keys, ChannelHeader field 13
    // size) without building the handler-facing view. Receive paths that only
    // forward the frame bytes use this to avoid a per-request allocation.
    internal static bool TryValidate(ReadOnlySpan<byte> frame)
    {
        if (frame.Length == 0)
            return true;

        if (frame.Length > ServiceWireConstants.MetadataBytes || frame.Length < 2)
            return false;
        if (frame[0] != Version)
            return false;

        int count = frame[1];
        // At most 255 keys of at most 255 bytes: keep (offset, length) pairs on
        // the stack and compare earlier keys linearly.
        Span<int> keys = stackalloc int[count * 2];
        var offset = 2;
        var remaining = ServiceWireConstants.MetadataBytes;
        for (var entry = 0; entry < count; entry++)
        {
            if (offset + 1 > frame.Length)
                return false;
            int keyLength = frame[offset];
            offset += 1;
            if (keyLength == 0 || offset + keyLength > frame.Length)
                return false;
            var keySpan = frame.Slice(offset, keyLength);
            if (!IsValidText(keySpan))
                return false;
            for (var previous = 0; previous < entry; previous++)
            {
                if (frame.Slice(keys[previous * 2], keys[previous * 2 + 1]).SequenceEqual(keySpan))
                    return false;
            }
            keys[entry * 2] = offset;
            keys[entry * 2 + 1] = keyLength;
            offset += keyLength;

            if (offset + 2 > frame.Length)
                return false;
            int valueLength = (frame[offset] << 8) | frame[offset + 1];
            offset += 2;
            if (offset + valueLength > frame.Length)
                return false;
            if (!TryAddChannelHeaderEntry(ref remaining, keyLength, valueLength))
                return false;
            if (!IsValidText(frame.Slice(offset, valueLength)))
                return false;
            offset += valueLength;
        }

        return offset == frame.Length;
    }

    private static bool IsValidText(ReadOnlySpan<byte> bytes) =>
        bytes.IndexOf((byte)0) < 0 && System.Text.Unicode.Utf8.IsValid(bytes);

    private static int ValidateKey(string key)
    {
        if (string.IsNullOrEmpty(key))
            throw new ArgumentException("Application metadata keys must not be empty.");
        var length = StrictUtf8.GetByteCount(key);
        if (length is 0 or > MaxKeyLength)
            throw new ArgumentException(
                $"Application metadata key '{key}' must encode to 1..{MaxKeyLength} UTF-8 bytes."
            );
        if (key.Contains('\0'))
            throw new ArgumentException(
                $"Application metadata key '{key}' must not contain a NUL character."
            );
        return length;
    }

    private static int ValidateValue(string key, string value)
    {
        ArgumentNullException.ThrowIfNull(value);
        var length = StrictUtf8.GetByteCount(value);
        if (length > MaxValueLength)
            throw new ArgumentException(
                $"Application metadata value for key '{key}' exceeds {MaxValueLength} UTF-8 bytes."
            );
        if (value.Contains('\0'))
            throw new ArgumentException(
                $"Application metadata value for key '{key}' must not contain a NUL character."
            );
        return length;
    }

    private static bool TryDecodeUtf8(ReadOnlySpan<byte> bytes, out string text)
    {
        if (bytes.IndexOf((byte)0) >= 0)
        {
            text = string.Empty;
            return false;
        }

        try
        {
            text = StrictUtf8.GetString(bytes);
            return true;
        }
        catch (DecoderFallbackException)
        {
            text = string.Empty;
            return false;
        }
    }
}
