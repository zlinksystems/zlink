using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Unicode;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Protocol.ServiceWire;

namespace Zlink.Framework.Runtime.Messaging;

internal readonly struct ZLinkEnvelopeHeaderWrite
{
    internal ZLinkMessageKind Kind { get; init; }
    internal string ChannelName { get; init; }
    internal string MessageName { get; init; }
    internal string ContentType { get; init; }
    internal string? CorrelationId { get; init; }
    internal DateTimeOffset? Deadline { get; init; }
    internal string? DeadlineText { get; init; }
    internal string? Topic { get; init; }
    internal string? ErrorCode { get; init; }
    internal string? ErrorMessage { get; init; }
    internal string? Source { get; init; }
    internal string? FlowId { get; init; }
    internal ZLinkFlowOrigin? FlowOrigin { get; init; }
    internal IReadOnlyDictionary<string, string>? Metadata { get; init; }
    internal ZLinkEnvelopeCodec.PreparedEncoding? Encoding { get; init; }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static ZLinkEnvelopeHeaderWrite From(ZLinkEnvelopeHeader header) =>
        new()
        {
            Kind = header.Kind,
            ChannelName = header.ChannelName,
            MessageName = header.MessageName,
            ContentType = header.ContentType,
            CorrelationId = header.CorrelationId,
            Deadline = header.Deadline,
            DeadlineText = header.DeadlineText,
            Topic = header.Topic,
            ErrorCode = header.ErrorCode,
            ErrorMessage = header.ErrorMessage,
            Source = header.Source,
            FlowId = header.FlowId,
            FlowOrigin = header.FlowOrigin,
            Metadata = header.Metadata,
            Encoding = header.Encoding,
        };

    internal ZLinkEnvelopeHeader ToHeader() =>
        new(
            Kind,
            ChannelName ?? string.Empty,
            MessageName ?? string.Empty,
            ContentType ?? string.Empty,
            CorrelationId,
            Deadline,
            Topic,
            ErrorCode,
            ErrorMessage,
            Source
        )
        {
            DeadlineText = DeadlineText,
            FlowId = FlowId,
            FlowOrigin = FlowOrigin,
            Metadata = Metadata,
            Encoding = Encoding,
        };
}

internal static class ZLinkEnvelopeHeaderWire
{
    internal const byte TagKind = 0x08; // field 1, varint
    internal const byte TagChannelName = 0x12; // field 2, len
    internal const byte TagMessageName = 0x1A; // field 3, len
    internal const byte TagContentType = 0x22; // field 4, len
    internal const byte TagCorrelationId = 0x2A; // field 5, len
    internal const byte TagDeadline = 0x32; // field 6, len
    internal const byte TagErrorCode = 0x3A; // field 7, len
    internal const byte TagErrorMessage = 0x42; // field 8, len
    internal const byte TagFlowId = 0x4A; // field 9, len
    internal const byte TagFlowOrigin = 0x50; // field 10, varint
    internal const byte TagSource = 0x5A; // field 11, len
    internal const byte TagTopic = 0x62; // field 12, len
    internal const byte TagMetadata = 0x6A; // field 13, len

    private const byte MetadataTagKey = 0x0A; // MetadataEntry field 1, len
    private const byte MetadataTagValue = 0x12; // MetadataEntry field 2, len

    private const int DeadlinePrefixLength = 19;
    private const int DeadlineFractionDigits = 7;
    private const int DeadlineOffsetLength = 6;
    internal const int MaxDeadlineUtf8Length =
        DeadlinePrefixLength + 1 + DeadlineFractionDigits + DeadlineOffsetLength;

    private static DeadlineSecondUtf8? _deadlineSecondUtf8;

    private sealed class DeadlineSecondUtf8(long second, TimeSpan offset, byte[] bytes)
    {
        internal readonly long Second = second;
        internal readonly TimeSpan Offset = offset;
        internal readonly byte[] Bytes = bytes;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int VarintSize(uint value)
    {
        if (value < 0x80u)
            return 1;
        if (value < 0x4000u)
            return 2;
        if (value < 0x200000u)
            return 3;
        if (value < 0x10000000u)
            return 4;
        return 5;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void WriteVarint(Span<byte> destination, ref int offset, uint value)
    {
        while (value >= 0x80u)
        {
            destination[offset++] = (byte)(value | 0x80u);
            value >>= 7;
        }
        destination[offset++] = (byte)value;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static void WriteStringField(
        Span<byte> destination,
        ref int offset,
        byte tag,
        string value,
        int utf8ByteCount
    )
    {
        destination[offset++] = tag;
        WriteVarint(destination, ref offset, (uint)utf8ByteCount);
        if (utf8ByteCount > 0)
        {
            Encoding.UTF8.GetBytes(value, destination.Slice(offset, utf8ByteCount));
            offset += utf8ByteCount;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static int MeasureDeadlineUtf8(DateTimeOffset deadline)
    {
        var ticks = deadline.Ticks;
        var second = ticks / TimeSpan.TicksPerSecond;
        var fraction = (int)(ticks - second * TimeSpan.TicksPerSecond);
        if (fraction == 0)
            return DeadlinePrefixLength + DeadlineOffsetLength;

        var digits = DeadlineFractionDigits;
        while (fraction % 10 == 0)
        {
            fraction /= 10;
            digits--;
        }
        return DeadlinePrefixLength + 1 + digits + DeadlineOffsetLength;
    }

    internal static int WriteDeadlineUtf8(DateTimeOffset deadline, Span<byte> destination)
    {
        var ticks = deadline.Ticks;
        var second = ticks / TimeSpan.TicksPerSecond;
        var fraction = (int)(ticks - second * TimeSpan.TicksPerSecond);
        var offset = deadline.Offset;
        var cached = Volatile.Read(ref _deadlineSecondUtf8);
        if (cached is null || cached.Second != second || cached.Offset != offset)
        {
            Span<char> roundTrip = stackalloc char[MaxDeadlineUtf8Length];
            deadline.TryFormat(roundTrip, out _, "O", CultureInfo.InvariantCulture);
            var bytes = new byte[DeadlinePrefixLength + DeadlineOffsetLength];
            for (var i = 0; i < DeadlinePrefixLength; i++)
                bytes[i] = (byte)roundTrip[i];
            var offsetStart = MaxDeadlineUtf8Length - DeadlineOffsetLength;
            for (var i = 0; i < DeadlineOffsetLength; i++)
                bytes[DeadlinePrefixLength + i] = (byte)roundTrip[offsetStart + i];
            cached = new DeadlineSecondUtf8(second, offset, bytes);
            Volatile.Write(ref _deadlineSecondUtf8, cached);
        }

        if (fraction == 0)
        {
            cached.Bytes.AsSpan().CopyTo(destination);
            return DeadlinePrefixLength + DeadlineOffsetLength;
        }

        var digits = DeadlineFractionDigits;
        while (fraction % 10 == 0)
        {
            fraction /= 10;
            digits--;
        }

        cached.Bytes.AsSpan(0, DeadlinePrefixLength).CopyTo(destination);
        destination[DeadlinePrefixLength] = (byte)'.';
        var end = DeadlinePrefixLength + 1 + digits;
        var number = (uint)fraction;
        for (var pos = end - 1; pos > DeadlinePrefixLength; pos--)
        {
            var digit = number % 10;
            destination[pos] = (byte)('0' + digit);
            number /= 10;
        }
        cached.Bytes.AsSpan(DeadlinePrefixLength, DeadlineOffsetLength).CopyTo(destination[end..]);
        return end + DeadlineOffsetLength;
    }

    internal static byte[] EncodeFixedFields(
        ZLinkMessageKind kind,
        string channelName,
        string messageName,
        string contentType
    )
    {
        var channelBytes = channelName.Length > 0 ? Encoding.UTF8.GetByteCount(channelName) : 0;
        var messageBytes = messageName.Length > 0 ? Encoding.UTF8.GetByteCount(messageName) : 0;
        var contentTypeBytes = contentType.Length > 0 ? Encoding.UTF8.GetByteCount(contentType) : 0;

        var size = 0;
        if (kind != 0)
            size += 1 + VarintSize((uint)kind);
        if (channelBytes > 0)
            size += 1 + VarintSize((uint)channelBytes) + channelBytes;
        if (messageBytes > 0)
            size += 1 + VarintSize((uint)messageBytes) + messageBytes;
        if (contentTypeBytes > 0)
            size += 1 + VarintSize((uint)contentTypeBytes) + contentTypeBytes;

        var result = new byte[size];
        var offset = 0;
        if (kind != 0)
        {
            result[offset++] = TagKind;
            WriteVarint(result, ref offset, (uint)kind);
        }
        if (channelBytes > 0)
            WriteStringField(result, ref offset, TagChannelName, channelName, channelBytes);
        if (messageBytes > 0)
            WriteStringField(result, ref offset, TagMessageName, messageName, messageBytes);
        if (contentTypeBytes > 0)
            WriteStringField(result, ref offset, TagContentType, contentType, contentTypeBytes);
        return result;
    }

    internal static int MeasureMetadata(IReadOnlyDictionary<string, string> metadata)
    {
        var total = 0;
        foreach (var (key, value) in metadata)
        {
            var keyBytes = key.Length > 0 ? Encoding.UTF8.GetByteCount(key) : 0;
            var valueBytes = value.Length > 0 ? Encoding.UTF8.GetByteCount(value) : 0;
            var entrySize =
                (keyBytes > 0 ? 1 + VarintSize((uint)keyBytes) + keyBytes : 0)
                + (valueBytes > 0 ? 1 + VarintSize((uint)valueBytes) + valueBytes : 0);
            total += 1 + VarintSize((uint)entrySize) + entrySize;
        }
        return total;
    }

    internal static void WriteMetadata(
        Span<byte> destination,
        ref int offset,
        IReadOnlyDictionary<string, string> metadata
    )
    {
        if (metadata.Count == 1)
        {
            if (metadata is Dictionary<string, string> singleDict)
            {
                foreach (var pair in singleDict)
                    WriteMetadataEntry(destination, ref offset, pair.Key, pair.Value);
                return;
            }
            foreach (var (key, value) in metadata)
                WriteMetadataEntry(destination, ref offset, key, value);
            return;
        }

        var entries = new KeyValuePair<string, string>[metadata.Count];
        var i = 0;
        if (metadata is Dictionary<string, string> dict)
        {
            foreach (var pair in dict)
                entries[i++] = pair;
        }
        else
        {
            foreach (var pair in metadata)
                entries[i++] = pair;
        }
        Array.Sort(entries, static (a, b) => ZLinkUtf8ByteComparer.Instance.Compare(a.Key, b.Key));
        for (i = 0; i < entries.Length; i++)
            WriteMetadataEntry(destination, ref offset, entries[i].Key, entries[i].Value);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void WriteMetadataEntry(
        Span<byte> destination,
        ref int offset,
        string key,
        string value
    )
    {
        var keyBytes = key.Length > 0 ? Encoding.UTF8.GetByteCount(key) : 0;
        var valueBytes = value.Length > 0 ? Encoding.UTF8.GetByteCount(value) : 0;
        var entrySize =
            (keyBytes > 0 ? 1 + VarintSize((uint)keyBytes) + keyBytes : 0)
            + (valueBytes > 0 ? 1 + VarintSize((uint)valueBytes) + valueBytes : 0);
        destination[offset++] = TagMetadata;
        WriteVarint(destination, ref offset, (uint)entrySize);
        if (keyBytes > 0)
            WriteStringField(destination, ref offset, MetadataTagKey, key, keyBytes);
        if (valueBytes > 0)
            WriteStringField(destination, ref offset, MetadataTagValue, value, valueBytes);
    }

    private const int MaxGroupRecursionDepth = 100;

    internal static bool TryParseWireFields(
        ReadOnlySpan<byte> bytes,
        ref ZLinkEnvelopeHeaderView view,
        out string? errorMessage
    )
    {
        var pos = 0;
        while (pos < bytes.Length)
        {
            if (!TryReadTag(bytes, ref pos, out var tag))
            {
                errorMessage = "Malformed protobuf tag or varint.";
                return false;
            }

            switch (tag)
            {
                case TagKind:
                {
                    if (!TryReadVarint64(bytes, ref pos, out var rawKind))
                    {
                        errorMessage = "Malformed varint for kind.";
                        return false;
                    }
                    view.Kind = (ZLinkMessageKind)(int)rawKind;
                    view.FixedFieldsFromCache = false;
                    break;
                }
                case TagChannelName:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated channel_name field.";
                        return false;
                    }
                    view.ChannelNameUtf8 = bytes.Slice(start, len);
                    view.CachedChannelName = null;
                    view.FixedFieldsFromCache = false;
                    break;
                }
                case TagMessageName:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated message_name field.";
                        return false;
                    }
                    view.MessageNameUtf8 = bytes.Slice(start, len);
                    view.CachedMessageName = null;
                    view.FixedFieldsFromCache = false;
                    break;
                }
                case TagContentType:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated content_type field.";
                        return false;
                    }
                    view.ContentTypeUtf8 = bytes.Slice(start, len);
                    view.CachedContentType = null;
                    view.FixedFieldsFromCache = false;
                    break;
                }
                case TagCorrelationId:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated correlation_id field.";
                        return false;
                    }
                    view.HasCorrelationId = true;
                    view.CorrelationIdUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagDeadline:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated deadline field.";
                        return false;
                    }
                    view.HasDeadline = true;
                    view.DeadlineUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagErrorCode:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated error_code field.";
                        return false;
                    }
                    view.HasErrorCode = true;
                    view.ErrorCodeUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagErrorMessage:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated error_message field.";
                        return false;
                    }
                    view.HasErrorMessage = true;
                    view.ErrorMessageUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagFlowId:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated flow_id field.";
                        return false;
                    }
                    view.HasFlowId = true;
                    view.FlowIdUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagFlowOrigin:
                {
                    if (!TryReadVarint64(bytes, ref pos, out var rawOrigin))
                    {
                        errorMessage = "Malformed varint for flow_origin.";
                        return false;
                    }
                    view.HasFlowOrigin = true;
                    view.FlowOrigin = (ZLinkFlowOrigin)(int)rawOrigin;
                    break;
                }
                case TagSource:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated source field.";
                        return false;
                    }
                    view.HasSource = true;
                    view.SourceUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagTopic:
                {
                    if (!TryReadUtf8Field(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated topic field.";
                        return false;
                    }
                    view.HasTopic = true;
                    view.TopicUtf8 = bytes.Slice(start, len);
                    break;
                }
                case TagMetadata:
                {
                    if (!TryReadLengthDelimited(bytes, ref pos, out var start, out var len))
                    {
                        errorMessage = "Truncated metadata entry.";
                        return false;
                    }
                    if (!TryParseMetadataEntry(bytes.Slice(start, len), ref view, out errorMessage))
                        return false;
                    break;
                }
                default:
                {
                    if (!TrySkipUnknownField(bytes, ref pos, tag, 0))
                    {
                        errorMessage = "Malformed or truncated unknown protobuf field.";
                        return false;
                    }
                    break;
                }
            }
        }

        errorMessage = null;
        return true;
    }

    private static bool TryParseMetadataEntry(
        ReadOnlySpan<byte> entryBytes,
        ref ZLinkEnvelopeHeaderView view,
        out string? errorMessage
    )
    {
        ReadOnlySpan<byte> keyUtf8 = default;
        ReadOnlySpan<byte> valueUtf8 = default;
        var pos = 0;
        while (pos < entryBytes.Length)
        {
            if (!TryReadTag(entryBytes, ref pos, out var tag))
            {
                errorMessage = "Malformed metadata entry tag.";
                return false;
            }
            switch (tag)
            {
                case MetadataTagKey:
                    if (!TryReadUtf8Field(entryBytes, ref pos, out var keyStart, out var keyLen))
                    {
                        errorMessage = "Truncated metadata key.";
                        return false;
                    }
                    keyUtf8 = entryBytes.Slice(keyStart, keyLen);
                    break;
                case MetadataTagValue:
                    if (!TryReadUtf8Field(entryBytes, ref pos, out var valStart, out var valLen))
                    {
                        errorMessage = "Truncated metadata value.";
                        return false;
                    }
                    valueUtf8 = entryBytes.Slice(valStart, valLen);
                    break;
                default:
                    if (!TrySkipUnknownField(entryBytes, ref pos, tag, 0))
                    {
                        errorMessage = "Malformed unknown field in metadata entry.";
                        return false;
                    }
                    break;
            }
        }

        var key = keyUtf8.IsEmpty ? string.Empty : Encoding.UTF8.GetString(keyUtf8);
        var value = valueUtf8.IsEmpty ? string.Empty : Encoding.UTF8.GetString(valueUtf8);
        view.Metadata ??= new Dictionary<string, string>(1, StringComparer.Ordinal);
        if (!view.Metadata.TryAdd(key, value))
            view.MetadataHasDuplicate = true;
        errorMessage = null;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadTag(ReadOnlySpan<byte> bytes, ref int pos, out uint tag)
    {
        if (!TryReadVarint64(bytes, ref pos, out var raw))
        {
            tag = 0;
            return false;
        }
        tag = (uint)raw;
        var wireType = tag & 0x7u;
        if (tag == 0 || (tag >> 3) == 0 || wireType > 5u)
            return false;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadVarint64(ReadOnlySpan<byte> bytes, ref int pos, out ulong value)
    {
        if (pos >= bytes.Length)
        {
            value = 0;
            return false;
        }
        byte b = bytes[pos++];
        if (b < 0x80)
        {
            value = b;
            return true;
        }

        ulong result = (ulong)(b & 0x7Fu);
        int shift = 7;
        for (int i = 1; i < 10; i++)
        {
            if (pos >= bytes.Length)
            {
                value = 0;
                return false;
            }
            b = bytes[pos++];
            result |= (ulong)(b & 0x7Fu) << shift;
            if (b < 0x80)
            {
                value = result;
                return true;
            }
            shift += 7;
        }

        value = 0;
        return false;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadUtf8Field(
        ReadOnlySpan<byte> bytes,
        ref int pos,
        out int start,
        out int len
    )
    {
        if (!TryReadLengthDelimited(bytes, ref pos, out start, out len))
            return false;
        return len == 0 || Utf8.IsValid(bytes.Slice(start, len));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsValidFlowIdUtf8(ReadOnlySpan<byte> value)
    {
        if (value.Length != 36)
            return false;
        if (
            value[8] != (byte)'-'
            || value[13] != (byte)'-'
            || value[18] != (byte)'-'
            || value[23] != (byte)'-'
            || value[14] != (byte)'7'
        )
            return false;
        var variant = value[19];
        if (variant is not ((byte)'8' or (byte)'9' or (byte)'a' or (byte)'b'))
            return false;
        for (var i = 0; i < 36; i++)
        {
            if (i is 8 or 13 or 18 or 23)
                continue;
            var b = value[i];
            if (!((uint)(b - (byte)'0') <= 9u || (uint)(b - (byte)'a') <= 5u))
                return false;
        }
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryReadLengthDelimited(
        ReadOnlySpan<byte> bytes,
        ref int pos,
        out int start,
        out int len
    )
    {
        if (!TryReadVarint64(bytes, ref pos, out var rawLen))
        {
            start = 0;
            len = 0;
            return false;
        }
        len = (int)rawLen;
        if (len < 0 || len > bytes.Length - pos)
        {
            start = 0;
            len = 0;
            return false;
        }
        start = pos;
        pos += len;
        return true;
    }

    private static bool TrySkipUnknownField(
        ReadOnlySpan<byte> bytes,
        ref int pos,
        uint tag,
        int depth
    )
    {
        var wireType = tag & 0x7u;
        switch (wireType)
        {
            case 0:
                return TryReadVarint64(bytes, ref pos, out _);
            case 1:
                if (bytes.Length - pos < 8)
                    return false;
                pos += 8;
                return true;
            case 2:
                return TryReadLengthDelimited(bytes, ref pos, out _, out _);
            case 3:
            {
                if (depth >= MaxGroupRecursionDepth)
                    return false;
                var endTag = (tag & ~0x7u) | 4u;
                while (pos < bytes.Length)
                {
                    if (!TryReadTag(bytes, ref pos, out var nextTag))
                        return false;
                    if (nextTag == endTag)
                        return true;
                    if (!TrySkipUnknownField(bytes, ref pos, nextTag, depth + 1))
                        return false;
                }
                return false;
            }
            case 4:
                return false;
            case 5:
                if (bytes.Length - pos < 4)
                    return false;
                pos += 4;
                return true;
            default:
                return false;
        }
    }

    internal static bool Utf8EqualsString(ReadOnlySpan<byte> utf8, string expected)
    {
        if (utf8.Length == expected.Length)
        {
            for (var i = 0; i < utf8.Length; i++)
            {
                var b = utf8[i];
                if (b >= 0x80)
                    return StringComparer.Ordinal.Equals(Encoding.UTF8.GetString(utf8), expected);
                if (b != expected[i])
                    return false;
            }
            return true;
        }
        return StringComparer.Ordinal.Equals(
            utf8.IsEmpty ? string.Empty : Encoding.UTF8.GetString(utf8),
            expected
        );
    }

    /// <summary>
    /// Reads an RFC 3339 time directly from UTF-8 bytes without allocating a string.
    /// Accepts any number of fraction digits and Z or a numeric offset.
    /// </summary>
    internal static bool TryParseDeadlineUtf8(ReadOnlySpan<byte> value, out DateTimeOffset deadline)
    {
        deadline = default;
        if (value.Length < 20)
            return false;
        if (
            value[4] != (byte)'-'
            || value[7] != (byte)'-'
            || (value[10] | 0x20) != (byte)'t'
            || value[13] != (byte)':'
            || value[16] != (byte)':'
            || !TryDigitsUtf8(value[..4], out var year)
            || !TryDigitsUtf8(value.Slice(5, 2), out var month)
            || !TryDigitsUtf8(value.Slice(8, 2), out var day)
            || !TryDigitsUtf8(value.Slice(11, 2), out var hour)
            || !TryDigitsUtf8(value.Slice(14, 2), out var minute)
            || !TryDigitsUtf8(value.Slice(17, 2), out var second)
        )
            return false;
        var index = 19;
        long fraction = 0;
        if (value[index] == (byte)'.')
        {
            var first = ++index;
            for (
                var scale = TimeSpan.TicksPerSecond / 10;
                index < value.Length && (uint)(value[index] - (byte)'0') <= 9u;
                index++, scale /= 10
            )
                fraction += (value[index] - (byte)'0') * scale;
            if (index == first)
                return false;
        }
        TimeSpan offset;
        if (index == value.Length - 1 && (value[index] | 0x20) == (byte)'z')
            offset = TimeSpan.Zero;
        else if (
            index == value.Length - 6
            && (value[index] == (byte)'+' || value[index] == (byte)'-')
            && value[index + 3] == (byte)':'
            && TryDigitsUtf8(value.Slice(index + 1, 2), out var offsetHours)
            && TryDigitsUtf8(value.Slice(index + 4, 2), out var offsetMinutes)
            && offsetHours <= 23
            && offsetMinutes <= 59
        )
        {
            offset = new TimeSpan(offsetHours, offsetMinutes, 0);
            if (value[index] == (byte)'-')
                offset = -offset;
        }
        else
            return false;
        try
        {
            deadline = new DateTimeOffset(year, month, day, hour, minute, second, offset).AddTicks(
                fraction
            );
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static bool TryDigitsUtf8(ReadOnlySpan<byte> digits, out int value)
    {
        value = 0;
        for (var i = 0; i < digits.Length; i++)
        {
            var digit = digits[i] - (byte)'0';
            if ((uint)digit > 9u)
                return false;
            value = value * 10 + digit;
        }
        return true;
    }
}

internal readonly struct ZLinkDispatchHeader
{
    internal ZLinkMessageKind Kind { get; init; }
    internal string ChannelName { get; init; }
    internal string MessageName { get; init; }
    internal string ContentType { get; init; }
    internal string? CorrelationId { get; init; }
    internal DateTimeOffset? Deadline { get; init; }
    internal string? DeadlineText { get; init; }
    internal string? FlowId { get; init; }
    internal ZLinkFlowOrigin? FlowOrigin { get; init; }
    internal IReadOnlyDictionary<string, string>? Metadata { get; init; }

    internal static ZLinkDispatchHeader From(ZLinkEnvelopeHeader header) =>
        new()
        {
            Kind = header.Kind,
            ChannelName = header.ChannelName,
            MessageName = header.MessageName,
            ContentType = header.ContentType,
            CorrelationId = header.CorrelationId,
            Deadline = header.Deadline,
            DeadlineText = header.DeadlineText,
            FlowId = header.FlowId,
            FlowOrigin = header.FlowOrigin,
            Metadata = header.Metadata,
        };

    internal ZLinkEnvelopeHeader ToHeader() =>
        new(
            Kind,
            ChannelName ?? string.Empty,
            MessageName ?? string.Empty,
            ContentType ?? string.Empty,
            CorrelationId,
            Deadline,
            null,
            null,
            null
        )
        {
            DeadlineText = DeadlineText,
            FlowId = FlowId,
            FlowOrigin = FlowOrigin,
            Metadata = Metadata,
        };
}

internal ref struct ZLinkEnvelopeHeaderView
{
    internal ZLinkMessageKind Kind;
    internal string? CachedChannelName;
    internal ReadOnlySpan<byte> ChannelNameUtf8;
    internal string? CachedMessageName;
    internal ReadOnlySpan<byte> MessageNameUtf8;
    internal string? CachedContentType;
    internal ReadOnlySpan<byte> ContentTypeUtf8;
    internal bool FixedFieldsFromCache;

    internal bool HasCorrelationId;
    internal ReadOnlySpan<byte> CorrelationIdUtf8;
    internal bool HasDeadline;
    internal ReadOnlySpan<byte> DeadlineUtf8;
    internal bool HasErrorCode;
    internal ReadOnlySpan<byte> ErrorCodeUtf8;
    internal bool HasErrorMessage;
    internal ReadOnlySpan<byte> ErrorMessageUtf8;
    internal bool HasFlowId;
    internal ReadOnlySpan<byte> FlowIdUtf8;
    internal bool HasFlowOrigin;
    internal ZLinkFlowOrigin FlowOrigin;
    internal bool HasSource;
    internal ReadOnlySpan<byte> SourceUtf8;
    internal bool HasTopic;
    internal ReadOnlySpan<byte> TopicUtf8;

    internal Dictionary<string, string>? Metadata;
    internal bool MetadataHasDuplicate;

    private static ReadOnlySpan<byte> DefaultContentTypeUtf8 => "application/json"u8;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly string GetChannelName() => CachedChannelName ?? DecodeUtf8(ChannelNameUtf8);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly string GetMessageName() => CachedMessageName ?? DecodeUtf8(MessageNameUtf8);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly string GetContentType()
    {
        if (CachedContentType is not null)
            return CachedContentType;
        if (ContentTypeUtf8.SequenceEqual(DefaultContentTypeUtf8))
            return ZLinkEnvelopeCodec.DefaultContentType;
        return DecodeUtf8(ContentTypeUtf8);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly string? GetCorrelationId() =>
        HasCorrelationId ? DecodeUtf8(CorrelationIdUtf8) : null;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal readonly bool TryGetDeadline(out DateTimeOffset deadline)
    {
        if (!HasDeadline)
        {
            deadline = default;
            return false;
        }
        return ZLinkEnvelopeHeaderWire.TryParseDeadlineUtf8(DeadlineUtf8, out deadline);
    }

    internal readonly bool ChannelNameEquals(string expected)
    {
        if (CachedChannelName is not null)
            return StringComparer.Ordinal.Equals(CachedChannelName, expected);
        return ZLinkEnvelopeHeaderWire.Utf8EqualsString(ChannelNameUtf8, expected);
    }

    internal readonly ZLinkDispatchHeader ToDispatchHeader(bool validateFlow)
    {
        var hasDeadline = TryGetDeadline(out var parsedDeadline);
        return new ZLinkDispatchHeader
        {
            Kind = Kind,
            ChannelName = GetChannelName(),
            MessageName = GetMessageName(),
            ContentType = GetContentType(),
            CorrelationId = GetCorrelationId(),
            Deadline = hasDeadline ? parsedDeadline : null,
            DeadlineText = null,
            FlowId = validateFlow && HasFlowId ? DecodeUtf8(FlowIdUtf8) : null,
            FlowOrigin = validateFlow && HasFlowOrigin ? FlowOrigin : null,
            Metadata = Metadata,
        };
    }

    internal readonly ZLinkEnvelopeHeader ToHeader(bool validateFlow) =>
        new(
            Kind,
            GetChannelName(),
            GetMessageName(),
            GetContentType(),
            HasCorrelationId ? DecodeUtf8(CorrelationIdUtf8) : null,
            null,
            HasTopic ? DecodeUtf8(TopicUtf8) : null,
            HasErrorCode ? DecodeUtf8(ErrorCodeUtf8) : null,
            HasErrorMessage ? DecodeUtf8(ErrorMessageUtf8) : null,
            HasSource ? DecodeUtf8(SourceUtf8) : null
        )
        {
            DeadlineText = HasDeadline ? DecodeUtf8(DeadlineUtf8) : null,
            FlowId = validateFlow && HasFlowId ? DecodeUtf8(FlowIdUtf8) : null,
            FlowOrigin = validateFlow && HasFlowOrigin ? FlowOrigin : null,
            Metadata = Metadata,
        };

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static string DecodeUtf8(ReadOnlySpan<byte> utf8) =>
        utf8.IsEmpty ? string.Empty : Encoding.UTF8.GetString(utf8);
}
