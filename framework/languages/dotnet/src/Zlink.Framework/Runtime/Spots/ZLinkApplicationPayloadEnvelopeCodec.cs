using System.Buffers.Binary;
using System.Diagnostics;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Spots;

internal readonly record struct ZLinkApplicationPayloadEnvelope(
    string PacketName,
    string ContentType,
    ReadOnlyMemory<byte> Payload
);

internal static class ZLinkApplicationPayloadEnvelopeCodec
{
#if DEBUG
    internal static readonly AsyncLocal<Action<string>?> EncodingObserver = new();
#endif

    [Conditional("DEBUG")]
    internal static void ObserveEncoding(string name)
    {
#if DEBUG
        EncodingObserver.Value?.Invoke(name);
#endif
    }

    private const byte Version = 1;
    internal const string CreationPacketName = "ZLinkFrameworkCreationRequest";
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static byte[] Encode(string packetName, string contentType, ReadOnlySpan<byte> payload)
    {
        ArgumentException.ThrowIfNullOrEmpty(packetName);
        ArgumentException.ThrowIfNullOrEmpty(contentType);
        if (packetName.Contains('\0') || contentType.Contains('\0'))
            throw new ArgumentException("Application payload text fields cannot contain NUL.");
        var packetLength = StrictUtf8.GetByteCount(packetName);
        var typeLength = StrictUtf8.GetByteCount(contentType);
        if (packetLength > byte.MaxValue || typeLength > byte.MaxValue)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.ProtocolError,
                "Application payload text fields must fit in 255 UTF-8 bytes."
            );
        var bodyLength = checked(1 + packetLength + 1 + typeLength + 4 + payload.Length);
        var result = new byte[checked(1 + 4 + bodyLength)];
        var offset = 0;
        result[offset++] = Version;
        BinaryPrimitives.WriteUInt32BigEndian(result.AsSpan(offset, 4), checked((uint)bodyLength));
        offset += 4;
        result[offset++] = checked((byte)packetLength);
        offset += StrictUtf8.GetBytes(packetName, result.AsSpan(offset, packetLength));
        result[offset++] = checked((byte)typeLength);
        offset += StrictUtf8.GetBytes(contentType, result.AsSpan(offset, typeLength));
        BinaryPrimitives.WriteUInt32BigEndian(
            result.AsSpan(offset, 4),
            checked((uint)payload.Length)
        );
        offset += 4;
        payload.CopyTo(result.AsSpan(offset));
        return result;
    }

    internal static bool TryDecode(
        ReadOnlyMemory<byte> frame,
        out ZLinkApplicationPayloadEnvelope envelope
    )
    {
        envelope = default;
        var span = frame.Span;
        if (span.Length < 11 || span[0] != Version)
            return false;
        var bodyLength = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(1, 4));
        if (bodyLength != span.Length - 5)
            return false;
        var offset = 5;
        var packetLength = span[offset++];
        if (packetLength == 0)
            return false;
        if (span.Length - offset < packetLength + 1)
            return false;
        string packetName;
        try
        {
            packetName = StrictUtf8.GetString(span.Slice(offset, packetLength));
        }
        catch (DecoderFallbackException)
        {
            return false;
        }
        offset += packetLength;
        var typeLength = span[offset++];
        if (typeLength == 0)
            return false;
        if (span.Length - offset < typeLength + 4)
            return false;
        string contentType;
        try
        {
            contentType = StrictUtf8.GetString(span.Slice(offset, typeLength));
        }
        catch (DecoderFallbackException)
        {
            return false;
        }
        offset += typeLength;
        var payloadLength = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(offset, 4));
        offset += 4;
        if (payloadLength != span.Length - offset)
            return false;
        envelope = new ZLinkApplicationPayloadEnvelope(
            packetName,
            contentType,
            frame.Slice(offset)
        );
        return true;
    }

    internal static byte[] EncodeMultipartPayload(IReadOnlyList<ReadOnlyMemory<byte>> parts)
    {
        var length = GetMultipartPayloadLength(parts);
        EnsureRepresentableEncodedLength(length);
        var result = new byte[checked((int)length)];
        WriteMultipartPayload(result, 0, parts);
        return result;
    }

    internal static byte[] EncodeMultipartPayload(IReadOnlyList<Message> parts)
    {
        var length = GetMultipartPayloadLength(parts);
        EnsureRepresentableEncodedLength(length);
        var result = new byte[checked((int)length)];
        WriteMultipartPayload(result, 0, parts);
        return result;
    }

    internal static Message EncodeMultipartPayloadMessage(IReadOnlyList<Message> parts)
    {
        var length = GetMultipartPayloadLength(parts);
        EnsureRepresentableEncodedLength(length);
        var message = Message.Allocate(checked((int)length));
        try
        {
            ObserveEncoding("packed-write");
            WriteMultipartPayload(message.AsSpan(), 0, parts);
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    internal static long GetMultipartPayloadLength(IReadOnlyList<Message> parts)
    {
        EnsureParts(parts);
        long size = sizeof(uint);
        for (var index = 0; index < parts.Count; index++)
            size = checked(size + sizeof(uint) + parts[index].Size);
        return size;
    }

    private static long GetMultipartPayloadLength(IReadOnlyList<ReadOnlyMemory<byte>> parts)
    {
        EnsureParts(parts);
        long size = sizeof(uint);
        for (var index = 0; index < parts.Count; index++)
            size = checked(size + sizeof(uint) + parts[index].Length);
        return size;
    }

    private static void EnsureParts<T>(IReadOnlyList<T> parts)
    {
        if (parts.Count == 0)
            throw new ArgumentException(
                "Framework multipart payload must contain at least one part.",
                nameof(parts)
            );
    }

    private static void EnsureRepresentableEncodedLength(long encodedLength)
    {
        if (encodedLength > int.MaxValue)
            throw new ArgumentOutOfRangeException(
                "parts",
                "Framework multipart payload cannot be represented by one .NET byte array."
            );
    }

    internal static Message EncodeMultipartPayloadMessage(
        ZLinkEnvelopeCodec.EncodedHeader header,
        ReadOnlySpan<byte> body
    )
    {
        var headerSize = header.Size;
        var encodedLength = 3L * sizeof(uint) + headerSize + body.Length;
        EnsureRepresentableEncodedLength(encodedLength);
        var result = Message.Allocate(checked((int)encodedLength));
        try
        {
            var destination = result.AsSpan();
            ObserveEncoding("packed-write");
            var offset = 0;
            BinaryPrimitives.WriteUInt32BigEndian(destination[offset..], 2);
            offset += sizeof(uint);
            header.WriteTo(WritePartLength(destination, ref offset, headerSize));
            body.CopyTo(WritePartLength(destination, ref offset, body.Length));
            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
    }

    private static Span<byte> WritePartLength(Span<byte> result, scoped ref int offset, int size)
    {
        BinaryPrimitives.WriteUInt32BigEndian(
            result.Slice(offset, sizeof(uint)),
            checked((uint)size)
        );
        var part = result.Slice(offset + sizeof(uint), size);
        offset += sizeof(uint) + size;
        return part;
    }

    private static void WriteEnvelopeHeader(Span<byte> result, int encodedLength)
    {
        result[0] = Version;
        BinaryPrimitives.WriteUInt32BigEndian(
            result.Slice(1, sizeof(uint)),
            checked((uint)(encodedLength - 1 - sizeof(uint)))
        );
    }

    private static void WriteMultipartPayload(
        Span<byte> result,
        int offset,
        IReadOnlyList<Message> parts
    )
    {
        BinaryPrimitives.WriteUInt32BigEndian(
            result.Slice(offset, sizeof(uint)),
            checked((uint)parts.Count)
        );
        offset += sizeof(uint);
        for (var index = 0; index < parts.Count; index++)
        {
            var part = parts[index];
            part.AsReadOnlySpan().CopyTo(WritePartLength(result, ref offset, part.Size));
        }
    }

    private static void WriteMultipartPayload(
        Span<byte> result,
        int offset,
        IReadOnlyList<ReadOnlyMemory<byte>> parts
    )
    {
        BinaryPrimitives.WriteUInt32BigEndian(
            result.Slice(offset, sizeof(uint)),
            checked((uint)parts.Count)
        );
        offset += sizeof(uint);
        for (var index = 0; index < parts.Count; index++)
        {
            var part = parts[index];
            part.Span.CopyTo(WritePartLength(result, ref offset, part.Length));
        }
    }

    internal static bool TryDecodeMultipart(ReadOnlySpan<byte> span, out Message[] parts)
    {
        parts = [];
        if (!TryReadMultipartRanges(span, out var partCount, out var first, out var second, out var ranges))
            return false;

        var decoded = new Message[partCount];
        var created = 0;
        try
        {
            for (var index = 0; index < decoded.Length; index++)
            {
                var offset = index * ZLinkMultipartPayloadView.RangeWidth;
                var (start, length) = ranges is null
                    ? index == 0 ? first : second
                    : (ranges[offset], ranges[offset + 1]);
                decoded[index] = Message.From(span.Slice(start, length));
                created++;
            }

            parts = decoded;
            return true;
        }
        finally
        {
            if (parts.Length == 0)
                for (var index = 0; index < created; index++)
                    decoded[index].Dispose();
        }
    }

    internal static bool TrySliceMultipartPayload(
        ReadOnlyMemory<byte> payload,
        out IReadOnlyList<ReadOnlyMemory<byte>> parts
    )
    {
        parts = [];
        if (!TryReadMultipartRanges(payload.Span, out var count, out var first, out var second, out var ranges))
            return false;
        if (ranges is null)
        {
            var firstPart = payload.Slice(first.Offset, first.Length);
            parts = count == 1 ? [firstPart] : [firstPart, payload.Slice(second.Offset, second.Length)];
            return true;
        }
        var result = new ReadOnlyMemory<byte>[count];
        for (var index = 0; index < count; index++)
        {
            var offset = index * ZLinkMultipartPayloadView.RangeWidth;
            result[index] = payload.Slice(ranges[offset], ranges[offset + 1]);
        }
        parts = result;
        return true;
    }

    internal static bool TryDecodeMultipartView(
        Message frame,
        out ZLinkMultipartPayloadView parts
    )
    {
        parts = default;
        if (!TryReadMultipartRanges(frame.AsReadOnlySpan(), out var count, out var first, out var second, out var ranges))
            return false;
        parts = new ZLinkMultipartPayloadView(frame, count, first, second, ranges);
        return true;
    }

    private static bool TryReadMultipartRanges(
        ReadOnlySpan<byte> span,
        out int count,
        out (int Offset, int Length) first,
        out (int Offset, int Length) second,
        out int[]? ranges
    )
    {
        count = 0;
        first = second = default;
        ranges = null;
        if (span.Length < sizeof(uint))
            return false;

        var declaredCount = BinaryPrimitives.ReadUInt32BigEndian(span);
        if (
            declaredCount == 0
            || declaredCount > int.MaxValue / 2
            || declaredCount > (span.Length - sizeof(uint)) / sizeof(uint)
        )
            return false;
        count = checked((int)declaredCount);
        if (count > ZLinkMultipartPayloadView.InlinePartCount)
            ranges = new int[checked(count * ZLinkMultipartPayloadView.RangeWidth)];
        var offset = sizeof(uint);
        for (var index = 0; index < count; index++)
        {
            if (span.Length - offset < sizeof(uint))
                return false;
            var length = BinaryPrimitives.ReadUInt32BigEndian(span.Slice(offset, sizeof(uint)));
            offset += sizeof(uint);
            if (length > (uint)(span.Length - offset))
                return false;
            var range = (Offset: offset, Length: checked((int)length));
            if (ranges is not null)
            {
                ranges[index * ZLinkMultipartPayloadView.RangeWidth] = range.Offset;
                ranges[index * ZLinkMultipartPayloadView.RangeWidth + 1] = range.Length;
            }
            else if (index == 0)
                first = range;
            else
                second = range;
            offset += checked((int)length);
        }
        if (offset != span.Length)
            return false;

        return true;
    }
}

/// <summary>
/// 21-location-runtime.md#2.4: <c>requestContentReference</c> is
/// <c>inline-v1:{base64url}</c> over <c>A-Z a-z 0-9 - _</c> with no <c>=</c>
/// padding, and no other form is recognized. The same atomic record's
/// <c>requestEncodedSize</c> and <c>requestSha256</c> decide the content's
/// integrity, so the reference carries no checksum segment of its own.
/// </summary>
internal static class ZLinkInlineCreationIntentCodec
{
    private const string Prefix = "inline-v1:";

    internal static string Encode(ReadOnlySpan<byte> payload)
    {
        var encoded = Convert
            .ToBase64String(payload)
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');
        return string.Create(CultureInfo.InvariantCulture, $"{Prefix}{encoded}");
    }

    /// <summary>
    /// Decodes the reference and verifies it against the same record's
    /// <paramref name="expectedSha256"/> and
    /// <paramref name="expectedEncodedSize"/>. A reference outside the
    /// specified form, a length mismatch or a digest mismatch all return
    /// <see langword="false"/>, and the caller must record the creation as
    /// failed without running the factory.
    /// </summary>
    internal static bool TryDecode(
        string reference,
        ReadOnlySpan<byte> expectedSha256,
        long expectedEncodedSize,
        out byte[] payload
    )
    {
        payload = [];
        if (!reference.StartsWith(Prefix, StringComparison.Ordinal))
            return false;
        var encoded = reference.AsSpan(Prefix.Length);
        foreach (var value in encoded)
            if (
                !(
                    value
                    is >= 'A'
                        and <= 'Z'
                        or >= 'a'
                        and <= 'z'
                        or >= '0'
                        and <= '9'
                        or '-'
                        or '_'
                )
            )
                return false;
        if (encoded.Length % 4 == 1)
            return false;
        var padded = encoded
            .ToString()
            .Replace('-', '+')
            .Replace('_', '/')
            .PadRight((encoded.Length + 3) / 4 * 4, '=');
        byte[] decoded;
        try
        {
            decoded = Convert.FromBase64String(padded);
        }
        catch (FormatException)
        {
            return false;
        }
        if (
            decoded.Length != expectedEncodedSize
            || !CryptographicOperations.FixedTimeEquals(SHA256.HashData(decoded), expectedSha256)
        )
            return false;
        payload = decoded;
        return true;
    }
}
