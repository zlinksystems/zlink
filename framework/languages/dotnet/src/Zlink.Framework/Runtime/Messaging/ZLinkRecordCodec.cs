// SPDX-License-Identifier: Elastic-2.0

using System.Buffers.Binary;
using Google.Protobuf;

namespace Zlink.Framework.Runtime.Messaging;

internal enum ZLinkRecordKind : byte
{
    Service = 1,
    Channel = 2,
}

internal readonly record struct ZLinkRecordView(Message Message, int HeadLength, int PayloadLength)
{
    internal int PayloadOffset => ZLinkRecordCodec.PrefixSize + HeadLength;
    internal ReadOnlySpan<byte> Head =>
        Message.AsReadOnlySpan().Slice(ZLinkRecordCodec.PrefixSize, HeadLength);
    internal ReadOnlySpan<byte> Payload => Message.AsReadOnlySpan()[PayloadOffset..];
    internal bool HasPayload { get; init; }

    internal ZLinkMultipartPayloadView AsChannelPayload() =>
        new(
            Message,
            2,
            (ZLinkRecordCodec.PrefixSize, HeadLength),
            (PayloadOffset, PayloadLength),
            null
        );
}

internal static class ZLinkRecordCodec
{
    internal const int PrefixSize = 1 + sizeof(uint);

    internal static bool TryRead(
        IReadOnlyList<Message> parts,
        ZLinkRecordKind expected,
        out ZLinkRecordView view
    ) => TryRead(parts, expected, out view, out _, out _);

    internal static bool TryRead(
        IReadOnlyList<Message> parts,
        ZLinkRecordKind expected,
        out ZLinkRecordView view,
        out ReadOnlySpan<byte> head,
        out ReadOnlySpan<byte> payload
    )
    {
        if (parts.Count != 1)
        {
            view = default;
            head = default;
            payload = default;
            return false;
        }
        return TryRead(parts[0], expected, out view, out head, out payload);
    }

    internal static bool TryRead(
        Message message,
        ZLinkRecordKind expected,
        out ZLinkRecordView view
    ) => TryRead(message, expected, out view, out _, out _);

    internal static bool TryRead(
        Message message,
        ZLinkRecordKind expected,
        out ZLinkRecordView view,
        out ReadOnlySpan<byte> head,
        out ReadOnlySpan<byte> payload
    )
    {
        view = default;
        head = default;
        payload = default;
        var bytes = message.AsReadOnlySpan();
        if (bytes.Length < PrefixSize || bytes[0] != (byte)expected)
            return false;
        var headLength = BinaryPrimitives.ReadUInt32BigEndian(bytes[1..]);
        if (headLength > bytes.Length - PrefixSize)
            return false;
        var headSize = (int)headLength;
        head = bytes.Slice(PrefixSize, headSize);
        payload = bytes[(PrefixSize + headSize)..];
        view = new(message, headSize, payload.Length);
        return true;
    }

    internal static Message Allocate(ZLinkRecordKind kind, int headSize, int payloadSize)
    {
        var message = Message.Allocate(checked(PrefixSize + headSize + payloadSize));
        var bytes = message.AsSpan();
        bytes[0] = (byte)kind;
        BinaryPrimitives.WriteUInt32BigEndian(bytes[1..], (uint)headSize);
        return message;
    }

    internal static Message Encode(
        ZLinkRecordKind kind,
        ReadOnlySpan<byte> head,
        ReadOnlySpan<byte> payload = default
    )
    {
        var message = Message.Allocate(checked(PrefixSize + head.Length + payload.Length));
        var bytes = message.AsSpan();
        bytes[0] = (byte)kind;
        BinaryPrimitives.WriteUInt32BigEndian(bytes[1..], (uint)head.Length);
        head.CopyTo(bytes[PrefixSize..]);
        payload.CopyTo(bytes[(PrefixSize + head.Length)..]);
        return message;
    }

    internal static Message Encode(ZLinkRecordKind kind, IMessage head)
    {
        var headSize = head.CalculateSize();
        var message = Allocate(kind, headSize, 0);
        try
        {
            head.WriteTo(message.AsSpan()[PrefixSize..]);
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    internal static Message Encode(ZLinkRecordKind kind, IReadOnlyList<Message> segments)
    {
        ValidateSegments(segments.Count);
        return Encode(
            kind,
            segments[0].AsReadOnlySpan(),
            segments.Count == 2 ? segments[1].AsReadOnlySpan() : default
        );
    }

    internal static Message EncodeService(IReadOnlyList<ReadOnlyMemory<byte>> segments)
    {
        ValidateSegments(segments.Count);
        return Encode(
            ZLinkRecordKind.Service,
            segments[0].Span,
            segments.Count == 2 ? segments[1].Span : default
        );
    }

    private static void ValidateSegments(int count)
    {
        if (count is < 1 or > 2)
            throw new ArgumentException(
                "A record requires one head and permits at most one payload."
            );
    }
}
