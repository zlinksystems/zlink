// SPDX-License-Identifier: Elastic-2.0

using System.Buffers.Binary;
using Google.Protobuf;

namespace Zlink.Framework.Runtime.Messaging;

internal enum ZLinkRecordKind : byte
{
    Service = 1,
    Channel = 2,
}

internal readonly record struct ZLinkRecordView(Message Message, int HeadLength)
{
    internal int PayloadOffset => ZLinkRecordCodec.PrefixSize + HeadLength;
    internal ReadOnlySpan<byte> Head =>
        Message.AsReadOnlySpan().Slice(ZLinkRecordCodec.PrefixSize, HeadLength);
    internal ReadOnlySpan<byte> Payload => Message.AsReadOnlySpan()[PayloadOffset..];
    internal bool HasPayload { get; init; }
    internal int PayloadLength => Message.Size - PayloadOffset;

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
    )
    {
        if (parts.Count != 1)
        {
            view = default;
            return false;
        }
        return TryRead(parts[0], expected, out view);
    }

    internal static bool TryRead(
        Message message,
        ZLinkRecordKind expected,
        out ZLinkRecordView view
    )
    {
        view = default;
        var bytes = message.AsReadOnlySpan();
        if (bytes.Length < PrefixSize || bytes[0] != (byte)expected)
            return false;
        var headLength = BinaryPrimitives.ReadUInt32BigEndian(bytes[1..]);
        if (headLength > bytes.Length - PrefixSize)
            return false;
        view = new(message, (int)headLength);
        return true;
    }

    internal static Message Allocate(ZLinkRecordKind kind, int headSize, int payloadSize) =>
        Allocate(kind, headSize, payloadSize, out _);

    internal static Message Allocate(
        ZLinkRecordKind kind,
        int headSize,
        int payloadSize,
        out Span<byte> body
    )
    {
        var message = Message.Allocate(checked(PrefixSize + headSize + payloadSize));
        var bytes = message.AsSpan();
        bytes[0] = (byte)kind;
        BinaryPrimitives.WriteUInt32BigEndian(bytes[1..], (uint)headSize);
        body = bytes[PrefixSize..];
        return message;
    }

    internal static Message Encode(
        ZLinkRecordKind kind,
        ReadOnlySpan<byte> head,
        ReadOnlySpan<byte> payload = default
    )
    {
        var message = Allocate(kind, head.Length, payload.Length, out var body);
        head.CopyTo(body);
        payload.CopyTo(body[head.Length..]);
        return message;
    }

    internal static Message Encode(ZLinkRecordKind kind, IMessage head)
    {
        var headSize = head.CalculateSize();
        var message = Allocate(kind, headSize, 0, out var body);
        try
        {
            head.WriteTo(body);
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
