#if ZLINK_DOTNET_LADDER_L2P
using System.Buffers.Binary;
using System.Text;
using Systems.Zlink;
using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.Runtime.Messaging;

namespace WithGrpcBench.Client;

// #4350 L2P prototype: same wire bytes as ZLinkClientCallCodec.CreateEnvelope +
// ZLinkEnvelopeCodec.EncodeHeader(header, "application/x-protobuf") for the bench's
// fixed Command and Request headers, without the per-send header object, proto object and
// string allocations. Envelope header contract (protobuf ChannelHeader fields) is unchanged.
internal static class L2PreparedHeaders
{
    private const string ContentType = "application/x-protobuf";
    private const string Channel = "bench";
    private const string MessageName = "BenchPayload";

    // Command header content is identical for every send (no correlation, deadline, flow).
    private static readonly byte[] CommandBytes = BuildFixedBytes(ZLinkMessageKind.Command);

    // Request header = fixed prefix (fields 1-4) + correlation_id (5) + deadline (6).
    private static readonly byte[] RequestPrefix = BuildFixedBytes(ZLinkMessageKind.Request);

    private static byte[] BuildFixedBytes(ZLinkMessageKind kind)
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(TimeProvider.System, kind, Channel, MessageName) with { CorrelationId = null };
        using var message = ZLinkEnvelopeCodec.EncodeHeader(header, ContentType);
        return message.AsSpan().ToArray();
    }

    public static Message Command() => Message.From(CommandBytes);

    // Command() with the original (unprepared) path, for byte comparison tests.
    public static byte[] CommandPrefixForTest() => CommandBytes;

    public static Message Request(TimeProvider timeProvider, TimeSpan? timeout)
    {
        // Longest header tail: 2 + 16 hex digits (long) + 2 + 35-char deadline.
        Span<byte> tail = stackalloc byte[2 + 16 + 2 + 40];
        var n = 0;
        var correlation = ZlinkStreamCorrelation.NextValue();
        // Convert.ToString(long, 16) is lowercase hex without leading zeros.
        Span<byte> hex = stackalloc byte[16];
        var digits = 0;
        var v = (ulong)correlation;
        do
        {
            hex[digits++] = (byte)"0123456789abcdef"[(int)(v & 0xF)];
            v >>= 4;
        } while (v != 0);
        tail[n++] = 0x2A; // field 5, wire type 2
        tail[n++] = (byte)digits;
        for (var i = digits - 1; i >= 0; i--)
            tail[n++] = hex[i];
        if (timeout is { } value)
        {
            var deadline = timeProvider.GetUtcNow().Add(value);
            Span<byte> text = stackalloc byte[40];
            var length = FormatDeadline(deadline, text);
            tail[n++] = 0x32; // field 6, wire type 2
            tail[n++] = (byte)length;
            text[..length].CopyTo(tail[n..]);
            n += length;
        }
        var message = Message.Allocate(RequestPrefix.Length + n);
        var destination = message.AsSpan();
        RequestPrefix.CopyTo(destination);
        tail[..n].CopyTo(destination[RequestPrefix.Length..]);
        return message;
    }

    // Mirrors ZLinkEnvelopeCodec.FormatHeaderDeadline: ISO-8601 round trip with the
    // fraction trimmed of trailing zeros (and dropped when zero), then the +hh:mm offset.
    internal static int FormatDeadline(DateTimeOffset deadline, Span<byte> destination)
    {
        Span<char> roundTrip = stackalloc char[40];
        deadline.TryFormat(roundTrip, out var written, "O", System.Globalization.CultureInfo.InvariantCulture);
        // "yyyy-MM-ddTHH:mm:ss.fffffff+hh:mm" (33 chars)
        var fraction = roundTrip.Slice(20, 7);
        var digits = 7;
        while (digits > 0 && fraction[digits - 1] == '0')
            digits--;
        var n = 0;
        for (var i = 0; i < 19; i++)
            destination[n++] = (byte)roundTrip[i];
        if (digits > 0)
        {
            destination[n++] = (byte)'.';
            for (var i = 0; i < digits; i++)
                destination[n++] = (byte)fraction[i];
        }
        for (var i = 27; i < written; i++)
            destination[n++] = (byte)roundTrip[i];
        return n;
    }
}
#endif
