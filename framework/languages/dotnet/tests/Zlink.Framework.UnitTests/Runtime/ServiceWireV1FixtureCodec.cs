using System.Buffers.Binary;
using System.Text;
using Systems.Zlink.Framework.Runtime.Protocol;
using ApplicationRecord = Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec.ApplicationRecord;
using DecodeError = Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec.DecodeError;
using ReplyRecord = Zlink.Framework.Runtime.Service.ZLinkServiceWireCodec.ReplyRecord;

namespace Zlink.Framework.UnitTests;

// This codec supports the pinned v1 binary fixtures and is excluded from the runtime.
internal static class ServiceWireV1FixtureCodec
{
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static byte[] EncodeApplication(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        bool hasMetadata
    )
    {
        var channelLength = PrepareApplication(command, correlation, channelName);
        var bytes = new byte[ApplicationLength(correlation, channelLength)];
        WriteApplication(bytes, command, correlation, channelName, channelLength, hasMetadata);
        return bytes;
    }

    internal static Message EncodeApplicationMessage(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        bool hasMetadata
    )
    {
        var channelLength = PrepareApplication(command, correlation, channelName);
        var message = Message.Allocate(ApplicationLength(correlation, channelLength));
        try
        {
            WriteApplication(
                message.AsSpan(),
                command,
                correlation,
                channelName,
                channelLength,
                hasMetadata
            );
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    private static int PrepareApplication(
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName
    )
    {
        var request =
            command
            is ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelRequest;
        var channel =
            command
            is ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest;
        if (
            command
            is not (
                ServiceWireConstants.Command.NodeSend
                or ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
            )
        )
            throw new ArgumentOutOfRangeException(nameof(command));
        if (request != (correlation != 0))
            throw new ArgumentOutOfRangeException(nameof(correlation));

        return channel
            ? TextLength(channelName ?? throw new ArgumentNullException(nameof(channelName)))
            : 0;
    }

    private static int ApplicationLength(ulong correlation, int channelLength) =>
        5 + (correlation != 0 ? sizeof(ulong) : 0) + channelLength;

    private static void WriteApplication(
        Span<byte> bytes,
        ServiceWireConstants.Command command,
        ulong correlation,
        string? channelName,
        int channelLength,
        bool hasMetadata
    )
    {
        WritePrefix(
            bytes,
            command,
            hasMetadata ? ServiceWireConstants.Flag.Metadata : ServiceWireConstants.Flag.None
        );
        var offset = 5;
        if (correlation != 0)
        {
            BinaryPrimitives.WriteUInt64BigEndian(bytes[offset..], correlation);
            offset += sizeof(ulong);
        }
        if (channelLength != 0)
            WriteText(bytes.Slice(offset, channelLength), channelName!);
    }

    internal static byte[] EncodeReply(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail = default
    )
    {
        var bytes = new byte[PrepareReply(correlation, terminalResult, failureCode, tail.Length)];
        WriteReply(bytes, correlation, terminalResult, failureCode, tail);
        return bytes;
    }

    internal static Message EncodeReplyMessage(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail = default
    )
    {
        var message = Message.Allocate(
            PrepareReply(correlation, terminalResult, failureCode, tail.Length)
        );
        try
        {
            WriteReply(message.AsSpan(), correlation, terminalResult, failureCode, tail);
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    private static int PrepareReply(
        ulong correlation,
        int terminalResult,
        uint failureCode,
        int tailLength
    )
    {
        if (correlation == 0)
            throw new ArgumentOutOfRangeException(nameof(correlation));
        //  Schema terminal-failure-integrity (service-wire-v1.schema.json):
        //  never wire-encode a terminal/failure pair the schema forbids.
        if (
            terminalResult < 0
            || !ServiceWireConstants.ValidTerminalFailure((uint)terminalResult, failureCode)
        )
            throw new ArgumentException(
                $"The reply terminal/failure pair {terminalResult}+{failureCode} "
                    + "violates the service wire schema.",
                nameof(failureCode)
            );

        return checked(5 + sizeof(ulong) + sizeof(uint) + sizeof(uint) + tailLength);
    }

    private static void WriteReply(
        Span<byte> bytes,
        ulong correlation,
        int terminalResult,
        uint failureCode,
        ReadOnlySpan<byte> tail
    )
    {
        //  service-wire-v1.schema.json: reply(20).tail -> `request-specific-tail`,
        //  a conditional-union with NO `bodyLengthType`, so the selected case's
        //  fields are written INLINE right after failureCode. There is no u16
        //  tail length on the wire; an empty tail yields exactly 21 bytes.
        //  (Contrast `actor-join-reply-tail` / `actor-create-terminal`, which do
        //  declare `bodyLengthType: u16` and carry their own inner prefix.)
        WritePrefix(bytes, ServiceWireConstants.Command.Reply, ServiceWireConstants.Flag.None);
        var span = bytes[5..];
        BinaryPrimitives.WriteUInt64BigEndian(span, correlation);
        BinaryPrimitives.WriteInt32BigEndian(span[8..], terminalResult);
        BinaryPrimitives.WriteUInt32BigEndian(span[12..], failureCode);
        tail.CopyTo(span[16..]);
    }

    private static int TextLength(string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(value);
        if (value.Contains('\0'))
            throw new ArgumentException("Text must not contain NUL.", nameof(value));
        var count = StrictUtf8.GetByteCount(value);
        if (count is 0 or > byte.MaxValue)
            throw new ArgumentOutOfRangeException(nameof(value));
        return count + 1;
    }

    private static void WriteText(Span<byte> bytes, string value)
    {
        bytes[0] = checked((byte)(bytes.Length - 1));
        StrictUtf8.GetBytes(value, bytes[1..]);
    }

    private static void WritePrefix(
        Span<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags
    )
    {
        bytes[0] = ServiceWireConstants.Magic0;
        bytes[1] = ServiceWireConstants.Magic1;
        bytes[2] = ServiceWireConstants.WireMajor;
        bytes[3] = (byte)command;
        bytes[4] = (byte)flags;
    }

    internal static bool TryDecodeApplication(
        ReadOnlySpan<byte> bytes,
        out ApplicationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!ReadFixtureHeader(bytes, out var command, out var flags, out error))
            return false;
        return TryDecodeApplication(bytes, command, flags, out record, out error);
    }

    internal static bool TryDecodeApplication(
        ReadOnlySpan<byte> bytes,
        ServiceWireConstants.Command command,
        ServiceWireConstants.Flag flags,
        out ApplicationRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (
            command
            is not (
                ServiceWireConstants.Command.NodeSend
                or ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
            )
        )
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if ((flags & ~ServiceWireConstants.Flag.Metadata) != 0)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }

        var offset = 5;
        var request =
            command
            is ServiceWireConstants.Command.NodeRequest
                or ServiceWireConstants.Command.ChannelRequest;
        ulong correlation = 0;
        if (request)
        {
            if (bytes.Length - offset < sizeof(ulong))
            {
                error = DecodeError.TruncatedField;
                return false;
            }
            correlation = BinaryPrimitives.ReadUInt64BigEndian(bytes[offset..]);
            offset += sizeof(ulong);
            if (correlation == 0)
            {
                error = DecodeError.InvalidField;
                return false;
            }
        }

        string? channelName = null;
        if (
            command
            is ServiceWireConstants.Command.ChannelSend
                or ServiceWireConstants.Command.ChannelRequest
        )
        {
            if (!TryDecodeText(bytes[offset..], out channelName, out var consumed, out error))
                return false;
            offset += consumed;
        }

        if (offset != bytes.Length)
        {
            error = DecodeError.TrailingByte;
            return false;
        }

        record = new ApplicationRecord(
            command,
            correlation,
            channelName,
            (flags & ServiceWireConstants.Flag.Metadata) != 0
        );
        error = DecodeError.None;
        return true;
    }

    internal static bool TryDecodeReply(
        ReadOnlySpan<byte> bytes,
        out ReplyRecord record,
        out DecodeError error
    )
    {
        record = default;
        if (!ReadFixtureHeader(bytes, out var command, out var flags, out error))
            return false;
        if (command != ServiceWireConstants.Command.Reply)
        {
            error = DecodeError.UnknownCommand;
            return false;
        }
        if (flags != ServiceWireConstants.Flag.None)
        {
            error = DecodeError.ForbiddenFlag;
            return false;
        }
        if (bytes.Length < 21)
        {
            error = DecodeError.TruncatedField;
            return false;
        }

        var span = bytes[5..];
        var correlation = BinaryPrimitives.ReadUInt64BigEndian(span);
        var terminalResult = BinaryPrimitives.ReadInt32BigEndian(span[8..]);
        var failureCode = BinaryPrimitives.ReadUInt32BigEndian(span[12..]);
        if (correlation == 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        //  Schema terminal-failure-integrity (spec 51:43-47): reject replies
        //  whose terminal/failure-code pair is outside the generated table —
        //  unknown or mismatched pairs are a protocol error before dispatch.
        if (
            !ServiceWireConstants.ValidTerminalFailure(unchecked((uint)terminalResult), failureCode)
        )
        {
            error = DecodeError.InvalidField;
            return false;
        }
        record = new ReplyRecord(correlation, terminalResult, failureCode, span[16..].ToArray());
        error = DecodeError.None;
        return true;
    }

    internal static bool TryDecodeReplyIntegrityViolation(
        ReadOnlySpan<byte> bytes,
        out ReplyRecord synthesized
    )
    {
        synthesized = default;
        if (
            !ReadFixtureHeader(bytes, out var command, out var flags, out _)
            || command != ServiceWireConstants.Command.Reply
            || flags != ServiceWireConstants.Flag.None
            || bytes.Length < 21
        )
            return false;
        var span = bytes[5..];
        var correlation = BinaryPrimitives.ReadUInt64BigEndian(span);
        var terminalResult = BinaryPrimitives.ReadInt32BigEndian(span[8..]);
        var failureCode = BinaryPrimitives.ReadUInt32BigEndian(span[12..]);
        if (
            correlation == 0
            || ServiceWireConstants.ValidTerminalFailure(
                unchecked((uint)terminalResult),
                failureCode
            )
        )
            return false;
        synthesized = new ReplyRecord(
            correlation,
            104,
            (uint)ServiceWireConstants.FrameworkErrorCode.RequestProtocolError,
            Array.Empty<byte>()
        );
        return true;
    }

    private static bool ReadFixtureHeader(
        ReadOnlySpan<byte> bytes,
        out ServiceWireConstants.Command command,
        out ServiceWireConstants.Flag flags,
        out DecodeError error
    )
    {
        command = default;
        flags = default;
        if (bytes.Length < 5)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        if (bytes[0] != ServiceWireConstants.Magic0 || bytes[1] != ServiceWireConstants.Magic1)
        {
            error = DecodeError.InvalidMagic;
            return false;
        }
        if (bytes[2] != ServiceWireConstants.WireMajor)
        {
            error = DecodeError.UnsupportedVersion;
            return false;
        }

        command = (ServiceWireConstants.Command)bytes[3];
        flags = (ServiceWireConstants.Flag)bytes[4];
        error = DecodeError.None;
        return true;
    }

    private static bool TryDecodeText(
        ReadOnlySpan<byte> bytes,
        out string value,
        out int consumed,
        out DecodeError error
    )
    {
        value = string.Empty;
        consumed = 0;
        if (bytes.Length < 1)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        var count = bytes[0];
        if (count == 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        if (bytes.Length < count + 1)
        {
            error = DecodeError.TruncatedField;
            return false;
        }
        var content = bytes.Slice(1, count);
        if (content.IndexOf((byte)0) >= 0)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        try
        {
            value = StrictUtf8.GetString(content);
        }
        catch (DecoderFallbackException)
        {
            error = DecodeError.InvalidField;
            return false;
        }
        consumed = count + 1;
        error = DecodeError.None;
        return true;
    }
}
