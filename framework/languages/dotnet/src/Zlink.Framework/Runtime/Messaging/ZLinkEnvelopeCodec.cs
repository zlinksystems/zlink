using System.Buffers;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Systems.Zlink.Stream.Connector.Runtime.Protocol;
using Zlink.Framework.Contracts.Messaging;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;
using ProtoChannelHeader = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelHeader;
using ProtoChannelKind = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.ChannelKind;
using ProtoFlowOrigin = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.FlowOrigin;
using ProtoMetadataEntry = Zlink.Framework.Runtime.Protocol.ChannelHeaderV1.MetadataEntry;

namespace Zlink.Framework.Runtime.Messaging;

internal readonly struct ZLinkMultipartPayloadView
{
    internal const int InlinePartCount = 2;
    internal const int RangeWidth = 2;
    private readonly Message _frame;
    private readonly int _offset;
    private readonly (int Offset, int Length) _first;
    private readonly (int Offset, int Length) _second;
    private readonly int[]? _ranges;

    internal ZLinkMultipartPayloadView(Message frame, int[] ranges)
        : this(
            frame,
            ranges.Length / RangeWidth,
            ranges.Length >= RangeWidth ? (ranges[0], ranges[1]) : default,
            ranges.Length >= InlinePartCount * RangeWidth ? (ranges[2], ranges[3]) : default,
            ranges.Length > InlinePartCount * RangeWidth ? ranges : null
        ) { }

    internal ZLinkMultipartPayloadView(
        Message frame,
        int count,
        (int Offset, int Length) first,
        (int Offset, int Length) second,
        int[]? ranges,
        int offset = 0
    )
    {
        _frame = frame;
        _offset = offset;
        Count = count;
        _first = first;
        _second = second;
        _ranges = ranges;
    }

    internal readonly int Count { get; }

    internal ReadOnlySpan<byte> FrameSpan => _frame.AsReadOnlySpan()[_offset..];

    internal readonly ReadOnlySpan<byte> GetSpan(int index)
    {
        var range = GetRange(index);
        return _frame.AsReadOnlySpan().Slice(_offset + range.Offset, range.Length);
    }

    internal ReadOnlyMemory<byte> GetMemory(int index)
    {
        return GetSpan(index).ToArray();
    }

    internal readonly IReadOnlyList<Message> RetainMessages()
    {
        var result = new Message[Count];
        var created = 0;
        try
        {
            for (; created < result.Length; created++)
                result[created] = Message.From(GetSpan(created));
            return result;
        }
        catch
        {
            for (var index = 0; index < created; index++)
                result[index].Dispose();
            throw;
        }
    }

    private readonly (int Offset, int Length) GetRange(int index)
    {
        if ((uint)index >= (uint)Count)
            throw new ArgumentOutOfRangeException(nameof(index));
        return _ranges is { } ranges ? (ranges[index * RangeWidth], ranges[index * RangeWidth + 1])
            : index == 0 ? _first
            : _second;
    }
}

internal enum ZLinkMessageKind
{
    Request = 1,
    Response = 2,
    Command = 3,
    Publish = 4,
    Error = 5,
}

internal sealed record ZLinkEnvelopeHeader(
    ZLinkMessageKind Kind,
    string ChannelName,
    string MessageName,
    string ContentType,
    string? CorrelationId,
    DateTimeOffset? Deadline,
    string? Topic,
    string? ErrorCode,
    string? ErrorMessage,
    string? Source = null
)
{
    internal ZLinkEnvelopeCodec.PreparedEncoding? Encoding { get; init; }

    internal string? DeadlineText { get; init; }

    public string? FlowId { get; set; }

    public ZLinkFlowOrigin? FlowOrigin { get; set; }

    public IReadOnlyDictionary<string, string>? Metadata { get; init; }
}

internal sealed class ZLinkEnvelopeProtocolException(ZLinkEnvelopeHeader header, string message)
    : InvalidOperationException(message)
{
    public ZLinkEnvelopeHeader Header { get; } = header;
}

internal static class ZLinkEnvelopeCodec
{
    private const int MaximumCorrelationIdBytes = 64;
    public static string DefaultContentType => ZLinkMessage.DefaultContentType;

    public static IReadOnlyList<Message> EncodeParts(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeParts(in write, body, bodyType, codecs);
    }

    internal static IReadOnlyList<Message> EncodeParts(
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            in header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        var bodyMessage = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        try
        {
            return ZLinkMessageParts.Create(EncodeHeader(in header, contentType), bodyMessage);
        }
        catch
        {
            bodyMessage.Dispose();
            throw;
        }
    }

    private static IZLinkMessageSerializer? ResolveEnvelopeSerializer(
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        ref Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs,
        ref string contentType
    )
    {
        if (
            body is not null and not Message and not ZLinkMessage
            && header.Encoding is { BodyType: { } preparedType } prepared
        )
        {
            bodyType = preparedType;
            return prepared.Serializer;
        }

        return ResolveBodySerializer(body, bodyType, codecs, out contentType);
    }

    internal static ZLinkMultipartPayloadView DecodeChannelRecord(IReadOnlyList<Message> parts)
    {
        if (!ZLinkRecordCodec.TryRead(parts, ZLinkRecordKind.Channel, out var record))
            throw MissingHeader();
        return record.AsChannelPayload();
    }

    internal static ZLinkMultipartPayloadView DecodeChannelRecord(Message part)
    {
        if (!ZLinkRecordCodec.TryRead(part, ZLinkRecordKind.Channel, out var record))
            throw MissingHeader();
        return record.AsChannelPayload();
    }

    internal static IReadOnlyList<Message> EncodeChannelRecord(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeChannelRecord(in write, body, bodyType, codecs);
    }

    internal static IReadOnlyList<Message> EncodeChannelRecord(
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var message = EncodeChannelRecordMessage(in header, body, bodyType, codecs);
        return [message];
    }

    internal static Message EncodeChannelRecordMessage(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeChannelRecordMessage(in write, body, bodyType, codecs);
    }

    internal static Message EncodeChannelRecordMessage(
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            in header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        if (bodyType is null || (body is null && bodyType != typeof(ZLinkMessage)))
            return WriteChannelRecord(PrepareHeader(in header, contentType), default);

        if (body is Message raw && bodyType == typeof(Message))
        {
            ZLinkMessageParts.ThrowIfClosedApplicationMessage(raw, nameof(body));
            return WriteChannelRecord(PrepareHeader(in header, contentType), raw.AsReadOnlySpan());
        }

        if (serializer is null && bodyType != typeof(ZLinkMessage) && bodyType != typeof(Message))
        {
            using var json = ZLinkFrameworkJsonPayloadCodec.SerializePooled(body, bodyType);
            return WriteChannelRecord(PrepareHeader(in header, contentType), json.WrittenSpan);
        }

        using var encoded = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        return WriteChannelRecord(PrepareHeader(in header, contentType), encoded.AsReadOnlySpan());
    }

    private static Message WriteChannelRecord(EncodedHeader head, ReadOnlySpan<byte> payload)
    {
        using (head)
        {
            var headSize = head.Size;
            var message = ZLinkRecordCodec.Allocate(
                ZLinkRecordKind.Channel,
                headSize,
                payload.Length
            );
            try
            {
                var bytes = message.AsSpan()[ZLinkRecordCodec.PrefixSize..];
                head.WriteTo(bytes[..headSize]);
                payload.CopyTo(bytes[headSize..]);
                return message;
            }
            catch
            {
                message.Dispose();
                throw;
            }
        }
    }

    internal static Message? AttachRouteMetadata(
        ref IReadOnlyList<Message> parts,
        Pb.MetadataFrame? encodedMetadata
    )
    {
        ZLinkMeshMetadataCodec.ValidateWireMetadata(encodedMetadata);
        var header = ProjectRouteMetadata(parts, encodedMetadata);
        if (header is null)
            return null;
        var projected = parts.ToArray();
        var encoded = Message.From(header.ToByteArray());
        projected[0] = encoded;
        parts = projected;
        return encoded;
    }

    internal static long MeasureRouteMetadataSizeDelta(
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? encodedMetadata
    ) =>
        ProjectRouteMetadata(parts, encodedMetadata) is { } header
            ? header.CalculateSize() - parts[0].Size
            : 0;

    private static ProtoChannelHeader? ProjectRouteMetadata(
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? encodedMetadata
    )
    {
        if (encodedMetadata is null)
            return null;

        var header = ProtoChannelHeader.Parser.ParseFrom(parts[0].AsReadOnlySpan());
        header.Metadata.Clear();
        foreach (var entry in encodedMetadata.Items)
            header.Metadata.Add(new ProtoMetadataEntry { Key = entry.Key, Value = entry.Value });
        return header;
    }

    public static Message EncodeHeader(ZLinkEnvelopeHeader header) =>
        EncodeHeader(header, header.ContentType);

    // contentType overrides header.ContentType so EncodeParts does not need a
    // record clone just to stamp the resolved serializer's content type.
    public static Message EncodeHeader(ZLinkEnvelopeHeader header, string contentType)
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeHeader(in write, contentType);
    }

    internal static Message EncodeHeader(in ZLinkEnvelopeHeaderWrite header) =>
        EncodeHeader(in header, header.ContentType);

    internal static Message EncodeHeader(in ZLinkEnvelopeHeaderWrite header, string contentType)
    {
        using var encoded = PrepareHeader(in header, contentType);
        var message = Message.Allocate(encoded.Size);
        try
        {
            encoded.WriteTo(message.AsSpan());
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
        }
    }

    internal delegate TResult MultipartPayloadWriter<in TState, out TResult>(
        TState state,
        EncodedHeader header,
        ReadOnlySpan<byte> body
    );

    internal static Message EncodeMultipart(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    ) =>
        WriteMultipart<object?, Message>(
            header,
            body,
            bodyType,
            codecs,
            null,
            static (_, encodedHeader, payload) =>
                ZLinkApplicationPayloadEnvelopeCodec.EncodeMultipartPayloadMessage(
                    encodedHeader,
                    payload
                )
        );

    internal static TResult WriteMultipart<TState, TResult>(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs,
        TState state,
        MultipartPayloadWriter<TState, TResult> write
    )
    {
        var writeHeader = ZLinkEnvelopeHeaderWrite.From(header);
        return WriteMultipart(in writeHeader, body, bodyType, codecs, state, write);
    }

    internal static TResult WriteMultipart<TState, TResult>(
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs,
        TState state,
        MultipartPayloadWriter<TState, TResult> write
    )
    {
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            in header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        if (body is null && bodyType != typeof(ZLinkMessage) || bodyType is null)
            return WriteMultipartWithHeader(
                in header,
                contentType,
                state,
                write,
                ReadOnlySpan<byte>.Empty
            );

        if (serializer is null && bodyType != typeof(Message) && bodyType != typeof(ZLinkMessage))
        {
            using var payload = ZLinkFrameworkJsonPayloadCodec.SerializePooled(body, bodyType);
            return WriteMultipartWithHeader(
                in header,
                contentType,
                state,
                write,
                payload.WrittenSpan
            );
        }

        using var bodyMessage = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        return WriteMultipartWithHeader(
            in header,
            contentType,
            state,
            write,
            bodyMessage.AsReadOnlySpan()
        );
    }

    private static TResult WriteMultipartWithHeader<TState, TResult>(
        in ZLinkEnvelopeHeaderWrite header,
        string contentType,
        TState state,
        MultipartPayloadWriter<TState, TResult> write,
        ReadOnlySpan<byte> payload
    )
    {
        using var encoded = PrepareHeader(in header, contentType);
        return write(state, encoded, payload);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static EncodedHeader PrepareHeader(
        in ZLinkEnvelopeHeaderWrite header,
        string contentType
    )
    {
        var flow = ZLinkFlowContext.Current;
        var flowId = header.FlowId ?? flow?.FlowId;
        var flowOrigin = header.FlowOrigin ?? flow?.Origin;
        var prepared = header.Encoding;
        var prefix = prepared?.Find(in header, contentType);

        int channelBytes = 0;
        int messageBytes = 0;
        int contentTypeBytes = 0;
        int size;
        if (prefix is not null)
        {
            size = prefix.Length;
        }
        else
        {
            channelBytes = ValidateAndCountWriteString(in header, header.ChannelName);
            messageBytes = ValidateAndCountWriteString(in header, header.MessageName);
            if (!ReferenceEquals(header.ContentType, contentType))
                _ = ValidateAndCountWriteString(in header, header.ContentType);
            contentTypeBytes = ValidateAndCountWriteString(in header, contentType);
            if (!IsValidMessageKind(header.Kind))
                throw new ZLinkEnvelopeProtocolException(
                    header.ToHeader(),
                    "ZLink envelope message kind is invalid."
                );

            size = 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)header.Kind);
            if (channelBytes > 0)
                size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)channelBytes) + channelBytes;
            if (messageBytes > 0)
                size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)messageBytes) + messageBytes;
            if (contentTypeBytes > 0)
                size +=
                    1
                    + ZLinkEnvelopeHeaderWire.VarintSize((uint)contentTypeBytes)
                    + contentTypeBytes;
        }

        var correlationBytes = ValidateAndCountWriteString(in header, header.CorrelationId);
        if (header.CorrelationId is not null)
        {
            if (!IsValidCorrelationId(header.CorrelationId))
                throw new ZLinkEnvelopeProtocolException(
                    header.ToHeader(),
                    "ZLink envelope correlation id must be 1..64 ASCII characters."
                );
            size +=
                1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)correlationBytes) + correlationBytes;
        }

        int deadlineBytes = 0;
        if (header.DeadlineText is not null)
        {
            deadlineBytes = ValidateAndCountWriteString(in header, header.DeadlineText);
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)deadlineBytes) + deadlineBytes;
        }
        else if (header.Deadline is { } deadline)
        {
            deadlineBytes = ZLinkEnvelopeHeaderWire.MeasureDeadlineUtf8(deadline);
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)deadlineBytes) + deadlineBytes;
        }

        var topicBytes = ValidateAndCountWriteString(in header, header.Topic);
        var errorCodeBytes = ValidateAndCountWriteString(in header, header.ErrorCode);
        var errorMessageBytes = ValidateAndCountWriteString(in header, header.ErrorMessage);
        var sourceBytes = ValidateAndCountWriteString(in header, header.Source);
        var flowIdBytes = ValidateAndCountWriteString(in header, flowId);

        if (header.ErrorCode is not null)
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)errorCodeBytes) + errorCodeBytes;
        if (header.ErrorMessage is not null)
            size +=
                1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)errorMessageBytes) + errorMessageBytes;
        if (flowId is not null)
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)flowIdBytes) + flowIdBytes;
        if (flowOrigin is { } origin)
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)origin);
        if (header.Source is not null)
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)sourceBytes) + sourceBytes;
        if (header.Topic is not null)
            size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)topicBytes) + topicBytes;

        if (header.Metadata is { Count: > 0 } metadata)
        {
            var remaining = ServiceWireValidator.BOUNDS.metadataBytes;
            if (metadata is Dictionary<string, string> metaDict)
            {
                foreach (var pair in metaDict)
                {
                    var key = pair.Key;
                    var value = pair.Value;
                    if (string.IsNullOrEmpty(key) || value is null)
                        throw new ZLinkEnvelopeProtocolException(
                            header.ToHeader(),
                            "ZLink envelope metadata keys must be non-empty."
                        );
                    var keyBytes = ValidateAndCountWriteString(in header, key);
                    var valueBytes = ValidateAndCountWriteString(in header, value);
                    if (
                        !ZLinkMeshMetadataCodec.TryAddChannelHeaderEntry(
                            ref remaining,
                            keyBytes,
                            valueBytes
                        )
                    )
                        throw new ZLinkEnvelopeProtocolException(
                            header.ToHeader(),
                            $"ZLink envelope metadata exceeds the {ServiceWireValidator.BOUNDS.metadataBytes}-byte limit."
                        );
                    var entrySize =
                        (
                            keyBytes > 0
                                ? 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)keyBytes) + keyBytes
                                : 0
                        )
                        + (
                            valueBytes > 0
                                ? 1
                                    + ZLinkEnvelopeHeaderWire.VarintSize((uint)valueBytes)
                                    + valueBytes
                                : 0
                        );
                    size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)entrySize) + entrySize;
                }
            }
            else
                foreach (var (key, value) in metadata)
                {
                    if (string.IsNullOrEmpty(key) || value is null)
                        throw new ZLinkEnvelopeProtocolException(
                            header.ToHeader(),
                            "ZLink envelope metadata keys must be non-empty."
                        );
                    var keyBytes = ValidateAndCountWriteString(in header, key);
                    var valueBytes = ValidateAndCountWriteString(in header, value);
                    if (
                        !ZLinkMeshMetadataCodec.TryAddChannelHeaderEntry(
                            ref remaining,
                            keyBytes,
                            valueBytes
                        )
                    )
                        throw new ZLinkEnvelopeProtocolException(
                            header.ToHeader(),
                            $"ZLink envelope metadata exceeds the {ServiceWireValidator.BOUNDS.metadataBytes}-byte limit."
                        );
                    var entrySize =
                        (
                            keyBytes > 0
                                ? 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)keyBytes) + keyBytes
                                : 0
                        )
                        + (
                            valueBytes > 0
                                ? 1
                                    + ZLinkEnvelopeHeaderWire.VarintSize((uint)valueBytes)
                                    + valueBytes
                                : 0
                        );
                    size += 1 + ZLinkEnvelopeHeaderWire.VarintSize((uint)entrySize) + entrySize;
                }
        }

        var hasFlowId = flowId is not null;
        var hasFlowOrigin = flowOrigin is not null;
        if (hasFlowId != hasFlowOrigin)
            throw new ZLinkEnvelopeProtocolException(
                header.ToHeader(),
                "ZLink envelope flow id and origin must be present together."
            );
        if (flowOrigin is { } providedOrigin && !IsValidFlowOrigin(providedOrigin))
            throw new ZLinkEnvelopeProtocolException(
                header.ToHeader(),
                "ZLink envelope flow origin is invalid."
            );
        if (hasFlowId && !ZlinkStreamFlowId.IsValid(flowId))
            throw new ZLinkEnvelopeProtocolException(
                header.ToHeader(),
                "ZLink envelope flow id must be UUIDv7."
            );

        if (prefix is null && prepared is not null)
            prefix = prepared.Encode(in header, contentType);

        return new EncodedHeader(
            size,
            in header,
            contentType,
            flowId,
            flowOrigin,
            prefix,
            channelBytes,
            messageBytes,
            contentTypeBytes,
            correlationBytes,
            deadlineBytes,
            errorCodeBytes,
            errorMessageBytes,
            flowIdBytes,
            sourceBytes,
            topicBytes
        );
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int ValidateAndCountWriteString(
        in ZLinkEnvelopeHeaderWrite header,
        string? value
    )
    {
        if (value is null)
            return 0;
        int byteCount;
        try
        {
            byteCount = ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(value);
        }
        catch (EncoderFallbackException)
        {
            throw new ZLinkEnvelopeProtocolException(
                header.ToHeader(),
                "ZLink envelope strings must contain valid Unicode."
            );
        }
        if (value.Contains('\0'))
            throw new ZLinkEnvelopeProtocolException(
                header.ToHeader(),
                "ZLink envelope strings must not contain NUL."
            );
        return byteCount;
    }

    internal readonly struct EncodedHeader : IDisposable
    {
        private readonly ZLinkEnvelopeHeaderWrite _header;
        private readonly string _contentType;
        private readonly string? _flowId;
        private readonly ZLinkFlowOrigin? _flowOrigin;
        private readonly byte[]? _prefix;
        private readonly int _channelBytes;
        private readonly int _messageBytes;
        private readonly int _contentTypeBytes;
        private readonly int _correlationBytes;
        private readonly int _deadlineBytes;
        private readonly int _errorCodeBytes;
        private readonly int _errorMessageBytes;
        private readonly int _flowIdBytes;
        private readonly int _sourceBytes;
        private readonly int _topicBytes;

        internal EncodedHeader(
            int size,
            in ZLinkEnvelopeHeaderWrite header,
            string contentType,
            string? flowId,
            ZLinkFlowOrigin? flowOrigin,
            byte[]? prefix,
            int channelBytes,
            int messageBytes,
            int contentTypeBytes,
            int correlationBytes,
            int deadlineBytes,
            int errorCodeBytes,
            int errorMessageBytes,
            int flowIdBytes,
            int sourceBytes,
            int topicBytes
        )
        {
            Size = size;
            _header = header;
            _contentType = contentType;
            _flowId = flowId;
            _flowOrigin = flowOrigin;
            _prefix = prefix;
            _channelBytes = channelBytes;
            _messageBytes = messageBytes;
            _contentTypeBytes = contentTypeBytes;
            _correlationBytes = correlationBytes;
            _deadlineBytes = deadlineBytes;
            _errorCodeBytes = errorCodeBytes;
            _errorMessageBytes = errorMessageBytes;
            _flowIdBytes = flowIdBytes;
            _sourceBytes = sourceBytes;
            _topicBytes = topicBytes;
        }

        internal int Size { get; }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void WriteTo(Span<byte> destination)
        {
            var offset = 0;
            if (_prefix is not null)
            {
                _prefix.AsSpan().CopyTo(destination);
                offset = _prefix.Length;
            }
            else
            {
                if (_header.Kind != 0)
                {
                    destination[offset++] = ZLinkEnvelopeHeaderWire.TagKind;
                    ZLinkEnvelopeHeaderWire.WriteVarint(
                        destination,
                        ref offset,
                        (uint)_header.Kind
                    );
                }
                if (_channelBytes > 0)
                    ZLinkEnvelopeHeaderWire.WriteStringField(
                        destination,
                        ref offset,
                        ZLinkEnvelopeHeaderWire.TagChannelName,
                        _header.ChannelName,
                        _channelBytes
                    );
                if (_messageBytes > 0)
                    ZLinkEnvelopeHeaderWire.WriteStringField(
                        destination,
                        ref offset,
                        ZLinkEnvelopeHeaderWire.TagMessageName,
                        _header.MessageName,
                        _messageBytes
                    );
                if (_contentTypeBytes > 0)
                    ZLinkEnvelopeHeaderWire.WriteStringField(
                        destination,
                        ref offset,
                        ZLinkEnvelopeHeaderWire.TagContentType,
                        _contentType,
                        _contentTypeBytes
                    );
            }

            if (_header.CorrelationId is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagCorrelationId,
                    _header.CorrelationId,
                    _correlationBytes
                );
            if (_header.DeadlineText is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagDeadline,
                    _header.DeadlineText,
                    _deadlineBytes
                );
            else if (_header.Deadline is { } deadline)
            {
                destination[offset++] = ZLinkEnvelopeHeaderWire.TagDeadline;
                ZLinkEnvelopeHeaderWire.WriteVarint(destination, ref offset, (uint)_deadlineBytes);
                offset += ZLinkEnvelopeHeaderWire.WriteDeadlineUtf8(
                    deadline,
                    destination.Slice(offset, _deadlineBytes)
                );
            }
            if (_header.ErrorCode is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagErrorCode,
                    _header.ErrorCode,
                    _errorCodeBytes
                );
            if (_header.ErrorMessage is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagErrorMessage,
                    _header.ErrorMessage,
                    _errorMessageBytes
                );
            if (_flowId is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagFlowId,
                    _flowId,
                    _flowIdBytes
                );
            if (_flowOrigin is { } origin)
            {
                destination[offset++] = ZLinkEnvelopeHeaderWire.TagFlowOrigin;
                ZLinkEnvelopeHeaderWire.WriteVarint(destination, ref offset, (uint)origin);
            }
            if (_header.Source is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagSource,
                    _header.Source,
                    _sourceBytes
                );
            if (_header.Topic is not null)
                ZLinkEnvelopeHeaderWire.WriteStringField(
                    destination,
                    ref offset,
                    ZLinkEnvelopeHeaderWire.TagTopic,
                    _header.Topic,
                    _topicBytes
                );
            if (_header.Metadata is { Count: > 0 } metadata)
                ZLinkEnvelopeHeaderWire.WriteMetadata(destination, ref offset, metadata);
        }

        public void Dispose() { }
    }

    // One entry follows the registered response or selected sender. The tuple
    // includes the resolved content type because raw and custom replies can vary.
    internal sealed class PreparedEncoding(
        Type? bodyType = null,
        IZLinkMessageSerializer? serializer = null
    )
    {
        private Entry? _entry;

        internal Type? BodyType { get; } = bodyType;

        internal IZLinkMessageSerializer? Serializer { get; } = serializer;

        private sealed record Entry(
            ZLinkMessageKind Kind,
            string ChannelName,
            string MessageName,
            string HeaderContentType,
            string ContentType,
            byte[] Bytes
        );

        internal byte[]? Find(ZLinkEnvelopeHeader header, string contentType)
        {
            var write = ZLinkEnvelopeHeaderWrite.From(header);
            return Find(in write, contentType);
        }

        internal byte[]? Find(in ZLinkEnvelopeHeaderWrite header, string contentType)
        {
            var entry = Volatile.Read(ref _entry);
            return
                entry is not null
                && entry.Kind == header.Kind
                && entry.ChannelName == header.ChannelName
                && entry.MessageName == header.MessageName
                && entry.HeaderContentType == header.ContentType
                && entry.ContentType == contentType
                ? entry.Bytes
                : null;
        }

        internal byte[] Encode(ZLinkEnvelopeHeader header, string contentType)
        {
            var write = ZLinkEnvelopeHeaderWrite.From(header);
            return Encode(in write, contentType);
        }

        internal byte[] Encode(in ZLinkEnvelopeHeaderWrite header, string contentType)
        {
            var bytes = ZLinkEnvelopeHeaderWire.EncodeFixedFields(
                header.Kind,
                header.ChannelName,
                header.MessageName,
                contentType
            );
            Volatile.Write(
                ref _entry,
                new Entry(
                    header.Kind,
                    header.ChannelName,
                    header.MessageName,
                    header.ContentType,
                    contentType,
                    bytes
                )
            );
            return bytes;
        }
    }

    internal static ZLinkEnvelopeHeader PrepareResponse(
        string channelName,
        Type? replyType,
        ZLinkCodecRegistryBuilder codecs
    )
    {
        var contentType = DefaultContentType;
        IZLinkMessageSerializer? serializer = null;
        var typed =
            replyType is not null
            && replyType != typeof(Message)
            && replyType != typeof(ZLinkMessage);
        if (typed && !codecs.TryResolveSerializer(replyType!, out contentType, out serializer!))
            contentType = DefaultContentType;
        var header = new ZLinkEnvelopeHeader(
            ZLinkMessageKind.Response,
            channelName,
            string.Empty,
            contentType,
            null,
            null,
            null,
            null,
            null
        )
        {
            Encoding = new PreparedEncoding(typed ? replyType : null, serializer),
        };
        return header;
    }

    public static Message EncodeBody(
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        return EncodeBody(body, bodyType, codecs, out _);
    }

    // The encoded body may outlive one request attempt (for example, a channel
    // reselection). Return the resolved content type with the owned Message so
    // each fresh envelope header describes those same bytes without resolving
    // or serializing the typed value again.
    public static Message EncodeBody(
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs,
        out string contentType
    )
    {
        var serializer = ResolveBodySerializer(body, bodyType, codecs, out contentType);
        return EncodeBody(body, bodyType, serializer, codecs, ref contentType);
    }

    private static Message EncodeBody(
        object? body,
        Type? bodyType,
        IZLinkMessageSerializer? serializer,
        ZLinkCodecRegistryBuilder? codecs,
        ref string contentType
    )
    {
        if (bodyType == typeof(ZLinkMessage))
        {
            if (body is not ZLinkMessage message)
                throw new InvalidOperationException(
                    $"Envelope body type is ZLinkMessage, but body instance is '{body?.GetType()}'."
                );
            return message.ToRawMessage(codecs, out contentType);
        }

        if (bodyType is null || body is null)
            return Message.From(ReadOnlySpan<byte>.Empty);

        if (bodyType == typeof(Message))
        {
            if (body is not Message message)
                throw new InvalidOperationException(
                    $"Envelope body type is Message, but body instance is '{body.GetType()}'."
                );

            ZLinkMessageParts.ThrowIfClosedApplicationMessage(message, nameof(body));
            return Message.From(message);
        }

        return EncodeSerializedPart(body, bodyType, serializer);
    }

    internal static Message EncodeSerializedPart(
        object? body,
        Type bodyType,
        IZLinkMessageSerializer? serializer
    )
    {
        if (body is null)
            return Message.From(ReadOnlySpan<byte>.Empty);
        if (serializer is not null)
        {
            if (serializer is IZLinkMessagePartSerializer partSerializer)
                return partSerializer.SerializePart(body, bodyType);

            return Message.From(serializer.Serialize(body, bodyType).Bytes.Span);
        }

        return EncodeJsonPart(body, bodyType);
    }

    public static T DecodePart<T>(Message message)
    {
        return JsonSerializer.Deserialize<T>(
                message.AsReadOnlySpan(),
                ZLinkJsonSerializerOptions.Default
            ) ?? throw new InvalidOperationException($"Invalid {typeof(T).Name} message part.");
    }

    public static Message EncodePart<T>(T value)
    {
        return EncodeProtocolPart(value);
    }

    public static ZLinkEnvelopeHeader DecodeHeader(Message message, bool validateFlow = true) =>
        DecodeHeader(message.AsReadOnlySpan(), validateFlow);

    internal static int DecodedPrefixCacheCount => DecodedHeaderPrefixCache.Count;

    internal static int DecodedPrefixCacheCapacity => DecodedHeaderPrefixCache.MaxEntries;

    internal static int DecodedPrefixLengthHint(ReadOnlySpan<byte> bytes) =>
        DecodedHeaderPrefixCache.PrefixLengthHint(bytes);

    internal static bool IsDecodedPrefixCached(ReadOnlySpan<byte> bytes) =>
        DecodedHeaderPrefixCache.TryMatch(bytes) is not null;

    private static class DecodedHeaderPrefixCache
    {
        internal const int MaxEntries = 32;
        internal const int MaxPrefixBytes = 256;
        private const int BucketMask = MaxEntries - 1;
        private const uint ReplaceSampleMask = 63;

        internal sealed class Entry(
            ZLinkMessageKind kind,
            string channelName,
            string messageName,
            string contentType,
            byte[] bytes
        )
        {
            internal readonly ZLinkMessageKind Kind = kind;
            internal readonly string ChannelName = channelName;
            internal readonly string MessageName = messageName;
            internal readonly string ContentType = contentType;
            internal readonly byte[] Bytes = bytes;
        }

        private static readonly Entry?[] _buckets = new Entry?[MaxEntries];
        private static readonly object _writeGate = new();

        [ThreadStatic]
        private static uint _missCounter;

        internal static int Count
        {
            get
            {
                var count = 0;
                for (var i = 0; i < _buckets.Length; i++)
                {
                    if (Volatile.Read(ref _buckets[i]) is not null)
                        count++;
                }
                return count;
            }
        }

        // Computes canonical fixed-field prefix length hint (tags 1..4) for O(1) bucket lookup.
        // Used only as a hash index; TryMatch always verifies exact prefix bytes with SequenceEqual.
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static int PrefixLengthHint(ReadOnlySpan<byte> bytes)
        {
            var len = bytes.Length;
            if (len < 2 || bytes[0] != 0x08 || bytes[1] >= 0x80)
                return 0;
            var pos = 2;
            if (pos + 2 <= len && bytes[pos] == 0x12)
            {
                if (bytes[pos + 1] >= 0x80)
                    return 0;
                var next = pos + 2 + bytes[pos + 1];
                if (next > len)
                    return 0;
                pos = next;
            }
            if (pos + 2 <= len && bytes[pos] == 0x1A)
            {
                if (bytes[pos + 1] >= 0x80)
                    return 0;
                var next = pos + 2 + bytes[pos + 1];
                if (next > len)
                    return 0;
                pos = next;
            }
            if (pos + 2 <= len && bytes[pos] == 0x22)
            {
                if (bytes[pos + 1] >= 0x80)
                    return 0;
                var next = pos + 2 + bytes[pos + 1];
                if (next > len)
                    return 0;
                pos = next;
            }
            return pos;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static int ComputeBucket(ReadOnlySpan<byte> prefix)
        {
            uint hash = 2166136261u;
            var i = 0;
            while (i + 4 <= prefix.Length)
            {
                hash ^= System.Runtime.InteropServices.MemoryMarshal.Read<uint>(prefix.Slice(i));
                hash *= 16777619u;
                i += 4;
            }
            while (i < prefix.Length)
            {
                hash ^= prefix[i++];
                hash *= 16777619u;
            }
            hash ^= hash >> 16;
            return (int)(hash & BucketMask);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static Entry? TryMatch(ReadOnlySpan<byte> bytes)
        {
            var prefixLen = PrefixLengthHint(bytes);
            if (prefixLen == 0 || prefixLen > MaxPrefixBytes)
                return null;
            var bucket = ComputeBucket(bytes[..prefixLen]);
            var entry = Volatile.Read(ref _buckets[bucket]);
            if (
                entry is not null
                && entry.Bytes.Length == prefixLen
                && bytes[..prefixLen].SequenceEqual(entry.Bytes)
            )
                return entry;
            return null;
        }

        internal static void Learn(ReadOnlySpan<byte> bytes, in ZLinkEnvelopeHeaderView view)
        {
            if (!IsValidMessageKind(view.Kind))
                return;
            if (
                view.CachedContentType is null
                    ? view.ContentTypeUtf8.IsEmpty
                    : view.CachedContentType.Length == 0
            )
                return;

            var prefixLen = PrefixLengthHint(bytes);
            if (prefixLen == 0 || prefixLen > MaxPrefixBytes)
                return;

            var bucket = ComputeBucket(bytes[..prefixLen]);
            // Empty buckets populate immediately; occupied buckets use 1-in-64 thread-local
            // sampling so cache-full misses avoid per-call encoding and global lock contention.
            if (
                Volatile.Read(ref _buckets[bucket]) is not null
                && (_missCounter++ & ReplaceSampleMask) != 0
            )
                return;

            var channelName = view.GetChannelName();
            var messageName = view.GetMessageName();
            var contentType = view.GetContentType();
            var prefixBytes = ZLinkEnvelopeHeaderWire.EncodeFixedFields(
                view.Kind,
                channelName,
                messageName,
                contentType
            );
            if (prefixBytes.Length != prefixLen || !bytes[..prefixLen].SequenceEqual(prefixBytes))
                return;

            lock (_writeGate)
            {
                var existing = _buckets[bucket];
                if (existing is not null && existing.Bytes.AsSpan().SequenceEqual(prefixBytes))
                    return;

                var entry = new Entry(
                    view.Kind,
                    channelName,
                    messageName,
                    contentType,
                    prefixBytes
                );
                Volatile.Write(ref _buckets[bucket], entry);
            }
        }
    }

    internal static ZLinkEnvelopeHeader DecodeHeader(ReadOnlySpan<byte> bytes, bool validateFlow)
    {
        var prefix = DecodedHeaderPrefixCache.TryMatch(bytes);
        if (prefix is not null && bytes.Length == prefix.Bytes.Length)
            return new ZLinkEnvelopeHeader(
                prefix.Kind,
                prefix.ChannelName,
                prefix.MessageName,
                prefix.ContentType,
                null,
                null,
                null,
                null,
                null
            );

        var view = DecodeHeaderView(bytes, validateFlow);
        return view.ToHeader(validateFlow);
    }

    internal static ZLinkDispatchHeader DecodeDispatchHeader(
        ZLinkMultipartPayloadView parts,
        bool validateFlow = true
    )
    {
        EnsurePart(parts, 0, "header");
        return DecodeDispatchHeader(parts.GetSpan(0), validateFlow);
    }

    internal static ZLinkDispatchHeader DecodeDispatchHeader(
        ReadOnlySpan<byte> bytes,
        bool validateFlow
    )
    {
        var prefix = DecodedHeaderPrefixCache.TryMatch(bytes);
        if (prefix is not null && bytes.Length == prefix.Bytes.Length)
            return new ZLinkDispatchHeader
            {
                Kind = prefix.Kind,
                ChannelName = prefix.ChannelName,
                MessageName = prefix.MessageName,
                ContentType = prefix.ContentType,
            };

        var view = DecodeHeaderView(bytes, validateFlow);
        return view.ToDispatchHeader(validateFlow);
    }

    internal static ZLinkEnvelopeHeaderView DecodeHeaderView(
        ReadOnlySpan<byte> bytes,
        bool validateFlow
    )
    {
        ZLinkEnvelopeHeaderView view = default;
        var prefix = DecodedHeaderPrefixCache.TryMatch(bytes);
        if (prefix is not null)
        {
            view.Kind = prefix.Kind;
            view.CachedChannelName = prefix.ChannelName;
            view.CachedMessageName = prefix.MessageName;
            view.CachedContentType = prefix.ContentType;
            view.FixedFieldsFromCache = true;
            if (bytes.Length == prefix.Bytes.Length)
                return view;

            if (
                !ZLinkEnvelopeHeaderWire.TryParseWireFields(
                    bytes[prefix.Bytes.Length..],
                    ref view,
                    out var parseError
                )
            )
                throw new ZLinkEnvelopeProtocolException(
                    InvalidProtocolHeader(),
                    $"ZLink envelope header is invalid: {parseError}"
                );

            ValidateHeaderView(in view, validateFlow);
            return view;
        }

        if (!ZLinkEnvelopeHeaderWire.TryParseWireFields(bytes, ref view, out var slowParseError))
            throw new ZLinkEnvelopeProtocolException(
                InvalidProtocolHeader(),
                $"ZLink envelope header is invalid: {slowParseError}"
            );

        ValidateHeaderView(in view, validateFlow);
        DecodedHeaderPrefixCache.Learn(bytes, in view);
        return view;
    }

    private static void ValidateHeaderView(in ZLinkEnvelopeHeaderView view, bool validateFlow)
    {
        if (view.MetadataHasDuplicate)
            throw new ZLinkEnvelopeProtocolException(
                view.ToHeader(validateFlow),
                "duplicate envelope metadata key"
            );

        if (!view.FixedFieldsFromCache)
        {
            if (view.CachedChannelName is null && view.ChannelNameUtf8.IndexOf((byte)0) >= 0)
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope strings must not contain NUL."
                );
            if (view.CachedMessageName is null && view.MessageNameUtf8.IndexOf((byte)0) >= 0)
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope strings must not contain NUL."
                );
            if (view.CachedContentType is null && view.ContentTypeUtf8.IndexOf((byte)0) >= 0)
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope strings must not contain NUL."
                );
        }

        if (
            (view.HasCorrelationId && view.CorrelationIdUtf8.IndexOf((byte)0) >= 0)
            || (view.HasDeadline && view.DeadlineUtf8.IndexOf((byte)0) >= 0)
            || (view.HasTopic && view.TopicUtf8.IndexOf((byte)0) >= 0)
            || (view.HasErrorCode && view.ErrorCodeUtf8.IndexOf((byte)0) >= 0)
            || (view.HasErrorMessage && view.ErrorMessageUtf8.IndexOf((byte)0) >= 0)
            || (view.HasSource && view.SourceUtf8.IndexOf((byte)0) >= 0)
            || (validateFlow && view.HasFlowId && view.FlowIdUtf8.IndexOf((byte)0) >= 0)
        )
            throw new ZLinkEnvelopeProtocolException(
                view.ToHeader(validateFlow),
                "ZLink envelope strings must not contain NUL."
            );

        if (view.Metadata is { Count: > 0 } metadata)
        {
            var remaining = ServiceWireValidator.BOUNDS.metadataBytes;
            foreach (var pair in metadata)
            {
                var key = pair.Key;
                var value = pair.Value;
                if (string.IsNullOrEmpty(key) || value is null)
                    throw new ZLinkEnvelopeProtocolException(
                        view.ToHeader(validateFlow),
                        "ZLink envelope metadata keys must be non-empty."
                    );
                if (key.Contains('\0') || value.Contains('\0'))
                    throw new ZLinkEnvelopeProtocolException(
                        view.ToHeader(validateFlow),
                        "ZLink envelope strings must not contain NUL."
                    );
                if (
                    !ZLinkMeshMetadataCodec.TryAddChannelHeaderEntry(
                        ref remaining,
                        ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(key),
                        ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(value)
                    )
                )
                    throw new ZLinkEnvelopeProtocolException(
                        view.ToHeader(validateFlow),
                        $"ZLink envelope metadata exceeds the {ServiceWireValidator.BOUNDS.metadataBytes}-byte limit."
                    );
            }
        }

        if (!view.FixedFieldsFromCache && !IsValidMessageKind(view.Kind))
            throw new ZLinkEnvelopeProtocolException(
                view.ToHeader(validateFlow),
                "ZLink envelope message kind is invalid."
            );

        if (view.HasCorrelationId && !IsValidCorrelationIdUtf8(view.CorrelationIdUtf8))
            throw new ZLinkEnvelopeProtocolException(
                view.ToHeader(validateFlow),
                "ZLink envelope correlation id must be 1..64 ASCII characters."
            );

        if (validateFlow)
        {
            var hasFlowId = view.HasFlowId;
            var hasFlowOrigin = view.HasFlowOrigin;
            if (hasFlowId != hasFlowOrigin)
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope flow id and origin must be present together."
                );
            if (hasFlowOrigin && !IsValidFlowOrigin(view.FlowOrigin))
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope flow origin is invalid."
                );
            if (hasFlowId && !ZLinkEnvelopeHeaderWire.IsValidFlowIdUtf8(view.FlowIdUtf8))
                throw new ZLinkEnvelopeProtocolException(
                    view.ToHeader(validateFlow),
                    "ZLink envelope flow id must be UUIDv7."
                );
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsValidCorrelationIdUtf8(ReadOnlySpan<byte> correlation)
    {
        if (correlation.IsEmpty || correlation.Length > MaximumCorrelationIdBytes)
            return false;
        for (var i = 0; i < correlation.Length; i++)
            if (correlation[i] >= 0x80)
                return false;
        return true;
    }

    public static ZLinkEnvelopeHeader DecodeHeader(
        IReadOnlyList<Message> parts,
        bool validateFlow = true
    )
    {
        EnsurePart(parts, 0, "header");
        return DecodeHeader(parts[0], validateFlow);
    }

    internal static ZLinkEnvelopeHeader DecodeHeader(
        ZLinkMultipartPayloadView parts,
        bool validateFlow = true
    )
    {
        EnsurePart(parts, 0, "header");
        return DecodeHeader(parts.GetSpan(0), validateFlow);
    }

    internal static ZLinkEnvelopeHeaderView DecodeHeaderView(
        ZLinkMultipartPayloadView parts,
        bool validateFlow = true
    )
    {
        EnsurePart(parts, 0, "header");
        return DecodeHeaderView(parts.GetSpan(0), validateFlow);
    }

    public static ZLinkEnvelopeProtocolException MissingHeader() =>
        new(InvalidProtocolHeader(), "ZLink envelope header is missing.");

    public static object? DecodeBody(IReadOnlyList<Message> parts, Type bodyType)
    {
        return DecodeBody(parts, bodyType, null);
    }

    public static object? DecodeBody(
        IReadOnlyList<Message> parts,
        Type bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        EnsurePart(parts, 0, "header");
        return DecodeBody(parts, bodyType, DecodeHeader(parts[0]).ContentType, codecs);
    }

    public static object? DecodeBody(
        IReadOnlyList<Message> parts,
        Type bodyType,
        string contentType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        EnsurePart(parts, 1, "body");
        return DecodeBody(parts[1], bodyType, contentType, codecs);
    }

    public static object? DecodeBody(
        Message bodyMessage,
        Type bodyType,
        string contentType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var serializer = ResolveReceivedSerializer(contentType, codecs);

        if (bodyType == typeof(Message))
            return bodyMessage;

        if (bodyType == typeof(ZLinkMessage))
            return ZLinkMessage.FromEnvelopePayload(contentType, bodyMessage, codecs);

        if (bodyType == typeof(ReadOnlyMemory<byte>))
            return bodyMessage.AsReadOnlyMemory();

        // The span reads native storage; keep its owner reachable until decoding ends.
        try
        {
            return DeserializeSpan(serializer, bodyMessage.AsReadOnlySpan(), bodyType);
        }
        finally
        {
            GC.KeepAlive(bodyMessage);
        }
    }

    internal static object? DecodeBody(
        ZLinkMultipartPayloadView parts,
        Type bodyType,
        string contentType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        EnsurePart(parts, 1, "body");
        var body = parts.GetSpan(1);
        var serializer = ResolveReceivedSerializer(contentType, codecs);

        if (bodyType == typeof(Message))
            return Message.From(body);
        if (bodyType == typeof(ZLinkMessage))
            return ZLinkMessage.FromEncoded(contentType, body.ToArray(), codecs);
        if (bodyType == typeof(ReadOnlyMemory<byte>))
            return (ReadOnlyMemory<byte>)body.ToArray();

        return DeserializeSpan(serializer, body, bodyType);
    }

    internal static object? DeserializeSpan(
        IZLinkMessageSerializer serializer,
        ReadOnlySpan<byte> body,
        Type bodyType
    ) =>
        serializer is IZLinkMessageSpanDeserializer spanDeserializer
            ? spanDeserializer.Deserialize(body, bodyType)
            : serializer.Deserialize(ZLinkEncodedPayload.FromOwned(body.ToArray()), bodyType);

    internal static IZLinkMessageSerializer ResolveReceivedSerializer(
        string? contentType,
        IZLinkMessageCodecResolver? codecs
    )
    {
        var resolver = codecs ?? ZLinkCodecRegistrySnapshot.Empty;
        var resolvedContentType = contentType ?? DefaultContentType;
        if (resolver.TryGetSerializer(resolvedContentType, out var serializer))
            return serializer;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ProtocolError,
            $"No payload serializer is registered for received content type '{resolvedContentType}'."
        );
    }

    internal static IZLinkMessageSerializer ResolveReceivedSerializer(
        ZlinkStreamCodec codec,
        IZLinkMessageCodecResolver? codecs
    )
    {
        var resolver = codecs ?? ZLinkCodecRegistrySnapshot.Empty;
        if (resolver.TryResolveStreamContentType(codec, out var contentType))
            return ResolveReceivedSerializer(contentType, resolver);
        if (codec == ZlinkStreamCodec.Json)
            return ResolveReceivedSerializer(DefaultContentType, resolver);

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.ProtocolError,
            $"No payload serializer is registered for received stream codec '{codec}'."
        );
    }

    public static Message EncodeJsonPart<T>(T value)
    {
        return ZLinkFrameworkJsonPayloadCodec.SerializePart(value, typeof(T));
    }

    public static Message EncodeJsonPart(object? value, Type valueType)
    {
        return ZLinkFrameworkJsonPayloadCodec.SerializePart(value, valueType);
    }

    public static byte[] EncodeJsonBytes<T>(T value)
    {
        return ZLinkFrameworkJsonPayloadCodec.Serialize(value);
    }

    public static byte[] EncodeJsonBytes(object? value, Type valueType)
    {
        return ZLinkFrameworkJsonPayloadCodec.Serialize(value, valueType);
    }

    public static byte[] EncodeProtocolJsonBytes<T>(T value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, ZLinkJsonSerializerOptions.Default);

    private static Message EncodeProtocolPart<T>(T value) =>
        Message.From(EncodeProtocolJsonBytes(value));

    // A null body has no value to serialize. It travels as zero bytes of JSON, which the
    // JSON serializer reads as null.
    internal static IZLinkMessageSerializer? ResolveBodySerializer(
        object? body,
        Type? bodyType,
        IZLinkMessageCodecResolver? codecs,
        out string contentType
    )
    {
        if (
            body is not null and not Message and not ZLinkMessage
            && bodyType is not null
            && bodyType != typeof(Message)
            && bodyType != typeof(ZLinkMessage)
            && codecs is not null
            && codecs.TryResolveSerializer(bodyType, out contentType, out var serializer)
        )
            return serializer;

        contentType = DefaultContentType;
        return null;
    }

    private static void EnsurePart(IReadOnlyList<Message> parts, int index, string name)
    {
        if (parts.Count <= index)
            throw new InvalidOperationException($"ZLink envelope {name} part is missing.");
    }

    private static void EnsurePart(ZLinkMultipartPayloadView parts, int index, string name)
    {
        if (parts.Count <= index)
            throw new ZLinkEnvelopeProtocolException(
                InvalidProtocolHeader(),
                $"ZLink envelope {name} part is missing."
            );
    }

    private static bool IsValidMessageKind(ZLinkMessageKind kind) =>
        kind is >= ZLinkMessageKind.Request and <= ZLinkMessageKind.Error;

    private static bool IsValidFlowOrigin(ZLinkFlowOrigin origin) =>
        origin is >= ZLinkFlowOrigin.Inbound and <= ZLinkFlowOrigin.Lifecycle;

    private static ZLinkEnvelopeHeader InvalidProtocolHeader() =>
        new(
            ZLinkMessageKind.Command,
            string.Empty,
            string.Empty,
            DefaultContentType,
            null,
            null,
            null,
            null,
            null
        );

    public static (string? FlowId, ZLinkFlowOrigin? FlowOrigin) ValidFlow(
        ZLinkEnvelopeHeader header
    )
    {
        if (
            header.FlowId is null
            || header.FlowOrigin is not { } origin
            || !ZlinkStreamFlowId.IsValid(header.FlowId)
            || !IsValidFlowOrigin(origin)
        )
            return (null, null);

        return (header.FlowId, origin);
    }

    public static bool CanCorrelateReply(ZLinkEnvelopeHeader header) =>
        IsValidCorrelationId(header.CorrelationId);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static bool IsValidCorrelationId(string? correlation)
    {
        if (string.IsNullOrEmpty(correlation) || correlation.Length > MaximumCorrelationIdBytes)
            return false;
        foreach (char value in correlation)
            if (!char.IsAscii(value))
                return false;
        return true;
    }

    public static string ProtocolErrorMessageName(ZLinkEnvelopeHeader header) =>
        string.IsNullOrWhiteSpace(header.MessageName)
            ? "$zlink.protocol-error"
            : header.MessageName;

    public static void ValidateDispatchHeader(ZLinkEnvelopeHeader header)
    {
        if (string.IsNullOrWhiteSpace(header.ChannelName))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope channel name is missing."
            );
        ValidateDispatchPacketHeader(header);
    }

    public static void ValidateDispatchPacketHeader(ZLinkEnvelopeHeader header)
    {
        if (string.IsNullOrWhiteSpace(header.MessageName))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope message name is missing."
            );
        if (string.IsNullOrWhiteSpace(header.ContentType))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope content type is missing."
            );
    }
}
