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
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        var bodyMessage = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        try
        {
            return ZLinkMessageParts.Create(EncodeHeader(header, contentType), bodyMessage);
        }
        catch
        {
            bodyMessage.Dispose();
            throw;
        }
    }

    private static IZLinkMessageSerializer? ResolveEnvelopeSerializer(
        ZLinkEnvelopeHeader header,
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
        var message = EncodeChannelRecordMessage(header, body, bodyType, codecs);
        return [message];
    }

    internal static Message EncodeChannelRecordMessage(
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs
    )
    {
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        if (bodyType is null || (body is null && bodyType != typeof(ZLinkMessage)))
            return WriteChannelRecord(PrepareHeader(header, contentType), default);

        if (body is Message raw && bodyType == typeof(Message))
        {
            ZLinkMessageParts.ThrowIfClosedApplicationMessage(raw, nameof(body));
            return WriteChannelRecord(PrepareHeader(header, contentType), raw.AsReadOnlySpan());
        }

        if (serializer is null && bodyType != typeof(ZLinkMessage) && bodyType != typeof(Message))
        {
            using var json = ZLinkFrameworkJsonPayloadCodec.SerializePooled(body, bodyType);
            return WriteChannelRecord(PrepareHeader(header, contentType), json.WrittenSpan);
        }

        using var encoded = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        return WriteChannelRecord(PrepareHeader(header, contentType), encoded.AsReadOnlySpan());
    }

    private static Message WriteChannelRecord(EncodedHeader head, ReadOnlySpan<byte> payload)
    {
        var message = ZLinkRecordCodec.Allocate(ZLinkRecordKind.Channel, head.Size, payload.Length);
        try
        {
            var bytes = message.AsSpan()[ZLinkRecordCodec.PrefixSize..];
            head.WriteTo(bytes[..head.Size]);
            payload.CopyTo(bytes[head.Size..]);
            return message;
        }
        catch
        {
            message.Dispose();
            throw;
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
        var encoded = PrepareHeader(header, contentType);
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
        var contentType = header.ContentType;
        var serializer = ResolveEnvelopeSerializer(
            header,
            body,
            ref bodyType,
            codecs,
            ref contentType
        );
        if (body is null && bodyType != typeof(ZLinkMessage) || bodyType is null)
            return write(state, PrepareHeader(header, contentType), ReadOnlySpan<byte>.Empty);

        if (serializer is null && bodyType != typeof(Message) && bodyType != typeof(ZLinkMessage))
        {
            using var payload = ZLinkFrameworkJsonPayloadCodec.SerializePooled(body, bodyType);
            return write(state, PrepareHeader(header, contentType), payload.WrittenSpan);
        }

        using var bodyMessage = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        return write(state, PrepareHeader(header, contentType), bodyMessage.AsReadOnlySpan());
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static EncodedHeader PrepareHeader(ZLinkEnvelopeHeader header, string contentType)
    {
        var flow = ZLinkFlowContext.Current;
        var flowId = header.FlowId ?? flow?.FlowId;
        var flowOrigin = header.FlowOrigin ?? flow?.Origin;
        var prepared = header.Encoding;
        var prefix = prepared?.Find(header, contentType);
        ValidateProtocolHeader(
            header,
            true,
            validateUnicode: true,
            flowId,
            flowOrigin,
            fixedFieldsValidated: prefix is not null
        );
        if (prefix is null && prepared is not null)
            prefix = prepared.Encode(header, contentType);
        return new EncodedHeader(header, contentType, flowId, flowOrigin, prefix);
    }

    internal readonly struct EncodedHeader
    {
        private readonly ZLinkEnvelopeHeader _header;
        private readonly string _contentType;
        private readonly string? _flowId;
        private readonly ZLinkFlowOrigin? _flowOrigin;
        private readonly string? _deadline;
        private readonly byte[]? _prefix;
        private readonly KeyValuePair<string, string>[]? _metadata;

        internal EncodedHeader(
            ZLinkEnvelopeHeader header,
            string contentType,
            string? flowId,
            ZLinkFlowOrigin? flowOrigin,
            byte[]? prefix
        )
        {
            _header = header;
            _contentType = contentType;
            _flowId = flowId;
            _flowOrigin = flowOrigin;
            _deadline = header.DeadlineText ?? FormatHeaderDeadline(header.Deadline);
            _prefix = prefix;
            _metadata = header.Metadata is { Count: > 0 } metadata
                ? metadata
                    .OrderBy(static pair => pair.Key, ZLinkUtf8ByteComparer.Instance)
                    .ToArray()
                : null;
            Size = 0;
            var writer = new HeaderWriter();
            Encode(ref writer);
            Size = writer.Position;
        }

        internal int Size { get; }

        internal void WriteTo(Span<byte> destination)
        {
            var writer = new HeaderWriter(destination);
            Encode(ref writer);
        }

        private void Encode(ref HeaderWriter writer)
        {
            if (_prefix is null)
                EncodeInitialFields(ref writer, _header, _contentType);
            else
                writer.WriteRaw(_prefix);
            writer.WriteString(
                ProtoChannelHeader.CorrelationIdFieldNumber,
                _header.CorrelationId,
                optional: true
            );
            writer.WriteString(ProtoChannelHeader.DeadlineFieldNumber, _deadline, optional: true);
            writer.WriteString(
                ProtoChannelHeader.ErrorCodeFieldNumber,
                _header.ErrorCode,
                optional: true
            );
            writer.WriteString(
                ProtoChannelHeader.ErrorMessageFieldNumber,
                _header.ErrorMessage,
                optional: true
            );
            writer.WriteString(ProtoChannelHeader.FlowIdFieldNumber, _flowId, optional: true);
            if (_flowOrigin is { } origin)
                writer.WriteEnum(ProtoChannelHeader.FlowOriginFieldNumber, (int)origin);
            writer.WriteString(
                ProtoChannelHeader.SourceFieldNumber,
                _header.Source,
                optional: true
            );
            writer.WriteString(ProtoChannelHeader.TopicFieldNumber, _header.Topic, optional: true);
            if (_metadata is not null)
                foreach (var (key, value) in _metadata)
                    writer.WriteEntry(key, value);
        }
    }

    private static void EncodeInitialFields(
        ref HeaderWriter writer,
        ZLinkEnvelopeHeader header,
        string contentType
    )
    {
        if (header.Kind != 0)
            writer.WriteEnum(ProtoChannelHeader.KindFieldNumber, (int)header.Kind);
        ArgumentNullException.ThrowIfNull(header.ChannelName);
        ArgumentNullException.ThrowIfNull(header.MessageName);
        ArgumentNullException.ThrowIfNull(contentType);
        writer.WriteString(ProtoChannelHeader.ChannelNameFieldNumber, header.ChannelName);
        writer.WriteString(ProtoChannelHeader.MessageNameFieldNumber, header.MessageName);
        writer.WriteString(ProtoChannelHeader.ContentTypeFieldNumber, contentType);
    }

    // With no destination, the same field sequence measures its encoded size.
    private ref struct HeaderWriter(Span<byte> destination)
    {
        private readonly Span<byte> _destination = destination;
        internal int Position { get; private set; }

        internal void WriteRaw(ReadOnlySpan<byte> bytes)
        {
            if (!_destination.IsEmpty)
                bytes.CopyTo(_destination[Position..]);
            Position += bytes.Length;
        }

        internal void WriteEnum(int fieldNumber, int value)
        {
            WriteVarint((uint)(fieldNumber << 3));
            WriteVarint(unchecked((ulong)(long)value));
        }

        internal void WriteString(int fieldNumber, string? value, bool optional = false)
        {
            if (value is null || (!optional && value.Length == 0))
                return;
            var byteCount = ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(value);
            WriteLength(fieldNumber, byteCount);
            if (!_destination.IsEmpty)
                ZLinkMeshMetadataCodec.StrictUtf8.GetBytes(value, _destination[Position..]);
            Position += byteCount;
        }

        internal void WriteEntry(string key, string value)
        {
            var entry = new HeaderWriter();
            entry.WriteEntryBody(key, value);
            WriteLength(ProtoChannelHeader.MetadataFieldNumber, entry.Position);
            if (_destination.IsEmpty)
                Position += entry.Position;
            else
                WriteEntryBody(key, value);
        }

        private void WriteEntryBody(string key, string value)
        {
            WriteString(ProtoMetadataEntry.KeyFieldNumber, key);
            WriteString(ProtoMetadataEntry.ValueFieldNumber, value);
        }

        private void WriteLength(int fieldNumber, int length)
        {
            WriteVarint((uint)((fieldNumber << 3) | 2));
            WriteVarint((uint)length);
        }

        private void WriteVarint(ulong value)
        {
            if (_destination.IsEmpty)
            {
                Position += CodedOutputStream.ComputeUInt64Size(value);
                return;
            }
            while (value >= 0x80)
            {
                _destination[Position++] = (byte)((value & 0x7f) | 0x80);
                value >>= 7;
            }
            _destination[Position++] = (byte)value;
        }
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
            var size = new HeaderWriter();
            EncodeInitialFields(ref size, header, contentType);
            var bytes = new byte[size.Position];
            var writer = new HeaderWriter(bytes);
            EncodeInitialFields(ref writer, header, contentType);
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

    internal static ZLinkEnvelopeHeader DecodeHeader(ReadOnlySpan<byte> bytes, bool validateFlow)
    {
        var reader = new HeaderReader(bytes);
        var kind = (ZLinkMessageKind)0;
        var channelName = string.Empty;
        var messageName = string.Empty;
        var contentType = string.Empty;
        string? correlationId = null;
        string? deadline = null;
        string? errorCode = null;
        string? errorMessage = null;
        string? flowId = null;
        ZLinkFlowOrigin? flowOrigin = null;
        string? source = null;
        string? topic = null;
        Dictionary<string, string>? metadata = null;
        var metadataHasDuplicate = false;
        try
        {
            while (!reader.End)
            {
                var tag = reader.ReadTag();
                switch (tag)
                {
                    case ProtoChannelHeader.KindFieldNumber << 3:
                        kind = (ZLinkMessageKind)reader.ReadEnum();
                        break;
                    case (ProtoChannelHeader.ChannelNameFieldNumber << 3) | 2:
                        channelName = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.MessageNameFieldNumber << 3) | 2:
                        messageName = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.ContentTypeFieldNumber << 3) | 2:
                        contentType = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.CorrelationIdFieldNumber << 3) | 2:
                        correlationId = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.DeadlineFieldNumber << 3) | 2:
                        deadline = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.ErrorCodeFieldNumber << 3) | 2:
                        errorCode = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.ErrorMessageFieldNumber << 3) | 2:
                        errorMessage = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.FlowIdFieldNumber << 3) | 2:
                        flowId = reader.ReadString();
                        break;
                    case ProtoChannelHeader.FlowOriginFieldNumber << 3:
                        flowOrigin = (ZLinkFlowOrigin)reader.ReadEnum();
                        break;
                    case (ProtoChannelHeader.SourceFieldNumber << 3) | 2:
                        source = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.TopicFieldNumber << 3) | 2:
                        topic = reader.ReadString();
                        break;
                    case (ProtoChannelHeader.MetadataFieldNumber << 3) | 2:
                        var (key, value) = ReadEntry(reader.ReadLengthDelimited());
                        metadata ??= new Dictionary<string, string>(StringComparer.Ordinal);
                        if (!metadata.TryAdd(key, value))
                            metadataHasDuplicate = true;
                        break;
                    default:
                        reader.SkipField(tag);
                        break;
                }
            }
        }
        catch (DecoderFallbackException error)
        {
            throw InvalidWire(error.Message);
        }

        var header = new ZLinkEnvelopeHeader(
            kind,
            channelName,
            messageName,
            contentType,
            correlationId,
            null,
            topic,
            errorCode,
            errorMessage,
            source
        )
        {
            DeadlineText = deadline,
            FlowId = validateFlow ? flowId : null,
            FlowOrigin = validateFlow ? flowOrigin : null,
            Metadata = metadata,
        };
        ValidateProtocolHeader(
            header,
            validateFlow,
            validateUnicode: false,
            metadataHasDuplicate: metadataHasDuplicate
        );
        return header;
    }

    private static (string Key, string Value) ReadEntry(ReadOnlySpan<byte> bytes)
    {
        var reader = new HeaderReader(bytes);
        var key = string.Empty;
        var value = string.Empty;
        while (!reader.End)
        {
            var tag = reader.ReadTag();
            switch (tag)
            {
                case (ProtoMetadataEntry.KeyFieldNumber << 3) | 2:
                    key = reader.ReadString();
                    break;
                case (ProtoMetadataEntry.ValueFieldNumber << 3) | 2:
                    value = reader.ReadString();
                    break;
                default:
                    reader.SkipField(tag);
                    break;
            }
        }
        return (key, value);
    }

    private static ZLinkEnvelopeProtocolException InvalidWire(string message) =>
        new(InvalidProtocolHeader(), $"ZLink envelope header is invalid: {message}");

    private ref struct HeaderReader(ReadOnlySpan<byte> bytes)
    {
        private ReadOnlySpan<byte> _remaining = bytes;
        internal bool End => _remaining.IsEmpty;

        internal uint ReadTag()
        {
            var tag = ReadVarint();
            if (tag > uint.MaxValue || (tag >> 3) == 0)
                throw InvalidWire("Invalid protobuf field tag.");
            return (uint)tag;
        }

        internal int ReadEnum() => unchecked((int)ReadVarint());

        internal string ReadString() =>
            ZLinkMeshMetadataCodec.StrictUtf8.GetString(ReadLengthDelimited());

        internal ReadOnlySpan<byte> ReadLengthDelimited()
        {
            var length = ReadVarint();
            if (length > int.MaxValue)
                throw InvalidWire("Invalid protobuf field length.");
            return ReadBytes((int)length);
        }

        internal void SkipField(uint tag)
        {
            switch (tag & 7)
            {
                case 0:
                    ReadVarint();
                    break;
                case 1:
                    ReadBytes(8);
                    break;
                case 2:
                    ReadLengthDelimited();
                    break;
                case 5:
                    ReadBytes(4);
                    break;
                default:
                    throw InvalidWire("Invalid protobuf wire type.");
            }
        }

        private ReadOnlySpan<byte> ReadBytes(int length)
        {
            if (length > _remaining.Length)
                throw InvalidWire("Truncated protobuf field.");
            var bytes = _remaining[..length];
            _remaining = _remaining[length..];
            return bytes;
        }

        private ulong ReadVarint()
        {
            ulong value = 0;
            for (var shift = 0; shift < 64; shift += 7)
            {
                if (_remaining.IsEmpty)
                    throw InvalidWire("Truncated protobuf varint.");
                var next = _remaining[0];
                _remaining = _remaining[1..];
                if (shift == 63 && next > 1)
                    throw InvalidWire("Malformed protobuf varint.");
                value |= (ulong)(next & 0x7f) << shift;
                if ((next & 0x80) == 0)
                    return value;
            }
            throw InvalidWire("Malformed protobuf varint.");
        }
    }

    private static DeadlineSecond? _deadlineSecond;

    private sealed record DeadlineSecond(long Second, TimeSpan Offset, string Text);

    private static string? FormatHeaderDeadline(DateTimeOffset? value)
    {
        if (value is not { } deadline)
            return null;

        const int prefixLength = 19;
        const int fractionDigits = 7;
        const int offsetLength = 6;
        var ticks = deadline.Ticks;
        var second = ticks / TimeSpan.TicksPerSecond;
        var fraction = (int)(ticks - second * TimeSpan.TicksPerSecond);
        var offset = deadline.Offset;
        var cached = Volatile.Read(ref _deadlineSecond);
        if (cached is null || cached.Second != second || cached.Offset != offset)
        {
            // DateTimeOffset's round-trip format ends with the signed offset.
            Span<char> roundTrip =
                stackalloc char[prefixLength + 1 + fractionDigits + offsetLength];
            deadline.TryFormat(
                roundTrip,
                out _,
                "O",
                System.Globalization.CultureInfo.InvariantCulture
            );
            roundTrip[^offsetLength..].CopyTo(roundTrip[prefixLength..]);
            cached = new DeadlineSecond(
                second,
                offset,
                new string(roundTrip[..(prefixLength + offsetLength)])
            );
            Volatile.Write(ref _deadlineSecond, cached);
        }

        if (fraction == 0)
            return cached.Text;

        var digits = fractionDigits;
        while (fraction % 10 == 0)
        {
            fraction /= 10;
            digits--;
        }

        return string.Create(
            prefixLength + 1 + digits + offsetLength,
            (cached.Text, Fraction: fraction, Digits: digits),
            static (text, state) =>
            {
                state.Text.AsSpan(0, prefixLength).CopyTo(text);
                var end = prefixLength + 1 + state.Digits;
                state.Text.AsSpan(prefixLength).CopyTo(text[end..]);
                text[prefixLength] = '.';
                var number = (uint)state.Fraction;
                for (var position = end - 1; position > prefixLength; position--)
                {
                    var digit = number % 10;
                    text[position] = (char)('0' + digit);
                    number /= 10;
                }
            }
        );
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
            var body = bodyMessage.AsReadOnlySpan();
            if (body.IsEmpty)
                return bodyType.IsValueType ? Activator.CreateInstance(bodyType) : null;

            return DeserializeSpan(serializer, body, bodyType);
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
        if (body.IsEmpty)
            return bodyType.IsValueType ? Activator.CreateInstance(bodyType) : null;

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

    private static IZLinkMessageSerializer? ResolveBodySerializer(
        object? body,
        Type? bodyType,
        ZLinkCodecRegistryBuilder? codecs,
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

    private static void ValidateProtocolHeader(
        ZLinkEnvelopeHeader header,
        bool validateFlow,
        bool validateUnicode = false,
        string? flowId = null,
        ZLinkFlowOrigin? flowOrigin = null,
        bool metadataHasDuplicate = false,
        bool fixedFieldsValidated = false
    )
    {
        flowId ??= header.FlowId;
        flowOrigin ??= header.FlowOrigin;
        if (metadataHasDuplicate)
            throw new ZLinkEnvelopeProtocolException(header, "duplicate envelope metadata key");
        if (!fixedFieldsValidated)
        {
            ValidateHeaderString(header, header.ChannelName, validateUnicode);
            ValidateHeaderString(header, header.MessageName, validateUnicode);
            ValidateHeaderString(header, header.ContentType, validateUnicode);
        }
        ValidateHeaderString(header, header.CorrelationId, validateUnicode);
        ValidateHeaderString(header, header.DeadlineText, validateUnicode);
        ValidateHeaderString(header, header.Topic, validateUnicode);
        ValidateHeaderString(header, header.ErrorCode, validateUnicode);
        ValidateHeaderString(header, header.ErrorMessage, validateUnicode);
        ValidateHeaderString(header, header.Source, validateUnicode);
        ValidateHeaderString(header, flowId, validateUnicode);
        if (header.Metadata is { Count: > 0 } metadata)
        {
            var remaining = ServiceWireValidator.BOUNDS.metadataBytes;
            foreach (var (key, value) in metadata)
            {
                if (string.IsNullOrEmpty(key) || value is null)
                    throw new ZLinkEnvelopeProtocolException(
                        header,
                        "ZLink envelope metadata keys must be non-empty."
                    );
                ValidateHeaderString(header, key, validateUnicode);
                ValidateHeaderString(header, value, validateUnicode);
                if (
                    !ZLinkMeshMetadataCodec.TryAddChannelHeaderEntry(
                        ref remaining,
                        ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(key),
                        ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(value)
                    )
                )
                    throw new ZLinkEnvelopeProtocolException(
                        header,
                        $"ZLink envelope metadata exceeds the {ServiceWireValidator.BOUNDS.metadataBytes}-byte limit."
                    );
            }
        }
        if (!fixedFieldsValidated && !IsValidMessageKind(header.Kind))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope message kind is invalid."
            );

        if (header.CorrelationId is not null && !CanCorrelateReply(header))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope correlation id must be 1..64 ASCII characters."
            );

        var hasFlowId = flowId is not null;
        var hasFlowOrigin = flowOrigin is not null;
        if (validateFlow && hasFlowId != hasFlowOrigin)
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope flow id and origin must be present together."
            );

        if (validateFlow)
        {
            if (flowOrigin is { } providedOrigin && !IsValidFlowOrigin(providedOrigin))
                throw new ZLinkEnvelopeProtocolException(
                    header,
                    "ZLink envelope flow origin is invalid."
                );
            if (hasFlowId && !ZlinkStreamFlowId.IsValid(flowId))
                throw new ZLinkEnvelopeProtocolException(
                    header,
                    "ZLink envelope flow id must be UUIDv7."
                );
        }
    }

    private static void ValidateHeaderString(
        ZLinkEnvelopeHeader header,
        string? value,
        bool validateUnicode
    )
    {
        if (value is null)
            return;
        if (validateUnicode)
        {
            try
            {
                _ = ZLinkMeshMetadataCodec.StrictUtf8.GetByteCount(value);
            }
            catch (EncoderFallbackException)
            {
                throw new ZLinkEnvelopeProtocolException(
                    header,
                    "ZLink envelope strings must contain valid Unicode."
                );
            }
        }
        if (value.Contains('\0'))
            throw new ZLinkEnvelopeProtocolException(
                header,
                "ZLink envelope strings must not contain NUL."
            );
    }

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

    public static bool CanCorrelateReply(ZLinkEnvelopeHeader header)
    {
        var correlation = header.CorrelationId;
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
