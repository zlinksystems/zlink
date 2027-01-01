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
        using var encoded = PrepareHeader(header, contentType);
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
            return WriteMultipartWithHeader(
                header,
                contentType,
                state,
                write,
                ReadOnlySpan<byte>.Empty
            );

        if (serializer is null && bodyType != typeof(Message) && bodyType != typeof(ZLinkMessage))
        {
            using var payload = ZLinkFrameworkJsonPayloadCodec.SerializePooled(body, bodyType);
            return WriteMultipartWithHeader(header, contentType, state, write, payload.WrittenSpan);
        }

        using var bodyMessage = EncodeBody(body, bodyType, serializer, codecs, ref contentType);
        return WriteMultipartWithHeader(
            header,
            contentType,
            state,
            write,
            bodyMessage.AsReadOnlySpan()
        );
    }

    [ThreadStatic]
    private static ProtoChannelHeader? _spareHeader;

    private static ProtoChannelHeader TakeScratchHeader()
    {
        var proto = _spareHeader;
        if (proto is not null)
        {
            _spareHeader = null;
            return proto;
        }
        return new ProtoChannelHeader();
    }

    private static void ReturnScratchHeader(ProtoChannelHeader proto)
    {
        proto.Kind = (ProtoChannelKind)0;
        proto.ChannelName = string.Empty;
        proto.MessageName = string.Empty;
        proto.ContentType = string.Empty;
        proto.ClearCorrelationId();
        proto.ClearDeadline();
        proto.ClearErrorCode();
        proto.ClearErrorMessage();
        proto.ClearFlowId();
        proto.ClearFlowOrigin();
        proto.ClearSource();
        proto.ClearTopic();
        proto.Metadata.Clear();
        if (_spareHeader is null)
            _spareHeader = proto;
    }

    private static TResult WriteMultipartWithHeader<TState, TResult>(
        ZLinkEnvelopeHeader header,
        string contentType,
        TState state,
        MultipartPayloadWriter<TState, TResult> write,
        ReadOnlySpan<byte> payload
    )
    {
        using var encoded = PrepareHeader(header, contentType);
        return write(state, encoded, payload);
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
        return new EncodedHeader(
            ToProto(header, contentType, flowId, flowOrigin, prefix),
            prefix,
            pooled: true
        );
    }

    internal readonly struct EncodedHeader(
        ProtoChannelHeader protobuf,
        byte[]? prefix,
        bool pooled = false
    ) : IDisposable
    {
        internal int Size => (prefix?.Length ?? 0) + protobuf.CalculateSize();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void WriteTo(Span<byte> destination)
        {
            if (prefix is not null)
            {
                prefix.AsSpan().CopyTo(destination);
                destination = destination[prefix.Length..];
            }
            protobuf.WriteTo(destination);
        }

        public void Dispose()
        {
            if (pooled)
                ReturnScratchHeader(protobuf);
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
            var bytes = FixedFields(header, contentType).ToByteArray();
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

    [ThreadStatic]
    private static ProtoChannelHeader? _decodeScratchHeader;

    private static ProtoChannelHeader TakeDecodeScratchHeader()
    {
        var proto = _decodeScratchHeader;
        if (proto is not null)
        {
            _decodeScratchHeader = null;
            return proto;
        }
        return new ProtoChannelHeader();
    }

    private static void ReturnDecodeScratchHeader(ProtoChannelHeader proto)
    {
        var metadataCapacity = proto.Metadata.Capacity;
        proto.Kind = (ProtoChannelKind)0;
        proto.ChannelName = string.Empty;
        proto.MessageName = string.Empty;
        proto.ContentType = string.Empty;
        if (proto.HasCorrelationId)
            proto.ClearCorrelationId();
        if (proto.HasDeadline)
            proto.ClearDeadline();
        if (proto.HasErrorCode)
            proto.ClearErrorCode();
        if (proto.HasErrorMessage)
            proto.ClearErrorMessage();
        if (proto.HasFlowId)
            proto.ClearFlowId();
        if (proto.HasFlowOrigin)
            proto.ClearFlowOrigin();
        if (proto.HasSource)
            proto.ClearSource();
        if (proto.HasTopic)
            proto.ClearTopic();
        if (proto.Metadata.Count > 0)
            proto.Metadata.Clear();
        // Discard if unknown fields remain (CalculateSize() > 0) or metadata grew large.
        if (proto.CalculateSize() == 0 && metadataCapacity <= 8 && _decodeScratchHeader is null)
            _decodeScratchHeader = proto;
    }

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

        internal static void Learn(ReadOnlySpan<byte> bytes, ZLinkEnvelopeHeader header)
        {
            if (!IsValidMessageKind(header.Kind) || header.ContentType.Length == 0)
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

            var prefixBytes = FixedFields(header, header.ContentType).ToByteArray();
            if (prefixBytes.Length != prefixLen || !bytes[..prefixLen].SequenceEqual(prefixBytes))
                return;

            lock (_writeGate)
            {
                var existing = _buckets[bucket];
                if (existing is not null && existing.Bytes.AsSpan().SequenceEqual(prefixBytes))
                    return;

                var entry = new Entry(
                    header.Kind,
                    header.ChannelName,
                    header.MessageName,
                    header.ContentType,
                    prefixBytes
                );
                Volatile.Write(ref _buckets[bucket], entry);
            }
        }
    }

    internal static ZLinkEnvelopeHeader DecodeHeader(ReadOnlySpan<byte> bytes, bool validateFlow)
    {
        var prefix = DecodedHeaderPrefixCache.TryMatch(bytes);
        if (prefix is not null)
        {
            if (bytes.Length == prefix.Bytes.Length)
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

            return DecodeHeaderWithPrefix(bytes, prefix, validateFlow);
        }

        return DecodeHeaderSlow(bytes, validateFlow);
    }

    private static ZLinkEnvelopeHeader DecodeHeaderWithPrefix(
        ReadOnlySpan<byte> bytes,
        DecodedHeaderPrefixCache.Entry prefix,
        bool validateFlow
    )
    {
        var proto = TakeDecodeScratchHeader();
        try
        {
            proto.Kind = (ProtoChannelKind)(int)prefix.Kind;
            proto.ChannelName = prefix.ChannelName;
            proto.MessageName = prefix.MessageName;
            proto.ContentType = prefix.ContentType;
            try
            {
                proto.MergeFrom(bytes[prefix.Bytes.Length..]);
            }
            catch (Exception error)
                when (error is Google.Protobuf.InvalidProtocolBufferException or ArgumentException)
            {
                throw new ZLinkEnvelopeProtocolException(
                    InvalidProtocolHeader(),
                    $"ZLink envelope header is invalid: {error.Message}"
                );
            }

            var fixedFieldsUnchanged =
                (ZLinkMessageKind)(int)proto.Kind == prefix.Kind
                && ReferenceEquals(proto.ChannelName, prefix.ChannelName)
                && ReferenceEquals(proto.MessageName, prefix.MessageName)
                && ReferenceEquals(proto.ContentType, prefix.ContentType);

            var header = FromProto(proto, validateFlow, out var metadataHasDuplicate);
            ValidateProtocolHeader(
                header,
                validateFlow,
                validateUnicode: false,
                metadataHasDuplicate: metadataHasDuplicate,
                fixedFieldsValidated: fixedFieldsUnchanged
            );
            return header;
        }
        finally
        {
            ReturnDecodeScratchHeader(proto);
        }
    }

    private static ZLinkEnvelopeHeader DecodeHeaderSlow(ReadOnlySpan<byte> bytes, bool validateFlow)
    {
        var proto = TakeDecodeScratchHeader();
        try
        {
            try
            {
                proto.MergeFrom(bytes);
            }
            catch (Exception error)
                when (error is Google.Protobuf.InvalidProtocolBufferException or ArgumentException)
            {
                throw new ZLinkEnvelopeProtocolException(
                    InvalidProtocolHeader(),
                    $"ZLink envelope header is invalid: {error.Message}"
                );
            }

            var header = FromProto(proto, validateFlow, out var metadataHasDuplicate);
            ValidateProtocolHeader(
                header,
                validateFlow,
                validateUnicode: false,
                metadataHasDuplicate: metadataHasDuplicate
            );
            DecodedHeaderPrefixCache.Learn(bytes, header);
            return header;
        }
        finally
        {
            ReturnDecodeScratchHeader(proto);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static ProtoChannelHeader FixedFields(ZLinkEnvelopeHeader header, string contentType) =>
        new()
        {
            Kind = (ProtoChannelKind)(int)header.Kind,
            ChannelName = header.ChannelName,
            MessageName = header.MessageName,
            ContentType = contentType,
        };

    private static ProtoChannelHeader ToProto(
        ZLinkEnvelopeHeader header,
        string contentType,
        string? flowId,
        ZLinkFlowOrigin? flowOrigin,
        byte[]? prefix
    )
    {
        var proto = TakeScratchHeader();
        try
        {
            if (prefix is null)
            {
                proto.Kind = (ProtoChannelKind)(int)header.Kind;
                proto.ChannelName = header.ChannelName;
                proto.MessageName = header.MessageName;
                proto.ContentType = contentType;
            }
            if (header.CorrelationId is not null)
                proto.CorrelationId = header.CorrelationId;
            var deadline = header.DeadlineText ?? FormatHeaderDeadline(header.Deadline);
            if (deadline is not null)
                proto.Deadline = deadline;
            if (header.ErrorCode is not null)
                proto.ErrorCode = header.ErrorCode;
            if (header.ErrorMessage is not null)
                proto.ErrorMessage = header.ErrorMessage;
            if (flowId is not null)
                proto.FlowId = flowId;
            if (flowOrigin is { } origin)
                proto.FlowOrigin = (ProtoFlowOrigin)(int)origin;
            if (header.Source is not null)
                proto.Source = header.Source;
            if (header.Topic is not null)
                proto.Topic = header.Topic;
            if (header.Metadata is { Count: > 0 } metadata)
                WriteMetadata(proto, metadata);
            return proto;
        }
        catch
        {
            ReturnScratchHeader(proto);
            throw;
        }
    }

    private static void WriteMetadata(
        ProtoChannelHeader header,
        IReadOnlyDictionary<string, string> metadata
    )
    {
        foreach (
            var (key, value) in metadata.OrderBy(
                static pair => pair.Key,
                ZLinkUtf8ByteComparer.Instance
            )
        )
            header.Metadata.Add(new ProtoMetadataEntry { Key = key, Value = value });
    }

    private static ZLinkEnvelopeHeader FromProto(
        ProtoChannelHeader proto,
        bool validateFlow,
        out bool metadataHasDuplicate
    )
    {
        var deadlineText = proto.HasDeadline ? proto.Deadline : null;

        var metadata =
            proto.Metadata.Count == 0
                ? null
                : new Dictionary<string, string>(proto.Metadata.Count, StringComparer.Ordinal);
        metadataHasDuplicate = false;
        if (metadata is not null)
            foreach (var entry in proto.Metadata)
                if (!metadata.TryAdd(entry.Key, entry.Value))
                    metadataHasDuplicate = true;

        var header = new ZLinkEnvelopeHeader(
            (ZLinkMessageKind)(int)proto.Kind,
            proto.ChannelName,
            proto.MessageName,
            proto.ContentType,
            proto.HasCorrelationId ? proto.CorrelationId : null,
            null,
            proto.HasTopic ? proto.Topic : null,
            proto.HasErrorCode ? proto.ErrorCode : null,
            proto.HasErrorMessage ? proto.ErrorMessage : null,
            proto.HasSource ? proto.Source : null
        )
        {
            DeadlineText = deadlineText,
            FlowId = validateFlow && proto.HasFlowId ? proto.FlowId : null,
            FlowOrigin =
                validateFlow && proto.HasFlowOrigin ? (ZLinkFlowOrigin)(int)proto.FlowOrigin : null,
            Metadata = metadata,
        };
        return header;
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
