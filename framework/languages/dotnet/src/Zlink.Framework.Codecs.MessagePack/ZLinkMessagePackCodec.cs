using MessagePack;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Codecs;

namespace Zlink.Framework.Codecs.MessagePack;

public sealed class ZLinkMessagePackCodec
    : IZLinkCodecExtension,
        IZlinkStreamPayloadCodec,
        IZlinkStreamCodecRegistration
{
    private const string CodecContentType = "application/x-msgpack";

    private ZLinkMessagePackCodec() { }

    public static ZLinkMessagePackCodec Default { get; } = new();

    public void Register(IZLinkCodecRegistrar codecs)
    {
        ArgumentNullException.ThrowIfNull(codecs);
        codecs.AddSerializer(
            CodecContentType,
            MessagePackSerializerAdapter.Instance,
            type => type.GetCustomAttributes(typeof(MessagePackObjectAttribute), true).Length > 0
        );
    }

    string IZlinkStreamCodecRegistration.ContentType => CodecContentType;

    ZlinkStreamCodec IZlinkStreamCodecRegistration.Codec => ZlinkStreamCodec.MessagePack;

    public ZlinkStreamEncodedPayload Encode<TPayload>(TPayload payload)
    {
        using var written = Write(payload, typeof(TPayload));
        return new ZlinkStreamEncodedPayload(
            ZlinkStreamCodec.MessagePack,
            written.WrittenSpan.ToArray(),
            typeof(TPayload)
        );
    }

    public TPayload Decode<TPayload>(ZlinkStreamEncodedPayload payload)
    {
        if (payload.Codec != ZlinkStreamCodec.MessagePack)
            throw new InvalidOperationException(
                $"Stream payload codec is {payload.Codec}, not MessagePack."
            );

        return MessagePackSerializer.Deserialize<TPayload>(
            payload.Payload,
            MessagePackSerializerOptions.Standard
        );
    }

    // The array-returning MessagePackSerializer.Serialize overloads write to an array the
    // library shares between all calls on a thread, including a call a payload callback
    // makes. This buffer belongs to one call until the caller disposes it.
    private static ZLinkMessagePackBufferWriter Write<TValue>(TValue value, Type type)
    {
        var writer = ZLinkMessagePackBufferWriter.Take();
        try
        {
            // The generic overload does not box a struct payload.
            if (type == typeof(TValue))
                MessagePackSerializer.Serialize(
                    writer,
                    value,
                    MessagePackSerializerOptions.Standard
                );
            else
                MessagePackSerializer.Serialize(
                    type,
                    writer,
                    value,
                    MessagePackSerializerOptions.Standard
                );
            return writer;
        }
        catch
        {
            writer.Dispose();
            throw;
        }
    }

    private sealed class MessagePackSerializerAdapter : IZLinkMessageSerializer
    {
        public static MessagePackSerializerAdapter Instance { get; } = new();

        public ZLinkEncodedPayload Serialize(object value, Type type)
        {
            using var written = Write(value, type);
            return ZLinkEncodedPayload.From(written.WrittenSpan);
        }

        public object? Deserialize(ZLinkEncodedPayload payload, Type type)
        {
            return MessagePackSerializer.Deserialize(
                type,
                payload.Bytes,
                MessagePackSerializerOptions.Standard
            );
        }
    }
}
