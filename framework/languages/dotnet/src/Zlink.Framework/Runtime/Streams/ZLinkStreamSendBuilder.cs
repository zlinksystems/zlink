namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkStreamSendBuilder<TMessage>(
    TMessage message,
    ZLinkCodecRegistryBuilder codecs,
    IZlinkStreamCompressionCodec? compressionCodec
)
{
    private static readonly IZlinkStreamPacketNameResolver MessageNameResolver =
        ZLinkStreamProtocolDefaults.PacketNameResolver;

    private bool _compress;
    private int _executed;

    public bool CompressionEnabled => _compress;

    public string MessageName => _messageName;

    private readonly string _messageName = MessageNameResolver.Resolve(typeof(TMessage));
    private ZlinkStreamMetadata _metadata = ZlinkStreamMetadata.Empty;

    public void AddMetadata(string key, string value)
    {
        _metadata = _metadata.With(key, value);
    }

    public void EnableCompression()
    {
        _compress = true;
    }

    public ZlinkStreamHeader Write(
        Func<
            ZlinkStreamCodec,
            ZlinkStreamHeaderFlags,
            string,
            ZlinkStreamMetadata,
            ZlinkStreamHeader
        > createHeader,
        Func<Message, bool> write,
        string errorMessage,
        ZLinkMessageFlowTracer flow
    )
    {
        using var frame = Build(createHeader, flow, default, out var header);
        if (!write(frame))
            throw new InvalidOperationException(errorMessage);
        return header;
    }

    public Message Build(
        Func<
            ZlinkStreamCodec,
            ZlinkStreamHeaderFlags,
            string,
            ZlinkStreamMetadata,
            ZlinkStreamHeader
        > createHeader,
        ZLinkMessageFlowTracer flow,
        in ZLinkOutboundMessage outbound,
        out ZlinkStreamHeader header
    )
    {
        if (Interlocked.Exchange(ref _executed, 1) != 0)
            throw new InvalidOperationException("Stream send builders can be executed only once.");

        var (codec, payload) = ZLinkOutboundEncoding.Encode(
            flow,
            outbound,
            this,
            static builder => builder.EncodePayload()
        );
        var flags = _compress
            ? ZlinkStreamHeaderFlags.PayloadCompressed
            : ZlinkStreamHeaderFlags.None;

        header = createHeader(codec, flags, _messageName, _metadata);
        var frame = ZLinkStreamFrameCodec.Encode(
            ZLinkStreamProtocolDefaults.EncodeHeader(header).Span,
            payload.Span
        );
        return Message.From(frame);
    }

    private (ZlinkStreamCodec Codec, ReadOnlyMemory<byte> Payload) EncodePayload()
    {
        var encoded = ZLinkStreamPacketPayloadCodec.Encode(message, typeof(TMessage), codecs);
        return (
            encoded.Codec,
            _compress
                ? ZLinkStreamProtocolDefaults.Compress(compressionCodec, encoded.Payload)
                : encoded.Payload
        );
    }
}
