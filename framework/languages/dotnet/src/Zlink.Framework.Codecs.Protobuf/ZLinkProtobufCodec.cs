using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Codecs;
using BuiltInProtobufCodec = Zlink.Framework.Codecs.ZLinkProtobufCodec;

namespace Zlink.Framework.Codecs.Protobuf;

/// <summary>Provides the Protobuf payload codec for stream connectors.</summary>
public sealed class ZLinkProtobufCodec
    : IZLinkCodecExtension,
        IZlinkStreamPayloadCodec,
        IZlinkStreamCodecRegistration
{
    private ZLinkProtobufCodec() { }

    public static ZLinkProtobufCodec Default { get; } = new();

    public void Register(IZLinkCodecRegistrar codecs)
    {
        ArgumentNullException.ThrowIfNull(codecs);
        codecs.AddSerializer(
            BuiltInProtobufCodec.CodecContentType,
            BuiltInProtobufCodec.FrameworkSerializer,
            BuiltInProtobufCodec.CanSerialize
        );
    }

    string IZlinkStreamCodecRegistration.ContentType => BuiltInProtobufCodec.CodecContentType;

    ZlinkStreamCodec IZlinkStreamCodecRegistration.Codec => ZlinkStreamCodec.Protobuf;

    public ZlinkStreamEncodedPayload Encode<TPayload>(TPayload payload) =>
        BuiltInProtobufCodec.Default.Encode(payload);

    public TPayload Decode<TPayload>(ZlinkStreamEncodedPayload payload) =>
        BuiltInProtobufCodec.Default.Decode<TPayload>(payload);
}
