using System.Text.Json;
using System.Text.Json.Serialization;
using Systems.Zlink.Stream.Connector.Contracts;
using Zlink.Framework.Contracts.Codecs;
using Zlink.Framework.Contracts.Handlers;
using Zlink.NetworkSync.Wire;

namespace Zlink.NetworkSync.Server;

/// <summary>Registers the STREAM Raw codec for network sync snapshots.</summary>
public sealed class NetworkSyncWireCodec : IZLinkCodecExtension, IZlinkStreamCodecRegistration
{
    private const string ContentType = "application/x-zlink-network-sync-objects-v2";

    string IZlinkStreamCodecRegistration.ContentType => ContentType;

    ZlinkStreamCodec IZlinkStreamCodecRegistration.Codec => ZlinkStreamCodec.Raw;

    public void Register(IZLinkCodecRegistrar codecs) =>
        codecs.AddSerializer(ContentType, new Serializer(), static type => type == typeof(NetworkSyncObjectsV2));

    private sealed class Serializer : IZLinkMessageSerializer
    {
        public ZLinkEncodedPayload Serialize(object value, Type type) =>
            ZLinkEncodedPayload.From(ObjectWire.Encode(((NetworkSyncObjectsV2)value).Packet));

        public object Deserialize(ZLinkEncodedPayload payload, Type type) =>
            new NetworkSyncObjectsV2(ObjectWire.Decode(payload.Bytes));
    }
}

[ZLinkPacket(ObjectWire.PacketName)]
[JsonConverter(typeof(MissingNetworkSyncWireCodec))]
internal sealed record NetworkSyncObjectsV2(ObjectPacket Packet);

internal sealed class MissingNetworkSyncWireCodec : JsonConverter<NetworkSyncObjectsV2>
{
    private const string MissingRegistration = "NetworkSyncWireCodec is not registered";

    internal static bool IsRegistrationError(Exception error) =>
        error is InvalidOperationException && error.Message == MissingRegistration;

    public override NetworkSyncObjectsV2 Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        throw new InvalidOperationException(MissingRegistration);

    public override void Write(Utf8JsonWriter writer, NetworkSyncObjectsV2 value, JsonSerializerOptions options) =>
        throw new InvalidOperationException(MissingRegistration);
}
