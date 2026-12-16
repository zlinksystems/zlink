using Systems.Zlink.Stream.Connector.Runtime;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Messaging;

// Owns the metadata half of every mesh-plane call builder (05-route-mesh §6):
// last-write-wins accumulation and canonical-frame encoding. Call builders
// allocate this owner only when metadata is supplied.
internal sealed class ZLinkCallMetadata
{
    private Dictionary<string, string>? _values;

    internal static void Set(ref ZLinkCallMetadata? metadata, string key, string value) =>
        GetOrCreate(ref metadata).Set(key, value);

    internal static void Merge(ref ZLinkCallMetadata? metadata, ZLinkMessageMetadata values) =>
        GetOrCreate(ref metadata).Merge(values);

    private static ZLinkCallMetadata GetOrCreate(ref ZLinkCallMetadata? metadata) =>
        metadata ??= new ZLinkCallMetadata();

    internal static Pb.MetadataFrame? Encode(ZLinkCallMetadata? metadata) => metadata?.Encode();

    internal static ZLinkMessageMetadata Snapshot(ZLinkCallMetadata? metadata) =>
        metadata?.Snapshot() ?? ZLinkMessageMetadata.Empty;

    internal static (
        IReadOnlyDictionary<string, string>? Header,
        Pb.MetadataFrame? Frame
    ) EncodeChannel(ZLinkCallMetadata? metadata, bool clientServer) =>
        clientServer ? (Snapshot(metadata).Values, default) : (null, Encode(metadata));

    internal static ZlinkStreamMetadata ToStreamMetadata(ZLinkCallMetadata? metadata) =>
        metadata?.ToStreamMetadata() ?? ZlinkStreamMetadata.Empty;

    public void Set(string key, string value)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(value);
        (_values ??= new Dictionary<string, string>(StringComparer.Ordinal))[key] = value;
    }

    public void Merge(ZLinkMessageMetadata metadata)
    {
        ArgumentNullException.ThrowIfNull(metadata);
        foreach (var pair in metadata.Values)
            Set(pair.Key, pair.Value);
    }

    public Pb.MetadataFrame? Encode()
    {
        if (_values is null || _values.Count == 0)
            return default;
        return ZLinkMeshMetadataCodec.CreateWireMetadata(_values);
    }

    internal ZLinkMessageMetadata Snapshot() =>
        _values is null || _values.Count == 0
            ? ZLinkMessageMetadata.Empty
            : new ZLinkMessageMetadata(_values);

    public ZlinkStreamMetadata ToStreamMetadata()
    {
        ZLinkMeshMetadataCodec.ValidateWireMetadata(
            ZLinkMeshMetadataCodec.CreateWireMetadata(Snapshot())
        );
        var metadata = ZlinkStreamMetadata.Empty;
        if (_values is null)
            return metadata;
        foreach (var (key, value) in _values)
            metadata = metadata.With(key, value);
        return metadata;
    }
}
