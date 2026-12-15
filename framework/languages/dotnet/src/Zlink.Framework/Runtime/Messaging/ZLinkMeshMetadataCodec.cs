using System.Text;
using Google.Protobuf;
using Zlink.Framework.Contracts.Streams;
using Zlink.Framework.Runtime.Protocol.ChannelHeaderV1;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Messaging;

internal static class ZLinkMeshMetadataCodec
{
    internal static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal static Pb.MetadataFrame? CreateWireMetadata(ZLinkMessageMetadata metadata) =>
        CreateWireMetadata(metadata.Values);

    internal static Pb.MetadataFrame? CreateWireMetadata(IReadOnlyDictionary<string, string> values)
    {
        if (values.Count == 0)
            return null;
        var frame = new Pb.MetadataFrame();
        frame.Items.AddRange(
            values
                .OrderBy(static pair => pair.Key, ZLinkUtf8ByteComparer.Instance)
                .Select(static pair => new Pb.MetadataEntry { Key = pair.Key, Value = pair.Value })
        );
        return frame;
    }

    internal static ZLinkMessageMetadata ProjectWireMetadata(Pb.MetadataFrame? frame) =>
        frame is null
            ? ZLinkMessageMetadata.Empty
            : new ZLinkMessageMetadata(
                frame.Items.ToDictionary(
                    static entry => entry.Key,
                    static entry => entry.Value,
                    StringComparer.Ordinal
                )
            );

    internal static void ValidateWireMetadata(Pb.MetadataFrame? frame)
    {
        if (frame is not null && ServiceWireValidator.Validate(frame) is { } error)
            throw new ArgumentException(
                $"Invalid application metadata at {error.Field} ({error.Rule})."
            );
    }

    internal static bool TryAddChannelHeaderEntry(ref int remaining, int keyBytes, int valueBytes)
    {
        var entryBodySize =
            (long)CodedOutputStream.ComputeTagSize(MetadataEntry.KeyFieldNumber)
            + CodedOutputStream.ComputeLengthSize(keyBytes)
            + keyBytes;
        // MetadataEntry.value is a proto3 string with implicit presence.
        if (valueBytes != 0)
            entryBodySize +=
                (long)CodedOutputStream.ComputeTagSize(MetadataEntry.ValueFieldNumber)
                + CodedOutputStream.ComputeLengthSize(valueBytes)
                + valueBytes;
        var fieldSize =
            CodedOutputStream.ComputeTagSize(ChannelHeader.MetadataFieldNumber)
            + CodedOutputStream.ComputeUInt64Size((ulong)entryBodySize)
            + entryBodySize;
        if (fieldSize > remaining)
            return false;
        remaining -= (int)fieldSize;
        return true;
    }
}
