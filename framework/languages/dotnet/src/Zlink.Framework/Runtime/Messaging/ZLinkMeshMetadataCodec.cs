using System.Buffers;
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
    internal static readonly IComparer<string> Utf8ByteComparer = Comparer<string>.Create(
        CompareUtf8CodePoints
    );

    internal static Pb.MetadataFrame? CreateWireMetadata(ZLinkMessageMetadata metadata) =>
        CreateWireMetadata(metadata.Values);

    internal static Pb.MetadataFrame? CreateWireMetadata(IReadOnlyDictionary<string, string> values)
    {
        if (values.Count == 0)
            return null;
        var frame = new Pb.MetadataFrame();
        frame.Items.AddRange(
            values
                .OrderBy(static pair => pair.Key, Utf8ByteComparer)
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

    private static int CompareUtf8CodePoints(string left, string right)
    {
        var leftSpan = left.AsSpan();
        var rightSpan = right.AsSpan();
        while (!leftSpan.IsEmpty && !rightSpan.IsEmpty)
        {
            var leftStatus = Rune.DecodeFromUtf16(leftSpan, out var leftRune, out var leftConsumed);
            var rightStatus = Rune.DecodeFromUtf16(
                rightSpan,
                out var rightRune,
                out var rightConsumed
            );
            if (leftStatus != OperationStatus.Done || rightStatus != OperationStatus.Done)
                throw new EncoderFallbackException("Metadata keys must contain valid Unicode.");
            var comparison = leftRune.Value.CompareTo(rightRune.Value);
            if (comparison != 0)
                return comparison;
            leftSpan = leftSpan[leftConsumed..];
            rightSpan = rightSpan[rightConsumed..];
        }
        return leftSpan.Length.CompareTo(rightSpan.Length);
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
