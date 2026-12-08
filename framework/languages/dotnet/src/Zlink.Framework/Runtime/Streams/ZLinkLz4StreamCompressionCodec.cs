using Systems.Zlink.Stream.Connector.Runtime.Protocol.Compression;

namespace Zlink.Framework.Runtime.Streams;

internal sealed class ZLinkLz4StreamCompressionCodec : IZlinkStreamCompressionCodec
{
    public static ReadOnlyMemory<byte> CompressPayload(ReadOnlyMemory<byte> payload)
    {
        return ZlinkStreamLz4PayloadCodec.Compress(payload);
    }

    public static ReadOnlyMemory<byte> DecompressPayload(ReadOnlyMemory<byte> payload)
    {
        return ZlinkStreamLz4PayloadCodec.Decompress(payload);
    }

    public static long GetDecompressedSize(ReadOnlyMemory<byte> payload)
    {
        return ZlinkStreamLz4PayloadCodec.GetDecompressedSize(payload);
    }

    public ReadOnlyMemory<byte> Compress(ReadOnlyMemory<byte> payload)
    {
        return CompressPayload(payload);
    }

    public ReadOnlyMemory<byte> Decompress(ReadOnlyMemory<byte> payload)
    {
        return DecompressPayload(payload);
    }
}
