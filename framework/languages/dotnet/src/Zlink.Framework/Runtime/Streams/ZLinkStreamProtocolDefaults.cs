using Systems.Zlink.Stream.Connector.Runtime.Protocol;

namespace Zlink.Framework.Runtime.Streams;

internal static class ZLinkStreamProtocolDefaults
{
    public static IZlinkStreamPacketNameResolver PacketNameResolver { get; } =
        new ZlinkStreamPacketNameResolver();

    public static ReadOnlyMemory<byte> EncodeHeader(ZlinkStreamHeader header)
    {
        return ZLinkStreamHeaderCodec.Encode(header);
    }

    public static ZlinkStreamHeader DecodeHeader(
        ReadOnlyMemory<byte> header,
        bool captureFlow = true
    )
    {
        return ZLinkStreamHeaderCodec.Decode(header, captureFlow);
    }

    public static IZlinkStreamCompressionCodec CreateLz4CompressionCodec()
    {
        return new ZLinkLz4StreamCompressionCodec();
    }

    public static ReadOnlyMemory<byte> Compress(
        IZlinkStreamCompressionCodec? compressionCodec,
        ReadOnlyMemory<byte> payload
    )
    {
        if (compressionCodec is null)
            throw new InvalidOperationException("Compression codec is not configured.");

        return compressionCodec.Compress(payload);
    }

    public static ReadOnlyMemory<byte> Decompress(
        IZlinkStreamCompressionCodec? compressionCodec,
        ReadOnlyMemory<byte> payload
    )
    {
        if (compressionCodec is null)
            throw new InvalidOperationException("Compression codec is not configured.");

        return compressionCodec.Decompress(payload);
    }

    // The only size bound is the STREAM node's MaxMessageSize; this is its single
    // decision point for compressed payloads. It runs on receive, before the packet
    // is admitted, and fails like the uncompressed EMSGSIZE path.
    public static void EnsureDecompressedWithinLimit(
        IZlinkStreamCompressionCodec? compressionCodec,
        ReadOnlyMemory<byte> payload,
        long maxMessageSize
    )
    {
        if (maxMessageSize <= 0 || compressionCodec is null)
            return;

        long decompressedSize;
        try
        {
            decompressedSize =
                compressionCodec is ZLinkLz4StreamCompressionCodec
                    ? ZLinkLz4StreamCompressionCodec.GetDecompressedSize(payload)
                    : compressionCodec.Decompress(payload).Length;
        }
        catch (Exception)
        {
            // A malformed payload is reported by the decode that follows.
            return;
        }

        if (decompressedSize > maxMessageSize)
            throw new InvalidDataException(
                "EMSGSIZE: decompressed STREAM payload exceeds MaxMessageSize."
            );
    }
}
