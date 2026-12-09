using System.Buffers.Binary;

namespace Systems.Zlink.Stream.Connector.Runtime.Protocol.Framing;

internal readonly record struct ZlinkStreamFrame(
    ReadOnlyMemory<byte> Header,
    ReadOnlyMemory<byte> Payload,
    ZlinkUdpPacketInfo? UdpInfo = null
);

internal static class ZlinkStreamFrameCodec
{
    internal const int PrefixSize = sizeof(ushort) + sizeof(uint);

    /// <summary>
    ///     The only frame length limit: the largest array the platform can allocate. It is the
    ///     value of <c>Array.MaxLength</c>, spelled as a constant because the netstandard2.1
    ///     target does not have that property.
    /// </summary>
    internal const int MaxFrameLength = 0x7FFFFFC7;

    public static byte[] Encode(ReadOnlySpan<byte> header, ReadOnlySpan<byte> payload)
    {
        ValidateSendFrame(header.Length, payload.Length);
        var frame = new byte[GetFrameSize(header.Length, payload.Length)];
        WritePrefix(frame.AsSpan(0, PrefixSize), header.Length, payload.Length);
        header.CopyTo(frame.AsSpan(PrefixSize, header.Length));
        payload.CopyTo(frame.AsSpan(PrefixSize + header.Length, payload.Length));
        return frame;
    }

    public static bool TryDecode(
        ReadOnlySpan<byte> frame,
        out ReadOnlySpan<byte> header,
        out ReadOnlySpan<byte> payload
    )
    {
        header = default;
        payload = default;
        if (frame.Length < PrefixSize)
            return false;

        var headerSize = BinaryPrimitives.ReadUInt16BigEndian(frame[..sizeof(ushort)]);
        var payloadSize = BinaryPrimitives.ReadUInt32BigEndian(
            frame.Slice(sizeof(ushort), sizeof(uint))
        );
        if (PrefixSize + (long)headerSize + payloadSize > MaxFrameLength)
            return false;

        var totalSize = PrefixSize + headerSize + (int)payloadSize;
        if (frame.Length != totalSize)
            return false;

        header = frame.Slice(PrefixSize, headerSize);
        payload = frame.Slice(PrefixSize + headerSize, (int)payloadSize);
        return true;
    }

    public static void ValidateSendFrame(int headerLength, int payloadLength)
    {
        if (headerLength > ushort.MaxValue)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "Header exceeds u16 header_size."
            );

        if ((long)PrefixSize + headerLength + payloadLength > MaxFrameLength)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "Frame length exceeds the platform array range."
            );
    }

    public static void WritePrefix(Span<byte> destination, int headerLength, int payloadLength)
    {
        if (destination.Length < PrefixSize)
            throw new ArgumentException(
                $"Frame prefix destination must be at least {PrefixSize} bytes.",
                nameof(destination)
            );

        ValidateSendFrame(headerLength, payloadLength);
        BinaryPrimitives.WriteUInt16BigEndian(destination[..sizeof(ushort)], (ushort)headerLength);
        BinaryPrimitives.WriteUInt32BigEndian(
            destination.Slice(sizeof(ushort), sizeof(uint)),
            (uint)payloadLength
        );
    }

    public static int GetFrameSize(int headerLength, int payloadLength)
    {
        ValidateSendFrame(headerLength, payloadLength);
        return checked(PrefixSize + headerLength + payloadLength);
    }

    public static void WriteFrame(
        Span<byte> destination,
        ReadOnlyMemory<byte> header,
        ReadOnlyMemory<byte> payload
    )
    {
        var totalSize = GetFrameSize(header.Length, payload.Length);
        if (destination.Length < totalSize)
            throw new ArgumentException(
                "Frame destination is smaller than the encoded frame.",
                nameof(destination)
            );

        WritePrefix(destination[..PrefixSize], header.Length, payload.Length);
        header.Span.CopyTo(destination[PrefixSize..]);
        payload.Span.CopyTo(destination[(PrefixSize + header.Length)..]);
    }

    public static async ValueTask<ZlinkStreamFrame> ReadAsync(
        ZlinkByteStreamConnection connection,
        CancellationToken cancellationToken
    )
    {
        var prefix = new byte[PrefixSize];
        await ReadExactAsync(connection, prefix, cancellationToken).ConfigureAwait(false);
        var headerSize = BinaryPrimitives.ReadUInt16BigEndian(prefix.AsSpan(0, sizeof(ushort)));
        var payloadSize = BinaryPrimitives.ReadUInt32BigEndian(
            prefix.AsSpan(sizeof(ushort), sizeof(uint))
        );
        if (PrefixSize + (long)headerSize + payloadSize > MaxFrameLength)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.FrameDecodeFailed,
                "Frame length exceeds the platform array range."
            );

        var header = new byte[headerSize];
        var payload = new byte[(int)payloadSize];
        await ReadExactAsync(connection, header, cancellationToken).ConfigureAwait(false);
        await ReadExactAsync(connection, payload, cancellationToken).ConfigureAwait(false);
        return new ZlinkStreamFrame(header, payload);
    }

    private static async ValueTask ReadExactAsync(
        ZlinkByteStreamConnection connection,
        Memory<byte> buffer,
        CancellationToken cancellationToken
    )
    {
        var read = 0;
        while (read < buffer.Length)
        {
            var count = await connection
                .ReadAsync(buffer.Slice(read), cancellationToken)
                .ConfigureAwait(false);
            if (count == 0)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.Disconnected,
                    "Remote stream closed."
                );

            read += count;
        }
    }
}
