using Systems.Zlink;

public static class PerfStreamFraming
{
    public const int MaxFrameBytes = 16 * 1024 * 1024;

    public static Message BuildPacket(
        ReadOnlySpan<byte> headerBytes,
        ReadOnlySpan<byte> payloadBytes
    )
    {
        if (headerBytes.Length > ushort.MaxValue || payloadBytes.Length > MaxFrameBytes)
            throw new InvalidOperationException("stream packet is too large");

        Message packet = Message.Allocate(6 + headerBytes.Length + payloadBytes.Length);
        Span<byte> packetBytes = packet.AsSpan();
        packetBytes[0] = (byte)((headerBytes.Length >> 8) & 0xFF);
        packetBytes[1] = (byte)(headerBytes.Length & 0xFF);
        packetBytes[2] = (byte)((payloadBytes.Length >> 24) & 0xFF);
        packetBytes[3] = (byte)((payloadBytes.Length >> 16) & 0xFF);
        packetBytes[4] = (byte)((payloadBytes.Length >> 8) & 0xFF);
        packetBytes[5] = (byte)(payloadBytes.Length & 0xFF);
        headerBytes.CopyTo(packetBytes[6..]);
        payloadBytes.CopyTo(packetBytes[(6 + headerBytes.Length)..]);
        return packet;
    }

    public static Message BuildPacket(Message header, Message payload) =>
        BuildPacket(header.AsReadOnlySpan(), payload.AsReadOnlySpan());
}
