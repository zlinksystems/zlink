using System.Runtime.InteropServices;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal enum ZlinkUdpEventType
{
    None = 0,
    Connected = 1,
    Disconnected = 2,
    Message = 3,
}

internal readonly record struct ZlinkUdpEvent(
    ZlinkUdpEventType Type,
    byte[]? Data = null,
    string? DisconnectReason = null,
    bool ConnectionDenied = false,
    ZlinkUdpPacketInfo? PacketInfo = null
);

internal readonly record struct ZlinkUdpPacketInfo(
    byte Channel,
    uint Sequence,
    ushort BindingGeneration
);

[StructLayout(LayoutKind.Sequential)]
internal readonly struct ZlinkUdpReceiveDrops(
    ulong staleSequence,
    ulong invalidFrame,
    ulong oversizedFrame,
    ulong discardedByLegacyPoll
)
{
    public readonly ulong StaleSequence = staleSequence;
    public readonly ulong InvalidFrame = invalidFrame;
    public readonly ulong OversizedFrame = oversizedFrame;
    public readonly ulong DiscardedByLegacyPoll = discardedByLegacyPoll;
}

internal interface IZlinkUdpClient : IDisposable
{
    void Connect(byte[] token);

    void Update();

    ZlinkUdpEvent Poll();

    ZlinkUdpReceiveDrops GetReceiveDrops();

    bool TrySendReliable(ReadOnlyMemory<byte> frame);

    void SendUnreliable(
        byte channel,
        ushort bindingGeneration,
        ushort headerLength,
        ReadOnlyMemory<byte> body
    );
}

internal sealed class ZlinkUdpNativeClient : IZlinkUdpClient
{
    internal const int TokenSize = 2048;
    private const int SendBusy = -2;

    internal enum SubmitResult
    {
        Ok = 0,
        NotConnected = 2,
        InvalidArgument = 6,
        MessageTooLarge = 14,
    }

    internal sealed class SubmitException(SubmitResult result)
        : IOException($"UDP client submit result: {result} ({(int)result}).")
    {
        internal SubmitResult Result { get; } = result;
    }

    private readonly long _maxReceiveFrameSize;
    private IntPtr _client;

    private ZlinkUdpNativeClient(IntPtr client, int maxReceivePayloadSize)
    {
        _client = client;
        _maxReceiveFrameSize = ZlinkStreamFrameCodec.GetMaxReceiveFrameSize(maxReceivePayloadSize);
    }

    public static IZlinkUdpClient Create(
        ulong protocolId,
        ulong clientId,
        int maxReceivePayloadSize
    )
    {
        var client = Native.Create(protocolId, clientId);
        if (client == IntPtr.Zero)
            throw new IOException("Could not create the UDP client.");
        return new ZlinkUdpNativeClient(client, maxReceivePayloadSize);
    }

    public void Connect(byte[] token)
    {
        if (Native.Connect(_client, token, (UIntPtr)token.Length) != 0)
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "The UDP client rejected the connect token."
            );
    }

    public void Update()
    {
        if (Native.UpdateNow(_client) != 0)
            throw new IOException("Could not update the UDP client.");
    }

    public ZlinkUdpEvent Poll()
    {
        if (Native.PollPacket(_client, out var packet, (UIntPtr)1) == UIntPtr.Zero)
            return default;

        var entry = packet.Event;
        try
        {
            if (entry.Type == ZlinkUdpEventType.Disconnected)
                return new ZlinkUdpEvent(
                    entry.Type,
                    DisconnectReason: Marshal.PtrToStringAnsi(
                        Native.DisconnectReason(entry.Reason)
                    ),
                    ConnectionDenied: entry.Denied != 0
                );

            if (entry.Type != ZlinkUdpEventType.Message)
                return new ZlinkUdpEvent(entry.Type);

            var length = entry.Length.ToUInt64();
            if (length > (ulong)_maxReceiveFrameSize || length > int.MaxValue)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.FrameTooLarge,
                    "UDP frame exceeds MaxReceivePayloadSize."
                );

            var frame = new byte[(int)length];
            if (frame.Length != 0)
                Marshal.Copy(entry.Data, frame, 0, frame.Length);
            return new ZlinkUdpEvent(
                entry.Type,
                frame,
                PacketInfo: packet.Unreliable == 0
                    ? null
                    : new ZlinkUdpPacketInfo(
                        packet.Channel,
                        packet.Sequence,
                        packet.BindingGeneration
                    )
            );
        }
        finally
        {
            Native.Release(ref entry);
        }
    }

    public ZlinkUdpReceiveDrops GetReceiveDrops() => Native.GetReceiveDrops(_client);

    public bool TrySendReliable(ReadOnlyMemory<byte> frame) =>
        Send(frame) switch
        {
            0 => true,
            SendBusy => false,
            _ => throw new IOException("The UDP client rejected the reliable frame."),
        };

    public void SendUnreliable(
        byte channel,
        ushort bindingGeneration,
        ushort headerLength,
        ReadOnlyMemory<byte> body
    )
    {
        var code = (SubmitResult)Send(body, channel, bindingGeneration, headerLength);
        if (code == SubmitResult.Ok)
            return;

        throw code switch
        {
            SubmitResult.MessageTooLarge => ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "The UDP unreliable body exceeds the native send limit.",
                new SubmitException(code)
            ),
            SubmitResult.InvalidArgument => ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ValidationFailed,
                "The UDP unreliable header is outside the body."
            ),
            SubmitResult.NotConnected => ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.Disconnected,
                "The UDP connection is closed."
            ),
            _ => ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.SendFailed,
                "The UDP client could not queue the unreliable frame."
            ),
        };
    }

    private int Send(
        ReadOnlyMemory<byte> frame,
        byte? unreliableChannel = null,
        ushort bindingGeneration = 0,
        ushort headerLength = 0
    )
    {
        if (!MemoryMarshal.TryGetArray(frame, out var segment))
            segment = new ArraySegment<byte>(frame.ToArray());

        var pin = GCHandle.Alloc(segment.Array!, GCHandleType.Pinned);
        try
        {
            var address = IntPtr.Add(pin.AddrOfPinnedObject(), segment.Offset);
            var length = (UIntPtr)segment.Count;
            return unreliableChannel is { } channel
                ? (int)
                    Native.SendUnreliable(
                        _client,
                        channel,
                        bindingGeneration,
                        headerLength,
                        address,
                        length
                    )
                : Native.Send(_client, address, length);
        }
        finally
        {
            pin.Free();
        }
    }

    public void Dispose()
    {
        if (_client == IntPtr.Zero)
            return;
        Native.Destroy(_client);
        _client = IntPtr.Zero;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeEvent
    {
        public ZlinkUdpEventType Type;
        public int Reason;
        public int Channel;
        public byte Denied;
        public IntPtr Data;
        public UIntPtr Length;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativePacketEvent
    {
        public NativeEvent Event;
        public uint Sequence;
        public ushort BindingGeneration;
        public byte Channel;
        public byte Unreliable;
    }

    private static class Native
    {
#if UNITY_IOS && !UNITY_EDITOR
        private const string Library = "__Internal";
#else
        private const string Library = "zlink_udp_client";
#endif

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_create",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern IntPtr Create(ulong protocolId, ulong clientId);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_destroy",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern void Destroy(IntPtr client);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_connect",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Connect(IntPtr client, byte[] token, UIntPtr length);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_send",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Send(IntPtr client, IntPtr data, UIntPtr length);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_send_unreliable",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern SubmitResult SendUnreliable(
            IntPtr client,
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            IntPtr body,
            UIntPtr bodySize
        );

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_update_now",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int UpdateNow(IntPtr client);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_poll_packet",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern UIntPtr PollPacket(
            IntPtr client,
            out NativePacketEvent entry,
            UIntPtr capacity
        );

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_get_receive_drops",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern ZlinkUdpReceiveDrops GetReceiveDrops(IntPtr client);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_disconnect_reason_string",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern IntPtr DisconnectReason(int reason);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_event_release",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern void Release(ref NativeEvent entry);
    }
}
