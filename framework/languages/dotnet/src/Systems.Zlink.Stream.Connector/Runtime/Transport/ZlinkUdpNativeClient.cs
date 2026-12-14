using System.Runtime.InteropServices;

namespace Systems.Zlink.Stream.Connector.Runtime.Transport;

internal enum ZlinkUdpEventType
{
    None = 0,
    Connected = 1,
    Disconnected = 2,
    Message = 3,
}

internal enum ZlinkQuicDisconnectReason
{
    CertVerifyFailed = 1,
    AlpnMismatch = 2,
    NoDatagram = 3,
    Refused = 4,
    Timeout = 5,
    NetworkError = 6,
    ClosedByPeer = 7,
    ClosedByApp = 8,
    IdleTimeout = 9,
    ProtocolError = 10,
}

internal readonly record struct ZlinkUdpEvent(
    ZlinkUdpEventType Type,
    ZlinkQuicDisconnectReason DisconnectReason = default,
    ZlinkUdpPacketInfo? PacketInfo = null,
    IZlinkUdpReceivedMessage? Message = null
) : IDisposable
{
    public ReadOnlyMemory<byte> ReadData() => Message?.ReadData() ?? default;

    public void Dispose() => Message?.Dispose();
}

internal interface IZlinkUdpReceivedMessage : IDisposable
{
    ReadOnlyMemory<byte> ReadData();
}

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
    ulong discardedByLegacyPoll,
    ulong receiveQueueFull = 0
)
{
    public readonly ulong StaleSequence = staleSequence;
    public readonly ulong InvalidFrame = invalidFrame;
    public readonly ulong OversizedFrame = oversizedFrame;
    public readonly ulong DiscardedByLegacyPoll = discardedByLegacyPoll;
    public readonly ulong ReceiveQueueFull = receiveQueueFull;
}

internal interface IZlinkUdpClient : IDisposable
{
    void Connect();

    bool WaitForEvent();

    ZlinkUdpEvent Poll();

    void Close();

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
    private const int SendBusy = -2;
    // The ABI treats every duration as finite and reserves zero for a readiness probe.
    private const uint EventWaitTimeoutMilliseconds = uint.MaxValue;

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

    private readonly ClientHandle _client = new();

    private ZlinkUdpNativeClient() { }

    internal static IZlinkUdpClient Create(
        Uri endpoint,
        string? caCertificatePath = null,
        string? serverName = null,
        Func<bool>? pinModule = null
    )
    {
        if (!(pinModule?.Invoke() ?? ZlinkQuicModule.IsResident))
            throw ZlinkStreamConnector.Error(
                ZlinkStreamErrorCode.ConfigurationError,
                "The QUIC client module could not be kept resident."
            );

        var wrapper = new ZlinkUdpNativeClient();
        var config = new NativeConfig
        {
            Size = (UIntPtr)Marshal.SizeOf<NativeConfig>(),
            Host = endpoint.IdnHost,
            Port = checked((ushort)endpoint.Port),
            ServerName = serverName ?? endpoint.IdnHost,
            CaFile = caCertificatePath,
        };
        var handle = Native.Create(ref config);
        if (handle == IntPtr.Zero)
            throw new IOException("Could not create the QUIC client.");

        wrapper._client.Initialize(handle);
        return wrapper;
    }

    public void Connect()
    {
        if (Native.Connect(_client) != 0)
            throw new IOException("Could not start the QUIC handshake.");
    }

    public bool WaitForEvent() =>
        Native.Wait(_client, EventWaitTimeoutMilliseconds) switch
        {
            1 => true,
            0 => false,
            _ => throw new IOException("Could not wait for a QUIC client event."),
        };

    public void Close()
    {
        if (Native.Close(_client) != 0)
            throw new IOException("Could not close the QUIC client.");
    }

    public ZlinkUdpEvent Poll()
    {
        var count = Native.PollPacket(_client, out var packet, (UIntPtr)1);
        if (count == UIntPtr.Zero)
            return default;
        // With capacity one, (size_t)-1 is the ABI failure sentinel on either word size.
        if (count != (UIntPtr)1)
            throw new IOException("Could not poll the QUIC client.");

        var entry = packet.Event;
        ReceivedMessage? message = null;
        try
        {
            if (entry.Type == ZlinkUdpEventType.Disconnected)
                return new ZlinkUdpEvent(
                    entry.Type,
                    DisconnectReason: entry.Reason
                );

            if (entry.Type != ZlinkUdpEventType.Message)
                return new ZlinkUdpEvent(entry.Type);

            var length = entry.Length.ToUInt64();
            if (length > ZlinkStreamFrameCodec.MaxFrameLength)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.FrameDecodeFailed,
                    "UDP frame length exceeds the platform array range."
                );

            // The read owns this event until decoding finishes. Poll only removes readiness.
            message = new ReceivedMessage(entry);
            return new ZlinkUdpEvent(
                entry.Type,
                PacketInfo: packet.Unreliable == 0
                    ? null
                    : new ZlinkUdpPacketInfo(
                        packet.Channel,
                        packet.Sequence,
                        packet.BindingGeneration
                    ),
                Message: message
            );
        }
        finally
        {
            if (message is null)
                Native.Release(ref entry);
        }
    }

    public ZlinkUdpReceiveDrops GetReceiveDrops()
    {
        var stats = new NativeStats { Size = (UIntPtr)Marshal.SizeOf<NativeStats>() };
        if (Native.GetStats(_client, ref stats) != 0)
            throw new IOException("Could not read QUIC client statistics.");
        return stats.ReceiveDrops;
    }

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

    public void Dispose() => _client.Dispose();

    // The P/Invoke marshaler holds a handle reference throughout each native call.
    // The finalizer can release the handle without running any managed poll or Unity callback.
    private sealed class ClientHandle() : SafeHandle(IntPtr.Zero, ownsHandle: true)
    {
        public override bool IsInvalid => handle == IntPtr.Zero;

        internal void Initialize(IntPtr value) => SetHandle(value);

        protected override bool ReleaseHandle()
        {
            Native.Destroy(ref handle);
            return true;
        }
    }

    // Native release stays valid after the client has closed or been destroyed.
    private sealed class ReceivedMessage : SafeHandle, IZlinkUdpReceivedMessage
    {
        private NativeEvent _entry;

        internal ReceivedMessage(NativeEvent entry) : base(IntPtr.Zero, ownsHandle: true)
        {
            _entry = entry;
            // Ownership is independent of the data pointer of an empty event.
            SetHandle((IntPtr)1);
        }

        public override bool IsInvalid => handle == IntPtr.Zero;

        public ReadOnlyMemory<byte> ReadData()
        {
            var frame = new byte[(int)_entry.Length.ToUInt64()];
            if (frame.Length != 0)
                Marshal.Copy(_entry.Data, frame, 0, frame.Length);
            return frame;
        }

        protected override bool ReleaseHandle()
        {
            Native.Release(ref _entry);
            return true;
        }
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeConfig
    {
        public UIntPtr Size;

        [MarshalAs(UnmanagedType.LPUTF8Str)]
        public string Host;

        public ushort Port;

        [MarshalAs(UnmanagedType.LPUTF8Str)]
        public string ServerName;

        [MarshalAs(UnmanagedType.LPUTF8Str)]
        public string? CaFile;
    }

    [StructLayout(LayoutKind.Sequential)]
    private struct NativeStats
    {
        public UIntPtr Size;
        public ZlinkUdpReceiveDrops ReceiveDrops;
        public ulong UnreliableQueued;
        public ulong DatagramAccepted;
        public ulong UnreliableDropped;
        public ulong UdpSent;
    }

    [StructLayout(LayoutKind.Sequential)]
    internal struct NativeEvent
    {
        public ZlinkUdpEventType Type;
        public ZlinkQuicDisconnectReason Reason;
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
        private const string Library = ZlinkQuicModule.Library;

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_create",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern IntPtr Create(ref NativeConfig config);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_destroy",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern void Destroy(ref IntPtr client);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_connect",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Connect(ClientHandle client);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_wait",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Wait(ClientHandle client, uint timeoutMilliseconds);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_close",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Close(ClientHandle client);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_send",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Send(ClientHandle client, IntPtr data, UIntPtr length);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_send_unreliable",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern SubmitResult SendUnreliable(
            ClientHandle client,
            byte channel,
            ushort bindingGeneration,
            ushort headerLength,
            IntPtr body,
            UIntPtr bodySize
        );

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_poll_packet",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern UIntPtr PollPacket(
            ClientHandle client,
            out NativePacketEvent entry,
            UIntPtr capacity
        );

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_client_get_stats",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int GetStats(ClientHandle client, ref NativeStats stats);

        [DllImport(
            Library,
            EntryPoint = "zlink_quic_event_release",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern void Release(ref NativeEvent entry);
    }
}
