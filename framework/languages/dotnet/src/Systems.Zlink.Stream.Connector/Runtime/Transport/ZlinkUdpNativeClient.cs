using System.Diagnostics;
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
    int Channel = 0,
    byte[]? Data = null,
    string? DisconnectReason = null,
    bool ConnectionDenied = false
);

internal interface IZlinkUdpClient : IDisposable
{
    void Connect(byte[] token);

    void Update();

    ZlinkUdpEvent Poll();

    bool TrySendReliable(ReadOnlyMemory<byte> frame);
}

internal sealed class ZlinkUdpNativeClient : IZlinkUdpClient
{
    internal const int TokenSize = 2048;
    private const int ReliableChannel = 0;
    private const int SendBusy = -2;

    // Mirrors ClientDisconnectReason in yojimbo, as exposed by the client ABI.
    private const int ConnectionDenied = 3;
    private static readonly Stopwatch Clock = Stopwatch.StartNew();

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
        // Anchor the managed clock before the first native create initializes its clock.
        _ = Clock.ElapsedTicks;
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
        if (Native.Update(_client, 100.0 + Clock.Elapsed.TotalSeconds) != 0)
            throw new IOException("Could not update the UDP client.");
    }

    public ZlinkUdpEvent Poll()
    {
        if (Native.Poll(_client, out var entry, (UIntPtr)1) == UIntPtr.Zero)
            return default;

        try
        {
            if (entry.Type == ZlinkUdpEventType.Disconnected)
                return new ZlinkUdpEvent(
                    entry.Type,
                    DisconnectReason: Marshal.PtrToStringAnsi(
                        Native.DisconnectReason(entry.Reason)
                    ),
                    ConnectionDenied: entry.Reason == ConnectionDenied
                );

            if (entry.Type != ZlinkUdpEventType.Message || entry.Channel != ReliableChannel)
                return new ZlinkUdpEvent(entry.Type, entry.Channel);

            var length = entry.Length.ToUInt64();
            if (length > (ulong)_maxReceiveFrameSize || length > int.MaxValue)
                throw ZlinkStreamConnector.Error(
                    ZlinkStreamErrorCode.FrameTooLarge,
                    "UDP frame exceeds MaxReceivePayloadSize."
                );

            var frame = new byte[(int)length];
            if (frame.Length != 0)
                Marshal.Copy(entry.Data, frame, 0, frame.Length);
            return new ZlinkUdpEvent(entry.Type, entry.Channel, frame);
        }
        finally
        {
            Native.Release(ref entry);
        }
    }

    public bool TrySendReliable(ReadOnlyMemory<byte> frame)
    {
        if (!MemoryMarshal.TryGetArray(frame, out var segment))
            segment = new ArraySegment<byte>(frame.ToArray());

        var pin = GCHandle.Alloc(segment.Array!, GCHandleType.Pinned);
        try
        {
            var address = IntPtr.Add(pin.AddrOfPinnedObject(), segment.Offset);
            return Native.Send(_client, ReliableChannel, address, (UIntPtr)segment.Count) switch
            {
                0 => true,
                SendBusy => false,
                _ => throw new IOException("The UDP client rejected the reliable frame."),
            };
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
        public IntPtr Data;
        public UIntPtr Length;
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
        internal static extern int Send(IntPtr client, int channel, IntPtr data, UIntPtr length);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_update",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern int Update(IntPtr client, double timeSeconds);

        [DllImport(
            Library,
            EntryPoint = "zlink_udp_client_poll",
            CallingConvention = CallingConvention.Cdecl
        )]
        internal static extern UIntPtr Poll(IntPtr client, out NativeEvent entry, UIntPtr capacity);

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
