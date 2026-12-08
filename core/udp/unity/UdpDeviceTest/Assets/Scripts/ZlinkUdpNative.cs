// SPDX-License-Identifier: MPL-2.0
// P/Invoke binding for zlink_udp_client.h. IL2CPP/AOT safe: no delegates/callbacks, only blittable args.
using System;
using System.Runtime.InteropServices;

namespace Zlink.Udp
{
    public enum EventType { Connected = 1, Disconnected = 2, Message = 3 }

    public struct UdpEvent
    {
        public EventType Type; public int Reason; public int Channel; public IntPtr Data; public long Len;
    }

    public static class Native
    {
        public const int TokenBytes = 2048;
        const string Lib = "zlink_udp_client";

        [DllImport(Lib)] public static extern IntPtr zlink_udp_client_create(ulong protocolId, ulong clientId);
        [DllImport(Lib)] public static extern void zlink_udp_client_destroy(IntPtr client);
        [DllImport(Lib)] public static extern int zlink_udp_client_connect(IntPtr client, byte[] token, UIntPtr len);
        [DllImport(Lib)] public static extern int zlink_udp_client_send(IntPtr client, int channel, byte[] data, UIntPtr len);
        [DllImport(Lib)] public static extern int zlink_udp_client_update(IntPtr client, double timeSeconds);
        [DllImport(Lib)] public static extern UIntPtr zlink_udp_client_poll(IntPtr client, IntPtr events, UIntPtr maxEvents);
        [DllImport(Lib)] public static extern IntPtr zlink_udp_client_disconnect_reason_string(int reason);
        [DllImport(Lib)] public static extern void zlink_udp_event_release(IntPtr evt);
    }

    /// <summary>Managed wrapper. Event buffer is unmanaged memory laid out as the C struct (32 bytes on 64-bit).</summary>
    public sealed class Client : IDisposable
    {
        const int MaxEvents = 32;
        // 64-bit only (Android arm64, Windows x64): sizeof(zlink_udp_event) == 32, data at 16, len at 24.
        const int EvSize = 32, OffData = 16, OffLen = 24;
        IntPtr handle; IntPtr evBuf;

        public Client(ulong protocolId, ulong clientId)
        {
            if (IntPtr.Size != 8) throw new PlatformNotSupportedException("64-bit only");
            handle = Native.zlink_udp_client_create(protocolId, clientId);
            if (handle == IntPtr.Zero) throw new InvalidOperationException("zlink_udp_client_create returned null");
            evBuf = Marshal.AllocHGlobal(EvSize * MaxEvents);
        }
        public int Connect(byte[] token) { return Native.zlink_udp_client_connect(handle, token, (UIntPtr)token.Length); }
        public int Send(int channel, byte[] data) { return Native.zlink_udp_client_send(handle, channel, data, (UIntPtr)data.Length); }
        public int Update(double t) { return Native.zlink_udp_client_update(handle, t); }

        /// <summary>Polls events (type, reason, channel, len) and releases each native event; payload bytes are not copied.</summary>
        public int Poll(UdpEvent[] outEvents)
        {
            int n = (int)(ulong)Native.zlink_udp_client_poll(handle, evBuf, (UIntPtr)Math.Min(MaxEvents, outEvents.Length));
            for (int i = 0; i < n; i++)
            {
                IntPtr e = IntPtr.Add(evBuf, i * EvSize);
                UdpEvent ev;
                ev.Type = (EventType)Marshal.ReadInt32(e, 0);
                ev.Reason = Marshal.ReadInt32(e, 4);
                ev.Channel = Marshal.ReadInt32(e, 8);
                ev.Data = Marshal.ReadIntPtr(e, OffData);
                ev.Len = Marshal.ReadInt64(e, OffLen);
                ev.Data = IntPtr.Zero; // payload bytes are not exposed; the native buffer is released right below
                outEvents[i] = ev;
                Native.zlink_udp_event_release(e);
            }
            return n;
        }
        public static string ReasonString(int r) { return Marshal.PtrToStringAnsi(Native.zlink_udp_client_disconnect_reason_string(r)); }
        public void Dispose()
        {
            if (handle != IntPtr.Zero) { Native.zlink_udp_client_destroy(handle); handle = IntPtr.Zero; }
            if (evBuf != IntPtr.Zero) { Marshal.FreeHGlobal(evBuf); evBuf = IntPtr.Zero; }
        }
    }
}
