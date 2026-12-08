// SPDX-License-Identifier: MPL-2.0
// P/Invoke binding for zlink_udp_client.h. IL2CPP/AOT safe: no delegates/callbacks, only blittable args.
using System;
using System.Runtime.InteropServices;

namespace Zlink.Udp
{
    public enum EventType { Connected = 1, Disconnected = 2, Message = 3 }

    public struct UdpEvent
    {
        public EventType Type;
        public int Reason;
        public bool Unreliable;
        public long Len;
    }

    public static class Native
    {
        public const int TokenBytes = 2048;
        const string Lib = "zlink_udp_client";

        [StructLayout(LayoutKind.Sequential)]
        internal struct Event
        {
            internal EventType Type;
            internal int Reason;
            internal int Channel;
            internal byte Denied;
            internal IntPtr Data;
            internal UIntPtr Len;
        }

        [StructLayout(LayoutKind.Sequential)]
        internal struct PacketEvent
        {
            internal Event Event;
            internal uint Sequence;
            internal ushort BindingGeneration;
            internal byte Channel;
            internal byte Unreliable;
        }

        [DllImport(Lib)] public static extern IntPtr zlink_udp_client_create(ulong protocolId, ulong clientId);
        [DllImport(Lib)] public static extern void zlink_udp_client_destroy(IntPtr client);
        [DllImport(Lib)] public static extern int zlink_udp_client_connect(IntPtr client, byte[] token, UIntPtr len);
        [DllImport(Lib)] public static extern int zlink_udp_client_send(IntPtr client, int channel, byte[] data, UIntPtr len);
        [DllImport(Lib)] public static extern int zlink_udp_client_send_unreliable(
            IntPtr client, byte channel, ushort generation, ushort headerLength, byte[] data, UIntPtr len);
        [DllImport(Lib)] public static extern int zlink_udp_client_update_now(IntPtr client);
        [DllImport(Lib)] public static extern UIntPtr zlink_udp_client_poll_packet(IntPtr client, IntPtr events, UIntPtr maxEvents);
        [DllImport(Lib)] public static extern IntPtr zlink_udp_client_disconnect_reason_string(int reason);
        [DllImport(Lib)] public static extern void zlink_udp_event_release(IntPtr evt);
    }

    public sealed class Client : IDisposable
    {
        const int MaxEvents = 32;
        static readonly int EvSize = Marshal.SizeOf<Native.PacketEvent>();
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
        // The probe's first data byte is its header. The echo server preserves it.
        public int SendUnreliable(byte channel, byte[] data)
        {
            return Native.zlink_udp_client_send_unreliable(handle, channel, 0, 1, data, (UIntPtr)data.Length);
        }
        public int Update() { return Native.zlink_udp_client_update_now(handle); }

        /// <summary>Copies event metadata and releases each native event.</summary>
        public int Poll(UdpEvent[] outEvents)
        {
            int n = (int)(ulong)Native.zlink_udp_client_poll_packet(handle, evBuf, (UIntPtr)Math.Min(MaxEvents, outEvents.Length));
            for (int i = 0; i < n; i++)
            {
                IntPtr e = IntPtr.Add(evBuf, i * EvSize);
                var packet = Marshal.PtrToStructure<Native.PacketEvent>(e);
                outEvents[i] = new UdpEvent
                {
                    Type = packet.Event.Type,
                    Reason = packet.Event.Reason,
                    Unreliable = packet.Unreliable != 0,
                    Len = (long)packet.Event.Len.ToUInt64()
                };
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
