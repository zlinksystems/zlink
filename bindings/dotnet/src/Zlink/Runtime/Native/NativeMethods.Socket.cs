using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Systems.Zlink.Runtime.Native;

internal static partial class NativeMethods
{
    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern IntPtr zlink_socket(IntPtr context, int type);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_bind(IntPtr socket,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string addr);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_connect(IntPtr socket,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string addr);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_unbind(IntPtr socket,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string addr);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_disconnect(IntPtr socket,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string addr);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_disconnect_rid(IntPtr socket,
        ref ZlinkRoutingId peerRoutingId);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern unsafe int zlink_socket_connection_attempts_snapshot(
        IntPtr socket, ZlinkConnectionAttempt* attempts, nuint capacity,
        out nuint attemptCount, byte* endpointBytes, nuint endpointBytesCapacity,
        out nuint endpointBytesRequired);

    [LibraryImport(LibraryName, SetLastError = true)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static unsafe partial int zlink_send(IntPtr socket,
        ref ZlinkMsg parts, nuint partCount, int flags,
        IntPtr userContext = default, ulong* completionIdOut = null);

    // DONT_WAIT-only variant: same C function, kept as a separate entry point
    // so managed code can choose the non-blocking path explicitly.
    [LibraryImport(LibraryName, EntryPoint = "zlink_send",
        SetLastError = true)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static unsafe partial int zlink_send_nowait(IntPtr socket,
        ref ZlinkMsg parts, nuint partCount, int flags,
        IntPtr userContext = default, ulong* completionIdOut = null);

    [LibraryImport(LibraryName, SetLastError = true)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static partial int zlink_recv(IntPtr socket,
        out IntPtr sourceRoutingId, ref ZlinkMsg parts, nuint partsCapacity,
        out nuint partCount, int flags);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_router_recv(IntPtr router,
        out IntPtr sourceNodeRoutingId, out ulong replyToken,
        ref ZlinkMsg parts, nuint partsCapacity, out nuint partCount, int flags);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern ulong zlink_router_recv_route_generation(
        IntPtr router);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern unsafe int zlink_router_routes_snapshot(
        IntPtr router, ZlinkRouterRoute* routes, nuint capacity,
        out nuint routeCount);

    [LibraryImport(LibraryName, SetLastError = true)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static unsafe partial int zlink_send_rid(IntPtr handle,
        ref ZlinkRoutingId targetRoutingId, ref ZlinkMsg parts, nuint partCount,
        int flags, IntPtr userContext = default,
        ulong* completionIdOut = null);

    // DONT_WAIT-only fast variant.
    [LibraryImport(LibraryName, EntryPoint = "zlink_send_rid",
        SetLastError = true)]
    [UnmanagedCallConv(CallConvs = new[] { typeof(CallConvCdecl) })]
    internal static unsafe partial int zlink_send_rid_nowait(IntPtr handle,
        ref ZlinkRoutingId targetRoutingId, ref ZlinkMsg parts, nuint partCount,
        int flags, IntPtr userContext = default,
        ulong* completionIdOut = null);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern unsafe int zlink_request(IntPtr socket,
        ZlinkRoutingId* targetRouterRoutingIdOrNull, ref ZlinkMsg parts,
        nuint partCount, int flags, uint timeoutMs,
        IntPtr userContext, ulong* completionIdOut);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_reply(IntPtr router,
        ref ZlinkRoutingId sourceRoutingId, ulong replyToken,
        ref ZlinkMsg parts, nuint partCount);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern unsafe int zlink_stream_send_unreliable(
        IntPtr stream, in ZlinkRoutingId targetRoutingId, byte channel,
        ushort bindingGeneration, ushort headerLength, byte* body,
        nuint bodySize);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_stream_get_udp_message_info(
        in ZlinkMsg header, out ZlinkStreamUdpMessageInfo info);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern unsafe int zlink_stream_recv_packet(IntPtr stream,
        out IntPtr sourceRoutingId, ref ZlinkMsg header, ref ZlinkMsg body,
        int flags);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_completion_recv(IntPtr socket,
        ref ZlinkCompletion completion, int flags);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl)]
    internal static extern void zlink_completion_close(
        ref ZlinkCompletion completion);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_option(IntPtr handle, int option,
        IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_option(IntPtr handle, int option,
        IntPtr value, ref nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_routing_id(IntPtr handle, IntPtr data,
        nuint size);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_routing_id(IntPtr handle,
        out ZlinkRoutingId routingId);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_set_tls_server(IntPtr handle,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string cert,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string key,
        int requireClientCert);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl,
        SetLastError = true)]
    internal static extern int zlink_set_tls_client(IntPtr handle,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string caCert,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string hostname,
        int trustSystem);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_socket_set_receive_flow_state(
        IntPtr handle, int state);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_router_option(IntPtr handle,
        int option, IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_router_option(IntPtr handle,
        int option, IntPtr value, ref nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_dealer_option(IntPtr handle,
        int option, IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_dealer_option(IntPtr handle,
        int option, IntPtr value, ref nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_pub_option(IntPtr handle, int option,
        IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_pub_option(IntPtr handle, int option,
        IntPtr value, ref nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_sub_option(IntPtr handle, int option,
        IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_sub_option(IntPtr handle, int option,
        IntPtr value, ref nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_set_stream_option(IntPtr handle,
        int option, IntPtr value, nuint length);

    [DllImport(LibraryName, CallingConvention = CallingConvention.Cdecl, SetLastError = true)]
    internal static extern int zlink_get_stream_option(IntPtr handle,
        int option, IntPtr value, ref nuint length);

}
