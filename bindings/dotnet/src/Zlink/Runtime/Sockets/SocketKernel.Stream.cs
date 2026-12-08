// SPDX-License-Identifier: MPL-2.0

using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink.Runtime.Sockets.Internal;

internal sealed partial class SocketKernel
{
    internal unsafe bool TrySendStreamUnreliable(RoutingId routingId, byte channel,
        ushort bindingGeneration, ushort headerLength, ReadOnlySpan<byte> body)
    {
        var handle = _handle.SubmitHandle(out var context);
        ZlinkRoutingId fallback = default;
        ref var nativeRoutingId = ref routingId.ToNativeRef(ref fallback);
        int rc;
        fixed (byte* bytes = body)
            rc = NativeMethods.zlink_stream_send_unreliable(handle, in nativeRoutingId,
                channel, bindingGeneration, headerLength, bytes, (nuint)body.Length);

        GC.KeepAlive(context);
        GC.KeepAlive(_handle);
        if ((SubmitResult)rc == SubmitResult.NotSupported)
            return false;
        if ((SubmitResult)rc == SubmitResult.InvalidArgument
            && NativeMethods.GetLastPInvokeError() == ErrorCode.EMsgSize)
            throw new ArgumentOutOfRangeException(nameof(body), body.Length,
                "The unreliable STREAM header and payload exceed the packet size limit.");
        ZlinkException.ThrowSubmitIfError(rc);
        return true;
    }

    internal unsafe bool ReceiveStreamPacket(StreamPacket result, RecvFlags flags)
    {
        ArgumentNullException.ThrowIfNull(result);
        using var call = _handle.ReserveReceive();
        result.BeginReceive();

        ZlinkMsg header = default;
        ZlinkMsg body = default;
        var headerInitialized = false;
        var bodyInitialized = false;
        try
        {
            var rc = NativeMethods.zlink_msg_init(ref header);
            if (rc != 0)
                throw ZlinkException.CreateConfigException((ConfigResult)rc);
            headerInitialized = true;

            rc = NativeMethods.zlink_msg_init(ref body);
            if (rc != 0)
                throw ZlinkException.CreateConfigException((ConfigResult)rc);
            bodyInitialized = true;

            rc = NativeMethods.zlink_stream_recv_packet(call.Handle,
                out var sourceRoutingId, ref header, ref body, (int)flags);
            if ((RecvResult)rc == RecvResult.NoData
                && (flags & RecvFlags.DontWait) != 0)
                return false;
            if ((RecvResult)rc != RecvResult.Ok)
                throw ZlinkException.CreateRecvException((RecvResult)rc);

            var routingId = RoutingIdSnapshot.FromPointer(sourceRoutingId)
                .ToRoutingId();
            if (!routingId.HasValue)
                throw new ZlinkRecvException(RecvResult.InternalError);

            var info = new ZlinkStreamUdpMessageInfo
            {
                Size = (uint)sizeof(ZlinkStreamUdpMessageInfo),
            };
            rc = NativeMethods.zlink_stream_get_udp_message_info(in header, ref info);
            if ((ConfigResult)rc != ConfigResult.Ok)
                throw ZlinkException.CreateConfigException((ConfigResult)rc);
            StreamUdpMessageInfo? udpInfo = info.Unreliable != 0
                ? new StreamUdpMessageInfo(info.Sequence, info.BindingGeneration, info.Channel)
                : null;

            var headerMessage = Message.MoveFromNative(ref header);
            Message? bodyMessage = null;
            try
            {
                bodyMessage = Message.MoveFromNative(ref body);
                result.CompleteReceive(routingId.Value, headerMessage,
                    bodyMessage, udpInfo);
            }
            catch
            {
                headerMessage.Dispose();
                bodyMessage?.Dispose();
                throw;
            }
            return true;
        }
        finally
        {
            if (headerInitialized)
                NativeMethods.zlink_msg_close(ref header);
            if (bodyInitialized)
                NativeMethods.zlink_msg_close(ref body);
            result.EndReceive();
        }
    }
}
