// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink.Runtime.Sockets.Internal;

internal sealed partial class SocketKernel
{
    private int SubmitSingleGuarded<TSubmitter>(Message message,
        ref TSubmitter submitter, Context? context)
        where TSubmitter : struct, INativeSinglePartSubmitter<TSubmitter>
    {
        // The keep-alive sits after the native call on the normal path only: an exception leaves
        // the method before any native call is in flight, so no try/finally is needed and the
        // JIT can keep this generic helper inlined on the send hot path.
        var rc = SinglePartSubmit.Submit(message, ref submitter);
        GC.KeepAlive(context);
        GC.KeepAlive(_handle);
        return rc;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void SendSingleCore(Message message, int flags)
    {
        var handle = _handle.SubmitHandle(out var context);
        var submitter = new SendSingleSubmitter(handle, flags);
        var rc = SubmitSingleGuarded(message, ref submitter, context);
        if (rc != 0)
            throw ZlinkException.CreateSubmitException((SubmitResult)rc);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SendResult SendSingleResultCore(Message message, int flags)
    {
        var handle = _handle.SubmitHandle(out var context);
        var submitter = new SendSingleSubmitter(handle, flags);
        var rc = SubmitSingleGuarded(message, ref submitter, context);
        return MapSendResult(rc);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private SendResult SendSingleNoWaitResultCore(Message message)
    {
        var handle = _handle.SubmitHandle(out var context);
        var submitter = new SendSingleNoWaitSubmitter(handle);
        var rc = SubmitSingleGuarded(message, ref submitter, context);
        return MapSendResult(rc);
    }

    private void PublishSingleCore(string topic, Message message,
        int flags)
    {
        PublishSingleCore(PublishTopicEncoding.GetNullTerminatedUtf8(topic),
            message, flags);
    }

    private unsafe void PublishSingleCore(byte[] topicUtf8, Message message,
        int flags)
    {
        var handle = _handle.SubmitHandle(out var context);
        fixed (byte* topicPtr = topicUtf8)
        {
            var submitter = new PublishSingleSubmitter(handle, topicPtr, flags);
            var rc = SubmitSingleGuarded(message, ref submitter, context);
            if (rc != 0)
                throw ZlinkException.CreateSubmitException((SubmitResult)rc);
        }
    }

    private SendResult PublishNoWaitSingleCore(string topic, Message message)
    {
        return PublishNoWaitSingleCore(
            PublishTopicEncoding.GetNullTerminatedUtf8(topic), message);
    }

    private unsafe SendResult PublishNoWaitSingleCore(byte[] topicUtf8,
        Message message)
    {
        var handle = _handle.SubmitHandle(out var context);
        fixed (byte* topicPtr = topicUtf8)
        {
            var submitter = new PublishSingleSubmitter(handle, topicPtr,
                DontWaitFlag);
            var rc = SubmitSingleGuarded(message, ref submitter, context);
            return MapSendResult(rc);
        }
    }

    private byte[] GetValidatedPublishTopicUtf8(string topic, string paramName)
    {
        BoundaryValidation.ValidateTopicOrFilterUtf8(topic, paramName);
        return PublishTopicEncoding.GetNullTerminatedUtf8(topic);
    }

    private unsafe void SendSingleCore(ref ZlinkRoutingId routingId,
        Message message, int flags)
    {
        var handle = _handle.SubmitHandle(out var context);
        fixed (ZlinkRoutingId* routingIdPtr = &routingId)
        {
            var submitter = new TargetedSendSingleSubmitter(handle, routingIdPtr,
                flags);
            var rc = SubmitSingleGuarded(message, ref submitter, context);
            if (rc != 0)
                throw ZlinkException.CreateSubmitException((SubmitResult)rc);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private unsafe SendResult SendSingleResultCore(ref ZlinkRoutingId routingId,
        Message message, int flags)
    {
        var handle = _handle.SubmitHandle(out var context);
        fixed (ZlinkRoutingId* routingIdPtr = &routingId)
        {
            var submitter = new TargetedSendSingleSubmitter(handle, routingIdPtr,
                flags);
            var rc = SubmitSingleGuarded(message, ref submitter, context);
            return MapSendResult(rc);
        }
    }

    private unsafe SendResult SendSingleNoWaitResultCore(
        ref ZlinkRoutingId routingId, Message message)
    {
        var handle = _handle.SubmitHandle(out var context);
        fixed (ZlinkRoutingId* routingIdPtr = &routingId)
        {
            var submitter = new TargetedSendSingleNoWaitSubmitter(handle,
                routingIdPtr);
            var rc = SubmitSingleGuarded(message, ref submitter, context);
            return MapSendResult(rc);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static SendResult MapSendResult(int rc)
    {
        if (rc == 0)
            return SendResult.Sent;
        var result = (SubmitResult)rc;
        var mappedResult = SendResultErrno.TryMap(result);
        if (mappedResult == null)
            throw ZlinkException.CreateSubmitException(result);
        return mappedResult.Value;
    }

    private unsafe readonly struct SendSingleSubmitter
        : INativeSinglePartSubmitter<SendSingleSubmitter>
    {
        private readonly IntPtr _handle;
        private readonly int _flags;

        internal SendSingleSubmitter(IntPtr handle, int flags)
        {
            _handle = handle;
            _flags = flags;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Submit(ref SendSingleSubmitter submitter,
            ref ZlinkMsg nativePart)
        {
            return NativeMethods.zlink_send(submitter._handle,
                ref nativePart, 1, submitter._flags);
        }
    }

    private unsafe readonly struct SendSingleNoWaitSubmitter
        : INativeSinglePartSubmitter<SendSingleNoWaitSubmitter>
    {
        private readonly IntPtr _handle;

        internal SendSingleNoWaitSubmitter(IntPtr handle)
        {
            _handle = handle;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Submit(ref SendSingleNoWaitSubmitter submitter,
            ref ZlinkMsg nativePart)
        {
            // DONT_WAIT-only critical variant: contractually non-blocking.
            return NativeMethods.zlink_send_nowait(submitter._handle,
                ref nativePart, 1, DontWaitFlag);
        }
    }

    private unsafe readonly struct PublishSingleSubmitter
        : INativeSinglePartSubmitter<PublishSingleSubmitter>
    {
        private readonly IntPtr _handle;
        private readonly byte* _topicPtr;
        private readonly int _flags;

        internal PublishSingleSubmitter(IntPtr handle, byte* topicPtr,
            int flags)
        {
            _handle = handle;
            _topicPtr = topicPtr;
            _flags = flags;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Submit(ref PublishSingleSubmitter submitter,
            ref ZlinkMsg nativePart)
        {
            return NativeMethods.zlink_publish_utf8(submitter._handle,
                submitter._topicPtr, ref nativePart, 1, submitter._flags);
        }
    }

    private unsafe readonly struct TargetedSendSingleSubmitter
        : INativeSinglePartSubmitter<TargetedSendSingleSubmitter>
    {
        private readonly IntPtr _handle;
        private readonly ZlinkRoutingId* _routingId;
        private readonly int _flags;

        internal TargetedSendSingleSubmitter(IntPtr handle,
            ZlinkRoutingId* routingId, int flags)
        {
            _handle = handle;
            _routingId = routingId;
            _flags = flags;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Submit(ref TargetedSendSingleSubmitter submitter,
            ref ZlinkMsg nativePart)
        {
            return (submitter._flags & DontWaitFlag) != 0
                ? NativeMethods.zlink_send_rid_nowait(submitter._handle,
                    ref *submitter._routingId, ref nativePart, 1, submitter._flags)
                : NativeMethods.zlink_send_rid(submitter._handle,
                    ref *submitter._routingId, ref nativePart, 1,
                    submitter._flags);
        }
    }

    private unsafe readonly struct TargetedSendSingleNoWaitSubmitter
        : INativeSinglePartSubmitter<TargetedSendSingleNoWaitSubmitter>
    {
        private readonly IntPtr _handle;
        private readonly ZlinkRoutingId* _routingId;

        internal TargetedSendSingleNoWaitSubmitter(IntPtr handle,
            ZlinkRoutingId* routingId)
        {
            _handle = handle;
            _routingId = routingId;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static int Submit(ref TargetedSendSingleNoWaitSubmitter submitter,
            ref ZlinkMsg nativePart)
        {
            return NativeMethods.zlink_send_rid_nowait(submitter._handle,
                ref *submitter._routingId, ref nativePart, 1, DontWaitFlag);
        }
    }
}
