// SPDX-License-Identifier: MPL-2.0

using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

// Continuation of Message; the type summary lives on the primary partial in
// Message.cs.
public sealed partial class Message : IDisposable, IAsyncDisposable
{
    internal static unsafe int CopySinglePartPayload(IntPtr parts, nuint count,
        Span<byte> destination)
    {
        if (parts == IntPtr.Zero || count == 0)
            return 0;
        if (count != 1)
            throw new InvalidOperationException(
                "Expected a single-part message.");

        var msgv = (ZlinkMsg*)parts;
        var payloadSize = GetNativeSize(ref msgv[0]);
        if (payloadSize <= 0)
            return 0;

        var payloadPtr = NativeMethods.zlink_msg_data(ref msgv[0]);
        if (payloadPtr == IntPtr.Zero)
            return 0;

        var toCopy = payloadSize;
        if (toCopy > destination.Length)
            toCopy = destination.Length;
        new ReadOnlySpan<byte>((void*)payloadPtr, toCopy).CopyTo(destination);
        return payloadSize;
    }

    internal static unsafe Message[] CopyFromNativeReadOnlyVector(IntPtr parts,
        nuint count)
    {
        if (parts == IntPtr.Zero || count == 0)
            return Array.Empty<Message>();

        var length = checked((int)count);
        var result = new Message[length];
        var built = 0;
        try
        {
            var msgv = (ZlinkMsg*)parts;
            for (var i = 0; i < length; i++)
            {
                var size = GetNativeSize(ref msgv[i]);
                if (size <= 0)
                {
                    result[i] = new Message(0);
                }
                else
                {
                    var payloadPtr = NativeMethods.zlink_msg_data(ref msgv[i]);
                    if (payloadPtr == IntPtr.Zero)
                    {
                        result[i] = new Message(0);
                    }
                    else
                    {
                        var payload = new ReadOnlySpan<byte>(
                            (void*)payloadPtr, size);
                        result[i] = new Message(payload);
                    }
                }

                built++;
            }

            return result;
        }
        catch
        {
            for (var i = 0; i < built; i++)
                result[i]?.Dispose();
            throw;
        }
    }

    internal static Message[] FromNativeVector(IntPtr parts, nuint count)
    {
        if (parts == IntPtr.Zero || count == 0)
            return Array.Empty<Message>();
        try
        {
            unsafe { return MoveNativeParts((ZlinkMsg*)parts, count); }
        }
        finally
        {
            NativeMethods.zlink_multipart_close(parts, count);
        }
    }

    // The caller closes the native container, including any parts left after a failure.
    internal static unsafe Message[] MoveNativeParts(ZlinkMsg* src, nuint count)
    {
        if (count == 0)
            return Array.Empty<Message>();
        var length = checked((int)count);
        var result = new Message[length];
        var i = 0;
        try
        {
            for (; i < length; i++)
                result[i] = MoveFromNative(ref src[i]);
        }
        catch
        {
            for (var j = 0; j < i; j++)
                result[j].Dispose();
            throw;
        }

        return result;
    }

    internal static unsafe Message MoveFromNativeSingle(IntPtr message)
    {
        if (message == IntPtr.Zero)
            throw new ArgumentNullException(nameof(message));

        return MoveFromNative(ref *(ZlinkMsg*)message);
    }

    internal static Message MoveFromNative(ref ZlinkMsg source)
    {
        var result = RentFromPool(PoolState.Rented);
        try
        {
            var rc = NativeMethods.zlink_msg_adopt(ref result.NativeMsg, ref source);
            if (rc != 0)
                throw ZlinkException.CreateConfigException((ConfigResult)rc);
            result.IsValid = true;
            return result;
        }
        catch
        {
            result.Dispose();
            throw;
        }
    }

}
