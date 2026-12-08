// SPDX-License-Identifier: MPL-2.0

using System.Buffers;
using Systems.Zlink.Runtime.Native;
using Systems.Zlink.Runtime.Sockets.Internal;

namespace Systems.Zlink;

internal static class RequestReplySupport
{
    internal static Message[] CloneParts(IReadOnlyList<Message> parts)
    {
        if (parts.Count == 0)
            throw new ArgumentException("parts must not be empty", nameof(parts));
        var cloned = new Message[parts.Count];
        var built = 0;
        try
        {
            for (; built < parts.Count; built++)
                cloned[built] = parts[built].CopyForSubmit();
            return cloned;
        }
        catch
        {
            for (var i = 0; i < built; i++)
                cloned[i].Dispose();
            throw;
        }
    }

    internal static void EnsureParts(IReadOnlyList<Message> parts,
        string paramName)
    {
        if (parts == null)
            throw new ArgumentNullException(paramName);
        if (parts.Count == 0)
            throw new ArgumentException("Parts must not be empty.", paramName);
    }

    internal static uint NormalizeTimeout(TimeSpan timeout)
    {
        return BoundaryValidation.EncodeTimeoutMilliseconds(timeout,
            nameof(timeout));
    }

    internal static void DisposeParts(IEnumerable<Message> parts)
    {
        foreach (var part in parts)
            part.Dispose();
    }

    internal static void ConsumeParts(IReadOnlyList<Message> parts)
    {
        if (parts.Count == 1)
        {
            parts[0].ConsumeAfterSuccessfulSubmit();
            return;
        }
        if (parts.Count == 2)
        {
            parts[0].ConsumeAfterSuccessfulSubmit();
            if (!ReferenceEquals(parts[0], parts[1]))
                parts[1].ConsumeAfterSuccessfulSubmit();
            return;
        }

        var consumed = new HashSet<Message>(
            ReferenceEqualityComparer.Instance);
        foreach (var part in parts)
            if (consumed.Add(part))
                part.ConsumeAfterSuccessfulSubmit();
    }

    internal static void SubmitPreservingOnFailure<T>(
        SocketHandle socket, IReadOnlyList<Message> parts, ref T submitter)
        where T : struct, INativeMessageSubmitter<T>
    {
        var (result, errno) = TrySubmitPreservingOnFailure(socket, parts,
            ref submitter);
        if (result != SubmitResult.Ok)
            throw new ZlinkSubmitException(result, errno);
    }

    internal static (SubmitResult Result, int NativeErrno)
        TrySubmitPreservingOnFailure<T>(
            SocketHandle socket, IReadOnlyList<Message> parts, ref T submitter)
        where T : struct, INativeMessageSubmitter<T>
    {
        int rc;
        int errno;
        var handle = socket.SubmitHandle(out var context);
        try
        {
            EnsureParts(parts, nameof(parts));
            ZlinkMsg[]? rented = null;
            int partCount = parts.Count;
            var nativeParts = partCount <= NativeMessageParts.StackPartLimit
                ? stackalloc ZlinkMsg[NativeMessageParts.StackPartLimit]
                : rented = ArrayPool<ZlinkMsg>.Shared.Rent(partCount);
            var built = 0;
            try
            {
                // Core consumes the whole native record on every returned result.
                // Preserve the managed originals until admission succeeds.
                for (; built < partCount; built++)
                    parts[built].CopyToForSubmit(ref nativeParts[built]);
                rc = T.Submit(ref submitter, handle, nativeParts[..built]);
                errno = NativeMethods.GetLastPInvokeError();
                built = 0;
            }
            finally
            {
                for (var i = 0; i < built; i++)
                    NativeMethods.zlink_msg_close(ref nativeParts[i]);
                if (rented != null)
                    ArrayPool<ZlinkMsg>.Shared.Return(rented);
            }
        }
        finally
        {
            GC.KeepAlive(context);
            GC.KeepAlive(socket);
        }
        if (rc == (int)SubmitResult.Ok)
            ConsumeParts(parts);
        return ((SubmitResult)rc, errno);
    }
}

internal interface INativeMessageSubmitter<T> where T : struct, INativeMessageSubmitter<T>
{
    static abstract int Submit(ref T self, IntPtr handle, Span<ZlinkMsg> parts);
}
