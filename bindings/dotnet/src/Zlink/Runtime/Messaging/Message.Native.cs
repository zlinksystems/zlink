// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

// Continuation of Message; the type summary lives on the primary partial in
// Message.cs.
public sealed partial class Message : IDisposable, IAsyncDisposable
{
    internal bool IsValid => LiveStorage != null;

    internal void ReplaceNativeOwned(ref ZlinkMsg source)
    {
        // A reusable receive envelope may still hold a disposed wrapper.
        var storage = _storage ??= StorageOwner.Rent();
        storage.Close();
        storage.Adopt(ref source);
    }

    internal void Init()
    {
        var storage = Storage;
        if (storage.IsValid)
            return;
        var rc = NativeMethods.zlink_msg_init(ref storage.Header);
        GC.KeepAlive(storage);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);
        storage.KnownSize = 0;
    }

    private nuint GetPayloadSize()
    {
        var storage = LiveStorage;
        return storage == null ? 0 : GetPayloadSize(storage);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static nuint GetPayloadSize(StorageOwner storage)
    {
        var knownSize = storage.KnownSize;
        if (knownSize >= 0)
            return (nuint)knownSize;

        var size = NativeMethods.zlink_msg_size(ref storage.Header);
        GC.KeepAlive(storage);
        return size;
    }

    private int GetRefCountCore()
    {
        var storage = LiveStorage;
        if (storage == null)
            return 0;
        var refcount = NativeMethods.zlink_msg_refcnt(ref storage.Header, out var error);
        GC.KeepAlive(storage);
        ZlinkException.ThrowConfigIfError(error);
        return refcount;
    }

    private unsafe void CopyPayloadToStorage(ReadOnlySpan<byte> data)
    {
        var storage = Storage;
        var dest = NativeMethods.zlink_msg_data(ref storage.Header);
        if (dest == IntPtr.Zero)
        {
            GC.KeepAlive(storage);
            throw new InvalidOperationException("Message data is null.");
        }
        data.CopyTo(new Span<byte>((void*)dest, data.Length));
        GC.KeepAlive(storage);
    }

    private unsafe Span<byte> AsSpanCore()
    {
        var storage = LiveStorage;
        if (storage == null)
            return Span<byte>.Empty;
        var size = checked((int)GetPayloadSize(storage));
        if (size == 0)
            return Span<byte>.Empty;
        var data = NativeMethods.zlink_msg_data(ref storage.Header);
        GC.KeepAlive(storage);
        return data == IntPtr.Zero ? Span<byte>.Empty : new Span<byte>((void*)data, size);
    }

    private unsafe bool TryCopyToCore(Span<byte> destination,
        out int bytesWritten)
    {
        var storage = LiveStorage;
        var size = storage == null ? 0 : GetPayloadSize(storage);
        if (size == 0)
        {
            bytesWritten = 0;
            return true;
        }

        if (size > (nuint)destination.Length)
        {
            bytesWritten = 0;
            return false;
        }

        var data = NativeMethods.zlink_msg_data(ref storage!.Header);
        if (data == IntPtr.Zero)
        {
            GC.KeepAlive(storage);
            bytesWritten = 0;
            return true;
        }

        new ReadOnlySpan<byte>((void*)data, (int)size).CopyTo(destination);
        GC.KeepAlive(storage);
        bytesWritten = (int)size;
        return true;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void DisposeCore()
    {
        // Only the envelope may return a Held wrapper to the RX pool.
        var canReturnWrapper = _poolState == PoolState.Rented;
        var storage = DetachStorage();
        if (storage == null)
            return;

        storage.Return();
        if (canReturnWrapper)
            ReturnWrapperToPool();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    // Construction boundaries validate the size and supply invalid storage.
    internal void InitSizeOnInvalidMessage(int size)
    {
        var storage = Storage;
        var rc = NativeMethods.zlink_msg_init_size(ref storage.Header, (nuint)size);
        GC.KeepAlive(storage);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);
        storage.KnownSize = size;
    }

    /// <summary>
    ///     Creates a new message sharing this message's native payload. Returns a
    ///     new empty message if this message was consumed or disposed. The caller
    ///     owns and must dispose the result.
    /// </summary>
    public Message Copy()
    {
        var storage = LiveStorage;
        return storage == null ? new Message() : CopyCore(storage);
    }

    internal Message CopyForSubmit()
    {
        return CopyCore(EnsureSubmittable());
    }

    private static Message CopyCore(StorageOwner source)
    {
        var copy = new Message(false);
        var storage = copy.Storage;
        try
        {
            CopyNativeTo(source, ref storage.Header);
            storage.KnownSize = source.KnownSize;
            return copy;
        }
        catch
        {
            copy.Dispose();
            throw;
        }
    }

    /// <summary>
    ///     Creates a new message holding an independent copy of this payload.
    /// </summary>
    public Message Clone()
    {
        var copy = new Message(AsReadOnlySpan());
        GC.KeepAlive(this);
        return copy;
    }

    /// <summary>
    ///     Moves this message's native payload into <paramref name="dest" />,
    ///     replacing its previous payload and leaving this message empty.
    /// </summary>
    public void Move(Message dest)
    {
        ArgumentNullException.ThrowIfNull(dest);
        var source = EnsureValid();
        var target = dest.EnsureValid();

        var knownSize = source.KnownSize;
        var rc = NativeMethods.zlink_msg_move(ref target.Header, ref source.Header);
        GC.KeepAlive(target);
        GC.KeepAlive(source);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);

        target.KnownSize = knownSize;
        source.KnownSize = 0;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void MoveTo(ref ZlinkMsg dest)
    {
        var storage = EnsureSubmittable();
        var rc = NativeMethods.zlink_msg_adopt(ref dest, ref storage.Header);
        GC.KeepAlive(storage);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);
        storage.Invalidate();
    }

    internal void RestoreFrom(ref ZlinkMsg src)
    {
        var storage = Storage;
        if (storage.IsValid)
            throw new InvalidOperationException(
                "RestoreFrom requires an invalid message state.");

        var rc = NativeMethods.zlink_msg_adopt(ref storage.Header, ref src);
        GC.KeepAlive(storage);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);
        storage.KnownSize = StorageOwner.UnknownSize;
    }

    internal void CopyToForSubmit(ref ZlinkMsg dest)
    {
        CopyNativeTo(EnsureSubmittable(), ref dest);
    }

    private static void CopyNativeTo(StorageOwner source, ref ZlinkMsg dest)
    {
        var rc = NativeMethods.zlink_msg_init(ref dest);
        if (rc != 0)
            throw ZlinkException.CreateConfigException((ConfigResult)rc);
        try
        {
            rc = NativeMethods.zlink_msg_copy(ref dest, ref source.Header);
            GC.KeepAlive(source);
            if (rc != 0)
                throw ZlinkException.CreateConfigException((ConfigResult)rc);
        }
        catch
        {
            NativeMethods.zlink_msg_close(ref dest);
            throw;
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void DetachAfterSend()
    {
        EnsureValid().Invalidate();
    }

    internal void ConsumeAfterSuccessfulSubmit()
    {
        EnsureValid().Close();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal void DisposeNativeOwned()
    {
        var held = _poolState == PoolState.Held;
        var storage = DetachStorage();
        storage?.Return();
        if (held || storage != null)
            ReturnWrapperToPool();
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private StorageOwner EnsureValid()
    {
        return LiveStorage ?? throw new ObjectDisposedException(nameof(Message));
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private StorageOwner EnsureSubmittable()
    {
        return LiveStorage ?? throw new ZlinkSubmitException(
            SubmitResult.InvalidHandle, ErrorCode.EFault);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static int GetNativeSize(ref ZlinkMsg msg)
    {
        return checked((int)NativeMethods.zlink_msg_size(ref msg));
    }

    private void InitializeManagedCopy(ReadOnlySpan<byte> data)
    {
        // Store the caller snapshot directly in native storage so submit can
        // move it without a second managed-to-native payload copy.
        InitSizeOnInvalidMessage(data.Length);
        if (data.Length != 0)
            CopyPayloadToStorage(data);
    }
}
