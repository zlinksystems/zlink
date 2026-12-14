// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

public sealed unsafe partial class Message
{
    private const int PoolCapacity = 256;
    private static readonly NativeHeaderPool s_nativeHeaderPool = new();

    internal static int NativeStoragePoolCapacity => NativeHeaderPool.Capacity;
    internal static long NativeStorageAllocationCount => s_nativeHeaderPool.AllocationCount;

    [ThreadStatic] private static Message[]? t_pool;

    [ThreadStatic] private static int t_poolCount;

    private int _knownSize = -1;

    // Core keeps payloads of up to 29 bytes inside zlink_msg_t itself, and
    // payload views point into it. The struct therefore lives in native memory
    // that the GC never moves. The block belongs to this wrapper until
    // ReleaseNativeStorage, including time spent in the receive wrapper pool.
    private ZlinkMsg* _msg = s_nativeHeaderPool.AllocateNativeStorage();
    private enum PoolState : byte
    {
        Owned,
        Rented,
        // Rented for a received frame and still referenced by its owning
        // envelope. Only the owner's cleanup may return it to the pool.
        Held,
        Returned
    }

    private PoolState _poolState;

    internal Message(bool init)
    {
        if (init)
            Init();
    }

    /// <summary>
    ///     Releases the native message storage when <see cref="Dispose" /> was
    ///     not called.
    /// </summary>
    ~Message()
    {
        ReleaseNativeStorage(reuse: false);
    }

    // The one release rule for the native block, shared by Dispose (when the
    // wrapper is not kept by the pool) and the finalizer (when Dispose was
    // missed): close a still-owned payload and detach before publishing the slot.
    private void ReleaseNativeStorage(bool reuse = true)
    {
        var msg = _msg;
        if (msg == null)
            return;
        if (IsValid)
            NativeMethods.zlink_msg_close(ref *msg);
        _msg = null;
        IsValid = false;
        _knownSize = -1;
        if (reuse)
            s_nativeHeaderPool.Return(msg);
        else
            NativeMemory.AlignedFree(msg);
    }

    private ref ZlinkMsg NativeMsg
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get
        {
            var msg = _msg;
            if (msg == null)
                throw new ObjectDisposedException(nameof(Message));
            return ref *msg;
        }
    }

    private sealed class NativeHeaderPool
    {
        // Retain at most 16 KiB of idle native headers per binding load.
        internal const int Capacity = 256;
        private readonly nint[] _slots = new nint[Capacity];
        private int _count;
        private long _allocationCount;

        internal long AllocationCount => Interlocked.Read(ref _allocationCount);

        internal ZlinkMsg* AllocateNativeStorage()
        {
            lock (_slots)
            {
                if (_count != 0)
                {
                    var slot = (ZlinkMsg*)_slots[--_count];
                    *slot = default;
                    return slot;
                }
            }

            var msg = (ZlinkMsg*)NativeMemory.AlignedAlloc((nuint)sizeof(ZlinkMsg),
                (nuint)IntPtr.Size);
            Interlocked.Increment(ref _allocationCount);
            *msg = default;
            return msg;
        }

        internal void Return(ZlinkMsg* msg)
        {
            lock (_slots)
            {
                if (_count < Capacity)
                {
                    _slots[_count++] = (nint)msg;
                    return;
                }
            }

            NativeMemory.AlignedFree(msg);
        }

        ~NativeHeaderPool()
        {
            // Message finalizers free directly, so they cannot repopulate
            // the cache during collectible assembly unload.
            for (var i = 0; i < _count; i++)
                NativeMemory.AlignedFree((void*)_slots[i]);
        }
    }
}
