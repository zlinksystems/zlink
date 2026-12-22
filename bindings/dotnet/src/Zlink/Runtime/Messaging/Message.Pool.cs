// SPDX-License-Identifier: MPL-2.0

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

// Continuation of Message; the type summary lives on the primary partial in
// Message.cs.
public sealed partial class Message : IDisposable, IAsyncDisposable
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Message RentForNativeReceive() => RentFromPool(PoolState.Held);

    internal static Message AdoptNativeFromPool(ref ZlinkMsg source)
    {
        var result = RentForNativeReceive();
        result.NativeMsg = source;
        result.IsValid = true;
        source = default;
        return result;
    }

    private static Message RentFromPool(PoolState state)
    {
        Message message;
        if (t_receivePool?.TryPop(out var rented) == true)
        {
            message = rented;
        }
        else if (TryRentShared(s_sharedReceivePool, ref s_sharedReceiveCount, out rented))
        {
            message = rented;
        }
        else
        {
            message = new Message(false);
        }

        message._poolState = state;
        return message;
    }

    private static NativeStorage RentStorage()
    {
        if (t_storagePool?.TryPop(out var storage) == true)
            return storage;
        if (TryRentShared(s_sharedStoragePool, ref s_sharedStorageCount, out storage))
            return storage;
        return new NativeStorage();
    }

    private void ReturnToPoolOrRelease()
    {
        if (_poolState == PoolState.Returned)
            return;

        var storage = _storage;
        if (storage == null)
            return;

        if (_poolState != PoolState.Owned)
        {
            _poolState = PoolState.Returned;
            if (TryReturn(ref t_receivePool, this)
                || TryReturnShared(s_sharedReceivePool, ref s_sharedReceiveCount,
                    SharedReceivePoolCapacity, this))
            {
                return;
            }

            _storage = null;
            storage.Release();
            GC.SuppressFinalize(storage);
            return;
        }

        _storage = null;
        if (TryReturn(ref t_storagePool, storage)
            || TryReturnShared(s_sharedStoragePool, ref s_sharedStorageCount,
                SharedStoragePoolCapacity, storage))
        {
            return;
        }

        storage.Release();
        GC.SuppressFinalize(storage);
    }

    private static bool TryReturn<T>(ref Stack<T>? pool, T entry)
    {
        pool ??= new Stack<T>(PoolCapacity);
        if (pool.Count == PoolCapacity)
            return false;
        pool.Push(entry);
        return true;
    }

    private static bool TryRentShared<T>(
        ConcurrentQueue<T> pool, ref int count, out T entry) where T : class
    {
        if (pool.TryDequeue(out entry!))
        {
            Interlocked.Decrement(ref count);
            return true;
        }

        return false;
    }

    private static bool TryReturnShared<T>(
        ConcurrentQueue<T> pool, ref int count, int capacity, T entry)
        where T : class
    {
        if (Volatile.Read(ref count) >= capacity)
            return false;

        if (Interlocked.Increment(ref count) <= capacity)
        {
            pool.Enqueue(entry);
            return true;
        }

        Interlocked.Decrement(ref count);
        return false;
    }
}
