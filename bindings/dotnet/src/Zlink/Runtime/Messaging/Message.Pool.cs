// SPDX-License-Identifier: MPL-2.0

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
        var message = t_receivePool?.TryPop(out var rented) == true
            ? rented
            : new Message(false);
        message._poolState = state;
        return message;
    }

    private static NativeStorage RentStorage() =>
        t_storagePool?.TryPop(out var storage) == true ? storage : new NativeStorage();

    private void ReturnToPoolOrRelease()
    {
        if (_poolState == PoolState.Returned)
            return;

        var storage = _storage;
        if (storage == null)
            return;

        if (_poolState != PoolState.Owned && TryReturn(ref t_receivePool, this))
        {
            _poolState = PoolState.Returned;
            return;
        }

        _storage = null;
        if (_poolState == PoolState.Owned && TryReturn(ref t_storagePool, storage))
            return;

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
}
