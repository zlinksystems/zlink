// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

// Continuation of Message; the type summary lives on the primary partial in
// Message.cs.
public sealed partial class Message : IDisposable, IAsyncDisposable
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Message RentForNativeReceive()
    {
        // The envelope owns this wrapper until its cleanup returns it.
        return RentFromPool(PoolState.Held);
    }

    internal static Message AdoptNativeFromPool(ref ZlinkMsg source)
    {
        var result = RentFromPool(PoolState.Held);
        result.Storage.Adopt(ref source);
        return result;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Message RentFromPool(PoolState state)
    {
        var count = t_poolCount;
        if (count == 0)
            return new Message(false) { _poolState = state };

        var pool = t_pool!;
        var result = pool[--count];
        result._storage = StorageOwner.Rent();
        pool[count] = null!;
        t_poolCount = count;
        result._poolState = state;
        return result;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReturnWrapperToPool()
    {
        if (_poolState is PoolState.Owned or PoolState.Returned)
            return;

        var count = t_poolCount;
        if (count == PoolCapacity)
        {
            _poolState = PoolState.Owned;
            return;
        }

        var pool = t_pool ??= new Message[PoolCapacity];
        _poolState = PoolState.Returned;
        pool[count] = this;
        t_poolCount = count + 1;
    }
}
