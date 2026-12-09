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
        // HOT PATH: TopicMessage owns a received native frame until disposal.
        // A returned wrapper has no live native handle, so the thread-local
        // pool can reuse its managed identity without weakening that ownership.
        return RentFromPool(PoolState.Held);
    }

    // Pool-aware adoption used by the routed single-part receive fast path,
    // where Message lifetime is bounded by the immediate caller scope.
    internal static Message AdoptNativeFromPool(ref ZlinkMsg source)
    {
        var result = RentFromPool(PoolState.Held);
        result.NativeMsg = source;
        result.IsValid = true;
        result._knownSize = -1;
        source = default;
        return result;
    }

    // Adopts a native frame for an owning envelope (STREAM packet); the
    // envelope's cleanup, not a public Dispose, returns the wrapper to the pool.
    internal static Message MoveFromNativeForOwner(ref ZlinkMsg source)
    {
        var result = MoveFromNative(ref source);
        result._poolState = PoolState.Held;
        return result;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static Message RentFromPool(PoolState state)
    {
        var pool = t_pool;
        var count = t_poolCount;
        if (pool != null && count > 0)
        {
            count--;
            var result = pool[count];
            pool[count] = null!;
            t_poolCount = count;
            result.Invalidate();
            result._poolState = state;
            return result;
        }

        return new Message(false) { _poolState = state };
    }

    // Deterministic cleanup ends here. A released pooled wrapper keeps its
    // native block for the next rent; every other wrapper releases the block
    // now, so the finalizer has nothing left to do.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void ReturnToPoolOrRelease()
    {
        // Defensive: a wrapper with a live native handle is neither pooled nor
        // released here; its owner closes it first.
        // The pool holds a strong reference until rent or thread teardown.
        // Repeated disposal must leave that entry and its native block intact;
        // an unreachable pool still lets the finalizer reclaim its wrappers.
        if (IsValid || _poolState == PoolState.Returned)
            return;
        // Rented and Held wrappers are pool-eligible here; public Dispose
        // never reaches this point for a Held wrapper (DisposeCore returns).
        if (_poolState != PoolState.Owned)
        {
            var pool = t_pool;
            if (pool == null)
            {
                pool = new Message[PoolCapacity];
                t_pool = pool;
            }

            var count = t_poolCount;
            if (count < PoolCapacity)
            {
                _poolState = PoolState.Returned;
                pool[count] = this;
                t_poolCount = count + 1;
                return;
            }

            _poolState = PoolState.Owned;
        }

        ReleaseNativeStorage();
        GC.SuppressFinalize(this);
    }
}
