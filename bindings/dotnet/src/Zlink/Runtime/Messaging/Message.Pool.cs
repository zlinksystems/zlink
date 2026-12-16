// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;
using Systems.Zlink.Runtime.Native;

namespace Systems.Zlink;

// Continuation of Message; the type summary lives on the primary partial in
// Message.cs.
public sealed partial class Message : IDisposable, IAsyncDisposable
{
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static Message RentForNativeReceive() => new(false) { _held = true };

    internal static Message AdoptNativeFromPool(ref ZlinkMsg source)
    {
        var result = RentForNativeReceive();
        result.NativeMsg = source;
        result.IsValid = true;
        source = default;
        return result;
    }

    private static NativeStorage RentStorage()
    {
        var count = t_poolCount;
        if (count == 0)
            return new NativeStorage();

        var pool = t_pool!;
        var storage = pool[--count];
        pool[count] = null!;
        t_poolCount = count;
        return storage;
    }

    private void ReturnStorage()
    {
        var storage = _storage;
        if (storage == null)
            return;
        _storage = null;

        var count = t_poolCount;
        if (count == PoolCapacity)
        {
            storage.Release();
            GC.SuppressFinalize(storage);
            return;
        }

        var pool = t_pool ??= new NativeStorage[PoolCapacity];
        pool[count] = storage;
        t_poolCount = count + 1;
    }
}
