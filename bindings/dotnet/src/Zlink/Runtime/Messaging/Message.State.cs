// SPDX-License-Identifier: MPL-2.0

using System.Runtime.CompilerServices;

namespace Systems.Zlink;

public sealed partial class Message
{
    private const int PoolCapacity = 256;

    [ThreadStatic] private static Message[]? t_pool;

    [ThreadStatic] private static int t_poolCount;

    private StorageOwner? _storage = StorageOwner.Rent();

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

    internal StorageOwner? NativeStorage => _storage;

    internal static int StoragePoolCapacity => PoolCapacity;

    internal static long StorageOwnerCreationCount => StorageOwner.CreationCount;

    private StorageOwner Storage
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => _storage ?? throw new ObjectDisposedException(nameof(Message));
    }

    private StorageOwner? LiveStorage =>
        _storage is { IsValid: true } storage ? storage : null;

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private StorageOwner? DetachStorage()
    {
        return Interlocked.Exchange(ref _storage, null);
    }
}
