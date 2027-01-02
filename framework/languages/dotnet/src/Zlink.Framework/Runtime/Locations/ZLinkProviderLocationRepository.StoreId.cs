using System.Runtime.ExceptionServices;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    internal static readonly ZLinkStoreKey StoreIdKey = Key("store-id");

    private readonly object _joinGate = new();
    private long _forgetGeneration;

    // Values that are valid only for the Store they were read from share one reference.
    private volatile JoinedStore? _joinedStore;

    /// <summary>Reads the Store ID and never creates it.</summary>
    internal async ValueTask<ZLinkStoreId?> ReadStoreIdAsync(CancellationToken cancellationToken)
    {
        var read = await _provider.ReadAsync(StoreIdKey, cancellationToken).ConfigureAwait(false);
        return read is ZLinkStoreReadResult.Found found ? DecodeStoreId(found.Value.Bytes) : null;
    }

    /// <summary>
    /// Reads the Store ID and creates a missing one. Only a process that remembers no Store ID
    /// may call this (Location runtime §5.1).
    /// </summary>
    internal async ValueTask<ZLinkStoreId> ReadOrCreateStoreIdAsync(
        CancellationToken cancellationToken
    )
    {
        if (await ReadStoreIdAsync(cancellationToken).ConfigureAwait(false) is { } known)
            return known;
        ExceptionDispatchInfo? failure = null;
        try
        {
            await _provider
                .WriteAsync(
                    new(
                        [new ZLinkStoreCondition.Missing(StoreIdKey)],
                        [
                            new ZLinkStoreMutation.Put(
                                StoreIdKey,
                                ZLinkStoreId.Create().ToBytes(),
                                null
                            ),
                        ]
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            failure = ExceptionDispatchInfo.Capture(error);
        }

        // The stored value decides whether this write, another host or a lost response won.
        if (await ReadStoreIdAsync(cancellationToken).ConfigureAwait(false) is { } stored)
            return stored;
        failure?.Throw();
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            "The Location Store did not keep the created Store ID."
        );
    }

    public void ForgetStore(ZLinkStoreMembership? expectedMembership = null)
    {
        lock (_joinGate)
        {
            if (expectedMembership is not null)
            {
                var current = _joinedStore;
                if (current is null || !ReferenceEquals(current.Membership, expectedMembership))
                    return;
            }
            _joinedStore = null;
            _forgetGeneration++;
        }
        _ownerLeaseReleaseWait.ForgetStore();
        _leaseScans.Clear();
    }

    private async ValueTask<JoinedStore> JoinStoreAsync(CancellationToken cancellationToken)
    {
        while (true)
        {
            long generationBeforeRead;
            lock (_joinGate)
            {
                if (_joinedStore is { } joined)
                    return joined;
                generationBeforeRead = _forgetGeneration;
            }

            var storeId = await ReadOrCreateStoreIdAsync(cancellationToken).ConfigureAwait(false);

            lock (_joinGate)
            {
                if (_joinedStore is { } joined)
                    return joined;
                if (_forgetGeneration != generationBeforeRead)
                    continue;
                var created = new JoinedStore(storeId);
                _joinedStore = created;
                return created;
            }
        }
    }

    private async ValueTask<bool> IsStillJoinedAsync(
        JoinedStore joined,
        CancellationToken cancellationToken
    ) => await ReadStoreIdAsync(cancellationToken).ConfigureAwait(false) == joined.Id;

    private static ZLinkStoreId DecodeStoreId(ReadOnlyMemory<byte> bytes)
    {
        try
        {
            return ZLinkStoreId.Read(bytes.Span);
        }
        catch (ArgumentException error)
        {
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DataLost,
                $"The Location Store value of '{StoreIdKey.Value}' is damaged.",
                innerException: error
            );
        }
    }

    private sealed class JoinedStore(ZLinkStoreId id)
    {
        private ulong _generationFloor;
        private long _maxOwnerCounter;

        internal ZLinkStoreMembership Membership { get; } = new(id);

        internal ZLinkStoreId Id => Membership.StoreId;

        // A Store built again can issue the same version, so the condition compares the value.
        internal ZLinkStoreCondition Condition { get; } =
            new ZLinkStoreCondition.Value(StoreIdKey, id.ToBytes());

        // Zero until the storage format is prepared.
        internal ulong GenerationFloor
        {
            get => Volatile.Read(ref _generationFloor);
            set => Volatile.Write(ref _generationFloor, value);
        }

        internal long MaxOwnerCounter => Volatile.Read(ref _maxOwnerCounter);

        internal void RecordOwnerCounter(long value)
        {
            var observed = Volatile.Read(ref _maxOwnerCounter);
            while (value > observed)
            {
                var previous = Interlocked.CompareExchange(ref _maxOwnerCounter, value, observed);
                if (previous == observed)
                    return;
                observed = previous;
            }
        }
    }

    private sealed class StoreChangedException(JoinedStore store)
        : Exception("The Location Store no longer holds the Store ID this process joined.")
    {
        internal JoinedStore Store { get; } = store;
    }
}
