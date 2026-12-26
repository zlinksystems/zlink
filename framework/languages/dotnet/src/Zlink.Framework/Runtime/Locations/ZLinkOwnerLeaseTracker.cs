using System.Collections.Concurrent;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Reads exact owner tokens for descriptor admission and tracks each token's last read
/// <c>ExpiresAt</c>. Liveness compares that Store expiry against the confirmed Store time
/// rather than elapsed local clock time (Location runtime §4.1 and §5.1).
/// </summary>
internal sealed class ZLinkOwnerLeaseTracker
{
    private sealed class StoreState(long epoch)
    {
        internal long Epoch { get; } = epoch;
        internal ConcurrentDictionary<string, Snapshot> Cache { get; } =
            new(StringComparer.Ordinal);
        internal ConcurrentDictionary<
            ZLinkLocationOwnerToken,
            DateTimeOffset
        > TokenExpiries { get; } = new();
    }

    private readonly IZLinkLocationRepository _store;
    private readonly ZLinkLocationOptions _options;
    private readonly TimeProvider _time;
    private readonly ZLinkLocationStoreHealth? _health;
    private readonly object _stateGate = new();
    private volatile StoreState _state = new(0);
    private volatile Func<DateTimeOffset, bool>? _hasStoreTimeReached;

    internal TimeProvider TimeProvider => _time;

    internal ZLinkPeerOwnerValues PeerOwners { get; } = new();

    internal ZLinkOwnerLeaseTracker(
        IZLinkLocationRepository store,
        ZLinkLocationOptions options,
        TimeProvider? timeProvider = null,
        ZLinkLocationStoreHealth? health = null
    )
    {
        _store = store;
        _options = options;
        _time = timeProvider ?? TimeProvider.System;
        _health = health;
    }

    internal void BindStoreTimeObserver(Func<DateTimeOffset, bool> hasStoreTimeReached)
    {
        _hasStoreTimeReached = hasStoreTimeReached;
        PeerOwners.BindStoreTimeObserver(hasStoreTimeReached);
    }

    internal bool HasStoreTimeReached(DateTimeOffset storeTime) =>
        _hasStoreTimeReached?.Invoke(storeTime) == true;

    internal void ForgetStore()
    {
        List<TaskCompletionSource<ZLinkServiceWireCodec.RequestSourceFence?>>? waiters;
        lock (_stateGate)
        {
            waiters = PeerOwners.BeginForgetStore(out var newEpoch);
            _state = new StoreState(newEpoch);
        }
        ZLinkPeerOwnerValues.CancelWaiters(waiters);
    }

    internal async ValueTask<bool> IsOwnerLiveAsync(
        string ownerId,
        CancellationToken cancellationToken = default
    ) => await ReadLiveSnapshotAsync(ownerId, cancellationToken).ConfigureAwait(false) is not null;

    internal async ValueTask<Snapshot?> ReadLiveSnapshotAsync(
        string ownerId,
        CancellationToken cancellationToken
    )
    {
        var (snapshot, fromCache) = await GetSnapshotAsync(ownerId, cancellationToken)
            .ConfigureAwait(false);

        // Confirm a cached absence before a caller treats it as terminal.
        if (snapshot.Token is null && fromCache)
            snapshot = await RefreshSnapshotAsync(ownerId, cancellationToken).ConfigureAwait(false);
        return snapshot.Token is not null && IsUnexpired(snapshot) ? snapshot : null;
    }

    internal async ValueTask<bool> IsOwnerTokenLiveAsync(
        ZLinkLocationOwnerToken token,
        CancellationToken cancellationToken = default
    )
    {
        var (snapshot, fromCache) = await GetSnapshotAsync(token.OwnerId, cancellationToken)
            .ConfigureAwait(false);
        if (snapshot.Token == token)
            return IsUnexpired(snapshot);
        if (!fromCache)
            return false;
        var confirmed = await RefreshSnapshotAsync(token.OwnerId, cancellationToken)
            .ConfigureAwait(false);
        return confirmed.Token == token && IsUnexpired(confirmed);
    }

    // Location runtime §4.1: select-one checks the remembered ExpiresAt against the confirmed
    // Store time without re-reading the Store or subtracting local elapsed time.
    internal bool IsObservedTokenUnexpired(ZLinkLocationOwnerToken token) =>
        _state.TokenExpiries.TryGetValue(token, out var expiresAt)
        && !HasStoreTimeReached(expiresAt);

    internal bool IsTokenLive(Snapshot snapshot, ZLinkLocationOwnerToken token) =>
        snapshot.Token == token && IsUnexpired(snapshot);

    private async ValueTask<(Snapshot Snapshot, bool FromCache)> GetSnapshotAsync(
        string ownerId,
        CancellationToken cancellationToken
    )
    {
        _state.Cache.TryGetValue(ownerId, out var current);
        // PollingInterval only controls when to re-read, never whether a lease is still live.
        if (
            current is not null
            && _time.GetElapsedTime(current.FetchedAt) < _options.PollingInterval
        )
            return (current, true);

        return (
            await RefreshSnapshotAsync(ownerId, cancellationToken).ConfigureAwait(false),
            false
        );
    }

    internal async ValueTask<ZLinkOwnerLeaseReadResult> ReadOwnerLeaseRawAsync(
        string ownerId,
        CancellationToken cancellationToken
    ) => (await ReadAndApplyLeaseAsync(ownerId, cancellationToken).ConfigureAwait(false)).Read;

    private async ValueTask<Snapshot> RefreshSnapshotAsync(
        string ownerId,
        CancellationToken cancellationToken
    ) => (await ReadAndApplyLeaseAsync(ownerId, cancellationToken).ConfigureAwait(false)).Snapshot;

    private (StoreState State, ZLinkPeerOwnerValues.ReadIdentity ReadIdentity) BeginRead()
    {
        lock (_stateGate)
            return (_state, PeerOwners.BeginRead());
    }

    private async ValueTask<(
        Snapshot Snapshot,
        ZLinkOwnerLeaseReadResult Read
    )> ReadAndApplyLeaseAsync(string ownerId, CancellationToken cancellationToken)
    {
        var (state, readIdentity) = BeginRead();
        var fetchedAt = _time.GetTimestamp();
        var read = await ZLinkLocationStoreRead
            .ExecuteAsync(
                _health,
                "owner-lease-read",
                cancellationToken,
                storeToken => _store.ReadOwnerLeaseAsync(ownerId, storeToken)
            )
            .ConfigureAwait(false);
        return (ApplyLeaseRead(state, ownerId, readIdentity, read, fetchedAt), read);
    }

    private Snapshot ApplyLeaseRead(
        StoreState state,
        string ownerId,
        ZLinkPeerOwnerValues.ReadIdentity readIdentity,
        ZLinkOwnerLeaseReadResult read,
        long fetchedAt
    )
    {
        if (readIdentity.StoreEpoch != state.Epoch || !ReferenceEquals(_state, state))
        {
            PeerOwners.ObserveOwnerLease(ownerId, readIdentity, read);
            return new Snapshot(
                null,
                DateTimeOffset.MinValue,
                DateTimeOffset.MinValue,
                fetchedAt,
                readIdentity.Sequence
            );
        }

        var refreshed = read switch
        {
            ZLinkOwnerLeaseReadResult.Found found => new Snapshot(
                found.Token,
                found.LeaseExpiresAt,
                found.StoreNow,
                fetchedAt,
                readIdentity.Sequence
            ),
            ZLinkOwnerLeaseReadResult.Missing => new Snapshot(
                null,
                DateTimeOffset.MinValue,
                DateTimeOffset.MinValue,
                fetchedAt,
                readIdentity.Sequence
            ),
            _ => throw new ArgumentOutOfRangeException(nameof(read)),
        };
        Snapshot? previous = null;
        var accepted = state.Cache.AddOrUpdate(
            ownerId,
            _ =>
            {
                previous = null;
                return refreshed;
            },
            (_, current) =>
            {
                if (refreshed.ReadSequence < current.ReadSequence)
                {
                    previous = null;
                    return current;
                }
                previous = current;
                return refreshed;
            }
        );
        if (ReferenceEquals(accepted, refreshed) && ReferenceEquals(_state, state))
        {
            if (previous?.Token is { } prevToken && prevToken != refreshed.Token)
                state.TokenExpiries.TryRemove(prevToken, out _);
            if (refreshed.Token is { } token)
            {
                if (refreshed.LeaseExpiresAt > refreshed.StoreNow)
                    RecordTokenExpiry(state, token, refreshed.LeaseExpiresAt);
                else
                    state.TokenExpiries.TryRemove(token, out _);
            }
        }
        PeerOwners.ObserveOwnerLease(ownerId, readIdentity, read);
        return accepted;
    }

    private static void RecordTokenExpiry(
        StoreState state,
        ZLinkLocationOwnerToken token,
        DateTimeOffset expiresAt
    ) =>
        state.TokenExpiries.AddOrUpdate(
            token,
            static (_, candidate) => candidate,
            static (_, current, candidate) => candidate > current ? candidate : current,
            expiresAt
        );

    private bool IsUnexpired(Snapshot snapshot)
    {
        if (snapshot.LeaseExpiresAt <= snapshot.StoreNow)
            return false;
        return !HasStoreTimeReached(snapshot.LeaseExpiresAt);
    }

    internal sealed record Snapshot(
        ZLinkLocationOwnerToken? Token,
        DateTimeOffset LeaseExpiresAt,
        DateTimeOffset StoreNow,
        long FetchedAt,
        long ReadSequence = 0
    );
}
