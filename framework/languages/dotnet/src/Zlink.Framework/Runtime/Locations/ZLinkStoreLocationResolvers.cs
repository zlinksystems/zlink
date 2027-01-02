using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Default resolvers reading the registered stores. Direct object resolution
/// retains only positive Ready routes and bounds each entry by both its
/// captured cache age and owner-lease admission lifetime. Missing, Creating,
/// and failed reads never become cache entries.
/// </summary>
internal sealed class ZLinkStoreLocationResolvers : IZLinkMeshNodeLocationResolver
{
    private readonly IZLinkLocationRepository _store;
    private readonly ZLinkLocationRuntime? _runtime;
    private readonly ZLinkLiveLocationRows _liveRows;
    private readonly ZLinkLocationStoreHealth? _health;
    private readonly ZLinkOwnerLeaseTracker _leaseTracker;
    private readonly ZLinkLocationOptions _options;
    private readonly TimeProvider _time;
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<string, MeshObservation> _meshObservations = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<string, TaskCompletionSource> _firstMeshObservation = new(
        StringComparer.Ordinal
    );
    private long _nextPlacementSelection;
    private long _lastMeshRead;
    private long _lastAuthorityReadSequence;
    private (long Sequence, long Timestamp)? _lastAuthorityFailure;

    // Read is the start order of the Store read that produced the observation.
    private sealed record MeshObservation(long Read, IReadOnlyList<ZLinkMeshNodeDescriptor> Nodes)
    {
        internal TaskCompletionSource Changed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    internal ZLinkStateLane Lane => _lane;

    // Only in-flight reads retain observation state. Different StoreVersion
    // observations evict mismatched cache entries and suppress caching for
    // overlapping reads, while explicit invalidation and Store replacement
    // discard in-flight read results (Location runtime §3.5, §7.3).
    private readonly Dictionary<
        ZLinkSpotLocationKey,
        HashSet<RouteRead<ZLinkSpotLocationKey>>
    > _spotRouteReads = [];
    private readonly Dictionary<
        ZLinkActorLocationKey,
        HashSet<RouteRead<ZLinkActorLocationKey>>
    > _actorRouteReads = [];

    private sealed class RouteRead<TKey>(TKey key, long startedAt)
    {
        internal TKey Key { get; } = key;
        internal long StartedAt { get; } = startedAt;
        internal bool HasReadVersion { get; private set; }
        internal string? ReadVersion { get; private set; }
        private bool _hasObservedOtherVersion;
        private string? _observedOtherVersion;
        private bool _cacheBlocked;

        internal void RecordReadVersion(string? storeVersion)
        {
            if (HasReadVersion)
                return;
            HasReadVersion = true;
            ReadVersion = storeVersion;
            if (
                _hasObservedOtherVersion
                && !string.Equals(_observedOtherVersion, storeVersion, StringComparison.Ordinal)
            )
                _cacheBlocked = true;
        }

        internal void ObserveVersion(string? storeVersion)
        {
            if (_cacheBlocked)
                return;
            if (HasReadVersion)
            {
                if (!string.Equals(ReadVersion, storeVersion, StringComparison.Ordinal))
                    _cacheBlocked = true;
                return;
            }
            if (!_hasObservedOtherVersion)
            {
                _hasObservedOtherVersion = true;
                _observedOtherVersion = storeVersion;
                return;
            }
            if (!string.Equals(_observedOtherVersion, storeVersion, StringComparison.Ordinal))
                _cacheBlocked = true;
        }

        internal bool CanCache(string? storeVersion) =>
            !_cacheBlocked
            && (
                !_hasObservedOtherVersion
                || string.Equals(_observedOtherVersion, storeVersion, StringComparison.Ordinal)
            );
    }

    private sealed class JoinableSpotRead(RouteRead<ZLinkSpotLocationKey> read)
    {
        internal RouteRead<ZLinkSpotLocationKey> Read { get; } = read;
        internal TaskCompletionSource<(
            ZLinkResolvedSpotLocation? Row,
            ZLinkLocationResolutionKind Kind,
            ZLinkAuthoritySnapshot? Authority
        )> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private readonly Dictionary<
        ZLinkSpotLocationKey,
        CachedRoute<ZLinkResolvedSpotLocation>
    > _spotRoutes = [];
    private readonly Dictionary<ZLinkSpotLocationKey, JoinableSpotRead> _joinableSpotReads = [];
    private readonly Dictionary<
        ZLinkActorLocationKey,
        CachedRoute<ZLinkResolvedActorLocation>
    > _actorRoutes = [];

    internal ZLinkStoreLocationResolvers(
        IZLinkLocationRepository store,
        ZLinkOwnerLeaseTracker leaseTracker,
        ZLinkLocationStoreHealth? health = null,
        ZLinkLocationOptions? options = null,
        TimeProvider? timeProvider = null,
        ZLinkLocationRuntime? runtime = null
    )
    {
        _store = store;
        _runtime = runtime;
        _health = health;
        _leaseTracker = leaseTracker;
        _options = options ?? new ZLinkLocationOptions();
        _time = timeProvider ?? leaseTracker.TimeProvider;
        _liveRows = new ZLinkLiveLocationRows(leaseTracker);
        if (_runtime is not null)
        {
            _leaseTracker.BindStoreTimeObserver(_runtime.ExecutionRight.HasStoreTimeReached);
            _runtime.StoreReplaced += OnStoreReplaced;
        }
    }

    private void OnStoreReplaced()
    {
        _leaseTracker.ForgetStore();
        _ = _lane.RunAsync(() =>
        {
            _spotRoutes.Clear();
            _joinableSpotReads.Clear();
            _actorRoutes.Clear();
            _spotRouteReads.Clear();
            _actorRouteReads.Clear();
            foreach (var observation in _meshObservations.Values)
                observation.Changed.TrySetResult();
            _meshObservations.Clear();
            _lastAuthorityFailure = null;
        });
    }

    internal async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ReadAllMeshNodesRawAsync(
        string meshName,
        CancellationToken cancellationToken = default
    )
    {
        var scanStartedAt = _time.GetTimestamp();
        var descReadIdentity = _leaseTracker.PeerOwners.BeginRead();
        var scannedStoreEpoch = _runtime?.ExecutionRight.CurrentStoreEpoch ?? 0;
        var scannedStoreId = _runtime?.ExecutionRight.CurrentStoreId;
        var rows = await ZLinkLocationStoreRead
            .ExecuteAsync(
                _health,
                "mesh-node-resolver-read",
                cancellationToken,
                storeToken => _store.ListAllMeshNodesAsync(meshName, storeToken)
            )
            .ConfigureAwait(false);
        _leaseTracker.PeerOwners.ObserveDescriptors(
            meshName,
            descReadIdentity,
            rows,
            trackNew: true,
            deferMissingUntilRecoveryGrace: _health?.ShouldDeferMissingDescriptors(
                scanStartedAt,
                _options.OwnerLeaseTtl
            ) == true
        );
        // Location runtime §5.1 rule 3: judge other object hosts from the unfiltered descriptor list.
        if (_runtime is not null)
            _runtime.ReportMeshNodesListed(meshName, rows, scannedStoreEpoch, scannedStoreId);
        return rows;
    }

    public async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListLiveMeshNodesAsync(
        string meshName,
        CancellationToken cancellationToken = default
    )
    {
        var read = Interlocked.Increment(ref _lastMeshRead);
        var scannedStoreEpoch = _runtime?.ExecutionRight.CurrentStoreEpoch ?? 0;
        var rows = await ReadAllMeshNodesRawAsync(meshName, cancellationToken)
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"autoconnect_store_snapshot mesh={meshName} raw_rows={rows.Count} raw_rids={string.Join(',', rows.Select(static row => row.Rid.ToString()))}"
        );

        var live = await _liveRows
            .FilterAsync(
                rows,
                static row => row.OwnerId,
                cancellationToken,
                static row => row.LeaseGeneration
            )
            .ConfigureAwait(false);
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"autoconnect_live_snapshot mesh={meshName} live_rows={live.Count} live_rids={string.Join(',', live.Select(static row => row.Rid.ToString()))}"
        );
        await _lane
            .RunAsync(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (
                    _runtime is not null
                    && _runtime.ExecutionRight.CurrentStoreEpoch != scannedStoreEpoch
                )
                    return;
                var current = _meshObservations.GetValueOrDefault(meshName);
                if (current?.Read > read)
                    return;
                _meshObservations[meshName] = new MeshObservation(read, live);
                current?.Changed.TrySetResult();
                if (_firstMeshObservation.Remove(meshName, out var first))
                    first.TrySetResult();
            })
            .ConfigureAwait(false);
        return live;
    }

    // Subscribe before reading so an observation arriving during projection wakes the pump.
    internal ValueTask<Task?> MeshObservationChangedAsync(
        string meshName,
        CancellationToken cancellationToken
    ) =>
        _lane.RunAsync<Task?>(() =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_meshObservations.TryGetValue(meshName, out var current))
                return current.Changed.Task;
            if (!_firstMeshObservation.TryGetValue(meshName, out var first))
            {
                first = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                _firstMeshObservation.Add(meshName, first);
            }
            return first.Task;
        });

    // RouteMesh status uses every live row, before placement or peer selection.
    internal async ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ObservedMeshNodesAsync(
        string meshName,
        CancellationToken cancellationToken
    ) =>
        await _lane
            .RunAsync(() =>
            {
                cancellationToken.ThrowIfCancellationRequested();
                return _meshObservations.GetValueOrDefault(meshName)?.Nodes
                    ?? Array.Empty<ZLinkMeshNodeDescriptor>();
            })
            .ConfigureAwait(false);

    internal async ValueTask<ZLinkMeshNodeDescriptor?> SelectPlacementAsync(
        string meshName,
        ZLinkPlacementObjectKind kind,
        string stableType,
        IZLinkBackendSpotNode source,
        ZLinkPlacementExclusions excluded,
        CancellationToken cancellationToken
    )
    {
        var refreshAvailable = true;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var observation = await _lane
                .RunAsync(() => _meshObservations.GetValueOrDefault(meshName))
                .ConfigureAwait(false);
            var candidates =
                observation
                    ?.Nodes.Where(candidate =>
                        !excluded.Contains(candidate)
                        && HasPlacementCapacity(candidate, kind, stableType)
                        && _leaseTracker.IsObservedTokenUnexpired(
                            new ZLinkLocationOwnerToken(
                                candidate.OwnerId,
                                candidate.LeaseGeneration
                            )
                        )
                        && !_leaseTracker.PeerOwners.IsTargetOwnerKnownInvalid(
                            meshName,
                            candidate.Rid,
                            candidate.LifecycleGeneration
                        )
                    )
                    .OrderBy(static candidate => candidate.Rid, ZLinkRoutingIdOrder.Instance)
                    .ToArray()
                ?? [];
            var serving = candidates
                .Where(static candidate => candidate.State == ZLinkFrameworkRuntimeState.Serving)
                .ToArray();
            var eligible = ZLinkMeshNodeTargetAvailability.FilterAdmitted(
                source.RoutingId,
                source.LifecycleGeneration,
                serving,
                source.MeshPeers()
            );
            if (
                !ReferenceEquals(
                    observation,
                    await _lane
                        .RunAsync(() => _meshObservations.GetValueOrDefault(meshName))
                        .ConfigureAwait(false)
                )
            )
                continue;

            cancellationToken.ThrowIfCancellationRequested();
            if (eligible.Count > 0)
                return ZLinkWeightedSelector.Select(
                    eligible,
                    static candidate => candidate.PlacementWeight,
                    ref _nextPlacementSelection
                );
            if (observation is not null && candidates.Length > 0)
            {
                await observation.Changed.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                continue;
            }
            if (!refreshAvailable)
                return null;
            refreshAvailable = false;
            await ListLiveMeshNodesAsync(meshName, cancellationToken)
                .AsTask()
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
    }

    internal static bool HasPlacementCapacity(
        ZLinkMeshNodeDescriptor candidate,
        ZLinkPlacementObjectKind kind,
        string stableType
    )
    {
        if (
            candidate.State
                is not (ZLinkFrameworkRuntimeState.Preparing or ZLinkFrameworkRuntimeState.Serving)
            || candidate.ObjectRole != ZLinkMeshNodeObjectRole.Server
            || candidate.PlacementWeight <= 0
            || !candidate.ObjectCapabilities.Any(capability =>
                capability.ObjectKind == kind
                && string.Equals(capability.StableType, stableType, StringComparison.Ordinal)
                && (
                    kind != ZLinkPlacementObjectKind.Actor
                    || (candidate.EntrySpotId is not null && capability.EntryAccepted)
                )
            )
        )
            return false;

        if (kind == ZLinkPlacementObjectKind.Actor)
        {
            var actors = candidate.Capacity.Actors;
            return actors.Limit == 0 || actors.Active + (long)actors.Reserved < actors.Limit;
        }

        var spots = candidate.Capacity.Spots;
        return (spots.Limit == 0 || spots.Active + (long)spots.Reserved < spots.Limit)
            && candidate.Capacity.SpotTypes.Any(capacity =>
                capacity.ObjectKind == kind
                && string.Equals(capacity.StableType, stableType, StringComparison.Ordinal)
                && (
                    capacity.Limit == 0
                    || capacity.Active + (long)capacity.Reserved < capacity.Limit
                )
            );
    }

    internal async ValueTask<ZLinkResolvedSpotLocation?> ResolveSpotRowAsync(
        ZLinkSpotLocationKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await ResolveSpotRowWithStatusAsync(key, cancellationToken)
            .ConfigureAwait(false);
        return result.Row;
    }

    internal ValueTask<(
        ZLinkResolvedSpotLocation? Row,
        ZLinkLocationResolutionKind Kind,
        ZLinkAuthoritySnapshot? Authority
    )> ResolveSpotRowWithStatusAsync(
        ZLinkSpotLocationKey key,
        CancellationToken cancellationToken = default
    ) =>
        ResolveSpotRowAsync<
            (ZLinkStoreLocationResolvers Resolver, CancellationToken Token),
            (ZLinkResolvedSpotLocation?, ZLinkLocationResolutionKind, ZLinkAuthoritySnapshot?)
        >(
            key,
            (this, cancellationToken),
            static (row, _) => (row, ZLinkLocationResolutionKind.Ready, null),
            static (key, state) => state.Resolver.ReadSpotRowWithStatusAsync(key, state.Token)
        );

    internal async ValueTask<TResult> ResolveSpotRowAsync<TState, TResult>(
        ZLinkSpotLocationKey key,
        TState state,
        Func<ZLinkResolvedSpotLocation, TState, TResult> onCacheHit,
        Func<ZLinkSpotLocationKey, TState, ValueTask<TResult>> onCacheMiss
    )
    {
        _runtime?.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Spot, key.SpotId);
        var cached = await TryGetCachedAsync(_spotRoutes, key).ConfigureAwait(false);
        if (cached.Found)
        {
            if (ZLinkFrameworkDebugLog.SpotDiscoveryEnabled)
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"resolve_spot_row spot={key.SpotId} source=cache hit=true"
                );
            return onCacheHit(cached.Row!, state);
        }

        if (cached.AgedFallback is null)
            return await onCacheMiss(key, state).ConfigureAwait(false);

        try
        {
            return await onCacheMiss(key, state).ConfigureAwait(false);
        }
        catch (Exception error)
            when (!IsCallerCanceled(error) && IsStoreCommunicationFailure(error))
        {
            var fallback = await TryUseAgedFallbackAsync(_spotRoutes, key, cached.AgedFallback)
                .ConfigureAwait(false);
            if (fallback is not null)
                return onCacheHit(fallback, state);
            throw;
        }
    }

    internal async ValueTask<ZLinkResolvedActorLocation?> ResolveActorRowAsync(
        ZLinkActorLocationKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await ResolveActorRowWithStatusAsync(key, cancellationToken)
            .ConfigureAwait(false);
        return result.Row;
    }

    internal async ValueTask<(
        ZLinkResolvedActorLocation? Row,
        ZLinkLocationResolutionKind Kind
    )> ResolveActorRowWithStatusAsync(
        ZLinkActorLocationKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await ResolveActorRowCoreAsync(key, cancellationToken).ConfigureAwait(false);
        return (result.Row, result.Kind);
    }

    /// <summary>Resolve plus live-row presence: callers that retry a transient
    /// resolve window (a claimed-but-unpublished generation-0 row, a lagging
    /// replica view) need to distinguish it from a confirmed miss. A row owned
    /// by an expired process is a miss even while stale storage remains.</summary>
    internal async ValueTask<(
        ZLinkResolvedActorLocation? Row,
        bool RowPresent
    )> ResolveActorRowWithPresenceAsync(
        ZLinkActorLocationKey key,
        CancellationToken cancellationToken = default
    )
    {
        var result = await ResolveActorRowCoreAsync(key, cancellationToken).ConfigureAwait(false);
        return (result.Row, result.LiveRowPresent);
    }

    internal async ValueTask<(
        ZLinkResolvedSpotLocation? Row,
        ZLinkLocationResolutionKind Kind,
        ZLinkAuthoritySnapshot? Authority
    )> ReadSpotRowWithStatusAsync(ZLinkSpotLocationKey key, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_options.RouteCacheMaxAge <= TimeSpan.Zero)
        {
            var directRead = await BeginRouteReadAsync(_spotRouteReads, key).ConfigureAwait(false);
            try
            {
                return await ExecuteSpotReadAsync(key, directRead, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                await EndRouteReadAsync(_spotRouteReads, directRead).ConfigureAwait(false);
            }
        }

        var retrying = false;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var (joinable, isInitiator, cachedRow) = await BeginOrJoinSpotReadAsync(
                    key,
                    allowCacheHit: retrying
                )
                .ConfigureAwait(false);
            if (cachedRow is not null)
                return (cachedRow, ZLinkLocationResolutionKind.Ready, null);

            if (isInitiator)
                _ = RunSharedSpotReadAsync(key, joinable!);

            var result = await joinable!
                .Completion.Task.WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (isInitiator || IsShareableSpotOutcome(result) || retrying)
                return result;
            retrying = true;
        }
    }

    private static bool IsShareableSpotOutcome(
        (
            ZLinkResolvedSpotLocation? Row,
            ZLinkLocationResolutionKind Kind,
            ZLinkAuthoritySnapshot? Authority
        ) result
    ) => result.Kind == ZLinkLocationResolutionKind.Ready && result.Row is not null;

    private async Task RunSharedSpotReadAsync(ZLinkSpotLocationKey key, JoinableSpotRead joinable)
    {
        try
        {
            var result = await ExecuteSpotReadAsync(key, joinable.Read, CancellationToken.None)
                .ConfigureAwait(false);
            try
            {
                await EndSpotReadAsync(joinable).ConfigureAwait(false);
            }
            catch (Exception cleanupError)
            {
                joinable.Completion.TrySetException(cleanupError);
                return;
            }
            joinable.Completion.TrySetResult(result);
        }
        catch (Exception error)
        {
            try
            {
                await EndSpotReadAsync(joinable).ConfigureAwait(false);
            }
            catch
            {
                // Preserve the primary read failure when the state lane is already closed.
            }
            joinable.Completion.TrySetException(error);
        }
    }

    private async ValueTask<(
        ZLinkResolvedSpotLocation? Row,
        ZLinkLocationResolutionKind Kind,
        ZLinkAuthoritySnapshot? Authority
    )> ExecuteSpotReadAsync(
        ZLinkSpotLocationKey key,
        RouteRead<ZLinkSpotLocationKey> read,
        CancellationToken cancellationToken
    )
    {
        var readSequence = Interlocked.Increment(ref _lastAuthorityReadSequence);
        var readEpoch = _runtime?.ExecutionRight.CurrentStoreEpoch ?? 0;
        try
        {
            _runtime?.EnsureOwnerAdmissionOpen();
            if (ZLinkFrameworkDebugLog.SpotDiscoveryEnabled)
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"resolve_spot_row spot={key.SpotId} source=store"
                );
            var authority = await ZLinkLocationStoreRead
                .ExecuteAsync(
                    _health,
                    "ZLinkSpotLocation-resolver-read",
                    cancellationToken,
                    storeToken =>
                        _store.ReadTypedAuthorityAsync(
                            ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(key.SpotId),
                            storeToken
                        )
                )
                .ConfigureAwait(false);
            await ClearAuthorityFailureIfNotOlderAsync(readSequence, readEpoch)
                .ConfigureAwait(false);
            // Location runtime §7.3: drop a different version before reading the lease so a
            // subsequent lease failure cannot fall back to an obsolete aged route.
            if (authority is ZLinkAuthorityReadResult.Found found)
            {
                if (
                    await ObserveReadVersionAsync(
                            _spotRouteReads,
                            _spotRoutes,
                            read,
                            found.Snapshot.StoreVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, invalidated, null);
            }
            else
            {
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _spotRouteReads,
                            _spotRoutes,
                            read,
                            storeVersion: null,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, invalidated, null);
                return (null, ZLinkLocationResolutionKind.Missing, null);
            }
            var snapshot = found.Snapshot;
            var raw = ProjectSpot(authority);
            var (row, lease) = await _liveRows
                .ResolveWithPresenceAsync(raw, static row => row.OwnerId, cancellationToken)
                .ConfigureAwait(false);
            if (row is null)
            {
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _spotRouteReads,
                            _spotRoutes,
                            read,
                            snapshot.StoreVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, invalidated, null);
                return (
                    null,
                    raw is not null ? ZLinkLocationResolutionKind.KnownUnavailable
                    : IsClosingSpot(authority) ? ZLinkLocationResolutionKind.Closing
                    : ZLinkLocationResolutionKind.Missing,
                    snapshot
                );
            }

            if (IsClosingSpot(authority))
            {
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _spotRouteReads,
                            _spotRoutes,
                            read,
                            snapshot.StoreVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, invalidated, null);
                var live = _leaseTracker.IsTokenLive(
                    lease!,
                    new ZLinkLocationOwnerToken(row.OwnerId, row.LeaseGeneration)
                );
                return !live
                    ? (null, ZLinkLocationResolutionKind.KnownUnavailable, snapshot)
                    : (row, ZLinkLocationResolutionKind.Closing, snapshot);
            }

            var readyAdmission = GetReadyRouteAdmission(authority, lease!);
            if (readyAdmission is not { } admitted)
            {
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _spotRouteReads,
                            _spotRoutes,
                            read,
                            snapshot.StoreVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, invalidated, null);
                return (null, ZLinkLocationResolutionKind.KnownUnavailable, snapshot);
            }
            if (
                await CacheReadyRouteAsync(
                        _spotRoutes,
                        _spotRouteReads,
                        key,
                        row,
                        admitted,
                        read,
                        readEpoch
                    )
                    .ConfigureAwait(false) is
                { } cacheInvalidated
            )
                return (null, cacheInvalidated, null);
            return (row, ZLinkLocationResolutionKind.Ready, null);
        }
        catch (Exception error)
            when (!cancellationToken.IsCancellationRequested && IsStoreCommunicationFailure(error))
        {
            await RecordAuthorityFailureAsync(readSequence, readEpoch).ConfigureAwait(false);
            throw;
        }
    }

    private async ValueTask<(
        ZLinkResolvedActorLocation? Row,
        bool LiveRowPresent,
        ZLinkLocationResolutionKind Kind
    )> ResolveActorRowCoreAsync(ZLinkActorLocationKey key, CancellationToken cancellationToken)
    {
        _runtime?.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, key.ActorId);
        var cached = await TryGetCachedAsync(_actorRoutes, key).ConfigureAwait(false);
        if (cached.Found)
            return (cached.Row, true, ZLinkLocationResolutionKind.Ready);

        var read = await BeginRouteReadAsync(_actorRouteReads, key).ConfigureAwait(false);
        var readSequence = Interlocked.Increment(ref _lastAuthorityReadSequence);
        var readEpoch = _runtime?.ExecutionRight.CurrentStoreEpoch ?? 0;
        ZLinkAuthorityReadResult authority;
        ZLinkResolvedActorLocation? row;
        bool present;
        ZLinkLocationResolutionKind kind;
        (ZLinkAuthoritySnapshot Snapshot, DateTimeOffset OwnerLeaseExpiresAt)? admission;
        try
        {
            _runtime?.EnsureOwnerAdmissionOpen();
            authority = await ZLinkLocationStoreRead
                .ExecuteAsync(
                    _health,
                    "ZLinkActorLocation-resolver-read",
                    cancellationToken,
                    storeToken =>
                        _store.ReadTypedAuthorityAsync(
                            ZLinkActorAuthorityPayloadCodec.AuthorityKey(key.ActorId),
                            storeToken
                        )
                )
                .ConfigureAwait(false);
            // Location runtime §7.3: drop a different version before reading the lease so a
            // subsequent lease failure cannot fall back to an obsolete aged route.
            if (authority is ZLinkAuthorityReadResult.Found found)
            {
                if (
                    await ObserveReadVersionAsync(
                            _actorRouteReads,
                            _actorRoutes,
                            read,
                            found.Snapshot.StoreVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, false, invalidated);
            }
            else
            {
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _actorRouteReads,
                            _actorRoutes,
                            read,
                            storeVersion: null,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, false, invalidated);
            }
            (row, present, kind, admission) = await ResolveActorAuthorityAsync(
                    key,
                    authority,
                    cancellationToken
                )
                .ConfigureAwait(false);
            await ClearAuthorityFailureIfNotOlderAsync(readSequence, readEpoch)
                .ConfigureAwait(false);
            if (row is not null && admission is { } admitted)
            {
                if (
                    await CacheReadyRouteAsync(
                            _actorRoutes,
                            _actorRouteReads,
                            key,
                            row,
                            admitted,
                            read,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, false, invalidated);
            }
            else
            {
                var storeVersion = (authority as ZLinkAuthorityReadResult.Found)
                    ?.Snapshot
                    .StoreVersion;
                if (
                    await InvalidateRouteIfCurrentReadAsync(
                            _actorRouteReads,
                            _actorRoutes,
                            read,
                            storeVersion,
                            readEpoch
                        )
                        .ConfigureAwait(false) is
                    { } invalidated
                )
                    return (null, false, invalidated);
            }
            return (row, present, kind);
        }
        catch (Exception error)
            when (!cancellationToken.IsCancellationRequested && IsStoreCommunicationFailure(error))
        {
            await RecordAuthorityFailureAsync(readSequence, readEpoch).ConfigureAwait(false);
            var fallback = cached.AgedFallback is null
                ? null
                : await TryUseAgedFallbackAsync(_actorRoutes, key, cached.AgedFallback)
                    .ConfigureAwait(false);
            if (fallback is not null)
                return (fallback, true, ZLinkLocationResolutionKind.Ready);
            throw;
        }
        finally
        {
            await EndRouteReadAsync(_actorRouteReads, read).ConfigureAwait(false);
        }
    }

    /// <summary>Reads current Actor authority for observation.</summary>
    internal async ValueTask<ZLinkResolvedActorLocation?> ReadActorRowAsync(
        ZLinkActorLocationKey key,
        CancellationToken cancellationToken = default
    ) => (await ReadActorForConfirmationAsync(key, cancellationToken).ConfigureAwait(false)).Row;

    internal async ValueTask<ZLinkResolvedActorLocation> ReadActorSessionBindingRowAsync(
        ActorRef actor,
        CancellationToken cancellationToken
    )
    {
        var key = new ZLinkActorLocationKey(actor.ActorId);
        var (row, authority) = await ReadActorForConfirmationAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (authority is ZLinkAuthorityReadResult.Missing)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actor.ActorId}' authority was not found."
            );
        if (row is not null && row.ActorRef.ObjectGeneration != actor.ObjectGeneration)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actor.ActorId}' binding ObjectGeneration {actor.ObjectGeneration} differs from the current {row.ActorRef.ObjectGeneration}."
            );
        if (row is null || row.ActorRef != actor)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actor.ActorId}' binding route is unavailable."
            );
        return row;
    }

    private async ValueTask<(
        ZLinkResolvedActorLocation? Row,
        ZLinkAuthorityReadResult Authority
    )> ReadActorForConfirmationAsync(ZLinkActorLocationKey key, CancellationToken cancellationToken)
    {
        // Compare the opaque StoreVersion against the entry that preceded the read.
        // A concurrent direct lookup can install a newer route while this read runs.
        var cached = await _lane
            .RunAsync(() => _actorRoutes.GetValueOrDefault(key))
            .ConfigureAwait(false);
        var authority = await ReadActorAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        var (row, _, _, _) = await ResolveActorAuthorityAsync(key, authority, cancellationToken)
            .ConfigureAwait(false);
        if (
            cached is not null
            && (
                row is null
                || authority is not ZLinkAuthorityReadResult.Found found
                || cached.StoreVersion != found.Snapshot.StoreVersion
            )
        )
            await _lane
                .RunAsync(() =>
                {
                    if (ReferenceEquals(_actorRoutes.GetValueOrDefault(key), cached))
                        _actorRoutes.Remove(key);
                })
                .ConfigureAwait(false);

        return (row, authority);
    }

    private async ValueTask<ZLinkAuthorityReadResult> ReadActorAuthorityAsync(
        ZLinkActorLocationKey key,
        CancellationToken cancellationToken
    )
    {
        _runtime?.EnsureOwnerAdmissionOpen();
        return await ZLinkLocationStoreRead
            .ExecuteAsync(
                _health,
                "ZLinkActorLocation-resolver-read",
                cancellationToken,
                storeToken =>
                    _store.ReadTypedAuthorityAsync(
                        ZLinkActorAuthorityPayloadCodec.AuthorityKey(key.ActorId),
                        storeToken
                    )
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<(
        ZLinkResolvedActorLocation? Row,
        bool LiveRowPresent,
        ZLinkLocationResolutionKind Kind,
        (ZLinkAuthoritySnapshot Snapshot, DateTimeOffset OwnerLeaseExpiresAt)? Admission
    )> ResolveActorAuthorityAsync(
        ZLinkActorLocationKey key,
        ZLinkAuthorityReadResult authority,
        CancellationToken cancellationToken
    )
    {
        var raw = ProjectActor(authority, key.ActorId);
        var (row, lease) = await _liveRows
            .ResolveWithPresenceAsync(raw, static row => row.OwnerId, cancellationToken)
            .ConfigureAwait(false);
        var liveRowPresent = lease is not null;
        // Reference generation 0 marks a claimed-but-unpublished actor:
        // the claim precedes activation, so such a row is never a
        // resolvable reference (40-location-runtime §6).
        if (row is not null)
            row = row.ActorRef.ObjectGeneration > 0 ? row : null;
        if (row is null)
        {
            return (
                null,
                liveRowPresent,
                raw is null
                    ? ZLinkLocationResolutionKind.Missing
                    : ZLinkLocationResolutionKind.KnownUnavailable,
                null
            );
        }

        var admission = GetReadyRouteAdmission(authority, lease!);
        return admission is null
            ? (null, liveRowPresent, ZLinkLocationResolutionKind.KnownUnavailable, null)
            : (row, liveRowPresent, ZLinkLocationResolutionKind.Ready, admission);
    }

    internal ValueTask ObserveAuthorityAsync(ZLinkAuthorityKey key, string? storeVersion = null)
    {
        if (ZLinkAuthorityKeyCodec.TryDecodeActor(key, out var actorId))
        {
            var actorKey = new ZLinkActorLocationKey(actorId);
            return _lane.RunAsync(() =>
                ObserveRouteAuthorityLocked(
                    _actorRouteReads,
                    _actorRoutes,
                    actorKey,
                    sourceRead: null,
                    storeVersion
                )
            );
        }
        if (!ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out var spotId))
            return ValueTask.CompletedTask;
        var spotKey = new ZLinkSpotLocationKey(spotId);
        return _lane.RunAsync(() =>
        {
            var sameCachedVersion =
                _spotRoutes.TryGetValue(spotKey, out var cached)
                && string.Equals(cached.StoreVersion, storeVersion, StringComparison.Ordinal);
            var sameInFlightVersion =
                _joinableSpotReads.TryGetValue(spotKey, out var joinable)
                && joinable.Read.HasReadVersion
                && string.Equals(joinable.Read.ReadVersion, storeVersion, StringComparison.Ordinal);
            ObserveRouteAuthorityLocked(
                _spotRouteReads,
                _spotRoutes,
                spotKey,
                sourceRead: null,
                storeVersion
            );
            if (!sameCachedVersion && !sameInFlightVersion)
                _joinableSpotReads.Remove(spotKey);
        });
    }

    internal ValueTask InvalidateAuthorityAsync(ZLinkAuthorityKey key)
    {
        if (ZLinkAuthorityKeyCodec.TryDecodeActor(key, out var actorId))
            return InvalidateActorRouteAsync(new ZLinkActorLocationKey(actorId));
        if (!ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out var spotId))
            return ValueTask.CompletedTask;
        return InvalidateSpotRouteAsync(new ZLinkSpotLocationKey(spotId));
    }

    internal ValueTask InvalidateSpotRouteAsync(ZLinkSpotLocationKey key) =>
        _lane.RunAsync(() =>
        {
            InvalidateReadsLocked(_spotRouteReads, key);
            _joinableSpotReads.Remove(key);
            _spotRoutes.Remove(key);
        });

    internal ValueTask InvalidateActorRouteAsync(ZLinkActorLocationKey key) =>
        _lane.RunAsync(() =>
        {
            InvalidateReadsLocked(_actorRouteReads, key);
            _actorRoutes.Remove(key);
        });

    private async ValueTask<RouteRead<TKey>> BeginRouteReadAsync<TKey>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        TKey key
    )
        where TKey : notnull
    {
        var read = new RouteRead<TKey>(key, _time.GetTimestamp());
        await _lane
            .RunAsync(() =>
            {
                if (!reads.TryGetValue(key, out var activeReads))
                {
                    activeReads = [];
                    reads[key] = activeReads;
                }
                activeReads.Add(read);
            })
            .ConfigureAwait(false);
        return read;
    }

    private ValueTask<(
        JoinableSpotRead? Read,
        bool IsInitiator,
        ZLinkResolvedSpotLocation? CachedRow
    )> BeginOrJoinSpotReadAsync(ZLinkSpotLocationKey key, bool allowCacheHit) =>
        _lane.RunAsync(() =>
        {
            if (allowCacheHit)
            {
                var cached = TryGetCachedLocked(_spotRoutes, key);
                if (cached.Found)
                    return ((JoinableSpotRead?)null, false, cached.Row);
            }
            if (
                _joinableSpotReads.TryGetValue(key, out var existing)
                && _time.GetElapsedTime(existing.Read.StartedAt) < _options.RouteCacheMaxAge
            )
                return ((JoinableSpotRead?)existing, false, (ZLinkResolvedSpotLocation?)null);

            var read = new RouteRead<ZLinkSpotLocationKey>(key, _time.GetTimestamp());
            if (!_spotRouteReads.TryGetValue(key, out var activeReads))
            {
                activeReads = [];
                _spotRouteReads[key] = activeReads;
            }
            activeReads.Add(read);

            var joinable = new JoinableSpotRead(read);
            _ = joinable.Completion.Task.ContinueWith(
                static completed => _ = completed.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted
                    | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            _joinableSpotReads[key] = joinable;
            return ((JoinableSpotRead?)joinable, true, (ZLinkResolvedSpotLocation?)null);
        });

    private ValueTask EndSpotReadAsync(JoinableSpotRead joinable) =>
        _lane.RunAsync(() =>
        {
            var key = joinable.Read.Key;
            if (
                _joinableSpotReads.TryGetValue(key, out var current)
                && ReferenceEquals(current, joinable)
            )
                _joinableSpotReads.Remove(key);
            if (_spotRouteReads.TryGetValue(key, out var activeReads))
            {
                activeReads.Remove(joinable.Read);
                if (activeReads.Count == 0)
                    _spotRouteReads.Remove(key);
            }
        });

    private ValueTask EndRouteReadAsync<TKey>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        RouteRead<TKey> read
    )
        where TKey : notnull =>
        _lane.RunAsync(() =>
        {
            if (reads.TryGetValue(read.Key, out var activeReads))
            {
                activeReads.Remove(read);
                if (activeReads.Count == 0)
                    reads.Remove(read.Key);
            }
        });

    private static void InvalidateReadsLocked<TKey>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        TKey key
    )
        where TKey : notnull => reads.Remove(key);

    private static void ObserveRouteAuthorityLocked<TKey, TRow>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        Dictionary<TKey, CachedRoute<TRow>> routes,
        TKey key,
        RouteRead<TKey>? sourceRead,
        string? storeVersion
    )
        where TKey : notnull
        where TRow : class
    {
        if (reads.TryGetValue(key, out var activeReads))
        {
            if (sourceRead is not null && activeReads.Contains(sourceRead))
                sourceRead.RecordReadVersion(storeVersion);
            foreach (var read in activeReads)
            {
                if (!ReferenceEquals(read, sourceRead))
                    read.ObserveVersion(storeVersion);
            }
        }
        // StoreVersion is opaque: a different observation (including Missing) evicts the cache.
        if (
            routes.TryGetValue(key, out var cached)
            && !string.Equals(cached.StoreVersion, storeVersion, StringComparison.Ordinal)
        )
            routes.Remove(key);
    }

    private ValueTask<ZLinkLocationResolutionKind?> ObserveReadVersionAsync<TKey, TRow>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        Dictionary<TKey, CachedRoute<TRow>> routes,
        RouteRead<TKey> read,
        string storeVersion,
        long readEpoch
    )
        where TKey : notnull
        where TRow : class =>
        _lane.RunAsync(() =>
        {
            if (GetInvalidationKindLocked(reads, read, readEpoch) is { } invalidated)
                return (ZLinkLocationResolutionKind?)invalidated;
            ObserveRouteAuthorityLocked(reads, routes, read.Key, read, storeVersion);
            return null;
        });

    private ValueTask<ZLinkLocationResolutionKind?> InvalidateRouteIfCurrentReadAsync<TKey, TRow>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        Dictionary<TKey, CachedRoute<TRow>> routes,
        RouteRead<TKey> read,
        string? storeVersion,
        long readEpoch
    )
        where TKey : notnull
        where TRow : class =>
        _lane.RunAsync(() =>
        {
            if (GetInvalidationKindLocked(reads, read, readEpoch) is { } invalidated)
                return (ZLinkLocationResolutionKind?)invalidated;
            ObserveRouteAuthorityLocked(reads, routes, read.Key, read, storeVersion);
            routes.Remove(read.Key);
            return null;
        });

    private ZLinkLocationResolutionKind? GetInvalidationKindLocked<TKey>(
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        RouteRead<TKey> read,
        long readEpoch
    )
        where TKey : notnull
    {
        if (
            (_runtime is not null && _runtime.ExecutionRight.CurrentStoreEpoch != readEpoch)
            || !reads.TryGetValue(read.Key, out var activeReads)
            || !activeReads.Contains(read)
        )
            return ZLinkLocationResolutionKind.KnownUnavailable;
        return null;
    }

    internal void InvalidateActorRoute(
        ZLinkActorLocationKey key,
        ActorRef actorRef,
        ulong ownerNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        ValueTask invalidation;
        try
        {
            invalidation = _lane.RunAsync(() =>
            {
                if (!_actorRoutes.TryGetValue(key, out var cached))
                    return ValueTask.CompletedTask;
                var row = cached.Row;
                if (
                    row.ActorRef != actorRef
                    || row.OwnerNodeGeneration != ownerNodeGeneration
                    || row.AuthorityOwnerGeneration != authorityOwnerGeneration
                    || row.LeaseGeneration <= 0
                    || (ulong)row.LeaseGeneration != ownerLeaseGeneration
                )
                    return ValueTask.CompletedTask;
                _actorRoutes.Remove(key);
                return ValueTask.CompletedTask;
            });
        }
        catch (Exception failure)
            when (failure is ObjectDisposedException or InvalidOperationException)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-route-invalidation", failure);
            return;
        }
        _ = ObserveActorRouteInvalidationAsync(invalidation);
    }

    private static async Task ObserveActorRouteInvalidationAsync(ValueTask invalidation)
    {
        try
        {
            await invalidation.ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            ZLinkFrameworkDebugLog.TaskFailure("actor-route-invalidation", failure);
        }
    }

    internal bool InvalidateMessageFollowRoute(ZLinkServiceWireCodec.MessageFollowRecord record)
    {
        var source = record.Source;
        var key = source.IsActor ? new ZLinkActorLocationKey(source.ObjectId) : default;
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (source.IsActor)
                {
                    if (!_actorRoutes.TryGetValue(key, out var cached))
                        return false;
                    var row = cached.Row;
                    if (
                        row.ActorId != source.ObjectId
                        || row.ActorRef.ObjectGeneration != source.ObjectGeneration
                        || row.OwnerNodeRid != source.TargetNodeRid
                        || row.ActorRef.NodeRid != source.TargetNodeRid
                        || row.OwnerNodeGeneration != source.TargetNodeGeneration
                        || row.AuthorityOwnerGeneration != source.AuthorityOwnerGeneration
                        || row.LeaseGeneration <= 0
                        || (ulong)row.LeaseGeneration != source.OwnerLeaseGeneration
                    )
                        return false;
                    return _actorRoutes.Remove(key);
                }

                var spotKey = new ZLinkSpotLocationKey(source.ObjectId);
                if (!_spotRoutes.TryGetValue(spotKey, out var spotCached))
                    return false;
                var spot = spotCached.Row;
                if (
                    spot.SpotId != source.ObjectId
                    || spot.SpotGeneration != source.ObjectGeneration
                    || spot.OwnerNodeRid != source.TargetNodeRid
                    || spot.OwnerNodeGeneration != source.TargetNodeGeneration
                    || spot.AuthorityOwnerGeneration != source.AuthorityOwnerGeneration
                    || spot.LeaseGeneration <= 0
                    || (ulong)spot.LeaseGeneration != source.OwnerLeaseGeneration
                )
                    return false;
                if (!_spotRoutes.Remove(spotKey))
                    return false;
                _joinableSpotReads.Remove(spotKey);
                return true;
            })
        );
    }

    internal bool HasCachedActorRoute(ZLinkActorLocationKey key)
    {
        return AwaitStateLane(_lane.RunAsync(() => _actorRoutes.ContainsKey(key)));
    }

    private ValueTask<(bool Found, TRow? Row, CachedRoute<TRow>? AgedFallback)> TryGetCachedAsync<
        TKey,
        TRow
    >(Dictionary<TKey, CachedRoute<TRow>> routes, TKey key)
        where TKey : notnull
        where TRow : class => _lane.RunAsync(() => TryGetCachedLocked(routes, key));

    private (bool Found, TRow? Row, CachedRoute<TRow>? AgedFallback) TryGetCachedLocked<TKey, TRow>(
        Dictionary<TKey, CachedRoute<TRow>> routes,
        TKey key
    )
        where TKey : notnull
        where TRow : class
    {
        if (!routes.TryGetValue(key, out var route))
            return (false, (TRow?)null, (CachedRoute<TRow>?)null);

        // Location runtime §7.3: drop on confirmed Store expiry or recovery generation change.
        // An aged entry stays usable while the Store is unreachable and refreshes once it returns.
        if (
            _leaseTracker.HasStoreTimeReached(route.OwnerLeaseExpiresAt)
            || (_health is not null && route.StoreRecoveryGeneration != _health.RecoveryGeneration)
        )
        {
            routes.Remove(key);
            return (false, (TRow?)null, (CachedRoute<TRow>?)null);
        }

        var cacheAge = _time.GetElapsedTime(route.StoredAt);
        if (cacheAge >= route.MaxAge)
        {
            if (
                _lastAuthorityFailure is { } failure
                && _time.GetElapsedTime(failure.Timestamp) < _options.OwnerLeaseRenewInterval
            )
                return (true, route.Row, (CachedRoute<TRow>?)null);
            if (_lastAuthorityFailure is null && _runtime is not null && !_runtime.IsStoreReachable)
                return (true, route.Row, (CachedRoute<TRow>?)null);
            // Location runtime §7.3: keep the aged entry until the Store read confirms a
            // replacement or fails with a non-communication error.
            return (false, route.Row, route);
        }

        return (true, route.Row, (CachedRoute<TRow>?)null);
    }

    private ValueTask<TRow?> TryUseAgedFallbackAsync<TKey, TRow>(
        Dictionary<TKey, CachedRoute<TRow>> routes,
        TKey key,
        CachedRoute<TRow> candidate
    )
        where TKey : notnull
        where TRow : class =>
        _lane.RunAsync(() =>
        {
            if (
                !routes.TryGetValue(key, out var current)
                || !ReferenceEquals(current, candidate)
                || _leaseTracker.HasStoreTimeReached(current.OwnerLeaseExpiresAt)
            )
            {
                if (
                    current is not null
                    && _leaseTracker.HasStoreTimeReached(current.OwnerLeaseExpiresAt)
                )
                    routes.Remove(key);
                return (TRow?)null;
            }
            return current.Row;
        });

    private ValueTask RecordAuthorityFailureAsync(long readSequence, long readEpoch) =>
        _lane.RunAsync(() =>
        {
            if (_runtime is not null && _runtime.ExecutionRight.CurrentStoreEpoch != readEpoch)
                return;
            if (_lastAuthorityFailure is not { } current || readSequence >= current.Sequence)
                _lastAuthorityFailure = (readSequence, _time.GetTimestamp());
        });

    private ValueTask ClearAuthorityFailureIfNotOlderAsync(long readSequence, long readEpoch) =>
        _lane.RunAsync(() =>
        {
            if (_runtime is not null && _runtime.ExecutionRight.CurrentStoreEpoch != readEpoch)
                return;
            if (_lastAuthorityFailure is { } current && readSequence >= current.Sequence)
                _lastAuthorityFailure = null;
        });

    private static bool IsCallerCanceled(Exception error) => error is OperationCanceledException;

    internal static bool IsStoreCommunicationFailure(Exception error)
    {
        for (Exception? current = error; current is not null; current = current.InnerException)
        {
            if (
                current
                is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                    or TimeoutException
                    or IOException
            )
                return true;
        }
        return false;
    }

    private (
        ZLinkAuthoritySnapshot Snapshot,
        DateTimeOffset OwnerLeaseExpiresAt
    )? GetReadyRouteAdmission(
        ZLinkAuthorityReadResult authority,
        ZLinkOwnerLeaseTracker.Snapshot lease
    )
    {
        if (authority is not ZLinkAuthorityReadResult.Found found)
            return null;

        return _leaseTracker.IsTokenLive(
            lease,
            new ZLinkLocationOwnerToken(found.Snapshot.OwnerId, found.Snapshot.OwnerLeaseGeneration)
        )
            ? (found.Snapshot, lease.LeaseExpiresAt)
            : null;
    }

    private async ValueTask<ZLinkLocationResolutionKind?> CacheReadyRouteAsync<TKey, TRow>(
        Dictionary<TKey, CachedRoute<TRow>> routes,
        Dictionary<TKey, HashSet<RouteRead<TKey>>> reads,
        TKey key,
        TRow row,
        (ZLinkAuthoritySnapshot Snapshot, DateTimeOffset OwnerLeaseExpiresAt) admission,
        RouteRead<TKey> read,
        long readEpoch
    )
        where TKey : notnull
        where TRow : class
    {
        var maxAge = _options.RouteCacheMaxAge;
        var (snapshot, ownerLeaseExpiresAt) = admission;
        if (maxAge <= TimeSpan.Zero)
            return await _lane
                .RunAsync(() => GetInvalidationKindLocked(reads, read, readEpoch))
                .ConfigureAwait(false);

        var route = new CachedRoute<TRow>(
            row,
            snapshot.StoreVersion,
            snapshot.ObjectGeneration,
            snapshot.AuthorityOwnerGeneration,
            snapshot.OwnerLeaseGeneration,
            read.StartedAt,
            maxAge,
            ownerLeaseExpiresAt,
            _health?.RecoveryGeneration ?? 0
        );
        return await _lane
            .RunAsync(() =>
            {
                if (GetInvalidationKindLocked(reads, read, readEpoch) is { } invalidated)
                    return (ZLinkLocationResolutionKind?)invalidated;
                if (read.CanCache(route.StoreVersion))
                    routes[key] = route;
                return null;
            })
            .ConfigureAwait(false);
    }

    // Closing 상태의 User 또는 Instance Spot은 기존 owner route를 유지한다.
    // owner가 원 message intent에 따라 Close 결과를 결정한다(08-routing resolver 계약).
    private static bool IsClosingSpot(ZLinkAuthorityReadResult authority) =>
        authority is ZLinkAuthorityReadResult.Found found
        && (
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out var user)
                && user.State == ZLinkUserSpotAuthorityState.Closing
            || ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var instance
            )
                && instance.State == ZLinkInstanceSpotAuthorityState.Closing
        );

    internal static (SpotRef Address, bool ReadyToFind)? ProjectCurrentUserSpot(
        string spotId,
        ZLinkAuthoritySnapshot snapshot
    )
    {
        if (
            snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.UserSpot
            || snapshot.OwnerLeaseGeneration <= 0
        )
            return null;

        var descriptor = snapshot.Allocation.Descriptor;
        var dispatchOpen = snapshot.Relocation is null;
        // After NewOwner, the relocation fence supplies the address while the
        // application payload can still name the previous owner.
        if (
            snapshot.Relocation
                is { Phase: >= Pb.RelocationPhase.Committed and <= Pb.RelocationPhase.Completed }
            || !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var user)
        )
        {
            if (
                !TryReadCommittedCanonicalTarget(snapshot, out var canonical, out _)
                || canonical.TargetAttemptGeneration == 0
                || canonical.TargetOwnerLeaseGeneration != (ulong)snapshot.OwnerLeaseGeneration
                || canonical.State.TargetNodeGeneration
                    != snapshot.Allocation.DescriptorLifecycleGeneration
                || !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                    canonical.SteadyAuthorityPayload.Span,
                    out user
                )
            )
                return null;
            dispatchOpen = canonical.RuntimePhase >= Pb.RelocationPhase.Activated;
        }
        else if (
            user.OwnerId != snapshot.OwnerId
            || user.OwnerLeaseGeneration != (ulong)snapshot.OwnerLeaseGeneration
            || user.NodeRid != descriptor.Rid
            || user.NodeGeneration != snapshot.Allocation.DescriptorLifecycleGeneration
        )
            return null;

        if (
            user.SpotId != spotId
            || user.MeshName != descriptor.MeshName
            || user.State
                is not (ZLinkUserSpotAuthorityState.Ready or ZLinkUserSpotAuthorityState.Closing)
        )
            return null;

        return (
            new SpotRef(spotId, snapshot.ObjectGeneration, descriptor.MeshName, descriptor.Rid),
            dispatchOpen && user.State == ZLinkUserSpotAuthorityState.Ready
        );
    }

    internal static ZLinkResolvedSpotLocation? ProjectSpot(ZLinkAuthorityReadResult authority)
    {
        if (authority is not ZLinkAuthorityReadResult.Found found)
        {
            //  "No row in the store" and "row present but rejected" are
            //  different failures that both surfaced as the same bare null.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"project_spot_no_authority result={authority.GetType().Name}"
            );
            return null;
        }
        var snapshot = found.Snapshot;
        var userDecoded = ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
            snapshot.Payload.Span,
            out var user
        );
        if (userDecoded)
            //  A user-spot row that decodes but fails a guard used to vanish as
            //  a bare null, which reads the same as "no row at all" at the
            //  caller. Name the values the guards compare.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"project_user_spot spot={user.SpotId} state={user.State} payload_owner={user.OwnerId} snapshot_owner={snapshot.OwnerId} payload_lease={user.OwnerLeaseGeneration} snapshot_lease={snapshot.OwnerLeaseGeneration}"
            );
        if (
            userDecoded
            && user.State
                is ZLinkUserSpotAuthorityState.Ready
                    or ZLinkUserSpotAuthorityState.Closing
            && user.OwnerId == snapshot.OwnerId
            && snapshot.OwnerLeaseGeneration > 0
            && (
                snapshot.Relocation is null
                || user.OwnerLeaseGeneration == (ulong)snapshot.OwnerLeaseGeneration
                    && user.NodeRid == snapshot.Allocation.Descriptor.Rid
                    && user.NodeGeneration == snapshot.Allocation.DescriptorLifecycleGeneration
            )
        )
            return new ZLinkResolvedSpotLocation(
                user.MeshName,
                user.SpotId,
                snapshot.ObjectGeneration,
                user.NodeRid,
                user.NodeGeneration,
                ZLinkSpotKind.User,
                user.StableType,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.StoreNow,
                snapshot.AuthorityOwnerGeneration,
                snapshot.StoreVersion
            );
        if (
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var instance
            )
            && instance.State
                is ZLinkInstanceSpotAuthorityState.Ready
                    or ZLinkInstanceSpotAuthorityState.Closing
            && instance.OwnerId == snapshot.OwnerId
            && snapshot.OwnerLeaseGeneration > 0
            && (
                snapshot.Relocation is null
                || instance.OwnerLeaseGeneration == (ulong)snapshot.OwnerLeaseGeneration
                    && instance.NodeRid == snapshot.Allocation.Descriptor.Rid
                    && instance.NodeGeneration == snapshot.Allocation.DescriptorLifecycleGeneration
            )
        )
            return new ZLinkResolvedSpotLocation(
                instance.MeshName,
                instance.SpotId,
                snapshot.ObjectGeneration,
                instance.NodeRid,
                instance.NodeGeneration,
                ZLinkSpotKind.Instance,
                instance.StableType,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.StoreNow,
                snapshot.AuthorityOwnerGeneration,
                snapshot.StoreVersion
            );
        if (!TryReadCommittedCanonicalTarget(snapshot, out var canonical, out var targetNodeRid))
            return null;
        if (
            ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                canonical.SteadyAuthorityPayload.Span,
                out user
            )
            && user.State == ZLinkUserSpotAuthorityState.Ready
            && user.MeshName == snapshot.Allocation.Descriptor.MeshName
        )
            return new ZLinkResolvedSpotLocation(
                user.MeshName,
                user.SpotId,
                snapshot.ObjectGeneration,
                targetNodeRid,
                canonical.State.TargetNodeGeneration,
                ZLinkSpotKind.User,
                user.StableType,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.StoreNow,
                snapshot.AuthorityOwnerGeneration,
                snapshot.StoreVersion
            );
        if (
            ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                canonical.SteadyAuthorityPayload.Span,
                out instance
            )
            && instance.State == ZLinkInstanceSpotAuthorityState.Ready
            && instance.MeshName == snapshot.Allocation.Descriptor.MeshName
        )
            return new ZLinkResolvedSpotLocation(
                instance.MeshName,
                instance.SpotId,
                snapshot.ObjectGeneration,
                targetNodeRid,
                canonical.State.TargetNodeGeneration,
                ZLinkSpotKind.Instance,
                instance.StableType,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.StoreNow,
                snapshot.AuthorityOwnerGeneration,
                snapshot.StoreVersion
            );
        return null;
    }

    private static ZLinkResolvedActorLocation? ProjectActor(
        ZLinkAuthorityReadResult authority,
        string actorId
    )
    {
        if (authority is not ZLinkAuthorityReadResult.Found found)
            return null;
        var snapshot = found.Snapshot;
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var actor)
            || actor.State != ZLinkActorAuthorityState.Ready
            || actor.OwnerId != snapshot.OwnerId
            || snapshot.OwnerLeaseGeneration <= 0
            || actor.OwnerLeaseGeneration != (ulong)snapshot.OwnerLeaseGeneration
            || snapshot.Relocation is not null
                && (
                    actor.NodeRid != snapshot.Allocation.Descriptor.Rid
                    || actor.NodeGeneration != snapshot.Allocation.DescriptorLifecycleGeneration
                )
        )
        {
            if (
                !TryReadCommittedCanonicalTarget(snapshot, out var canonical, out var targetNodeRid)
                || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    canonical.SteadyAuthorityPayload.Span,
                    out actor
                )
                || actor.State != ZLinkActorAuthorityState.Ready
                || actor.MeshName != snapshot.Allocation.Descriptor.MeshName
            )
                return ProjectCanonicalActor(snapshot, actorId);
            return new ZLinkResolvedActorLocation(
                actor.MeshName,
                actor.ActorId,
                actor.StableType,
                new ActorRef(
                    actor.ActorId,
                    snapshot.ObjectGeneration,
                    actor.MeshName,
                    targetNodeRid
                ),
                targetNodeRid,
                canonical.State.TargetNodeGeneration,
                actor.CurrentSpotId,
                actor.CurrentSpotGeneration,
                actor.CurrentSpotKind,
                snapshot.AuthorityOwnerGeneration,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.StoreNow,
                snapshot.AuthorityOwnerGeneration
            );
        }
        return new ZLinkResolvedActorLocation(
            actor.MeshName,
            actor.ActorId,
            actor.StableType,
            new ActorRef(actor.ActorId, snapshot.ObjectGeneration, actor.MeshName, actor.NodeRid),
            actor.NodeRid,
            actor.NodeGeneration,
            actor.CurrentSpotId,
            actor.CurrentSpotGeneration,
            actor.CurrentSpotKind,
            snapshot.AuthorityOwnerGeneration,
            snapshot.OwnerId,
            snapshot.OwnerLeaseGeneration,
            snapshot.StoreNow,
            snapshot.AuthorityOwnerGeneration
        );
    }

    // The outer authority row is the cross-language contract: payload is
    // application-defined opaque bytes (21-location-runtime §2.4).  Keep the
    // native codec for its membership projection, but never require a foreign
    // writer's payload dialect merely to resolve the owner route.
    private static ZLinkResolvedActorLocation? ProjectCanonicalActor(
        ZLinkAuthoritySnapshot snapshot,
        string actorId
    )
    {
        if (
            snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || snapshot.ObjectGeneration == 0
            || snapshot.OwnerLeaseGeneration <= 0
            || string.IsNullOrWhiteSpace(actorId)
            || string.IsNullOrWhiteSpace(snapshot.Allocation.StableType)
            || string.IsNullOrWhiteSpace(snapshot.Allocation.Descriptor.MeshName)
        )
            return null;
        var nodeRid = snapshot.Allocation.Descriptor.Rid;
        if (nodeRid.IsEmpty)
            return null;
        return new ZLinkResolvedActorLocation(
            snapshot.Allocation.Descriptor.MeshName,
            actorId,
            snapshot.Allocation.StableType,
            new ActorRef(
                actorId,
                snapshot.ObjectGeneration,
                snapshot.Allocation.Descriptor.MeshName,
                nodeRid
            ),
            nodeRid,
            snapshot.Allocation.DescriptorLifecycleGeneration,
            string.Empty,
            0,
            ZLinkSpotKind.Entry,
            snapshot.AuthorityOwnerGeneration,
            snapshot.OwnerId,
            snapshot.OwnerLeaseGeneration,
            snapshot.StoreNow,
            snapshot.AuthorityOwnerGeneration
        );
    }

    private static bool TryReadCommittedCanonicalTarget(
        ZLinkAuthoritySnapshot snapshot,
        out ZLinkCanonicalRelocationAuthorityProjection canonical,
        out RoutingId targetNodeRid
    )
    {
        canonical = null!;
        targetNodeRid = default;
        if (
            snapshot.OwnerLeaseGeneration <= 0
            || !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out canonical)
            || canonical.Phase is < 4 or > 8
            || canonical.TargetOwnerId != snapshot.OwnerId
        )
            return false;
        try
        {
            targetNodeRid = RoutingId.FromHex(canonical.State.TargetNodeRid);
        }
        catch (ArgumentException)
        {
            return false;
        }
        return targetNodeRid == snapshot.Allocation.Descriptor.Rid;
    }

    private sealed record CachedRoute<TRow>(
        TRow Row,
        string StoreVersion,
        ulong ObjectGeneration,
        ulong AuthorityOwnerGeneration,
        long OwnerLeaseGeneration,
        long StoredAt,
        TimeSpan MaxAge,
        DateTimeOffset OwnerLeaseExpiresAt,
        long StoreRecoveryGeneration
    )
        where TRow : class;
}
