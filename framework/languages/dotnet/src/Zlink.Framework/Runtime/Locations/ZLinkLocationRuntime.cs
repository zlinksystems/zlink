using Zlink.Framework.Internal.Locations;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

internal readonly record struct ZLinkOwnerLeaseRenewal(
    DateTimeOffset LeaseExpiresAt,
    DateTimeOffset StoreNow
);

internal sealed class ZLinkOwnerLeaseClaimRejectedException(ZLinkOwnerLeaseClaimResult result)
    : InvalidOperationException($"Owner lease claim failed with '{result.GetType().Name}'.");

internal sealed class ZLinkOwnerLeaseCancellationCleanupException(
    OperationCanceledException cancellation,
    Exception cleanupFailure
)
    : OperationCanceledException(
        cancellation.Message,
        cleanupFailure,
        cancellation.CancellationToken
    );

/// <summary>
/// Owns this runtime instance's location identity, owner lease loop, and execution right
/// wiring (Location runtime §5 and §5.1). All execution-right decisions come from
/// <see cref="ZLinkExecutionRight"/>.
/// </summary>
internal sealed partial class ZLinkLocationRuntime : IAsyncDisposable, IDisposable
{
    private readonly ZLinkLocationOptions _options;
    private readonly IZLinkLocationRepository _store;
    private readonly TimeProvider _time;
    internal TimeProvider TimeProvider => _time;
    internal TimeSpan OwnerLeaseRenewTimeout => _options.OwnerLeaseRenewTimeout;
    internal TimeSpan PollingInterval => _options.PollingInterval;
    private readonly IReadOnlyList<KeyValuePair<string, string>> _metricScopes;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly ZLinkStateLane _lane = new();
    private readonly object _notificationGate = new();
    private readonly ZLinkExecutionRight _executionRight;
    private CancellationTokenSource _directStartupStop = new();
    private ZLinkLocationRuntimeHealth _health = new(false, null, null, null);
    private CancellationTokenSource? _heartbeatCts;
    private CancellationTokenSource? _heartbeatWakeCts;
    private Task? _heartbeatLoop;
    private CancellationTokenSource? _objectHostScanCts;
    private Task? _objectHostScanTask;
    private int _objectHostScanInFlight;
    private long _nodeRidSet;
    private RoutingId _nodeRid;
    private string _ownerId = Guid.NewGuid().ToString("n");
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _ownOwnerIds =
        new(StringComparer.Ordinal);
    private readonly object _objectHostListingGate = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<
        string,
        bool
    > _listedObjectHosts = new(StringComparer.Ordinal);
    private ZLinkLocationOwnerToken? _ownerToken;
    private long _ownerStoreEpoch;
    private Task _lateClaimContinuation = Task.CompletedTask;
    private ITimer? _ownerDeadlineTimer;
    private long _lastObservedTerm;
    private long _lastResumedOpenEpoch;
    private bool _lastNotifiedOpen;
    private volatile bool _otherObjectHostsInSameMesh = true;
    private bool _started;
    private bool _timerStopped;
    private bool _ownerCleanedForDrain;
    private volatile bool _suppressLeaseClaim;
    private int _disposeState;
    private Task? _disposeTask;

    internal ZLinkLocationRuntime(
        ZLinkLocationOptions options,
        IZLinkLocationRepository store,
        TimeProvider? timeProvider = null,
        IReadOnlyList<KeyValuePair<string, string>>? metricScopes = null,
        bool hostsObjects = true
    )
    {
        _options = options;
        _store = store;
        _time = timeProvider ?? TimeProvider.System;
        _metricScopes = metricScopes ?? [];
        _executionRight = new ZLinkExecutionRight(
            _time,
            options.OwnerLeaseRenewInterval,
            options.OwnerLeaseRenewTimeout,
            ZLinkLocationTimeRules.IsolationTimeout(options),
            hostsObjects,
            OnExecutionRightChanged
        );
        _lastObservedTerm = _executionRight.Current.Term;
        _ownerStoreEpoch = _executionRight.CurrentStoreEpoch;
        _ownOwnerIds.TryAdd(_ownerId, 0);
        _store.BindStoreObserver(
            (storeId, storeNow) => _executionRight.StoreAnswered(new(storeId, storeNow)),
            OnStoreReplaced
        );
        if (store is ZLinkProviderLocationRepository provider)
            provider.CloseIsolatedExecutionsAsync = CloseIsolatedExecutionsAsync;
    }

    internal ZLinkExecutionRight ExecutionRight => _executionRight;

    internal long CurrentTerm => _executionRight.Current.Term;

    internal long CurrentAttemptNumber => _executionRight.CurrentAttemptNumber;

    internal bool DeferInitialPublication { get; set; }

    internal Action? SignalProbeConfirmation { get; set; }

    internal Task LateClaimContinuationTestAccess => Volatile.Read(ref _lateClaimContinuation);

    /// <summary>Stable owner id for the current runtime generation.</summary>
    internal string OwnerId =>
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                SyncOwnerForStoreEpochOnLane();
                return _ownerId;
            })
        );

    internal RoutingId NodeRid => Volatile.Read(ref _nodeRidSet) != 0 ? _nodeRid : default;

    internal ZLinkLocationOwnerToken OwnerToken => AwaitStateLane(GetOwnerTokenAsync());

    internal ValueTask<ZLinkLocationOwnerToken> GetOwnerTokenAsync() =>
        _lane.RunAsync(RequireOwnerTokenOnLane);

    internal ValueTask<ZLinkLocationOwnerToken?> GetOwnerTokenForCleanupAsync() =>
        _lane.RunAsync(() =>
        {
            SyncOwnerForStoreEpochOnLane();
            return _ownerToken;
        });

    internal ZLinkLocationOwnerToken AdmissionOwnerToken
    {
        get
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    EnsureOwnerAdmissionOpen();
                    return RequireOwnerTokenOnLane();
                })
            );
        }
    }

    // Decision ①: execution right.
    internal bool ExpiredAtReopening(TimeSpan deadline, TimeProvider clock) =>
        _executionRight.ExpiredAtReopening(deadline, clock);

    internal bool IsExecutionOpen => _executionRight.Current.IsOpen;

    internal bool IsOwnerAdmissionOpen => _executionRight.Current.IsOpen;

    internal void EnsureOwnerAdmissionOpen()
    {
        if (!_executionRight.Current.IsOpen)
            throw OwnerAdmissionClosed();
    }

    internal long CaptureOwnerExecutionTerm()
    {
        var judgment = _executionRight.Current;
        if (!judgment.IsOpen)
            throw OwnerAdmissionClosed();
        return judgment.Term;
    }

    internal async ValueTask WaitForExecutionTermAsync(
        long term,
        CancellationToken cancellationToken
    )
    {
        if (
            await _executionRight.WaitForOpenAsync(term, cancellationToken).ConfigureAwait(false)
            != ZLinkObjectExecutionStatus.Allowed
        )
            throw OwnerAdmissionClosed();
    }

    // Decision ②: live own owner token (may be true before first descriptor publication).
    internal bool HasOwnerLease => _executionRight.HasLiveLease;

    internal bool IsOwnerLeaseValid(ZLinkLocationOwnerToken owner) =>
        _executionRight.HoldsOwnerLease(owner);

    internal bool TryGetLiveOwnerToken(out ZLinkLocationOwnerToken token) =>
        _executionRight.TryGetLiveLeaseToken(out token);

    internal ZLinkElapsedPoint? GetOwnerLeaseEndedAt(ZLinkLocationOwnerToken owner) =>
        _executionRight.GetLeaseEndedAt(owner);

    internal TimeSpan? GetOwnerLeaseEndedElapsed(
        ZLinkLocationOwnerToken owner,
        TimeProvider clock
    ) =>
        _executionRight.GetLeaseEndedAt(owner) is { } endedAt
            ? _executionRight.ElapsedSinceZero(endedAt, clock)
            : null;

    // Decision ③: Store reachability from the most recent completed Store call.
    internal bool IsStoreReachable => _store.IsStoreReachable;

    internal void EnsureRelocationAdmissionOpen()
    {
        EnsureOwnerAdmissionOpen();
        if (!IsStoreReachable)
            throw new InvalidOperationException(
                "The location Store is unavailable for relocation."
            );
    }

    internal IZLinkLocationRepository Store => _store;

    internal string? LastError => Volatile.Read(ref _health).LastError;

    internal ZLinkLocationRuntimeHealth GetHealthSnapshot() => Volatile.Read(ref _health);

    internal event Action<ZLinkOwnerLeaseRenewal>? OwnerLeaseRenewed;

    internal event Action? OwnerLeaseRenewalFailed;

    internal Func<IReadOnlySet<object>>? CaptureExecutions { get; set; }

    internal event Action<IReadOnlySet<object>>? ExecutionsDiscarded;

    /// <summary>Raised when a closed execution gate opens again; held work resumes.</summary>
    internal event Action<object>? ExecutionResumed;

    /// <summary>Raised when execution right transitions from closed to open.</summary>
    internal event Action? ExecutionOpened;

    /// <summary>Raised when the joined Store is replaced or goes back.</summary>
    internal event Action? StoreReplaced;

    /// <summary>
    /// Raised from the single execution-right notification path when open/closed changes.
    /// </summary>
    internal event Action<bool>? OwnerAdmissionChanged;

    internal event Action? OwnerTermChanged;

    internal void NotifyDescriptorPublished(ZLinkLocationOwnerToken owner) =>
        _executionRight.DescriptorPublished(owner);

    internal bool NamesOtherObjectHost(IEnumerable<ZLinkMeshNodeDescriptor> descriptors) =>
        descriptors.Any(descriptor =>
            descriptor.ObjectRole == ZLinkMeshNodeObjectRole.Server
            && !_ownOwnerIds.ContainsKey(descriptor.OwnerId)
        );

    internal void ReportMeshNodesListed(
        string meshName,
        IReadOnlyList<ZLinkMeshNodeDescriptor> descriptors,
        long expectedStoreEpoch,
        ZLinkStoreId? expectedStoreId
    )
    {
        var hasOther = NamesOtherObjectHost(descriptors);
        lock (_objectHostListingGate)
        {
            if (
                _executionRight.CurrentStoreEpoch != expectedStoreEpoch
                || _executionRight.CurrentStoreId != expectedStoreId
            )
                return;
            _listedObjectHosts[meshName] = hasOther;
            _otherObjectHostsInSameMesh = _listedObjectHosts.Values.Any(static present => present);
        }
        if (hasOther)
            _executionRight.OtherObjectHostsListed(true, expectedStoreEpoch, expectedStoreId);
    }

    internal void ReportSameMeshObjectHosts(bool hasOtherObjectHost)
    {
        lock (_objectHostListingGate)
            _otherObjectHostsInSameMesh = hasOtherObjectHost;
        if (hasOtherObjectHost)
            _executionRight.OtherObjectHostsListed(true);
    }

    internal static bool IsRelocationLifecycleOwned(ZLinkActorRuntimeState actor) =>
        actor.Handoff.IsSourceMigrationInProgress
        || (actor.Actor is null && actor.Handoff.RetainsSourceTombstone);

    internal bool IsBoundExecutionOpen => _executionRight.Current.IsOpen;

    internal bool IsExecutionAllowed(object? execution) =>
        GetExecutionStatus(execution) == ZLinkObjectExecutionStatus.Allowed;

    internal ZLinkObjectExecutionStatus CheckExecutionTerm(long term) =>
        _executionRight.Check(term);

    internal ZLinkObjectExecutionStatus GetExecutionStatus(object? execution)
    {
        if (execution is not null && IsIsolated(execution))
            return ZLinkObjectExecutionStatus.OwnershipLost;
        if (execution is null or ZLinkEntrySpotActivation)
            return _executionRight.Current.IsOpen
                ? ZLinkObjectExecutionStatus.Allowed
                : ZLinkObjectExecutionStatus.Paused;
        if (execution is ZLinkActorRuntimeState actor)
        {
            var term = actor.ExecutionTerm;
            return term == ZLinkActorRuntimeState.NoExecutionTerm
                ? (
                    _executionRight.Current.IsOpen
                        ? ZLinkObjectExecutionStatus.Allowed
                        : ZLinkObjectExecutionStatus.Paused
                )
                : _executionRight.Check(term);
        }
        if (execution is ZLinkSpotActivation spot)
            return _executionRight.Check(spot.ExecutionTerm);
        return _executionRight.Current.IsOpen
            ? ZLinkObjectExecutionStatus.Allowed
            : ZLinkObjectExecutionStatus.Paused;
    }

    internal async ValueTask StartAsync(
        RoutingId nodeRid,
        CancellationToken cancellationToken = default,
        CancellationToken? cancellationCleanupToken = null
    )
    {
        ThrowIfDisposingOrDisposed();
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        _executionRight.StartWaiters();
        using var ownerLeaseDeadline = new CancellationTokenSource(
            _options.OwnerLeaseRenewTimeout,
            _time
        );
        try
        {
            var canStart = await _lane
                .RunAsync(() =>
                {
                    ThrowIfDisposingOrDisposed();
                    return !_started;
                })
                .ConfigureAwait(false);
            if (!canStart)
                return;

            _executionRight.StoreReplaced();
            _store.ForgetStore();

            await _lane
                .RunAsync(() =>
                {
                    ThrowIfDisposingOrDisposed();
                    _nodeRid = nodeRid;
                    Volatile.Write(ref _nodeRidSet, 1);
                    _ownerStoreEpoch = _executionRight.CurrentStoreEpoch;
                    _ownerId = Guid.NewGuid().ToString("n");
                    _ownOwnerIds.TryAdd(_ownerId, 0);
                    _ownerToken = null;
                    _ownerCleanedForDrain = false;
                    _suppressLeaseClaim = false;
                    _timerStopped = false;
                })
                .ConfigureAwait(false);

            var leaseOperationStartedAt = _time.GetTimestamp();
            _ = await RenewOwnerLeaseOnceAsync(
                    cancellationToken,
                    ownerLeaseDeadline.Token,
                    cancellationCleanupToken ?? _directStartupStop.Token
                )
                .ConfigureAwait(false);

            var heartbeatStarted = await _lane
                .RunAsync(() =>
                {
                    _started = true;
                    return StartHeartbeatOnLane(leaseOperationStartedAt);
                })
                .ConfigureAwait(false);
            heartbeatStarted.TrySetResult();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            await _lane
                .RunAsync(() =>
                {
                    _timerStopped = true;
                    _ownerToken = null;
                    _ownerDeadlineTimer?.Dispose();
                    _ownerDeadlineTimer = null;
                })
                .ConfigureAwait(false);
            throw;
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask StopAsync(CancellationToken cancellationToken = default)
    {
        _executionRight.StopWaiters();
        using var defaultDeadline = cancellationToken.CanBeCanceled
            ? null
            : new CancellationTokenSource(ZLinkFrameworkMaintenanceRuntime.DefaultDeadline, _time);
        var stopDeadline = defaultDeadline?.Token ?? cancellationToken;
        await using (
            stopDeadline.UnsafeRegister(
                static (state, _) =>
                {
                    var runtime = (ZLinkLocationRuntime)state!;
                    Volatile.Read(ref runtime._directStartupStop).Cancel();
                },
                this
            )
        )
            await _lifecycleGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_directStartupStop.IsCancellationRequested)
                Volatile.Write(ref _directStartupStop, new CancellationTokenSource());

            var stop = await _lane
                .RunAsync(() =>
                {
                    _timerStopped = true;
                    _ownerDeadlineTimer?.Dispose();
                    _ownerDeadlineTimer = null;
                    if (!_started)
                        return (StopState?)null;

                    _started = false;
                    _suppressLeaseClaim = true;
                    return new StopState(
                        _heartbeatCts,
                        _heartbeatLoop,
                        _ownerToken,
                        _ownerCleanedForDrain
                    );
                })
                .ConfigureAwait(false);
            try
            {
                await DrainDiscardedLocalExecutionsAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await _lane.RunAsync(_discardedExecutions.Clear).ConfigureAwait(false);
            }
            if (stop is null)
            {
                await StopHeartbeatAndIsolationCleanupAsync(null, null).ConfigureAwait(false);
                return;
            }

            UpdateHealth(static health => health with { Healthy = false });
            // Keep the heartbeat running until the owner lease is released (Location runtime §11).
            CancellationTokenSource? heartbeat = null;
            Task? heartbeatLoop = null;
            try
            {
                if (!stop.Value.OwnerCleanedForDrain && stop.Value.OwnerToken is { } token)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    await ObserveStoreAsync(
                            () => _store.RemoveAllByOwnerAsync(token, cancellationToken),
                            "release"
                        )
                        .ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();
                    _ = await ObserveStoreAsync(
                            () => _store.ReleaseOwnerLeaseAsync(token, cancellationToken),
                            "release"
                        )
                        .ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                RecordStoreFailure(exception.Message);
            }
            finally
            {
                (heartbeat, heartbeatLoop) = await _lane
                    .RunAsync(() =>
                    {
                        var cts = _heartbeatCts;
                        var loop = _heartbeatLoop;
                        _heartbeatCts = null;
                        _heartbeatLoop = null;
                        if (!stop.Value.OwnerCleanedForDrain)
                            _ownerToken = null;
                        return (cts, loop);
                    })
                    .ConfigureAwait(false);
                await StopHeartbeatAndIsolationCleanupAsync(heartbeat, heartbeatLoop)
                    .ConfigureAwait(false);
            }
            UpdateHealth(static health => health with { Healthy = false });
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask CleanupOwnerForDrainAsync(CancellationToken cancellationToken)
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var cleanup = await _lane
                .RunAsync(() =>
                {
                    if (!_started || _ownerCleanedForDrain)
                        return (ZLinkLocationOwnerToken?)null;
                    return RequireOwnerTokenOnLane();
                })
                .ConfigureAwait(false);
            if (cleanup is null)
                return;

            await _lane.RunAsync(() => _suppressLeaseClaim = true).ConfigureAwait(false);
            await ObserveStoreAsync(
                    () => _store.RemoveAllByOwnerAsync(cleanup.Value, cancellationToken),
                    "release"
                )
                .ConfigureAwait(false);

            // Keep renewing until ReleaseOwnerLeaseAsync finishes so drain does not stall-close.
            // _suppressLeaseClaim prevents the heartbeat from claiming a new lease once released.
            (CancellationTokenSource? heartbeat, Task? heartbeatLoop) heartbeatState;
            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                _ = await ObserveStoreAsync(
                        () => _store.ReleaseOwnerLeaseAsync(cleanup.Value, cancellationToken),
                        "release"
                    )
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                // Clear _ownerToken atomically with capturing the heartbeat loop and marking
                // drain cleanup complete so no claim can race past shutdown release.
                heartbeatState = await _lane
                    .RunAsync(() =>
                    {
                        var heartbeat = _heartbeatCts;
                        var heartbeatLoop = _heartbeatLoop;
                        _heartbeatCts = null;
                        _heartbeatLoop = null;
                        _ownerToken = null;
                        _ownerCleanedForDrain = true;
                        return (heartbeat, heartbeatLoop);
                    })
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                RecordStoreFailure(exception.Message);
                throw;
            }

            await StopHeartbeatAndIsolationCleanupAsync(
                    heartbeatState.heartbeat,
                    heartbeatState.heartbeatLoop
                )
                .ConfigureAwait(false);
            UpdateHealth(static health => health with { Healthy = false });
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask RemoveOwnedRowsBeforeRoutingIdReleaseAsync(
        CancellationToken cancellationToken
    )
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var token = await _lane
                .RunAsync(() =>
                {
                    if (!_started || _ownerCleanedForDrain)
                        return null;
                    return _ownerToken;
                })
                .ConfigureAwait(false);
            if (token is null)
                return;
            _ = await ObserveStoreAsync(
                    () => _store.RemoveAllByOwnerAsync(token.Value, cancellationToken),
                    "release"
                )
                .ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    private ZLinkLocationOwnerToken RequireOwnerTokenOnLane()
    {
        SyncOwnerForStoreEpochOnLane();
        return _ownerToken
            ?? throw new InvalidOperationException(
                "The location runtime has not claimed its owner lease."
            );
    }

    private void SyncOwnerForStoreEpochOnLane()
    {
        var currentEpoch = _executionRight.CurrentStoreEpoch;
        if (_ownerStoreEpoch == currentEpoch)
            return;
        _ownerStoreEpoch = currentEpoch;
        _ownerToken = null;
        _ownerId = Guid.NewGuid().ToString("n");
        _ownOwnerIds.TryAdd(_ownerId, 0);
    }

    private async ValueTask StopHeartbeatAndIsolationCleanupAsync(
        CancellationTokenSource? heartbeat,
        Task? heartbeatLoop
    )
    {
        if (heartbeat is not null)
            await heartbeat.CancelAsync().ConfigureAwait(false);

        if (heartbeatLoop is not null)
        {
            try
            {
                await heartbeatLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
        }

        if (Volatile.Read(ref _objectHostScanCts) is { } scanCts)
        {
            try
            {
                await scanCts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException) { }
        }
        if (Interlocked.Exchange(ref _objectHostScanTask, null) is { } scanTask)
            await scanTask.ConfigureAwait(false);

        heartbeat?.Dispose();
        if (
            _store is ZLinkProviderLocationRepository provider
            && provider.IsolationCleanupTask is { } isolationCleanup
        )
            await isolationCleanup.ConfigureAwait(false);
    }

    public ValueTask DisposeAsync()
    {
        return new ValueTask(
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_disposeTask is not null)
                        return _disposeTask;
                    Volatile.Write(ref _disposeState, 1);
                    _disposeTask = StartDisposeCore();
                    return _disposeTask;
                })
            )
        );
    }

    public void Dispose() => Task.Run(() => DisposeAsync().AsTask()).GetAwaiter().GetResult();

    private Task StartDisposeCore()
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(DisposeCoreAsync, CancellationToken.None);
    }

    private async Task DisposeCoreAsync()
    {
        try
        {
            await StopAsync().ConfigureAwait(false);
        }
        finally
        {
            await _lane
                .RunAsync(() =>
                {
                    _timerStopped = true;
                    _ownerDeadlineTimer?.Dispose();
                    _ownerDeadlineTimer = null;
                })
                .ConfigureAwait(false);
            Volatile.Write(ref _disposeState, 2);
        }
    }

    private void ThrowIfDisposingOrDisposed()
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposeState) != 0, this);
    }

    internal async ValueTask<ZLinkLocationWriteResult> WriteDescriptorAsync(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    )
    {
        var ownerToken = await _lane.RunAsync(RequireOwnerTokenOnLane).ConfigureAwait(false);
        var stamped = descriptor with
        {
            OwnerId = ownerToken.OwnerId,
            LeaseGeneration = ownerToken.LeaseGeneration,
            UpdatedAt = _time.GetUtcNow(),
        };
        return await GuardStoreWriteAsync(() =>
                ZLinkDescriptorPublicationUnconfirmedException.WriteAsync(
                    token => _store.UpdateMeshNodeAsync(stamped, intent, token),
                    _options.OwnerLeaseRenewTimeout,
                    cancellationToken,
                    _time
                )
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask<ZLinkLocationWriteResult> RemoveDescriptorAsync(
        ZLinkMeshNodeDescriptorKey key,
        CancellationToken cancellationToken = default
    ) =>
        await ExecuteRemoveAsync(() =>
                _store.RemoveMeshNodeAsync(key, OwnerToken, cancellationToken)
            )
            .ConfigureAwait(false);

    internal async ValueTask RemoveDescriptorForShutdownAsync(
        ZLinkMeshNodeDescriptorKey key,
        CancellationToken cancellationToken = default
    )
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var token = await _lane
                .RunAsync(() => _ownerCleanedForDrain ? null : _ownerToken)
                .ConfigureAwait(false);
            if (token is null)
                return;

            _ = await ExecuteRemoveAsync(() =>
                    _store.RemoveMeshNodeAsync(key, token.Value, cancellationToken)
                )
                .ConfigureAwait(false);
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    internal async ValueTask<bool> RenewOwnerLeaseOnceAsync(
        CancellationToken cancellationToken = default
    )
    {
        using var deadline = new CancellationTokenSource(_options.OwnerLeaseRenewTimeout, _time);
        return await RenewOwnerLeaseOnceAsync(cancellationToken, deadline.Token)
            .ConfigureAwait(false);
    }

    private async ValueTask<bool> RenewOwnerLeaseOnceAsync(
        CancellationToken cancellationToken,
        CancellationToken deadlineToken,
        CancellationToken? startupStopToken = null
    )
    {
        var attempt = _executionRight.StartAttempt();
        OwnerLeaseState owner = default;
        Exception? claimFailure = null;
        ZLinkOwnerLeaseClaimResult? rejectedClaim = null;
        Task<ZLinkOwnerLeaseClaimResult>? pendingClaim = null;
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            deadlineToken
        );
        var activeRenewal = await _lane
            .RunAsync(() =>
            {
                var next = new ActiveIsolationRenewal(
                    checked(_isolationRenewalSequence + 1),
                    attempt.Number,
                    deadlineToken
                );
                Volatile.Write(ref _isolationRenewalSequence, next.Sequence);
                _activeIsolationRenewal = next;
                return next;
            })
            .ConfigureAwait(false);
        var previousRenewal = CurrentIsolationRenewal.Value;
        CurrentIsolationRenewal.Value = activeRenewal;
        try
        {
            var renewed = await RenewOrClaimAsync().ConfigureAwait(false);
            if (ClaimPending())
                cancellationToken.ThrowIfCancellationRequested();
            return renewed;
        }
        catch (OperationCanceledException cancellation)
            when (cancellationToken.IsCancellationRequested && ClaimPending())
        {
            _executionRight.AttemptUnresolved(attempt);
            try
            {
                await ReleaseClaimIfConfirmedAfterCancellationAsync(
                        owner.Id,
                        startupStopToken ?? deadlineToken,
                        startupStopToken.HasValue ? pendingClaim : null
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception cleanupFailure)
            {
                RecordLeaseFailure(
                    $"Owner lease cancellation cleanup failed: {cleanupFailure.Message}"
                );
                throw new ZLinkOwnerLeaseCancellationCleanupException(cancellation, cleanupFailure);
            }
            throw;
        }
        finally
        {
            CurrentIsolationRenewal.Value = previousRenewal;
            Volatile.Write(ref activeRenewal.Ended, true);
            _lane.TryPost(() =>
            {
                if (ReferenceEquals(_activeIsolationRenewal, activeRenewal))
                    _activeIsolationRenewal = null;
            });
        }

        bool ClaimPending() => pendingClaim is not null && owner.Token is null;

        async ValueTask<bool> RenewOrClaimAsync()
        {
            while (true)
            {
                try
                {
                    owner = await _lane
                        .RunAsync(() =>
                        {
                            SyncOwnerForStoreEpochOnLane();
                            return new OwnerLeaseState(_ownerId, _ownerToken, _suppressLeaseClaim);
                        })
                        .ConfigureAwait(false);
                    if (owner.Token is null)
                    {
                        if (claimFailure is not null || rejectedClaim is not null)
                        {
                            if (startupStopToken.HasValue)
                                cancellationToken.ThrowIfCancellationRequested();
                            var confirmed = await ConfirmClaimAsync(
                                    owner.Id,
                                    attempt,
                                    deadlineToken
                                )
                                .ConfigureAwait(false);
                            if (confirmed is not null)
                                return await CompleteOwnerLeaseRenewalAsync(
                                        confirmed,
                                        isNewClaim: true,
                                        cancellationToken: deadlineToken
                                    )
                                    .ConfigureAwait(false);
                            if (owner.SuppressClaim)
                                return false;
                            _executionRight.AttemptUnresolved(attempt);
                            if (rejectedClaim is not null)
                                throw new ZLinkOwnerLeaseClaimRejectedException(rejectedClaim);

                            RecordLeaseFailure(claimFailure!.Message);
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }
                        if (owner.SuppressClaim)
                            return false;

                        // Location runtime §5.1: format check, Store ID and format preparation all
                        // share this single renew timeout; on StoreChanged or timeout, fail and
                        // start over at the next renew interval.
                        var preparation = await _store
                            .PrepareStoreAsync(operation.Token)
                            .AsTask()
                            .WaitAsync(operation.Token)
                            .ConfigureAwait(false);
                        if (
                            preparation
                            is ZLinkStorePreparationResult.StoreChanged preparationStoreChanged
                        )
                        {
                            await HandleStoreReplacedAsync(preparationStoreChanged.Membership)
                                .ConfigureAwait(false);
                            _executionRight.AttemptUnresolved(attempt);
                            RecordLeaseFailure("The Location Store was replaced.");
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }
                        ZLinkStoreMembership? preparedMembership = null;
                        if (preparation is ZLinkStorePreparationResult.Ready ready)
                        {
                            preparedMembership = ready.Membership;
                            if (
                                !_executionRight.StoreIdentified(
                                    ready.StoreId,
                                    ready.Membership,
                                    attempt
                                )
                            )
                            {
                                _executionRight.AttemptUnresolved(attempt);
                                RecordLeaseFailure("The Location Store was replaced.");
                                OwnerLeaseRenewalFailed?.Invoke();
                                return false;
                            }
                        }

                        pendingClaim = _store
                            .ClaimOwnerLeaseAsync(
                                owner.Id,
                                _options.OwnerLeaseTtl,
                                preparedMembership,
                                operation.Token
                            )
                            .AsTask();
                        var claimTask = ObserveStoreAsync(
                                () => new ValueTask<ZLinkOwnerLeaseClaimResult>(pendingClaim),
                                "compare_exchange"
                            )
                            .AsTask();
                        ZLinkOwnerLeaseClaimResult claim;
                        try
                        {
                            claim = await claimTask
                                .WaitAsync(operation.Token)
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (operation.IsCancellationRequested)
                        {
                            AttachLateClaimContinuation(claimTask, attempt);
                            throw;
                        }
                        finally
                        {
                            if (startupStopToken.HasValue)
                                cancellationToken.ThrowIfCancellationRequested();
                        }
                        if (claim is ZLinkOwnerLeaseClaimResult.Claimed claimed)
                        {
                            // Claim is definitively confirmed; a later descriptor publication
                            // failure must not re-enter the uncertain-claim confirmation loop.
                            pendingClaim = null;
                            var installed = await InstallConfirmedClaimAsync(
                                    attempt,
                                    claimed.Token,
                                    claimed.LeaseExpiresAt,
                                    claimed.StoreNow
                                )
                                .ConfigureAwait(false);
                            if (installed is null)
                                return false;
                            return await CompleteOwnerLeaseRenewalAsync(
                                    installed,
                                    isNewClaim: true,
                                    cancellationToken: deadlineToken
                                )
                                .ConfigureAwait(false);
                        }
                        if (claim is ZLinkOwnerLeaseClaimResult.StoreChanged claimStoreChanged)
                        {
                            await HandleStoreReplacedAsync(claimStoreChanged.Membership)
                                .ConfigureAwait(false);
                            _executionRight.AttemptUnresolved(attempt);
                            RecordLeaseFailure("The Location Store was replaced.");
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }
                        if (claim is ZLinkOwnerLeaseClaimResult.GenerationExhausted)
                        {
                            _executionRight.AttemptUnresolved(attempt);
                            throw new ZLinkOwnerLeaseClaimRejectedException(claim);
                        }

                        rejectedClaim = claim;
                        continue;
                    }
                    else
                    {
                        var token = owner.Token.Value;
                        using var renewalScope = ZLinkStoreLifetime.EnterRenewal();
                        var renewTask = ObserveStoreAsync(
                                () =>
                                    _store.RenewOwnerLeaseAsync(
                                        token,
                                        _options.OwnerLeaseTtl,
                                        operation.Token
                                    ),
                                "lease_renew"
                            )
                            .AsTask();
                        // A stale result still needs an exact read. Only a canceled wait
                        // can leave a Store response for a continuation to process.
                        ZLinkOwnerLeaseRenewResult renewal;
                        try
                        {
                            renewal = await renewTask
                                .WaitAsync(deadlineToken)
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                            when (deadlineToken.IsCancellationRequested)
                        {
                            AttachLateRenewContinuation(renewTask, token, attempt);
                            throw;
                        }
                        if (renewal is not ZLinkOwnerLeaseRenewResult.Renewed renewed)
                        {
                            // Verify Stale with an exact read before discarding: a concurrent
                            // renewal of our own token also causes CAS Conflict.
                            ZLinkOwnerLeaseReadResult? exact;
                            try
                            {
                                exact = await _store
                                    .ReadOwnerLeaseAsync(owner.Id, operation.Token)
                                    .AsTask()
                                    .WaitAsync(deadlineToken)
                                    .ConfigureAwait(false);
                            }
                            catch (Exception exception)
                            {
                                if (
                                    (
                                        deadlineToken.IsCancellationRequested
                                        && !cancellationToken.IsCancellationRequested
                                        && exception is OperationCanceledException
                                    )
                                    || exception is TimeoutException
                                    || (
                                        exception is ZLinkFrameworkException frameworkError
                                        && frameworkError.Kind
                                            == ZLinkFrameworkErrorKind.Unavailable
                                    )
                                )
                                    _store.RecordStoreUnreachable();
                                _executionRight.AttemptUnresolved(attempt);
                                RecordLeaseFailure(
                                    "Could not confirm owner lease after renewal conflict."
                                );
                                OwnerLeaseRenewalFailed?.Invoke();
                                return false;
                            }
                            if (
                                exact is ZLinkOwnerLeaseReadResult.Found stillOwned
                                && stillOwned.Token == token
                            )
                            {
                                _executionRight.AttemptUnresolved(attempt);
                                RecordLeaseFailure(
                                    "The owner lease renewal conflicted with itself."
                                );
                                OwnerLeaseRenewalFailed?.Invoke();
                                return false;
                            }
                            _executionRight.RenewalRefused(attempt, token);
                            var cleared = await _lane
                                .RunAsync(() =>
                                {
                                    if (_ownerToken != token)
                                        return false;
                                    _ownerToken = null;
                                    return true;
                                })
                                .ConfigureAwait(false);
                            if (cleared)
                            {
                                attempt = _executionRight.StartAttempt();
                                Volatile.Write(ref activeRenewal.AttemptNumber, attempt.Number);
                                continue;
                            }
                            RecordLeaseFailure("The owner lease token became stale.");
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }
                        _executionRight.LeaseRenewed(
                            attempt,
                            token,
                            renewed.LeaseExpiresAt,
                            renewed.StoreNow
                        );
                        return await CompleteOwnerLeaseRenewalAsync(
                                renewed,
                                isNewClaim: false,
                                cancellationToken: deadlineToken
                            )
                            .ConfigureAwait(false);
                    }
                }
                catch (ZLinkConfigurationException)
                {
                    _executionRight.AttemptUnresolved(attempt);
                    throw;
                }
                catch (ZLinkOwnerLeaseClaimRejectedException)
                {
                    throw;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    _executionRight.AttemptUnresolved(attempt);
                    throw;
                }
                catch (Exception exception)
                {
                    if (
                        (
                            exception is not OperationCanceledException
                            || !deadlineToken.IsCancellationRequested
                        )
                        && ClaimPending()
                        && claimFailure is null
                        && rejectedClaim is null
                    )
                    {
                        claimFailure = exception;
                        continue;
                    }
                    _executionRight.AttemptUnresolved(attempt);
                    if (
                        deadlineToken.IsCancellationRequested
                        && exception is OperationCanceledException
                    )
                        _store.RecordStoreUnreachable();
                    if (rejectedClaim is not null)
                        throw new ZLinkOwnerLeaseClaimRejectedException(rejectedClaim);

                    RecordLeaseFailure(
                        exception is OperationCanceledException
                            ? $"Owner lease renewal timeout after {_options.OwnerLeaseRenewTimeout}."
                            : exception.Message
                    );
                    OwnerLeaseRenewalFailed?.Invoke();
                    return false;
                }
            }
        }
    }

    // The caller already handles the interrupted attempt. Only new evidence from the Store
    // can change the lease after that point.
    private void AttachLateClaimContinuation(
        Task<ZLinkOwnerLeaseClaimResult> claimTask,
        ZLinkExecutionRight.Attempt attempt
    )
    {
        var continuation = claimTask
            .ContinueWith(
                async task =>
                {
                    if (!task.IsCompletedSuccessfully)
                        return;
                    switch (task.Result)
                    {
                        case ZLinkOwnerLeaseClaimResult.Claimed claimed:
                            if (
                                _suppressLeaseClaim
                                || !_executionRight.LeaseClaimed(
                                    attempt,
                                    claimed.Token,
                                    claimed.LeaseExpiresAt,
                                    claimed.StoreNow
                                )
                            )
                            {
                                await ZLinkRuntimeTaskRunner
                                    .WithoutExecutionContextFlow(() =>
                                        Task.Run(() =>
                                            ReleaseSuppressedClaimAsync(claimed.Token).AsTask()
                                        )
                                    )
                                    .ConfigureAwait(false);
                            }
                            return;
                        case ZLinkOwnerLeaseClaimResult.StoreChanged storeChanged:
                            OnStoreReplaced(storeChanged.Membership);
                            break;
                    }
                },
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            )
            .Unwrap();
        Volatile.Write(ref _lateClaimContinuation, continuation);
    }

    private void AttachLateRenewContinuation(
        Task<ZLinkOwnerLeaseRenewResult> renewTask,
        ZLinkLocationOwnerToken token,
        ZLinkExecutionRight.Attempt attempt
    ) =>
        _ = renewTask.ContinueWith(
            task =>
            {
                if (
                    task.IsCompletedSuccessfully
                    && task.Result is ZLinkOwnerLeaseRenewResult.Renewed renewed
                )
                {
                    _executionRight.LeaseRenewed(
                        attempt,
                        token,
                        renewed.LeaseExpiresAt,
                        renewed.StoreNow
                    );
                }
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );

    private async ValueTask<bool> CompleteOwnerLeaseRenewalAsync(
        ZLinkOwnerLeaseRenewResult.Renewed result,
        bool isNewClaim,
        CancellationToken cancellationToken = default
    )
    {
        var submit = SubmitRecoveryDescriptorsAsync;
        var owner = await _lane.RunAsync(RequireOwnerTokenOnLane).ConfigureAwait(false);
        if (isNewClaim)
        {
            if (submit is not null)
            {
                var confirmations = await submit(cancellationToken).ConfigureAwait(false);
                var confirmed = await Task.WhenAll(confirmations.Values).ConfigureAwait(false);
                if (confirmed.Any(ok => !ok))
                    throw new InvalidOperationException(
                        "The Store rejected owner descriptor publication."
                    );
                _executionRight.DescriptorPublished(owner);
            }
            else if (!DeferInitialPublication)
            {
                _executionRight.DescriptorPublished(owner);
            }
        }
        else if (!_executionRight.Current.IsOpen && submit is not null)
        {
            var confirmations = await submit(cancellationToken).ConfigureAwait(false);
            var confirmed = await Task.WhenAll(confirmations.Values).ConfigureAwait(false);
            if (confirmed.All(ok => ok))
                _executionRight.DescriptorPublished(owner);
        }

        UpdateHealth(health =>
            health with
            {
                Healthy = true,
                RenewedAt = result.StoreNow,
                LeaseError = null,
            }
        );

        await CleanupDiscardedExecutionsAsync(cancellationToken).ConfigureAwait(false);
        if (
            _isolatedAuthorities is { } isolated
            && _store is ZLinkProviderLocationRepository provider
        )
            provider.ScheduleIsolatedAuthorityRelease(
                isolated.Scan,
                _heartbeatCts?.Token ?? CancellationToken.None
            );
        if (!_otherObjectHostsInSameMesh)
            StartObjectHostScanOutsideHeartbeat(_heartbeatCts?.Token ?? CancellationToken.None);

        OwnerLeaseRenewed?.Invoke(
            new ZLinkOwnerLeaseRenewal(result.LeaseExpiresAt, result.StoreNow)
        );
        return true;
    }

    internal Task WaitForObjectHostScanAsync() =>
        Volatile.Read(ref _objectHostScanTask) ?? Task.CompletedTask;

    private void StartObjectHostScanOutsideHeartbeat(CancellationToken heartbeatToken)
    {
        if (heartbeatToken.IsCancellationRequested)
            return;
        if (Interlocked.CompareExchange(ref _objectHostScanInFlight, 1, 0) != 0)
            return;
        var scannedStoreEpoch = _executionRight.CurrentStoreEpoch;
        var scannedStoreId = _executionRight.CurrentStoreId;
        var scanCts = CancellationTokenSource.CreateLinkedTokenSource(heartbeatToken);
        Volatile.Write(ref _objectHostScanCts, scanCts);
        _objectHostScanTask = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            Task.Run(() =>
                ScanAllObjectHostsOutsideTimeoutAsync(scanCts, scannedStoreEpoch, scannedStoreId)
                    .AsTask()
            )
        );
    }

    private async ValueTask ScanAllObjectHostsOutsideTimeoutAsync(
        CancellationTokenSource scanCts,
        long scannedStoreEpoch,
        ZLinkStoreId? scannedStoreId
    )
    {
        try
        {
            using var timeout = new CancellationTokenSource(_options.OwnerLeaseRenewTimeout, _time);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                scanCts.Token,
                timeout.Token
            );
            var descriptors = await _store
                .ListAllMeshNodeDescriptorsAsync(linked.Token)
                .AsTask()
                .WaitAsync(linked.Token)
                .ConfigureAwait(false);
            if (Volatile.Read(ref _disposeState) != 0 || scanCts.IsCancellationRequested)
                return;
            var hasOther = NamesOtherObjectHost(descriptors);
            _executionRight.OtherObjectHostsListed(hasOther, scannedStoreEpoch, scannedStoreId);
        }
        catch (NotSupportedException) { }
        catch (Exception)
        {
            // Keep the previous listing when the namespace-wide scan fails or times out.
        }
        finally
        {
            Interlocked.CompareExchange(ref _objectHostScanCts, null, scanCts);
            scanCts.Dispose();
            Volatile.Write(ref _objectHostScanInFlight, 0);
        }
    }

    internal Action<long>? BeforeTermNotification { get; set; }

    private void OnExecutionRightChanged()
    {
        var current = _executionRight.Current;
        BeforeTermNotification?.Invoke(current.Term);
        ZLinkExecutionRight.Judgment judgment;
        ZLinkExecutionRight.Confirmation? confirmation;
        long openEpoch;
        var opened = false;
        var notifyAdmission = false;
        List<(Action<IDisposable> Notify, IDisposable Slot)>? pending = null;
        lock (_notificationGate)
        {
            (judgment, confirmation, openEpoch) = _executionRight.Snapshot();
            if (judgment.Term != _lastObservedTerm)
            {
                _lastObservedTerm = judgment.Term;
                pending = TakeLeaseLossListeners(judgment.Term);
            }
            if (judgment.IsOpen && openEpoch != _lastResumedOpenEpoch)
            {
                _lastResumedOpenEpoch = openEpoch;
                opened = true;
            }
            if (judgment.IsOpen != _lastNotifiedOpen)
            {
                _lastNotifiedOpen = judgment.IsOpen;
                notifyAdmission = true;
            }
        }
        if (pending is not null)
        {
            try
            {
                OwnerTermChanged?.Invoke();
            }
            finally
            {
                NotifyOwnerLeaseLost(pending);
                ScheduleDiscardOnTermChange(judgment.Term);
            }
        }
        if (confirmation is { RenewalNeeded: true })
            WakeHeartbeat();
        if (confirmation is not null)
            SignalProbeConfirmation?.Invoke();
        ScheduleDeadlineTimer();
        if (notifyAdmission)
            OwnerAdmissionChanged?.Invoke(judgment.IsOpen);
        if (opened)
        {
            ExecutionOpened?.Invoke();
            ScheduleResumeExecutions();
        }
    }

    private void OnStoreReplaced(ZLinkStoreMembership? membership)
    {
        if (!BeginStoreReplacement(membership))
            return;
        _ = _lane.RunAsync(SyncOwnerForStoreEpochOnLane);
    }

    private async ValueTask HandleStoreReplacedAsync(ZLinkStoreMembership? membership)
    {
        _ = BeginStoreReplacement(membership);
        await _lane.RunAsync(SyncOwnerForStoreEpochOnLane).ConfigureAwait(false);
    }

    private bool BeginStoreReplacement(ZLinkStoreMembership? membership)
    {
        if (
            !_executionRight.TryStoreReplaced(
                membership,
                () => _store.ForgetStore(membership),
                out var replacedStoreEpoch
            )
        )
            return false;
        lock (_objectHostListingGate)
        {
            if (
                _executionRight.CurrentStoreEpoch == replacedStoreEpoch
                && _executionRight.CurrentStoreId is null
            )
            {
                _listedObjectHosts.Clear();
                _otherObjectHostsInSameMesh = true;
            }
        }
        StoreReplaced?.Invoke();
        return true;
    }

    private void ScheduleDiscardOnTermChange(long term)
    {
        Interlocked.Increment(ref _pendingDiscardTurns);
        _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            _lane
                .RunAsync(() =>
                {
                    try
                    {
                        if (CaptureExecutions is { } capture)
                            DiscardExecutionsOnLane(capture(), onlyBeforeTerm: term);
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _pendingDiscardTurns);
                    }
                })
                .AsTask()
        );
    }

    private void ScheduleResumeExecutions() =>
        _ = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            _lane
                .RunAsync(() =>
                {
                    if (CaptureExecutions is not { } capture || ExecutionResumed is not { } resume)
                        return;
                    foreach (var execution in capture())
                        resume(execution);
                })
                .AsTask()
        );

    private void WakeHeartbeat()
    {
        try
        {
            Volatile.Read(ref _heartbeatWakeCts)?.Cancel();
        }
        catch (ObjectDisposedException) { }
    }

    private void ScheduleDeadlineTimer()
    {
        _ = _lane.RunAsync(() =>
        {
            if (
                Volatile.Read(ref _disposeState) != 0
                || _timerStopped
                || _executionRight.Snapshot().Judgment.ValidUntil is not { } due
            )
            {
                _ownerDeadlineTimer?.Dispose();
                _ownerDeadlineTimer = null;
                return;
            }
            var remaining = _executionRight.RemainingUntil(due);
            using (ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow())
            {
                if (_ownerDeadlineTimer is null)
                {
                    ITimer? timer = null;
                    timer = _time.CreateTimer(
                        _ =>
                        {
                            if (Volatile.Read(ref _disposeState) != 0)
                                return;
                            _ = _executionRight.Current;
                            if (_executionRight.PendingConfirmation is { RenewalNeeded: true })
                                WakeHeartbeat();
                            ScheduleDeadlineTimer();
                        },
                        null,
                        Timeout.InfiniteTimeSpan,
                        Timeout.InfiniteTimeSpan
                    );
                    _ownerDeadlineTimer = timer;
                }
            }
            _ownerDeadlineTimer.Change(
                remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero,
                Timeout.InfiniteTimeSpan
            );
        });
    }

    private async ValueTask<ZLinkOwnerLeaseRenewResult.Renewed?> ConfirmClaimAsync(
        string ownerId,
        ZLinkExecutionRight.Attempt attempt,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        var owner = await ObserveStoreAsync(
                () => _store.ReadOwnerLeaseAsync(ownerId, cancellationToken),
                "read"
            )
            .AsTask()
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        if (
            owner is ZLinkOwnerLeaseReadResult.Found found
            && (
                _store is not ZLinkProviderLocationRepository provider
                || await provider
                    .ConfirmIsolationAsync(found.Token, cancellationToken)
                    .ConfigureAwait(false)
            )
        )
            return await InstallConfirmedClaimAsync(
                    attempt,
                    found.Token,
                    found.LeaseExpiresAt,
                    found.StoreNow
                )
                .ConfigureAwait(false);

        return null;
    }

    private enum ClaimInstallOutcome
    {
        Installed,
        Suppressed,
        StoreReplaced,
    }

    private async ValueTask<ZLinkOwnerLeaseRenewResult.Renewed?> InstallConfirmedClaimAsync(
        ZLinkExecutionRight.Attempt attempt,
        ZLinkLocationOwnerToken token,
        DateTimeOffset leaseExpiresAt,
        DateTimeOffset storeNow
    )
    {
        var outcome = await _lane
            .RunAsync(() =>
            {
                SyncOwnerForStoreEpochOnLane();
                if (_suppressLeaseClaim)
                    return ClaimInstallOutcome.Suppressed;
                if (!string.Equals(_ownerId, token.OwnerId, StringComparison.Ordinal))
                    return ClaimInstallOutcome.StoreReplaced;
                _ownerToken = token;
                return ClaimInstallOutcome.Installed;
            })
            .ConfigureAwait(false);
        if (outcome != ClaimInstallOutcome.Installed)
        {
            if (outcome == ClaimInstallOutcome.StoreReplaced)
                _executionRight.AttemptUnresolved(attempt);
            // Shutdown started or the Store was replaced while this claim was in flight; release it.
            await ReleaseSuppressedClaimAsync(token).ConfigureAwait(false);
            return null;
        }
        if (!_executionRight.LeaseClaimed(attempt, token, leaseExpiresAt, storeNow))
        {
            await _lane
                .RunAsync(() =>
                {
                    SyncOwnerForStoreEpochOnLane();
                    if (_ownerToken == token)
                        _ownerToken = null;
                })
                .ConfigureAwait(false);
            await ReleaseSuppressedClaimAsync(token).ConfigureAwait(false);
            return null;
        }
        return new ZLinkOwnerLeaseRenewResult.Renewed(leaseExpiresAt, storeNow);
    }

    private async ValueTask ReleaseSuppressedClaimAsync(ZLinkLocationOwnerToken token)
    {
        using var releaseDeadline = new CancellationTokenSource(
            _options.OwnerLeaseRenewTimeout,
            _time
        );
        try
        {
            _ = await ObserveStoreAsync(
                    () => _store.ReleaseOwnerLeaseAsync(token, releaseDeadline.Token),
                    "release"
                )
                .AsTask()
                .WaitAsync(releaseDeadline.Token)
                .ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            RecordStoreFailure(exception.Message);
        }
    }

    private async ValueTask ReleaseClaimIfConfirmedAfterCancellationAsync(
        string ownerId,
        CancellationToken cancellationToken,
        Task<ZLinkOwnerLeaseClaimResult>? pendingClaim
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (pendingClaim is not null)
        {
            try
            {
                _ = await AwaitCleanupStoreAsync(pendingClaim, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception) when (!cancellationToken.IsCancellationRequested)
            {
                RecordLeaseFailure(exception.Message);
            }
            cancellationToken.ThrowIfCancellationRequested();
        }
        var pendingRead = _store.ReadOwnerLeaseAsync(ownerId, cancellationToken).AsTask();
        var owner = await AwaitCleanupStoreAsync(pendingRead, cancellationToken, "read")
            .ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        if (owner is not ZLinkOwnerLeaseReadResult.Found found)
            return;

        var pendingRelease = _store.ReleaseOwnerLeaseAsync(found.Token, cancellationToken).AsTask();
        _ = await AwaitCleanupStoreAsync(pendingRelease, cancellationToken, "release")
            .ConfigureAwait(false);
    }

    private static async Task<T> AwaitCleanupStoreAsync<T>(
        Task<T> providerTask,
        CancellationToken cancellationToken,
        string? operation = null
    )
    {
        try
        {
            _ = await providerTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            if (!providerTask.IsCompleted)
                throw;
        }

        return operation is null
            ? await providerTask.ConfigureAwait(false)
            : await ObserveStoreAsync(() => new ValueTask<T>(providerTask), operation)
                .ConfigureAwait(false);
    }

    private async Task HeartbeatLoopAsync(
        CancellationToken cancellationToken,
        long leaseOperationStartedAt
    )
    {
        var intervalTicks = (long)(
            _options.OwnerLeaseRenewInterval.TotalSeconds * _time.TimestampFrequency
        );
        while (!cancellationToken.IsCancellationRequested)
        {
            var scheduledRenew = leaseOperationStartedAt + intervalTicks;
            try
            {
                await WaitForHeartbeatAsync(scheduledRenew, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (OperationCanceledException)
            {
                // Woken by rule 4 confirmation so the renewal starts immediately.
            }

            foreach (var scope in _metricScopes)
                ZLinkRuntimeMetrics.RecordOwnerLeaseRenewAttempt(
                    _time,
                    scheduledRenew,
                    scope.Key,
                    scope.Value
                );
            leaseOperationStartedAt = _time.GetTimestamp();
            try
            {
                await RenewOwnerLeaseOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (ZLinkConfigurationException exception)
            {
                RecordLeaseFailure(exception.Message);
                OwnerLeaseRenewalFailed?.Invoke();
                return;
            }
            catch (ZLinkOwnerLeaseClaimRejectedException exception)
            {
                RecordLeaseFailure(exception.Message);
                OwnerLeaseRenewalFailed?.Invoke();
            }
        }
    }

    private async Task WaitForHeartbeatAsync(
        long scheduledRenew,
        CancellationToken cancellationToken
    )
    {
        if (scheduledRenew - _time.GetTimestamp() <= 0)
            return;

        using var wakeCts = new CancellationTokenSource();
        Volatile.Write(ref _heartbeatWakeCts, wakeCts);
        try
        {
            using var waitCancellation = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                wakeCts.Token
            );
            var remainingTicks = Math.Max(0, scheduledRenew - _time.GetTimestamp());
            var delay = Task.Delay(
                TimeSpan.FromSeconds(remainingTicks / (double)_time.TimestampFrequency),
                _time,
                waitCancellation.Token
            );
            if (scheduledRenew - _time.GetTimestamp() <= 0)
                waitCancellation.Cancel();
            else
                await delay.ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }
        finally
        {
            Interlocked.CompareExchange(ref _heartbeatWakeCts, null, wakeCts);
        }
    }

    private TaskCompletionSource StartHeartbeatOnLane(long leaseOperationStartedAt)
    {
        var heartbeat = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _heartbeatCts = heartbeat;
        _heartbeatLoop = StartHeartbeatLoop(heartbeat.Token, started.Task, leaseOperationStartedAt);
        return started;
    }

    private Task StartHeartbeatLoop(
        CancellationToken cancellationToken,
        Task started,
        long leaseOperationStartedAt
    ) =>
        ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(async () =>
        {
            await started.ConfigureAwait(false);
            await HeartbeatLoopAsync(cancellationToken, leaseOperationStartedAt)
                .ConfigureAwait(false);
        });

    internal ZLinkFrameworkException OwnerAdmissionClosed()
    {
        var message =
            Volatile.Read(ref _disposeState) != 0 ? "The location runtime is stopping or stopped."
            : _executionRight.PendingConfirmation is not null
                ? "The owner lease admission is confirming."
            : !_executionRight.HasLiveLease ? "The owner lease admission is not open yet."
            : "The owner lease admission is closed.";
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.ShuttingDown, message)
        {
            Origin = ZLinkErrorOrigin.Framework,
        };
    }

    private readonly record struct StopState(
        CancellationTokenSource? Heartbeat,
        Task? HeartbeatLoop,
        ZLinkLocationOwnerToken? OwnerToken,
        bool OwnerCleanedForDrain
    );

    private readonly record struct OwnerLeaseState(
        string Id,
        ZLinkLocationOwnerToken? Token,
        bool SuppressClaim
    );

    private async ValueTask<ZLinkLocationWriteResult> GuardStoreWriteAsync(
        Func<ValueTask<ZLinkLocationWriteResult>> write
    )
    {
        try
        {
            var result = await ObserveStoreAsync(write, "compare_exchange").ConfigureAwait(false);
            UpdateHealth(static health => health with { StoreError = null });
            return result;
        }
        catch (Exception exception)
        {
            RecordStoreFailure(exception.Message);
            throw;
        }
    }

    private async ValueTask<ZLinkLocationWriteResult> ExecuteRemoveAsync(
        Func<ValueTask<ZLinkLocationWriteStatus>> remove
    )
    {
        ZLinkLocationWriteStatus status;
        try
        {
            status = await ObserveStoreAsync(remove, "release").ConfigureAwait(false);
            UpdateHealth(static health => health with { StoreError = null });
        }
        catch (Exception exception)
        {
            RecordStoreFailure(exception.Message);
            throw;
        }

        return new ZLinkLocationWriteResult(status, 0, default);
    }

    private static async ValueTask<T> ObserveStoreAsync<T>(
        Func<ValueTask<T>> request,
        string operation
    )
    {
        try
        {
            return await request().ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException exception)
            when (exception.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            ZLinkRuntimeMetrics.RecordLocationStoreError(operation);
            throw;
        }
    }

    private void RecordLeaseFailure(string message)
    {
        foreach (var scope in _metricScopes)
            ZLinkRuntimeMetrics.RecordOwnerLeaseRenewFailure(scope.Key, scope.Value);
        UpdateHealth(health => health with { Healthy = false, LeaseError = message });
    }

    private void RecordStoreFailure(string message)
    {
        UpdateHealth(health => health with { StoreError = message });
    }

    private void UpdateHealth(Func<ZLinkLocationRuntimeHealth, ZLinkLocationRuntimeHealth> update)
    {
        while (true)
        {
            var current = Volatile.Read(ref _health);
            var next = update(current);
            if (ReferenceEquals(Interlocked.CompareExchange(ref _health, next, current), current))
                return;
        }
    }
}

internal sealed record ZLinkLocationRuntimeHealth(
    bool Healthy,
    DateTimeOffset? RenewedAt,
    string? LeaseError,
    string? StoreError
)
{
    public string? LastError => StoreError ?? LeaseError;
}
