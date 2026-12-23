using System.Collections.Immutable;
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

internal enum ZLinkOwnerLeaseRecovery
{
    Reclaimable,
    NotYet,
    Impossible,
}

internal sealed record ZLinkOwnerAdmissionDeadline(long LeaseOperationStartedAt, TimeSpan Lifetime);

internal sealed record ZLinkSuccessfulOwnerLease(
    ZLinkLocationOwnerToken Token,
    ZLinkOwnerAdmissionDeadline Deadline
);

internal sealed record ZLinkStoreOutageEpisode(
    long ObservedAt,
    long LeaseOperationStartedAt,
    TimeSpan Lifetime,
    ZLinkLocationOwnerToken Owner,
    bool Discarded = false
)
{
    private sealed record ExecutionState(
        ImmutableHashSet<object> Pending,
        ZLinkLocationOwnerToken? RecoveryOwner,
        ImmutableHashSet<object> Recovered,
        bool AdmissionExpired
    );

    private ExecutionState _executions = new(
        ImmutableHashSet<object>.Empty,
        null,
        ImmutableHashSet<object>.Empty,
        AdmissionExpired: false
    );

    internal IReadOnlySet<object> Executions
    {
        get => Volatile.Read(ref _executions).Pending;
        init => _executions = _executions with { Pending = value.ToImmutableHashSet() };
    }

    /// <summary>
    /// Recovery confirmation closes execution only after the admission deadline passed during this
    /// outage. Before that deadline no other host can own these objects, so work continues.
    /// </summary>
    internal bool IsClosedForRecovery =>
        Volatile.Read(ref _executions) is { RecoveryOwner: not null, AdmissionExpired: true };

    internal TimeSpan RemainingTime(TimeProvider time) =>
        Lifetime - time.GetElapsedTime(LeaseOperationStartedAt);

    internal bool IsRecovered(object execution, ZLinkLocationOwnerToken owner)
    {
        var state = Volatile.Read(ref _executions);
        return state.RecoveryOwner == owner && state.Recovered.Contains(execution);
    }

    // A successful renewal extends the admission deadline before recovery starts, so the outage
    // itself keeps the fact that the deadline passed.
    internal void RecordAdmissionExpired()
    {
        var state = _executions;
        if (!state.AdmissionExpired)
            Volatile.Write(ref _executions, state with { AdmissionExpired = true });
    }

    internal void BeginRecovery(ZLinkLocationOwnerToken owner)
    {
        var state = _executions;
        if (state.RecoveryOwner != owner)
            Volatile.Write(
                ref _executions,
                state with
                {
                    RecoveryOwner = owner,
                    Recovered = ImmutableHashSet<object>.Empty,
                }
            );
    }

    // A new owner token has to replace the token of every object of this outage, including the
    // objects that a renewal of the previous token already confirmed.
    internal void RequireReplacement()
    {
        var state = _executions;
        Volatile.Write(
            ref _executions,
            state with
            {
                Pending = state.Pending.Union(state.Recovered),
                Recovered = ImmutableHashSet<object>.Empty,
            }
        );
    }

    internal void CompleteExecution(object execution, bool recovered = false)
    {
        var state = _executions;
        Volatile.Write(
            ref _executions,
            state with
            {
                Pending = state.Pending.Remove(execution),
                Recovered = recovered ? state.Recovered.Add(execution) : state.Recovered,
            }
        );
    }
}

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
/// Owns this runtime instance's location identity and lifecycle writes.
/// One owner lease heartbeat per interval keeps every row of this owner
/// alive; location rows themselves are written only on lifecycle changes.
/// A write that comes back IgnoredStale means another owner replaced the
/// row: subscribers must stop advertising and deactivate the local
/// instance (ownership-loss rule).
/// </summary>
internal sealed partial class ZLinkLocationRuntime : IAsyncDisposable
{
    private readonly ZLinkLocationOptions _options;
    private readonly IZLinkLocationRepository _store;
    private readonly TimeProvider _time;
    internal TimeProvider TimeProvider => _time;
    private readonly IReadOnlyList<KeyValuePair<string, string>> _metricScopes;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly ZLinkStateLane _lane = new();
    private CancellationTokenSource _directStartupStop = new();
    private ZLinkLocationRuntimeHealth _health = new(false, null, null, null);
    private CancellationTokenSource? _heartbeatCts;
    private Task? _heartbeatLoop;
    private RoutingId _nodeRid;
    private string _ownerId = Guid.NewGuid().ToString("n");
    private ZLinkLocationOwnerToken? _ownerToken;
    private ZLinkOwnerAdmissionDeadline? _ownerAdmissionDeadline;

    // When this host last reopened a closed gate.
    private long _executionReopenedUnixMs;
    private volatile ZLinkSuccessfulOwnerLease? _lastSuccessfulLease;
    private ITimer? _ownerDeadlineTimer;
    private bool _started;
    private bool _ownerCleanedForDrain;
    private int _disposeState;
    private Task? _disposeTask;

    internal ZLinkLocationRuntime(
        ZLinkLocationOptions options,
        IZLinkLocationRepository store,
        TimeProvider? timeProvider = null,
        IReadOnlyList<KeyValuePair<string, string>>? metricScopes = null
    )
    {
        _options = options;
        _store = store;
        _time = timeProvider ?? TimeProvider.System;
        _metricScopes = metricScopes ?? [];
        if (store is ZLinkProviderLocationRepository provider)
            provider.CloseIsolatedExecutionsAsync = CloseIsolatedExecutionsAsync;
    }

    /// <summary>Stable owner id for the current runtime generation. Each
    /// successful restart attempt uses a fresh id so rows left by an older
    /// generation cannot become live again.</summary>
    internal string OwnerId => AwaitStateLane(_lane.RunAsync(() => _ownerId));

    internal ZLinkLocationOwnerToken OwnerToken => AwaitStateLane(GetOwnerTokenAsync());

    internal ValueTask<ZLinkLocationOwnerToken> GetOwnerTokenAsync() =>
        _lane.RunAsync(RequireOwnerTokenOnLane);

    internal ValueTask<ZLinkLocationOwnerToken?> GetOwnerTokenForCleanupAsync() =>
        _lane.RunAsync(() => _ownerToken);

    internal ZLinkLocationOwnerToken AdmissionOwnerToken
    {
        get
        {
            return AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    EnsureOwnerAdmissionOpenOnLane();
                    return RequireOwnerTokenOnLane();
                })
            );
        }
    }

    internal bool IsOwnerAdmissionOpen => IsOwnerAdmissionOpenOnLane();

    internal void EnsureOwnerAdmissionOpen()
    {
        EnsureOwnerAdmissionOpenOnLane();
    }

    internal IZLinkLocationRepository Store => _store;

    internal string? LastError => Volatile.Read(ref _health).LastError;

    internal ZLinkLocationRuntimeHealth GetHealthSnapshot() => Volatile.Read(ref _health);

    internal event Action<ZLinkOwnerLeaseRenewal>? OwnerLeaseRenewed;

    internal event Action? OwnerLeaseRenewalFailed;

    internal Func<IReadOnlySet<object>>? CaptureExecutions { get; set; }

    internal event Action<IReadOnlySet<object>>? ExecutionsDiscarded;

    /// <summary>
    /// Raised after a gate stopped pausing these executions. Work the pause held reads the gate
    /// again: it runs once, or ends when the execution was lost meanwhile.
    /// </summary>
    internal event Action<IReadOnlySet<object>>? ExecutionsResumed;

    /// <summary>
    /// Raised when owner admission transitions between open and fenced, independent
    /// of any in-flight Store call or lifecycle gate.
    /// </summary>
    internal event Action<bool>? OwnerAdmissionChanged;

    private IReadOnlySet<object> CaptureSteadyExecutionsOnLane()
    {
        var candidates = CaptureExecutions?.Invoke() ?? new HashSet<object>();
        var executions = new HashSet<object>();
        foreach (var spot in candidates.OfType<ZLinkSpotActivation>())
            if (IsSteadySpot(spot))
                executions.Add(spot);
        foreach (var actor in candidates.OfType<ZLinkActorRuntimeState>())
            if (
                IsSteadyActor(actor)
                && (actor.Activation is null || executions.Contains(actor.Activation))
            )
                executions.Add(actor);
        return executions;
    }

    private static bool IsSteadySpot(ZLinkSpotActivation spot) =>
        !spot.IsDisposed
        && !spot.HasCommittedClose
        && !spot._serial.IsPreparing
        && !spot.HasRelocationBarrier;

    private static bool IsSteadyActor(ZLinkActorRuntimeState actor) =>
        actor.Actor is not null
        && Volatile.Read(ref actor._deferredJoinPending) == 0
        && !actor.ContextInvalidated
        && !actor.IsDispatchBlocked
        && !actor.Handoff.BlocksLocalDispatch;

    internal static bool IsRelocationLifecycleOwned(ZLinkActorRuntimeState actor) =>
        actor.Handoff.IsSourceMigrationInProgress
        || (actor.Actor is null && actor.Handoff.RetainsSourceTombstone);

    internal bool IsBoundExecutionOpen => IsExecutionAllowed(null);

    internal bool IsExecutionAllowed(object? execution) =>
        GetExecutionStatus(execution) == ZLinkObjectExecutionStatus.Allowed;

    internal ZLinkObjectExecutionStatus GetExecutionStatus(object? execution)
    {
        if (execution is not null && IsIsolated(execution))
            return ZLinkObjectExecutionStatus.OwnershipLost;
        if (execution is ZLinkEntrySpotActivation)
            return ObjectStatus(IsOwnerAdmissionOpenOnLane());

        var health = GetHealthSnapshot();
        var episode = health.StoreOutage;
        if (episode is null)
            return execution is null
                ? Status(IsOwnerAdmissionOpenOnLane())
                : ObjectStatus(health.AdmissionOpen);
        var retained = !episode.Discarded && episode.Executions.Count > 0;
        var preserved = episode.Executions.Contains(execution!);
        var member =
            execution is ZLinkActorRuntimeState { Activation: { } parent }
            && episode.Executions.Contains(parent);
        if (retained && (execution is null || preserved || member) && episode.IsClosedForRecovery)
            return ZLinkObjectExecutionStatus.Paused;
        if (
            !health.AdmissionOpen
            && execution is not null
            && _lastSuccessfulLease is { } lease
            && episode.IsRecovered(execution, lease.Token)
            && Remaining(lease.Deadline) > TimeSpan.Zero
        )
            return ZLinkObjectExecutionStatus.Allowed;
        if (execution is null)
            return Status(retained || IsOwnerAdmissionOpenOnLane());
        // T ended the preserved objects of this outage and their members.
        if ((preserved || member) && !retained)
            return ZLinkObjectExecutionStatus.OwnershipLost;
        var inUnpreservedSpot =
            execution is ZLinkActorRuntimeState { Activation: not null } && !member;
        return preserved && !inUnpreservedSpot
            ? ZLinkObjectExecutionStatus.Allowed
            : ObjectStatus(IsOwnerAdmissionOpenOnLane());

        static ZLinkObjectExecutionStatus Status(bool allowed) =>
            allowed ? ZLinkObjectExecutionStatus.Allowed : ZLinkObjectExecutionStatus.OwnershipLost;

        // A passed admission deadline only pauses an object, because renewing the same token
        // reopens it (§5). A discarded object carries its own terminal state, and without a
        // deadline this host has no token to renew.
        ZLinkObjectExecutionStatus ObjectStatus(bool admissionOpen) =>
            Volatile.Read(ref _ownerAdmissionDeadline) is null
                ? ZLinkObjectExecutionStatus.OwnershipLost
            : admissionOpen ? ZLinkObjectExecutionStatus.Allowed
            : ZLinkObjectExecutionStatus.Paused;
    }

    /// <summary>
    /// Whether a request's deadline passed before this host last reopened a closed gate. A pause
    /// does not extend a deadline (§5), while a request that no pause held still runs after its
    /// deadline (submit and completion §9).
    /// </summary>
    internal bool DeadlinePassedWhileClosed(ulong deadlineUnixMs) =>
        deadlineUnixMs != 0 && deadlineUnixMs <= (ulong)Volatile.Read(ref _executionReopenedUnixMs);

    internal void EnsureRelocationAdmissionOpen()
    {
        EnsureOwnerAdmissionOpen();
        if (GetHealthSnapshot().StoreOutage is not null)
            throw new InvalidOperationException(
                "The location Store is unavailable for relocation."
            );
    }

    internal async ValueTask StartAsync(
        RoutingId nodeRid,
        CancellationToken cancellationToken = default,
        CancellationToken? cancellationCleanupToken = null
    )
    {
        ThrowIfDisposingOrDisposed();
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        using var ownerLeaseDeadline = new CancellationTokenSource(
            _options.OwnerLeaseRenewTimeout,
            _time
        );
        try
        {
            var start = await _lane
                .RunAsync(() =>
                {
                    ThrowIfDisposingOrDisposed();
                    if (_started)
                        return false;

                    _nodeRid = nodeRid;
                    _ownerId = Guid.NewGuid().ToString("n");
                    _ownerToken = null;
                    _ownerAdmissionDeadline = null;
                    _lastSuccessfulLease = null;
                    ScheduleOwnerDeadlinesOnLane(episode: null, admissionRemaining: null);
                    _ownerCleanedForDrain = false;
                    return true;
                })
                .ConfigureAwait(false);
            if (!start)
                return;

            // Register liveness before any row write so readers joining rows
            // against the lease never see this owner's rows as stale on start.
            // An unavailable store leaves this generation without an admission
            // deadline; the shared heartbeat path will claim it after recovery.
            // The claim attempt observes caller cancellation and cleans up
            // the claim it started (spec 01-location-runtime §5, startup).
            var leaseOperationStartedAt = _time.GetTimestamp();
            _ = await RenewOwnerLeaseOnceAsync(
                    leaseOperationStartedAt,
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
                    _ownerToken = null;
                    _ownerAdmissionDeadline = null;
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
        using var defaultDeadline = cancellationToken.CanBeCanceled
            ? null
            : new CancellationTokenSource(ZLinkFrameworkMaintenanceRuntime.DefaultDeadline, _time);
        var stopDeadline = defaultDeadline?.Token ?? cancellationToken;
        // Startup holds the lifecycle gate while confirming a pending claim.
        // Give it the Stop deadline before waiting for the gate.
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
                    if (!_started)
                        return (StopState?)null;

                    _started = false;
                    _ownerDeadlineTimer?.Dispose();
                    _ownerDeadlineTimer = null;
                    _lastSuccessfulLease = null;
                    var heartbeat = _heartbeatCts;
                    var heartbeatLoop = _heartbeatLoop;
                    _heartbeatCts = null;
                    _heartbeatLoop = null;
                    return new StopState(
                        heartbeat,
                        heartbeatLoop,
                        _ownerToken,
                        _ownerCleanedForDrain
                    );
                })
                .ConfigureAwait(false);
            var heartbeat = stop?.Heartbeat;
            var heartbeatLoop = stop?.HeartbeatLoop;
            await StopHeartbeatAndIsolationCleanupAsync(heartbeat, heartbeatLoop)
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
                return;

            UpdateHealth(static health => health with { Healthy = false });

            // Keep the lease valid while owned rows are removed. Allocated routing-id slots are
            // released by their lifecycle before this method removes the shared owner lease.
            // That order prevents another runtime from taking the same id while an old socket or
            // location row can still be observed.
            try
            {
                if (!stop.Value.OwnerCleanedForDrain)
                {
                    if (stop.Value.OwnerToken is { } token)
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
                    await _lane
                        .RunAsync(() =>
                        {
                            _ownerToken = null;
                            _ownerAdmissionDeadline = null;
                        })
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                // A store outage during shutdown is not fatal: the expired
                // lease makes the leftover rows stale and background cleanup
                // removes them later.
                RecordStoreFailure(exception.Message);
            }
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

            // Keep the owner lease valid while rows are removed. If row
            // cleanup fails, the heartbeat continues and the next retry sees
            // the same live owner rather than stale state.
            await ObserveStoreAsync(
                    () => _store.RemoveAllByOwnerAsync(cleanup.Value, cancellationToken),
                    "release"
                )
                .ConfigureAwait(false);

            var heartbeatState = await _lane
                .RunAsync(() =>
                {
                    var heartbeat = _heartbeatCts;
                    var heartbeatLoop = _heartbeatLoop;
                    _heartbeatCts = null;
                    _heartbeatLoop = null;
                    return (heartbeat, heartbeatLoop);
                })
                .ConfigureAwait(false);
            var heartbeat = heartbeatState.heartbeat;
            var heartbeatLoop = heartbeatState.heartbeatLoop;
            await StopHeartbeatAndIsolationCleanupAsync(heartbeat, heartbeatLoop)
                .ConfigureAwait(false);

            try
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (cleanup.Value is { } token)
                    _ = await ObserveStoreAsync(
                            () => _store.ReleaseOwnerLeaseAsync(token, cancellationToken),
                            "release"
                        )
                        .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                await _lane
                    .RunAsync(() =>
                    {
                        _ownerToken = null;
                        _ownerAdmissionDeadline = null;
                    })
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                RecordStoreFailure(exception.Message);
                if (!cancellationToken.IsCancellationRequested)
                    StartHeartbeatAfterCleanupFailure();
                throw;
            }
            await _lane.RunAsync(() => _ownerCleanedForDrain = true).ConfigureAwait(false);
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

    private ZLinkLocationOwnerToken RequireOwnerTokenOnLane() =>
        _ownerToken
        ?? throw new InvalidOperationException(
            "The location runtime has not claimed its owner lease."
        );

    private void StartHeartbeatAfterCleanupFailure()
    {
        var heartbeatStarted = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (!_started || _heartbeatCts is not null)
                    return (TaskCompletionSource?)null;
                return StartHeartbeatOnLane(
                    _ownerAdmissionDeadline?.LeaseOperationStartedAt ?? _time.GetTimestamp()
                );
            })
        );
        heartbeatStarted?.TrySetResult();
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
        var ownerToken = await _lane
            .RunAsync(() =>
            {
                var owner = RequireOwnerTokenOnLane();
                TimeSpan? remaining =
                    _lastSuccessfulLease is { } lease && lease.Token == owner
                        ? Remaining(lease.Deadline)
                        : null;
                if (!(remaining > TimeSpan.Zero))
                    throw OwnerAdmissionClosed(remaining);
                return owner;
            })
            .ConfigureAwait(false);
        var stamped = descriptor with
        {
            OwnerId = ownerToken.OwnerId,
            LeaseGeneration = ownerToken.LeaseGeneration,
            // Stamp the canonical descriptor before the provider persists it
            // so Redis receives the write timestamp.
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
    )
    {
        return await ExecuteRemoveAsync(() =>
                _store.RemoveMeshNodeAsync(key, OwnerToken, cancellationToken)
            )
            .ConfigureAwait(false);
    }

    internal async ValueTask RemoveDescriptorForShutdownAsync(
        ZLinkMeshNodeDescriptorKey key,
        CancellationToken cancellationToken = default
    )
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            // Owner cleanup releases the lifecycle lease and preserves publisher
            // descriptors. Teardown after that release only closes local resources;
            // it cannot delete the descriptor using another lifecycle's lease.
            var token = await _lane
                .RunAsync(() =>
                {
                    if (_ownerCleanedForDrain)
                        return (ZLinkLocationOwnerToken?)null;
                    return RequireOwnerTokenOnLane();
                })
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
        return await RenewOwnerLeaseOnceAsync(
                _time.GetTimestamp(),
                cancellationToken,
                deadline.Token
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<bool> RenewOwnerLeaseOnceAsync(
        long leaseOperationStartedAt,
        CancellationToken cancellationToken,
        CancellationToken deadlineToken,
        CancellationToken? startupStopToken = null
    )
    {
        _options.FreezeStoreOutageRetention();
        OwnerLeaseState owner = default;
        var readingOrRenewing = false;
        Exception? claimFailure = null;
        ZLinkOwnerLeaseClaimResult? rejectedClaim = null;
        Task<ZLinkOwnerLeaseClaimResult>? pendingClaim = null;
        using var operation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            deadlineToken
        );
        try
        {
            var renewed = await RenewOrClaimAsync().ConfigureAwait(false);
            // A claim this attempt started ends as cancelled once the caller
            // cancelled, whichever result the claim reached first.
            if (ClaimPending())
                cancellationToken.ThrowIfCancellationRequested();
            return renewed;
        }
        catch (OperationCanceledException cancellation)
            when (cancellationToken.IsCancellationRequested && ClaimPending())
        {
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
                // #5996: when startupStopToken is cancelled, emit location.startup_claim_cleanup_abandoned here
                RecordLeaseFailure(
                    $"Owner lease cancellation cleanup failed: {cleanupFailure.Message}"
                );
                throw new ZLinkOwnerLeaseCancellationCleanupException(cancellation, cleanupFailure);
            }
            throw;
        }

        bool ClaimPending() => pendingClaim is not null && owner.Token is null;

        async ValueTask<bool> RenewOrClaimAsync()
        {
            ZLinkOwnerLeaseRenewResult.Renewed result;
            while (true)
            {
                try
                {
                    owner = await _lane
                        .RunAsync(() => new OwnerLeaseState(_ownerId, _ownerToken))
                        .ConfigureAwait(false);
                    if (owner.Token is null)
                    {
                        if (claimFailure is not null || rejectedClaim is not null)
                        {
                            if (startupStopToken.HasValue)
                                cancellationToken.ThrowIfCancellationRequested();
                            readingOrRenewing = true;
                            var confirmed = await ConfirmClaimAsync(owner.Id, deadlineToken)
                                .ConfigureAwait(false);
                            readingOrRenewing = false;
                            if (confirmed is not null)
                                return await CompleteOwnerLeaseRenewalAsync(
                                        confirmed,
                                        leaseOperationStartedAt,
                                        cancellationToken: deadlineToken
                                    )
                                    .ConfigureAwait(false);
                            if (rejectedClaim is not null)
                                throw new ZLinkOwnerLeaseClaimRejectedException(rejectedClaim);

                            RecordLeaseFailure(claimFailure!.Message);
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }

                        // Store §8.1 applies before the first lease claim, including
                        // when the initial attempt was deferred by a Store outage.
                        await _store
                            .EnsureStoreFormatAsync(operation.Token)
                            .AsTask()
                            .WaitAsync(operation.Token)
                            .ConfigureAwait(false);

                        pendingClaim = _store
                            .ClaimOwnerLeaseAsync(owner.Id, _options.OwnerLeaseTtl, operation.Token)
                            .AsTask();
                        ZLinkOwnerLeaseClaimResult claim;
                        try
                        {
                            claim = await ObserveStoreAsync(
                                    () => new ValueTask<ZLinkOwnerLeaseClaimResult>(pendingClaim),
                                    "compare_exchange"
                                )
                                .AsTask()
                                .WaitAsync(operation.Token)
                                .ConfigureAwait(false);
                        }
                        finally
                        {
                            // WaitAsync can return a completed provider task after caller cancellation.
                            if (startupStopToken.HasValue)
                                cancellationToken.ThrowIfCancellationRequested();
                        }
                        if (claim is ZLinkOwnerLeaseClaimResult.Claimed claimed)
                        {
                            result = await InstallConfirmedClaimAsync(
                                    claimed.Token,
                                    claimed.LeaseExpiresAt,
                                    claimed.StoreNow
                                )
                                .ConfigureAwait(false);
                            return await CompleteOwnerLeaseRenewalAsync(
                                    result,
                                    leaseOperationStartedAt,
                                    cancellationToken: deadlineToken
                                )
                                .ConfigureAwait(false);
                        }
                        if (claim is ZLinkOwnerLeaseClaimResult.GenerationExhausted)
                            throw new ZLinkOwnerLeaseClaimRejectedException(claim);

                        rejectedClaim = claim;
                        continue;
                    }
                    else
                    {
                        var episodeAtRenewal = GetHealthSnapshot().StoreOutage;
                        if (episodeAtRenewal is { Discarded: false } episode)
                        {
                            readingOrRenewing = true;
                            var exact = await _store
                                .ReadOwnerLeaseAsync(owner.Id, operation.Token)
                                .ConfigureAwait(false);
                            readingOrRenewing = false;
                            if (
                                await EvaluateOwnerRecoveryAsync(
                                        owner.Token.Value,
                                        episodeAtRenewal,
                                        operation.Token,
                                        exact
                                    )
                                    .ConfigureAwait(false) == ZLinkOwnerLeaseRecovery.Impossible
                            )
                            {
                                await DiscardRecoveryAsync(episode, owner.Token.Value)
                                    .ConfigureAwait(false);
                                return false;
                            }
                        }
                        readingOrRenewing = true;
                        var renewal = await ObserveStoreAsync(
                                () =>
                                    _store.RenewOwnerLeaseAsync(
                                        owner.Token.Value,
                                        _options.OwnerLeaseTtl,
                                        operation.Token
                                    ),
                                "lease_renew"
                            )
                            .AsTask()
                            .WaitAsync(deadlineToken)
                            .ConfigureAwait(false);
                        readingOrRenewing = false;
                        if (renewal is not ZLinkOwnerLeaseRenewResult.Renewed renewed)
                        {
                            await _lane
                                .RunAsync(() =>
                                {
                                    if (_ownerToken != owner.Token)
                                        return;
                                    EndOwnerAdmissionOnLane(GetHealthSnapshot().StoreOutage);
                                    if (episodeAtRenewal is null)
                                        DiscardExecutionsOnLane(
                                            CaptureExecutions?.Invoke() ?? new HashSet<object>(),
                                            ZLinkExecutionDiscardReason.LeaseExpired
                                        );
                                })
                                .ConfigureAwait(false);

                            var decision = await EvaluateOwnerRecoveryAsync(
                                    owner.Token.Value,
                                    episodeAtRenewal,
                                    operation.Token
                                )
                                .ConfigureAwait(false);
                            if (decision == ZLinkOwnerLeaseRecovery.Reclaimable)
                            {
                                var invalidated = await _lane
                                    .RunAsync(() =>
                                    {
                                        if (
                                            _ownerToken != owner.Token
                                            || GetHealthSnapshot().StoreOutage?.ObservedAt
                                                != episodeAtRenewal?.ObservedAt
                                        )
                                            return false;
                                        _ownerToken = null;
                                        DiscardReplacedOwnerExecutionsOnLane();
                                        return true;
                                    })
                                    .ConfigureAwait(false);
                                if (invalidated)
                                    continue;
                                return false;
                            }
                            if (
                                decision == ZLinkOwnerLeaseRecovery.Impossible
                                && episodeAtRenewal is { } lostEpisode
                            )
                            {
                                await DiscardRecoveryAsync(lostEpisode, owner.Token.Value)
                                    .ConfigureAwait(false);
                                return false;
                            }

                            RecordLeaseFailure("The owner lease token became stale.");
                            OwnerLeaseRenewalFailed?.Invoke();
                            return false;
                        }
                        result = renewed;
                        return await CompleteOwnerLeaseRenewalAsync(
                                result,
                                leaseOperationStartedAt,
                                owner.Token,
                                deadlineToken
                            )
                            .ConfigureAwait(false);
                    }
                }
                catch (ZLinkConfigurationException)
                {
                    throw;
                }
                catch (ZLinkOwnerLeaseClaimRejectedException)
                {
                    throw;
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Caller cancellation is not a claim failure or a timeout.
                    throw;
                }
                catch (Exception exception)
                {
                    if (readingOrRenewing)
                        await _lane.RunAsync(ObserveStoreOutageOnLane).ConfigureAwait(false);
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
                    if (rejectedClaim is not null)
                        throw new ZLinkOwnerLeaseClaimRejectedException(rejectedClaim);

                    // Fail-static: record the failure and retry on the next tick.
                    // Existing rows stay valid until the lease actually expires.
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

    private async ValueTask<bool> CompleteOwnerLeaseRenewalAsync(
        ZLinkOwnerLeaseRenewResult.Renewed result,
        long leaseOperationStartedAt,
        ZLinkLocationOwnerToken? renewingOwner = null,
        CancellationToken cancellationToken = default
    )
    {
        var admissionLifetime =
            result.LeaseExpiresAt - result.StoreNow - _options.OwnerLeaseFencingMargin;
        if (admissionLifetime <= TimeSpan.Zero)
            throw new InvalidOperationException(
                "The owner lease does not leave a positive admission lifetime."
            );
        var deadline = new ZLinkOwnerAdmissionDeadline(leaseOperationStartedAt, admissionLifetime);
        var submit = SubmitRecoveryDescriptorsAsync;
        var (owner, publish) = await _lane
            .RunAsync(() =>
            {
                // Record a deadline that passed before its timer ran; this renewal replaces it.
                ScheduleOwnerDeadlinesOnLane();
                var owner = RequireOwnerTokenOnLane();
                var previous = _lastSuccessfulLease;
                var awaitingPublication =
                    submit is not null
                    && previous is not null
                    && (previous.Token != owner || _ownerAdmissionDeadline is null);
                if (!awaitingPublication)
                    OpenOwnerAdmissionOnLane(deadline);
                var publish =
                    awaitingPublication
                    || (
                        submit is not null
                        && GetHealthSnapshot().StoreOutage is { Discarded: false } episode
                        && episode.Owner != owner
                    );
                if (
                    previous is null
                    || leaseOperationStartedAt >= previous.Deadline.LeaseOperationStartedAt
                )
                    _lastSuccessfulLease = new ZLinkSuccessfulOwnerLease(owner, deadline);
                // T runs from the last successful renewal request of the outage's token. A new
                // claim keeps the original T, and a discarded outage stays discarded.
                var outage = GetHealthSnapshot().StoreOutage;
                if (
                    renewingOwner == owner
                    && outage is { Discarded: false }
                    && outage.Owner == owner
                )
                    outage = outage with
                    {
                        LeaseOperationStartedAt = leaseOperationStartedAt,
                        Lifetime = RetentionLifetime(deadline),
                    };
                ScheduleOwnerDeadlinesOnLane(outage, OwnerAdmissionRemaining());
                return (owner, publish);
            })
            .ConfigureAwait(false);
        IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>? publications = publish
            ? await submit!(cancellationToken).ConfigureAwait(false)
            : null;
        var admission = publications is null
            ? Task.CompletedTask
            : ConfirmPublicationAsync(publications);
        if (GetHealthSnapshot().StoreOutage is { Discarded: false } recovery)
            await RecoverPreservedExecutionsAsync(recovery, owner, renewingOwner, publications)
                .ConfigureAwait(false);
        await admission.ConfigureAwait(false);

        async Task ConfirmPublicationAsync(
            IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>> confirmations
        )
        {
            var confirmed = await Task.WhenAll(confirmations.Values).ConfigureAwait(false);
            if (confirmed.Any(result => !result))
                throw new InvalidOperationException(
                    "The Store rejected owner descriptor publication."
                );
            await _lane
                .RunAsync(() =>
                {
                    if (
                        _ownerToken == owner
                        && _ownerAdmissionDeadline is null
                        && _lastSuccessfulLease is { } lease
                        && lease.Token == owner
                    )
                    {
                        OpenOwnerAdmissionOnLane(lease.Deadline);
                        FinishRecoveryOnLane();
                    }
                })
                .ConfigureAwait(false);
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
                isolated,
                _options.OwnerLeaseRenewInterval + _options.OwnerLeaseTtl,
                _heartbeatCts?.Token ?? CancellationToken.None
            );
        OwnerLeaseRenewed?.Invoke(
            new ZLinkOwnerLeaseRenewal(result.LeaseExpiresAt, result.StoreNow)
        );

        return true;
    }

    private TimeSpan RetentionLifetime(ZLinkOwnerAdmissionDeadline deadline) =>
        _options.StoreOutageRetention
            ? _options.OwnerLeaseTtl
                + _options.OwnerLeaseFencingMargin
                + _options.OwnerLeaseFencingMargin
            : deadline.Lifetime;

    private void ObserveStoreOutageOnLane()
    {
        if (
            _lastSuccessfulLease is not { } lease
            || GetHealthSnapshot().StoreOutage is { } previous
                && (
                    !previous.Discarded
                    || lease.Deadline.LeaseOperationStartedAt <= previous.LeaseOperationStartedAt
                )
            || Volatile.Read(ref _disposeState) != 0
        )
            return;
        var episode = new ZLinkStoreOutageEpisode(
            _time.GetTimestamp(),
            lease.Deadline.LeaseOperationStartedAt,
            RetentionLifetime(lease.Deadline),
            lease.Token
        )
        {
            Executions = CaptureSteadyExecutionsOnLane(),
        };
        ScheduleOwnerDeadlinesOnLane(episode, OwnerAdmissionRemaining());
    }

    // The caller publishes the open admission with ScheduleOwnerDeadlinesOnLane in the same turn.
    private void OpenOwnerAdmissionOnLane(ZLinkOwnerAdmissionDeadline deadline)
    {
        if (!GetHealthSnapshot().AdmissionOpen)
            RecordReopeningOnLane();
        _ownerAdmissionDeadline = deadline;
    }

    // Precedes the reopening, so no held request starts before its deadline can be compared.
    private void RecordReopeningOnLane() =>
        Volatile.Write(ref _executionReopenedUnixMs, _time.GetUtcNow().ToUnixTimeMilliseconds());

    // The owner token is no longer valid, so objects that only a passed deadline paused are lost.
    private void EndOwnerAdmissionOnLane(ZLinkStoreOutageEpisode? episode)
    {
        var paused = OwnerAdmissionRemaining() <= TimeSpan.Zero;
        _ownerAdmissionDeadline = null;
        ScheduleOwnerDeadlinesOnLane(episode, admissionRemaining: null);
        if (paused)
            ResumeAllExecutionsOnLane();
    }

    private void ResumeAllExecutionsOnLane()
    {
        if (ExecutionsResumed is { } resumed && CaptureExecutions is { } capture)
            resumed(capture());
    }

    private void ScheduleOwnerDeadlinesOnLane() =>
        ScheduleOwnerDeadlinesOnLane(GetHealthSnapshot().StoreOutage, OwnerAdmissionRemaining());

    private void ScheduleOwnerDeadlinesOnLane(
        ZLinkStoreOutageEpisode? episode,
        TimeSpan? admissionRemaining
    )
    {
        var admissionOpen = admissionRemaining > TimeSpan.Zero;
        var reopened = admissionOpen && !GetHealthSnapshot().AdmissionOpen;
        if (!admissionOpen)
            episode?.RecordAdmissionExpired();
        TimeSpan? next = admissionOpen ? admissionRemaining : null;
        IReadOnlySet<object>? expiredExecutions = null;
        if (episode is { Discarded: false })
        {
            var remaining = episode.RemainingTime(_time);
            if (remaining > TimeSpan.Zero)
                next = next is { } admission && admission < remaining ? admission : remaining;
            else
            {
                expiredExecutions = episode.Executions;
                episode = episode with { Discarded = true };
            }
        }
        UpdateHealth(health =>
            health with
            {
                StoreOutage = episode,
                AdmissionOpen = admissionOpen,
            }
        );
        if (expiredExecutions is not null)
            DiscardExecutionsOnLane(expiredExecutions, ZLinkExecutionDiscardReason.RetentionLimit);
        if (reopened)
            ResumeAllExecutionsOnLane();

        if (next is null)
        {
            _ownerDeadlineTimer?.Dispose();
            _ownerDeadlineTimer = null;
            return;
        }
        // Admission deadline and T share this one-shot timer and are recorded on the state lane.
        using (ExecutionContext.IsFlowSuppressed() ? default : ExecutionContext.SuppressFlow())
        {
            if (_ownerDeadlineTimer is null)
            {
                ITimer? timer = null;
                timer = _time.CreateTimer(
                    state =>
                        _lane
                            .RunAsync(() =>
                            {
                                if (ReferenceEquals(_ownerDeadlineTimer, timer))
                                    ScheduleOwnerDeadlinesOnLane();
                            })
                            .AsTask()
                            .ContinueWith(
                                static task => _ = task.Exception,
                                CancellationToken.None,
                                TaskContinuationOptions.OnlyOnFaulted
                                    | TaskContinuationOptions.ExecuteSynchronously,
                                TaskScheduler.Default
                            ),
                    null,
                    Timeout.InfiniteTimeSpan,
                    Timeout.InfiniteTimeSpan
                );
                _ownerDeadlineTimer = timer;
            }
        }
        _ownerDeadlineTimer.Change(
            next.Value > TimeSpan.Zero ? next.Value : TimeSpan.Zero,
            Timeout.InfiniteTimeSpan
        );
    }

    private async ValueTask<ZLinkOwnerLeaseRenewResult.Renewed?> ConfirmClaimAsync(
        string ownerId,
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
                    found.Token,
                    found.LeaseExpiresAt,
                    found.StoreNow
                )
                .ConfigureAwait(false);

        return null;
    }

    private async ValueTask<ZLinkOwnerLeaseRenewResult.Renewed> InstallConfirmedClaimAsync(
        ZLinkLocationOwnerToken token,
        DateTimeOffset leaseExpiresAt,
        DateTimeOffset storeNow
    )
    {
        await _lane.RunAsync(() => _ownerToken = token).ConfigureAwait(false);
        return new ZLinkOwnerLeaseRenewResult.Renewed(leaseExpiresAt, storeNow);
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
            catch (OperationCanceledException)
            {
                return;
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

        using var waitCancellation = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken
        );
        var remainingTicks = Math.Max(0, scheduledRenew - _time.GetTimestamp());
        var delay = Task.Delay(
            TimeSpan.FromSeconds(remainingTicks / (double)_time.TimestampFrequency),
            _time,
            waitCancellation.Token
        );
        // TimeProvider arms a relative timer. If the deadline passed while it was being
        // armed, discard that wait so it cannot postpone the renewal.
        if (scheduledRenew - _time.GetTimestamp() <= 0)
            waitCancellation.Cancel();
        else
            await delay.ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
    }

    private TaskCompletionSource StartHeartbeatOnLane(long leaseOperationStartedAt)
    {
        var heartbeat = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _heartbeatCts = heartbeat;
        // Location section 5 anchors the next renewal to the preceding Store operation,
        // including the initial claim; starting this continuation must not extend it.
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

    private bool IsOwnerAdmissionOpenOnLane() => OwnerAdmissionRemaining() > TimeSpan.Zero;

    internal ValueTask<TimeSpan?> GetOwnerAdmissionDeadlineAsync(
        ZLinkLocationOwnerToken owner,
        TimeProvider clock
    ) =>
        _lane.RunAsync<TimeSpan?>(() =>
            _ownerToken != owner || _ownerAdmissionDeadline is not { } deadline ? null
            : ReferenceEquals(clock, _time)
                ? clock.GetElapsedTime(0, deadline.LeaseOperationStartedAt) + deadline.Lifetime
            : clock.GetElapsedTime(0) + Remaining(deadline)
        );

    private TimeSpan? OwnerAdmissionRemaining() =>
        Volatile.Read(ref _ownerAdmissionDeadline) is { } deadline ? Remaining(deadline) : null;

    private TimeSpan Remaining(ZLinkOwnerAdmissionDeadline deadline) =>
        deadline.Lifetime - _time.GetElapsedTime(deadline.LeaseOperationStartedAt);

    private void EnsureOwnerAdmissionOpenOnLane()
    {
        if (!IsOwnerAdmissionOpenOnLane())
            throw OwnerAdmissionClosed();
    }

    internal ZLinkFrameworkException OwnerAdmissionClosed(TimeSpan? remaining = null)
    {
        remaining ??= OwnerAdmissionRemaining();
        var message =
            Volatile.Read(ref _disposeState) != 0 ? "The location runtime is stopping or stopped."
            : remaining <= TimeSpan.Zero ? "The owner lease admission deadline has expired."
            : _lastSuccessfulLease is null ? "The owner lease admission is not open yet."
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

    private readonly record struct OwnerLeaseState(string Id, ZLinkLocationOwnerToken? Token);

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
            {
                if (current.AdmissionOpen != next.AdmissionOpen)
                    OwnerAdmissionChanged?.Invoke(next.AdmissionOpen);
                return;
            }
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
    internal ZLinkStoreOutageEpisode? StoreOutage { get; init; }
    internal bool AdmissionOpen { get; init; }

    public string? LastError => StoreError ?? LeaseError;
}
