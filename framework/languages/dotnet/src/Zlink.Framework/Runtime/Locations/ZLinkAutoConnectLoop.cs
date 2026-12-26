using Zlink.Framework.Runtime.Host;
using Zlink.Framework.Runtime.Identifiers;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Drives one reconciler: polling is the correctness path, a change stamp
/// makes empty ticks O(1) when no owner-lease join is active, and watch events
/// (when the store supports them) only wake the next tick early. Event loss is
/// tolerated because the next polling tick reaches the same state. When the
/// desired target set includes owner leases, the loop does not use the row
/// stamp as a skip signal: an owner appearing or expiring changes the join
/// without any row write, and the repository has no global owner-set stamp.
/// </summary>
internal sealed class ZLinkAutoConnectLoop : IAsyncDisposable
{
    private readonly ZLinkAutoConnectReconciler _reconciler;
    private readonly IZLinkRuntimeFailureReporter _errorSink;
    private readonly ZLinkLocationOptions _options;
    private readonly ZLinkMeshName _meshName;
    private readonly ZLinkMeshNodeDescriptorKey? _capacityKey;
    private readonly IZLinkLocationRepository _store;
    private readonly IZLinkLocationWatchStore? _watchStore;
    private readonly ZLinkOwnerLeaseTracker? _leaseTracker;
    private readonly TimeProvider _time;
    private readonly ZLinkDrainAdmissionGate? _discoveryAdmission;
    private readonly CancellationToken _discoveryDeadline;
    private readonly SemaphoreSlim _wake = new(0, 1);
    private Lazy<Task>? _disposeTask;
    private CancellationTokenSource? _cts;
    private Task? _loop;
    private Task? _watch;
    private ulong? _lastStamp;
    private bool _lastTickFailed;

    internal ZLinkAutoConnectLoop(
        IZLinkRuntimeFailureReporter errorSink,
        ZLinkAutoConnectReconciler reconciler,
        ZLinkAutoConnectLocal local,
        ZLinkLocationOptions options,
        IZLinkLocationRepository store,
        IZLinkLocationWatchStore? watchStore = null,
        TimeProvider? timeProvider = null,
        ZLinkOwnerLeaseTracker? leaseTracker = null,
        ZLinkDrainAdmissionGate? discoveryAdmission = null,
        CancellationToken discoveryDeadline = default
    )
    {
        _reconciler = reconciler;
        _errorSink = errorSink;
        _options = options;
        _meshName = local.MeshName;
        _capacityKey =
            local.AutoConnectType
                is ZLinkLocationAutoConnectType.SpotMesh
                    or ZLinkLocationAutoConnectType.RouteMesh
            && local.NodeRid is { } rid
                ? new(local.MeshName.Value, rid)
                : null;
        _store = store;
        _watchStore = watchStore;
        _leaseTracker = leaseTracker;
        _time = timeProvider ?? TimeProvider.System;
        _discoveryAdmission = discoveryAdmission;
        _discoveryDeadline = discoveryDeadline;
    }

    internal async ValueTask StartAsync(CancellationToken cancellationToken = default)
    {
        await TickAsync(cancellationToken).ConfigureAwait(false);
        if (DiscoverySealed)
            return;
        _cts = new CancellationTokenSource();
        // Workers receive the token of the source created here; StopAsync clears _cts
        // before it awaits them, so a worker must not read the field again.
        var token = _cts.Token;
        using (ExecutionContext.SuppressFlow())
        {
            _loop = Task.Run(() => LoopAsync(token), CancellationToken.None);
            if (_watchStore is not null)
            {
                _watch = Task.Run(() => WatchAsync(token), CancellationToken.None);
            }
        }
    }

    internal async ValueTask StopAsync(CancellationToken cancellationToken = default)
    {
        var cts = _cts;
        var loop = _loop;
        var watch = _watch;
        _cts = null;
        _loop = null;
        _watch = null;
        var failures = new List<Exception>();
        var sealedForShutdown = DiscoverySealed;
        if (cts is not null && !sealedForShutdown)
            await CancelWorkersAsync().ConfigureAwait(false);
        else if (loop is not null)
            Wake();

        await JoinAsync(loop).ConfigureAwait(false);
        if (cts is not null && sealedForShutdown)
            await CancelWorkersAsync().ConfigureAwait(false);
        await JoinAsync(watch).ConfigureAwait(false);
        await CaptureAsync(() =>
                _reconciler.ShutdownAsync(cancellationToken, disconnectPeers: !sealedForShutdown)
            )
            .ConfigureAwait(false);
        cts?.Dispose();
        if (failures.Count == 1)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
        if (failures.Count > 1)
            throw new AggregateException(failures);
        return;

        ValueTask CancelWorkersAsync() =>
            CaptureAsync(async () => await cts!.CancelAsync().ConfigureAwait(false));

        async ValueTask JoinAsync(Task? task)
        {
            if (task is null)
                return;

            try
            {
                await task.ConfigureAwait(false);
            }
            catch (OperationCanceledException) { }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }

        async ValueTask CaptureAsync(Func<ValueTask> operation)
        {
            try
            {
                await operation().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failures.Add(exception);
            }
        }
    }

    public ValueTask DisposeAsync() => DisposeAsync(CancellationToken.None);

    internal ValueTask DisposeAsync(CancellationToken cancellationToken) =>
        new(
            LazyInitializer
                .EnsureInitialized(
                    ref _disposeTask,
                    () => new Lazy<Task>(() => DisposeCoreAsync(cancellationToken))
                )
                .Value
        );

    private async Task DisposeCoreAsync(CancellationToken cancellationToken)
    {
        Exception? failure = null;
        try
        {
            await StopAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failure = exception;
        }
        finally
        {
            _wake.Dispose();
        }

        if (failure is not null)
            System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failure).Throw();
    }

    /// <summary>Runs one reconcile tick. A row change stamp can skip the list
    /// read only when no owner-lease join is part of the target set.</summary>
    internal async ValueTask TickAsync(CancellationToken cancellationToken = default)
    {
        if (DiscoverySealed)
            return;
        using var deadline = _discoveryDeadline.CanBeCanceled
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _discoveryDeadline)
            : null;
        await TickCoreAsync(deadline?.Token ?? cancellationToken).ConfigureAwait(false);
    }

    private bool DiscoverySealed => _discoveryAdmission?.IsSealedForShutdown == true;

    private async ValueTask TickCoreAsync(CancellationToken cancellationToken)
    {
        if (_store is ZLinkProviderLocationRepository repository && _capacityKey is { } key)
        {
            try
            {
                await repository.RefreshCapacityAsync(key, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception failure)
            {
                _errorSink.ReportRuntimeTaskException(nameof(TickAsync), failure);
            }
        }
        if (DiscoverySealed)
            return;
        if (!_lastTickFailed)
        {
            try
            {
                var stamp = await _store
                    .GetMeshNodeChangeStampAsync(_meshName.Value, cancellationToken)
                    .ConfigureAwait(false);
                if (stamp is not null)
                {
                    if (
                        _leaseTracker is null
                        && _lastStamp == stamp
                        && !_reconciler.HasPendingTargets
                    )
                    {
                        return;
                    }

                    await RunReconcileAsync(cancellationToken).ConfigureAwait(false);
                    if (!_lastTickFailed)
                    {
                        _lastStamp = stamp;
                    }

                    return;
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception failure)
            {
                _errorSink.ReportRuntimeTaskException(nameof(TickAsync), failure);
                // The stamp is only an optimization, so still perform the
                // full correctness read. Record the failed preflight first
                // even if that full read succeeds during the same tick.
                await _reconciler.NoteStoreFailureAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        await RunReconcileAsync(cancellationToken).ConfigureAwait(false);
        _lastStamp = null;
    }

    private async ValueTask RunReconcileAsync(CancellationToken cancellationToken)
    {
        await _reconciler.TickAsync(cancellationToken, _discoveryAdmission).ConfigureAwait(false);
        _lastTickFailed = _reconciler.StoreFailed;
    }

    internal ZLinkLocationWriteStatus? LocalWriteStatus => _reconciler.LocalWriteStatus;

    /// <summary>
    /// Publishes Serving and, once it is stored, wakes this loop. A tick that
    /// ran before the transition observed the node as not yet Serving, and an
    /// object create waits for the next observation (MeshNode §5.2); without
    /// the wake that is the next polling tick.
    /// </summary>
    internal async ValueTask<bool> MarkServingAsync(CancellationToken cancellationToken)
    {
        var published = await _reconciler.MarkServingAsync(cancellationToken).ConfigureAwait(false);
        if (published)
            Wake();
        return published;
    }

    internal void Wake()
    {
        try
        {
            if (_wake.CurrentCount == 0)
                _wake.Release();
        }
        catch (ObjectDisposedException) { }
        catch (SemaphoreFullException) { }
    }

    private async Task LoopAsync(CancellationToken cancellationToken)
    {
        // One live semaphore waiter across iterations: a fresh WaitAsync per
        // tick would leave the losing waiter queued, and the next wake
        // signal would be consumed by that abandoned waiter and lost.
        Task? woken = null;
        while (!DiscoverySealed && !cancellationToken.IsCancellationRequested)
        {
            try
            {
                var delay = Task.Delay(_options.PollingInterval, _time, cancellationToken);
                woken ??= _wake.WaitAsync(cancellationToken);
                await Task.WhenAny(delay, woken).ConfigureAwait(false);
                if (woken.IsCompleted)
                    woken = null;
            }
            catch (OperationCanceledException)
            {
                return;
            }

            try
            {
                await TickAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
                when (cancellationToken.IsCancellationRequested
                    || _discoveryDeadline.IsCancellationRequested
                )
            {
                return;
            }
            catch (Exception failure)
            {
                _errorSink.ReportRuntimeTaskException(nameof(LoopAsync), failure);
                throw;
            }
        }
    }

    private async Task WatchAsync(CancellationToken cancellationToken)
    {
        while (!DiscoverySealed && !cancellationToken.IsCancellationRequested)
        {
            try
            {
                await foreach (
                    var _ in _watchStore!
                        .WatchAsync(
                            new ZLinkLocationWatchFilter(
                                ZLinkLocationKind.MeshNode,
                                _meshName.Value
                            ),
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                {
                    // Wake the loop; the tick re-reads the store, so a lost
                    // or duplicated event can never corrupt the state.
                    Wake();
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception failure)
            {
                _errorSink.ReportRuntimeTaskException(nameof(WatchAsync), failure);
                // A broken watch stream degrades to pure polling until the
                // next successful subscription.
                try
                {
                    await Task.Delay(_options.PollingInterval, _time, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }
}
