using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Owns the location lifecycle subdomains for this runtime and routes
/// ownership-loss events to the subdomain that tracks the affected row kind.
/// </summary>
internal sealed class ZLinkLocationLifecycle : IAsyncDisposable, IDisposable
{
    private readonly ZLinkLocationRuntime _runtime;
    private readonly ZLinkStateLane _lane = new();
    private readonly SemaphoreSlim _backgroundDrainGate = new(1, 1);
    private readonly HashSet<Task> _backgroundTasks = [];
    private CancellationTokenSource _backgroundStop = new();
    private bool _backgroundStopping;
    private int _disposed;
    private Task? _disposeTask;

    internal ZLinkLocationLifecycle(
        ZLinkLocationRuntime runtime,
        ZLinkStoreLocationResolvers resolver
    )
    {
        _runtime = runtime;
        ActorOwnership = new ZLinkActorOwnershipCoordinator(runtime, resolver);
        ActorOwnership.OwnershipLost += RunDeactivation;
        SpotLocations = new ZLinkSpotLocationLifecycle(runtime);
        runtime.ReadPreservedAuthorityAsync = execution =>
            execution switch
            {
                ZLinkActorRuntimeState actor => ActorOwnership.ReadPreservedAuthorityAsync(actor),
                ZLinkSpotActivation spot => SpotLocations.ReadPreservedAuthorityAsync(spot),
                _ => ValueTask.FromResult<ZLinkAuthoritySnapshot?>(null),
            };
        runtime.ForgetDiscardedAuthorityAsync = (execution, snapshot) =>
            execution switch
            {
                ZLinkActorRuntimeState actor => ActorOwnership.ForgetTrackedAsync(actor, snapshot),
                ZLinkSpotActivation spot => SpotLocations.ForgetTrackedAsync(
                    spot.RuntimeSpotId,
                    snapshot.ObjectGeneration
                ),
                _ => ValueTask.CompletedTask,
            };
    }

    internal ZLinkActorOwnershipCoordinator ActorOwnership { get; }

    internal ZLinkSpotLocationLifecycle SpotLocations { get; }

    /// <summary>Records a confirmed authority write of this host with its object's owner.</summary>
    internal ValueTask RecordAuthorityWriteAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot stored
    ) =>
        ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out var spotId)
            ? SpotLocations.RecordAuthorityWriteAsync(
                ZLinkSpotId.FromBoundary(spotId, nameof(key)),
                stored
            )
            : ActorOwnership.UpdateTrackedSnapshotAsync(
                ZLinkAuthorityKeyCodec.DecodeActor(key),
                stored
            );

    /// <summary>Writes an authority this host owns and records the stored snapshot.</summary>
    internal async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkAuthorityMutation mutation,
        CancellationToken cancellationToken
    )
    {
        if (!ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out _))
            return await ActorOwnership
                .CompareExchangeAuthorityAsync(
                    store,
                    key,
                    expectedStoreVersion,
                    mutation,
                    cancellationToken
                )
                .ConfigureAwait(false);
        var result = await store
            .CompareExchangeAuthorityAsync(key, expectedStoreVersion, mutation, cancellationToken)
            .ConfigureAwait(false);
        if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
            await RecordAuthorityWriteAsync(key, stored.Snapshot).ConfigureAwait(false);
        return result;
    }

    /// <summary>Reads and records an authority after the reply of this host's write was lost.</summary>
    internal async ValueTask<ZLinkAuthorityReadResult> ReadBackAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    )
    {
        if (!ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out _))
            return await ActorOwnership
                .ReadBackAuthorityAsync(store, key, cancellationToken)
                .ConfigureAwait(false);
        var result = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        if (result is ZLinkAuthorityReadResult.Found found)
            await RecordAuthorityWriteAsync(key, found.Snapshot).ConfigureAwait(false);
        return result;
    }

    // Decision ②: callers publishing descriptors or binding owner state need a live lease,
    // which exists before descriptor publication opens decision ①.
    internal ZLinkLocationOwnerToken OwnerToken =>
        _runtime.TryGetLiveOwnerToken(out var token)
            ? token
            : throw _runtime.OwnerAdmissionClosed();

    internal TimeSpan OwnerLeaseRenewTimeout => _runtime.OwnerLeaseRenewTimeout;

    internal TimeProvider TimeProvider => _runtime.TimeProvider;

    internal bool TryGetLiveOwnerToken(out ZLinkLocationOwnerToken token) =>
        _runtime.TryGetLiveOwnerToken(out token);

    internal bool IsOwnerAdmissionOpen => _runtime.IsOwnerAdmissionOpen;

    internal bool HasOwnerLease => _runtime.HasOwnerLease;

    internal bool IsStoreReachable => _runtime.IsStoreReachable;

    internal ZLinkObjectExecutionStatus CheckExecutionTerm(long term) =>
        _runtime.CheckExecutionTerm(term);

    internal ZLinkFrameworkException RuntimeOwnerAdmissionClosed() =>
        _runtime.OwnerAdmissionClosed();

    internal void EnsureOwnerAdmissionOpen() => _runtime.EnsureOwnerAdmissionOpen();

    internal long CaptureOwnerExecutionTerm() => _runtime.CaptureOwnerExecutionTerm();

    internal ValueTask WaitForExecutionTermAsync(long term, CancellationToken cancellationToken) =>
        _runtime.WaitForExecutionTermAsync(term, cancellationToken);

    internal void EnsureSpotAvailable(string id) =>
        _runtime.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Spot, id);

    internal IDisposable BeginLocalDiscard(ZLinkAuthorityKey key) =>
        _runtime.BeginLocalDiscard(key);

    internal IDisposable? TryRegisterLeaseLoss(
        long term,
        ZLinkAuthorityKey key,
        Action<IDisposable> callback
    ) => _runtime.TryRegisterLeaseLoss(term, key, callback);

    internal ValueTask AwaitLocalDiscardAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    ) => _runtime.AwaitLocalDiscardAsync(key, cancellationToken);

    internal ValueTask MarkLocalDetachedAsync(object execution, Exception? failure = null) =>
        _runtime.MarkLocalDetachedAsync(execution, failure);

    internal long CurrentIsolationRenewalSequence() => _runtime.CurrentIsolationRenewalSequence();

    internal void EnsureRelocationAdmissionOpen() => _runtime.EnsureRelocationAdmissionOpen();

    /// <summary>
    /// Location runtime §10: a relocation target keeps its staging and
    /// resubmits its authority CAS only while this owner lease is still valid.
    /// Decision ②: checked against execution right lease state, not the local clock.
    /// </summary>
    internal bool IsOwnerLeaseValid(ZLinkLocationOwnerToken owner) =>
        _runtime.IsOwnerLeaseValid(owner);

    internal ValueTask<TimeSpan?> GetOwnerAdmissionDeadlineAsync(
        ZLinkLocationOwnerToken owner,
        TimeProvider clock
    ) => ValueTask.FromResult(_runtime.GetOwnerLeaseEndedElapsed(owner, clock));

    /// <summary>
    /// Whether this owner lease is over.
    /// </summary>
    internal ValueTask<bool> HasOwnerLeaseEndedAsync(ZLinkLocationOwnerToken owner) =>
        ValueTask.FromResult(!_runtime.IsOwnerLeaseValid(owner));

    internal ValueTask<ZLinkLocationWriteResult> WriteMeshNodeDescriptorAsync(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkLocationWriteIntent intent,
        CancellationToken cancellationToken = default
    ) => _runtime.WriteDescriptorAsync(descriptor, intent, cancellationToken);

    internal ValueTask<ZLinkLocationWriteResult> RemoveMeshNodeDescriptorAsync(
        ZLinkMeshNodeDescriptorKey key,
        CancellationToken cancellationToken = default
    ) => _runtime.RemoveDescriptorAsync(key, cancellationToken);

    internal ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ListMeshNodesAsync(
        string meshName,
        CancellationToken cancellationToken = default
    ) => _runtime.Store.ListAllMeshNodesAsync(meshName, cancellationToken);

    public ValueTask DisposeAsync()
    {
        return new ValueTask(
            AwaitStateLane(
                _lane.RunAsync(() =>
                {
                    if (_disposeTask is not null)
                        return _disposeTask;

                    Interlocked.Exchange(ref _disposed, 1);
                    ActorOwnership.OwnershipLost -= RunDeactivation;
                    _disposeTask = StartDetached(DisposeCoreAsync);
                    return _disposeTask;
                })
            )
        );
    }

    public void Dispose() => Task.Run(() => DisposeAsync().AsTask()).GetAwaiter().GetResult();

    private async Task DisposeCoreAsync()
    {
        await PauseBackgroundWorkCoreAsync(pauseActorOwnership: false).ConfigureAwait(false);
        await ActorOwnership.DisposeAsync().ConfigureAwait(false);
        _backgroundStop.Dispose();
        _backgroundDrainGate.Dispose();
    }

    internal ValueTask PauseBackgroundWorkAsync() =>
        PauseBackgroundWorkCoreAsync(pauseActorOwnership: true);

    internal void ResumeBackgroundWork()
    {
        var stopped = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (_disposed != 0 || !_backgroundStopping)
                    return null;
                if (_backgroundStop.IsCancellationRequested)
                {
                    var cancelled = _backgroundStop;
                    _backgroundStop = new CancellationTokenSource();
                    _backgroundStopping = false;
                    return cancelled;
                }
                _backgroundStopping = false;
                return null;
            })
        );
        stopped?.Dispose();
        AwaitStateLane(ActorOwnership.ResumeBackgroundWorkAsync());
    }

    internal void ResetGeneration()
    {
        AwaitStateLane(SpotLocations.ResetGenerationAsync());
        AwaitStateLane(ActorOwnership.ResetGenerationAsync());
    }

    private void RunDeactivation(Func<CancellationToken, ValueTask>? deactivate)
    {
        if (deactivate is null)
            return;
        var completion = deactivate(CancellationToken.None);
        _ = TryRunBackgroundAsync(_ => completion);
    }

    private async ValueTask PauseBackgroundWorkCoreAsync(bool pauseActorOwnership)
    {
        await _backgroundDrainGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var tasks = await _lane
                .RunAsync(() =>
                {
                    _backgroundStopping = true;
                    var currentStop = _backgroundStop;
                    currentStop.Cancel();
                    return _backgroundTasks.ToArray();
                })
                .ConfigureAwait(false);

            if (tasks.Length != 0)
                await Task.WhenAll(tasks).ConfigureAwait(false);
            if (pauseActorOwnership)
                await ActorOwnership.PauseBackgroundWorkAsync().ConfigureAwait(false);

            await _lane
                .RunAsync(() =>
                {
                    _backgroundTasks.RemoveWhere(static task => task.IsCompleted);
                    _backgroundStopping = true;
                })
                .ConfigureAwait(false);
        }
        finally
        {
            _backgroundDrainGate.Release();
        }
    }

    private void RemoveCompletedTasks()
    {
        AwaitStateLane(
            _lane.RunAsync(() => _backgroundTasks.RemoveWhere(static task => task.IsCompleted))
        );
    }

    internal async ValueTask<bool> TryRunBackgroundAsync(
        Func<CancellationToken, ValueTask> operation
    )
    {
        return await _lane
            .RunAsync(() =>
            {
                if (_disposed != 0 || _backgroundStopping)
                    return false;
                var stopToken = _backgroundStop.Token;
                var task = StartDetached(() =>
                    RunGuardedAsync(() => operation(stopToken), stopToken)
                );
                _backgroundTasks.Add(task);
                StartDetachedContinuation(task);
                return true;
            })
            .ConfigureAwait(false);
    }

    private Task StartDetached(Func<Task> operation)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(operation);
        using (ExecutionContext.SuppressFlow())
            return Task.Run(operation);
    }

    private void StartDetachedContinuation(Task task)
    {
        if (ExecutionContext.IsFlowSuppressed())
        {
            _ = task.ContinueWith(
                static (_, state) => ((ZLinkLocationLifecycle)state!).RemoveCompletedTasks(),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            return;
        }

        using (ExecutionContext.SuppressFlow())
            _ = task.ContinueWith(
                static (_, state) => ((ZLinkLocationLifecycle)state!).RemoveCompletedTasks(),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
    }

    private static async Task RunGuardedAsync(
        Func<ValueTask> operation,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await operation().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception exception)
        {
            ZLinkFrameworkDebugLog.SpotDiscovery($"location lifecycle error: {exception.Message}");
        }
    }
}
