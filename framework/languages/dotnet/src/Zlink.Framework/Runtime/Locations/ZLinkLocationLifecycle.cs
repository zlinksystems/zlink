using Zlink.Framework.Runtime.Execution;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Owns the location lifecycle subdomains for this runtime and routes
/// ownership-loss events to the subdomain that tracks the affected row kind.
/// </summary>
internal sealed class ZLinkLocationLifecycle : IAsyncDisposable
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
        _runtime.OwnershipLost += OnOwnershipLost;
        ActorOwnership = new ZLinkActorOwnershipCoordinator(runtime, resolver);
        ActorOwnership.OwnershipLost += RunDeactivation;
        SpotLocations = new ZLinkSpotLocationLifecycle(runtime);
        runtime.CaptureRecoveryAuthoritiesAsync = async episode =>
        {
            await ActorOwnership.CaptureRecoveryAuthoritiesAsync(episode).ConfigureAwait(false);
            await SpotLocations.CaptureRecoveryAuthoritiesAsync(episode).ConfigureAwait(false);
        };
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
                ZLinkSpotActivation spot => ForgetDiscardedSpotAsync(spot, snapshot),
                _ => ValueTask.CompletedTask,
            };
        runtime.ApplyRecoveredAuthorityAsync = (execution, snapshot) =>
            execution switch
            {
                ZLinkActorRuntimeState actor => ActorOwnership.UpdateTrackedSnapshotAsync(
                    actor.RuntimeActorId,
                    snapshot
                ),
                ZLinkSpotActivation spot => SpotLocations.ApplyRecoveredAuthorityAsync(
                    spot,
                    snapshot
                ),
                _ => ValueTask.CompletedTask,
            };
    }

    private async ValueTask ForgetDiscardedSpotAsync(
        ZLinkSpotActivation spot,
        ZLinkAuthoritySnapshot snapshot
    )
    {
        await SpotLocations
            .ForgetTrackedAsync(spot.RuntimeSpotId, snapshot.ObjectGeneration)
            .ConfigureAwait(false);
        spot.DeleteReleasedFirstMessage(snapshot);
    }

    internal ZLinkActorOwnershipCoordinator ActorOwnership { get; }

    internal ZLinkSpotLocationLifecycle SpotLocations { get; }

    internal ZLinkLocationOwnerToken OwnerToken => _runtime.AdmissionOwnerToken;

    internal bool IsOwnerAdmissionOpen => _runtime.IsOwnerAdmissionOpen;

    internal void EnsureOwnerAdmissionOpen() => _runtime.EnsureOwnerAdmissionOpen();

    internal void EnsureSpotAvailable(string id) =>
        _runtime.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Spot, id);

    internal void EnsureRelocationAdmissionOpen() => _runtime.EnsureRelocationAdmissionOpen();

    /// <summary>
    /// Location runtime §10: a relocation target keeps its staging and
    /// resubmits its authority CAS only while this owner lease is still valid.
    /// </summary>
    internal bool IsOwnerLeaseValid(ZLinkLocationOwnerToken owner) =>
        IsOwnerAdmissionOpen && _runtime.AdmissionOwnerToken == owner;

    internal ValueTask<TimeSpan?> GetOwnerAdmissionDeadlineAsync(
        ZLinkLocationOwnerToken owner,
        TimeProvider clock
    ) => _runtime.GetOwnerAdmissionDeadlineAsync(owner, clock);

    /// <summary>
    /// Whether this owner lease is over. A lease whose admission deadline passed can still be
    /// renewed and is not.
    /// </summary>
    internal async ValueTask<bool> HasOwnerLeaseEndedAsync(ZLinkLocationOwnerToken owner) =>
        await GetOwnerAdmissionDeadlineAsync(owner, TimeProvider.System).ConfigureAwait(false)
            is null;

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
                    _runtime.OwnershipLost -= OnOwnershipLost;
                    ActorOwnership.OwnershipLost -= RunDeactivation;
                    _disposeTask = StartDetached(DisposeCoreAsync);
                    return _disposeTask;
                })
            )
        );
    }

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

    private void OnOwnershipLost(ZLinkLocationKind kind, string canonicalKey)
    {
        if (kind == ZLinkLocationKind.Spot)
            RunDeactivation(
                AwaitStateLane(SpotLocations.TakeOwnershipLostDeactivationAsync(canonicalKey))
            );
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
