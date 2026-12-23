using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

internal enum ZLinkExecutionDiscardReason
{
    LeaseExpired,
    RetentionLimit,
    OwnerChanged,
    AuthorityIsolated,
}

internal sealed partial class ZLinkLocationRuntime
{
    internal Func<IReadOnlySet<object>, ValueTask>? DiscardExecutionsAsync { get; set; }

    internal Func<
        object,
        ZLinkAuthoritySnapshot,
        ValueTask
    >? ForgetDiscardedAuthorityAsync { get; set; }

    internal Action<Exception>? DiscardExecutionFailed { get; set; }

    /// <summary>
    /// Reports the reason and the Actor and Spot counts of one discard. Runs on the state lane.
    /// </summary>
    internal Action<ZLinkExecutionDiscardReason, int, int>? ReportDiscardedExecutions { get; set; }

    private readonly Dictionary<object, DiscardedExecution> _discardedExecutions = [];
    private volatile ZLinkProviderLocationRepository.IsolationScan? _isolatedAuthorities;
    internal Func<IReadOnlySet<ZLinkAuthorityKey>, bool>? HasPendingIsolatedCreation { get; set; }

    internal void EnsureAuthorityAvailable(ZLinkAuthorityKeyKind kind, string id)
    {
        if (_isolatedAuthorities is not { } isolated)
            return;
        var key =
            kind == ZLinkAuthorityKeyKind.Actor
                ? ZLinkAuthorityKeyCodec.EncodeActor(id)
                : ZLinkAuthorityKeyCodec.EncodeSpot(id);
        if (isolated.Keys.Contains(key))
            throw ZLinkLocationStoreFailure.IsolatedAuthority(key);
    }

    private static ZLinkAuthorityKey? ExecutionAuthority(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => ZLinkActorAuthorityPayloadCodec.AuthorityKey(
                actor.ActorId
            ),
            ZLinkSpotActivation spot when spot.SpotKind != ZLinkSpotKind.Entry =>
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spot.SpotId),
            _ => null,
        };

    private bool IsIsolated(object execution) =>
        _isolatedAuthorities is { } isolated
        && ExecutionAuthority(execution) is { } key
        && isolated.Keys.Contains(key);

    // Publish the admission decision on the state lane, then await local disposal outside it.
    // An earlier heartbeat may already have fenced an execution whose disposal is still running.
    private async ValueTask CloseIsolatedExecutionsAsync(
        ZLinkProviderLocationRepository.IsolationScan scan,
        CancellationToken cancellationToken
    )
    {
        var keys = scan.Keys;
        if (keys.Count == 0 && _isolatedAuthorities is null)
            return;
        var completions = await _lane
            .RunAsync(() =>
            {
                _isolatedAuthorities = keys.Count == 0 ? null : scan;
                if (keys.Count != 0)
                {
                    var failed = _discardedExecutions
                        .Where(item =>
                            item.Value.Key is { } key
                            && keys.Contains(key)
                            && item.Value.LocalCompletion.IsFaulted
                        )
                        .Select(item => item.Key)
                        .ToHashSet();
                    foreach (var execution in failed)
                        _discardedExecutions.Remove(execution);
                    if (CaptureExecutions is { } capture)
                        DiscardExecutionsOnLane(
                            capture().Where(IsIsolated).ToHashSet(),
                            ZLinkExecutionDiscardReason.AuthorityIsolated,
                            retried: failed
                        );
                }
                return _discardedExecutions
                    .Values.Where(item => item.Key is { } key && keys.Contains(key))
                    .Select(item => item.LocalCompletion)
                    .ToArray();
            })
            .ConfigureAwait(false);
        await Task.WhenAll(completions).WaitAsync(cancellationToken).ConfigureAwait(false);
        if (_store.AuthorityObservedAsync is { } observe)
            foreach (var key in keys)
                await observe(key, null).ConfigureAwait(false);
        if (keys.Count != 0 && HasPendingIsolatedCreation?.Invoke(keys) == true)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "An isolated Spot still has a creation or relocation in progress."
            );
    }

    private sealed record DiscardedExecution(
        ZLinkAuthorityKey? Key,
        object? Parent,
        Task<ZLinkAuthoritySnapshot?> Snapshot,
        Task LocalCompletion
    );

    // Runs in the lane turn that drops the ended owner token, before the next claim is submitted.
    // Every record of this host names that token, so only the objects that recovery rebinds to the
    // new token stay (location runtime §5.1). An object that is being created, whose Close is
    // committed or that the relocation flow owns settles in its own lifecycle; a relocated object
    // passes ReopenRelocatedAsync when it settles on this host.
    private void DiscardReplacedOwnerExecutionsOnLane()
    {
        var outage = GetHealthSnapshot().StoreOutage;
        if (outage is { Discarded: true })
            outage = null;
        outage?.RequireReplacement();
        DiscardExecutionsOnLane(
            (CaptureExecutions?.Invoke() ?? new HashSet<object>())
                .Where(execution =>
                    outage?.Executions.Contains(execution) != true
                    && ExecutionAuthority(execution) is not null
                    && !HasEnded(execution)
                    && !IsCreatingOrRelocating(execution)
                )
                .ToHashSet(),
            ZLinkExecutionDiscardReason.LeaseExpired
        );
    }

    private static bool IsCreatingOrRelocating(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => actor.Actor is null
                || actor is { IsDispatchBlocked: true, IsTeardownPending: false }
                || actor.Handoff.BlocksLocalDispatch
                || actor.Activation is { } parent && IsCreatingOrRelocating(parent),
            ZLinkSpotActivation spot => spot._serial.IsPreparing
                || spot is { IsRelocationLifecycleOwned: true, HasClosingSeal: false },
            _ => false,
        };

    /// <summary>
    /// Opens an object whose relocation settled on this host. When its record still names an owner
    /// token that was replaced meanwhile, the object is fenced first, so the work that the reopen
    /// hands back ends with NotFound, and it is discarded afterwards. The second check covers a
    /// token that is replaced while the object opens.
    /// </summary>
    internal async ValueTask ReopenRelocatedAsync(object execution, Func<ValueTask> reopen)
    {
        var executions = new HashSet<object> { execution };
        var recorded = await ReadRecordAsync().ConfigureAwait(false);
        var (reopens, fenced) = await _lane
            .RunAsync(() =>
            {
                // The discard of its Spot already owns this Actor and the work it held.
                if (
                    execution is ZLinkActorRuntimeState
                    && _discardedExecutions.ContainsKey(execution)
                )
                    return (false, false);
                var replaced = IsOwnerReplacedOnLane(execution, recorded);
                if (replaced)
                    ExecutionsDiscarded?.Invoke(executions);
                return (true, replaced);
            })
            .ConfigureAwait(false);
        if (!reopens)
            return;
        try
        {
            await reopen().ConfigureAwait(false);
        }
        finally
        {
            var settled = await ReadRecordAsync().ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    if (fenced || IsOwnerReplacedOnLane(execution, settled))
                        DiscardExecutionsOnLane(
                            executions,
                            ZLinkExecutionDiscardReason.LeaseExpired
                        );
                })
                .ConfigureAwait(false);
        }

        async ValueTask<ZLinkAuthoritySnapshot?> ReadRecordAsync() =>
            ReadPreservedAuthorityAsync is { } read
                ? await read(execution).ConfigureAwait(false)
                : null;
    }

    // Without a heartbeat this host is stopping and released its token itself.
    private bool IsOwnerReplacedOnLane(object execution, ZLinkAuthoritySnapshot? recorded) =>
        recorded is not null
        && _heartbeatCts is not null
        && recorded.OwnerLeaseGeneration != _ownerToken?.LeaseGeneration
        && !(
            GetHealthSnapshot().StoreOutage is { Discarded: false } outage
            && outage.Executions.Contains(execution)
        );

    internal async ValueTask DiscardExecutionsAndWaitAsync(IReadOnlySet<object> executions)
    {
        var completions = await _lane
            .RunAsync(() =>
            {
                DiscardExecutionsOnLane(executions, ZLinkExecutionDiscardReason.OwnerChanged);
                return executions
                    .Where(_discardedExecutions.ContainsKey)
                    .Select(item => _discardedExecutions[item].LocalCompletion)
                    .ToArray();
            })
            .ConfigureAwait(false);
        await Task.WhenAll(completions).ConfigureAwait(false);
    }

    private (
        object Execution,
        object? Parent,
        ZLinkAuthorityKey? Key,
        Task<ZLinkAuthoritySnapshot?> Snapshot
    ) CaptureDiscardedExecutionOnLane(object execution) =>
        (
            execution,
            (execution as ZLinkActorRuntimeState)?.Activation,
            ExecutionAuthority(execution),
            ReadPreservedAuthorityAsync?.Invoke(execution).AsTask()
                ?? Task.FromResult<ZLinkAuthoritySnapshot?>(null)
        );

    internal async ValueTask CaptureDiscardedMembersAsync(
        object parent,
        IReadOnlySet<object> members
    )
    {
        var snapshots = await _lane
            .RunAsync(() =>
            {
                var completion = _discardedExecutions[parent].LocalCompletion;
                var captured = members
                    .Where(item => !_discardedExecutions.ContainsKey(item))
                    .Select(CaptureDiscardedExecutionOnLane)
                    .ToArray();
                foreach (var item in captured)
                    _discardedExecutions.Add(
                        item.Execution,
                        new DiscardedExecution(item.Key, item.Parent, item.Snapshot, completion)
                    );
                ExecutionsDiscarded?.Invoke(members);
                return captured.Select(item => item.Snapshot).ToArray();
            })
            .ConfigureAwait(false);
        await Task.WhenAll(snapshots).ConfigureAwait(false);
    }

    private void DiscardExecutionsOnLane(
        IReadOnlySet<object> executions,
        ZLinkExecutionDiscardReason reason,
        IReadOnlySet<object>? retried = null
    )
    {
        var discarded = new HashSet<object>(executions);
        foreach (
            var member in (
                CaptureExecutions?.Invoke() ?? new HashSet<object>()
            ).OfType<ZLinkActorRuntimeState>()
        )
            if (member.Activation is { } parent && executions.Contains(parent))
                discarded.Add(member);
        var snapshots = discarded
            .Where(item => !_discardedExecutions.ContainsKey(item))
            .Select(CaptureDiscardedExecutionOnLane)
            .ToArray();
        if (snapshots.Length == 0)
            return;
        // Publish the terminal fence immediately; local resources remain until the captured
        // authority and the existing disposal continuation have both completed.
        ExecutionsDiscarded?.Invoke(discarded);
        // A retry of a failed local disposal repeats a discard that was already reported.
        var reported = snapshots.Where(item => retried?.Contains(item.Execution) != true).ToArray();
        var actors = reported.Count(item => item.Execution is ZLinkActorRuntimeState);
        if (reported.Length != 0)
            ReportDiscardedExecutions?.Invoke(reason, actors, reported.Length - actors);
        var localCompletion = ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(() =>
            Task.Run(DiscardLocalAsync)
        );
        _ = localCompletion.ContinueWith(
            task =>
            {
                var error = task.Exception!;
                RecordStoreFailure(error.Message);
                DiscardExecutionFailed?.Invoke(error);
            },
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default
        );
        foreach (var item in snapshots)
            _discardedExecutions.Add(
                item.Execution,
                new DiscardedExecution(item.Key, item.Parent, item.Snapshot, localCompletion)
            );
        var retriedParents = snapshots.Select(item => item.Execution).ToHashSet();
        foreach (var execution in discarded)
            if (
                _discardedExecutions.TryGetValue(execution, out var discardedExecution)
                && discardedExecution.Parent is { } parent
                && retriedParents.Contains(parent)
                && discardedExecution.LocalCompletion.IsFaulted
            )
                _discardedExecutions[execution] = discardedExecution with
                {
                    LocalCompletion = localCompletion,
                };

        async Task DiscardLocalAsync()
        {
            await Task.WhenAll(snapshots.Select(item => item.Snapshot)).ConfigureAwait(false);
            if (DiscardExecutionsAsync is { } dispose)
                await dispose(discarded).ConfigureAwait(false);
        }
    }

    internal static bool IsExpectedDiscardTransportShutdown(
        ZLinkFrameworkException error,
        CancellationToken generationShutdown
    ) =>
        error.Kind == ZLinkFrameworkErrorKind.ShuttingDown
        && generationShutdown.IsCancellationRequested;

    internal async ValueTask DrainDiscardedLocalExecutionsAsync(CancellationToken cancellationToken)
    {
        var completions = await _lane
            .RunAsync(() =>
                _discardedExecutions
                    .Values.Select(item => item.LocalCompletion)
                    .Distinct()
                    .ToArray()
            )
            .ConfigureAwait(false);
        ZLinkStateLane.ObserveWork("discard-drain-snapshot");
        await Task.WhenAll(completions).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask CleanupDiscardedExecutionsAsync(CancellationToken cancellationToken)
    {
        var pending = await _lane
            .RunAsync(() => _discardedExecutions.ToArray())
            .ConfigureAwait(false);
        foreach (
            var (execution, discarded) in pending.OrderBy(item => item.Key is ZLinkSpotActivation)
        )
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!discarded.LocalCompletion.IsCompletedSuccessfully)
                continue;
            if (
                execution is ZLinkSpotActivation
                && await _lane
                    .RunAsync(() =>
                        _discardedExecutions.Values.Any(item =>
                            ReferenceEquals(item.Parent, execution)
                        )
                    )
                    .ConfigureAwait(false)
            )
                continue;
            var snapshot = await discarded.Snapshot.ConfigureAwait(false);
            try
            {
                if (
                    !IsIsolated(execution)
                    && snapshot is not null
                    && discarded.Key is { } key
                    && !await _store
                        .CleanupDiscardedAuthorityAsync(
                            key,
                            snapshot,
                            await GetOwnerTokenAsync().ConfigureAwait(false),
                            cancellationToken
                        )
                        .AsTask()
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false)
                )
                    continue;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception error)
                when (error is TimeoutException or OperationCanceledException
                    || error
                        is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                )
            {
                continue;
            }
            if (snapshot is not null && ForgetDiscardedAuthorityAsync is { } forget)
                await forget(execution, snapshot).ConfigureAwait(false);
            await _lane
                .RunAsync(() =>
                {
                    _discardedExecutions.Remove(execution);
                    GetHealthSnapshot().StoreOutage?.CompleteExecution(execution);
                })
                .ConfigureAwait(false);
        }
    }
}
