using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkLocationRuntime
{
    internal Func<IReadOnlySet<object>, ValueTask>? DiscardExecutionsAsync { get; set; }

    internal Func<
        object,
        ZLinkAuthoritySnapshot,
        ValueTask
    >? ForgetDiscardedAuthorityAsync { get; set; }

    internal Action<Exception>? DiscardExecutionFailed { get; set; }

    private sealed record IsolationState(
        ZLinkProviderLocationRepository.IsolationScan Scan,
        long RenewalSequence,
        long AttemptNumber
    );

    private sealed class ActiveIsolationRenewal(
        long sequence,
        long attemptNumber,
        CancellationToken deadlineToken
    )
    {
        internal long Sequence { get; } = sequence;
        internal long AttemptNumber = attemptNumber;
        internal CancellationToken DeadlineToken { get; } = deadlineToken;
        internal bool Ended;
    }

    private static readonly AsyncLocal<ActiveIsolationRenewal?> CurrentIsolationRenewal = new();
    private long _isolationRenewalSequence;
    private ActiveIsolationRenewal? _activeIsolationRenewal;
    private readonly Dictionary<object, DiscardedExecution> _discardedExecutions = [];
    private readonly object _localDiscardLock = new();

    // In-flight creations have no registered execution in _discardedExecutions yet.
    private readonly Dictionary<string, List<TaskCompletionSource>> _pendingLocalDiscards = new(
        StringComparer.Ordinal
    );
    private int _pendingLocalDiscardCount;
    private int _activeDiscardedDetaches;
    private int _pendingDiscardTurns;
    private readonly HashSet<OwnerLeaseLostSubscription> _ownerLeaseLostListeners = [];

    internal IDisposable? TryRegisterLeaseLoss(
        long term,
        ZLinkAuthorityKey key,
        Action<IDisposable> callback
    )
    {
        var subscription = new OwnerLeaseLostSubscription(this, term, key, callback);
        lock (_localDiscardLock)
        {
            // Snapshot does not run the term-change callback while we hold this lock.
            if (_executionRight.Snapshot().Judgment.Term != term)
                return null;
            _ownerLeaseLostListeners.Add(subscription);
        }
        return subscription;
    }

    // Publish the old term's slots before another notification can reopen admission.
    private List<(Action<IDisposable> Notify, IDisposable Slot)> TakeLeaseLossListeners(
        long currentTerm
    )
    {
        lock (_localDiscardLock)
        {
            var pending = new List<(Action<IDisposable>, IDisposable)>(
                _ownerLeaseLostListeners.Count
            );
            foreach (var listener in _ownerLeaseLostListeners.ToArray())
            {
                if (listener.Term >= currentTerm)
                    continue;
                _ownerLeaseLostListeners.Remove(listener);
                pending.Add((listener.Notify, BeginLocalDiscard(listener.Key)));
            }
            return pending;
        }
    }

    private void NotifyOwnerLeaseLost(List<(Action<IDisposable> Notify, IDisposable Slot)> pending)
    {
        List<Exception>? failures = null;
        foreach (var (notify, slot) in pending)
        {
            try
            {
                notify(slot);
            }
            catch (Exception error)
            {
                slot.Dispose();
                (failures ??= []).Add(error);
            }
        }
        // A failing diagnostic callback must not strand another ID's slot.
        if (failures is not null)
            foreach (var failure in failures)
                DiscardExecutionFailed?.Invoke(failure);
    }

    private sealed class OwnerLeaseLostSubscription(
        ZLinkLocationRuntime runtime,
        long term,
        ZLinkAuthorityKey key,
        Action<IDisposable> callback
    ) : IDisposable
    {
        internal long Term => term;
        internal ZLinkAuthorityKey Key => key;
        internal Action<IDisposable> Notify => callback;

        public void Dispose()
        {
            lock (runtime._localDiscardLock)
                runtime._ownerLeaseLostListeners.Remove(this);
        }
    }

    private volatile IsolationState? _isolatedAuthorities;
    internal Func<IReadOnlySet<ZLinkAuthorityKey>, bool>? HasPendingIsolatedCreation { get; set; }

    internal int LocalDiscardSlotCount
    {
        get
        {
            lock (_localDiscardLock)
                return _pendingLocalDiscards.Count + Volatile.Read(ref _activeDiscardedDetaches);
        }
    }

    internal IDisposable BeginLocalDiscard(ZLinkAuthorityKey key)
    {
        var slot = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var keyValue = key.Value;
        lock (_localDiscardLock)
        {
            if (!_pendingLocalDiscards.TryGetValue(keyValue, out var entries))
            {
                entries = [];
                _pendingLocalDiscards.Add(keyValue, entries);
            }
            entries.Add(slot);
            _pendingLocalDiscardCount++;
        }
        return new LocalDiscardHandle(this, keyValue, slot);
    }

    internal ValueTask AwaitLocalDiscardAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    )
    {
        if (
            Volatile.Read(ref _pendingDiscardTurns) == 0
            && Volatile.Read(ref _activeDiscardedDetaches) == 0
            && Volatile.Read(ref _pendingLocalDiscardCount) == 0
        )
            return ValueTask.CompletedTask;
        return AwaitLocalDiscardCoreAsync(key, cancellationToken);
    }

    private async ValueTask AwaitLocalDiscardCoreAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    )
    {
        List<Task>? pending = null;
        lock (_localDiscardLock)
        {
            if (_pendingLocalDiscards.TryGetValue(key.Value, out var entries) && entries.Count > 0)
            {
                pending = new List<Task>(entries.Count);
                for (var i = 0; i < entries.Count; i++)
                    pending.Add(entries[i].Task);
            }
        }
        if (
            Volatile.Read(ref _pendingDiscardTurns) > 0
            || Volatile.Read(ref _activeDiscardedDetaches) > 0
        )
        {
            var registered = await _lane
                .RunAsync(() =>
                {
                    List<Task>? matches = null;
                    foreach (var entry in _discardedExecutions.Values)
                    {
                        if (
                            entry.Key is { } entryKey
                            && entryKey.Equals(key)
                            && !entry.LocalDetached.Task.IsCompleted
                        )
                        {
                            matches ??= [];
                            matches.Add(entry.LocalDetached.Task);
                        }
                    }
                    return matches;
                })
                .ConfigureAwait(false);
            if (registered is not null)
            {
                pending ??= [];
                pending.AddRange(registered);
            }
        }
        if (pending is null)
            return;
        for (var i = 0; i < pending.Count; i++)
            await pending[i].WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    internal ValueTask MarkLocalDetachedAsync(object execution, Exception? failure = null) =>
        Volatile.Read(ref _activeDiscardedDetaches) == 0
            ? ValueTask.CompletedTask
            : _lane.RunAsync(() =>
            {
                if (_discardedExecutions.TryGetValue(execution, out var entry))
                    CompleteLocalDetach(entry.LocalDetached, failure);
            });

    private TaskCompletionSource CreateLocalDetachSlot()
    {
        Interlocked.Increment(ref _activeDiscardedDetaches);
        return new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private void CompleteLocalDetach(TaskCompletionSource slot, Exception? failure = null)
    {
        var completed = failure is null ? slot.TrySetResult() : slot.TrySetException(failure);
        if (completed)
        {
            Interlocked.Decrement(ref _activeDiscardedDetaches);
            if (failure is not null)
                _ = slot.Task.Exception;
        }
    }

    private void CompleteLocalDetaches(TaskCompletionSource[] slots, Exception? failure = null)
    {
        for (var i = 0; i < slots.Length; i++)
            CompleteLocalDetach(slots[i], failure);
    }

    private sealed class LocalDiscardHandle(
        ZLinkLocationRuntime runtime,
        string key,
        TaskCompletionSource slot
    ) : IDisposable
    {
        private int _disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
                return;
            lock (runtime._localDiscardLock)
            {
                if (runtime._pendingLocalDiscards.TryGetValue(key, out var entries))
                {
                    if (entries.Remove(slot))
                        runtime._pendingLocalDiscardCount--;
                    if (entries.Count == 0)
                        runtime._pendingLocalDiscards.Remove(key);
                }
            }
            slot.TrySetResult();
        }
    }

    internal long CurrentIsolationRenewalSequence() => Volatile.Read(ref _isolationRenewalSequence);

    internal void EnsureAuthorityAvailable(ZLinkAuthorityKeyKind kind, string id)
    {
        if (_isolatedAuthorities is not { } isolated)
            return;
        var key =
            kind == ZLinkAuthorityKeyKind.Actor
                ? ZLinkAuthorityKeyCodec.EncodeActor(id)
                : ZLinkAuthorityKeyCodec.EncodeSpot(id);
        if (isolated.Scan.Keys.Contains(key))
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

    private static bool CreatedAfterRenewal(
        object execution,
        long renewalSequence,
        long attemptNumber
    ) =>
        (renewalSequence > 0 && ExecutionCreatedAtRenewal(execution) >= renewalSequence)
        || (attemptNumber > 0 && ExecutionCreatedAttempt(execution) >= attemptNumber);

    private static long ExecutionCreatedAtRenewal(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => actor.IsolationCreationRenewal,
            ZLinkSpotActivation spot => spot.IsolationCreationRenewal,
            _ => 0,
        };

    private static long ExecutionTerm(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => actor.ExecutionTerm
            == ZLinkActorRuntimeState.NoExecutionTerm
                ? long.MaxValue
                : actor.ExecutionTerm,
            ZLinkSpotActivation spot => spot.ExecutionTerm,
            _ => long.MaxValue,
        };

    private static long ExecutionCreatedAttempt(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => actor.CreatedAttempt,
            ZLinkSpotActivation spot => spot.CreatedAttempt,
            _ => 0,
        };

    private bool CanApplyIsolationScanOnLane(
        ActiveIsolationRenewal? renewal,
        CancellationToken cancellationToken
    ) =>
        !cancellationToken.IsCancellationRequested
        && (
            renewal is null
                ? _activeIsolationRenewal is null
                : !Volatile.Read(ref renewal.Ended)
                    && !renewal.DeadlineToken.IsCancellationRequested
                    && ReferenceEquals(_activeIsolationRenewal, renewal)
        );

    private bool IsIsolated(object execution) =>
        _isolatedAuthorities is { } isolated
        && ExecutionAuthority(execution) is { } key
        && isolated.Scan.Keys.Contains(key)
        && !CreatedAfterRenewal(execution, isolated.RenewalSequence, isolated.AttemptNumber);

    // Publish the admission decision on the state lane before the lease is written.
    // Only the current renewal applies its scan, and objects registered after that
    // renewal started remain open while their acknowledgments wait for a later scan.
    // The lease never waits for local disposal: a key whose disposal is still running or
    // failed is returned, and its acknowledgment is left to a later heartbeat.
    private async ValueTask<IReadOnlySet<ZLinkAuthorityKey>> CloseIsolatedExecutionsAsync(
        ZLinkProviderLocationRepository.IsolationScan scan,
        CancellationToken cancellationToken
    )
    {
        var keys = scan.Keys;
        var renewal = CurrentIsolationRenewal.Value;
        var applied = await _lane
            .RunAsync<(
                bool Applied,
                IReadOnlySet<ZLinkAuthorityKey>? Keys,
                HashSet<ZLinkAuthorityKey>? Unfinished
            )>(() =>
            {
                if (!CanApplyIsolationScanOnLane(renewal, cancellationToken))
                    return (false, null, null);
                if (keys.Count == 0 && _isolatedAuthorities is null)
                    return (true, keys, []);
                var active = CaptureExecutions?.Invoke() ?? new HashSet<object>();
                var deferred = new HashSet<ZLinkAuthorityKey>();
                var attemptNumber = renewal is null ? 0 : Volatile.Read(ref renewal.AttemptNumber);
                if (keys.Count != 0 && renewal is not null)
                    foreach (var execution in active)
                        if (
                            ExecutionAuthority(execution) is { } key
                            && keys.Contains(key)
                            && CreatedAfterRenewal(execution, renewal.Sequence, attemptNumber)
                        )
                            deferred.Add(key);
                var effective =
                    deferred.Count == 0
                        ? keys
                        : keys.Where(key => !deferred.Contains(key)).ToHashSet();
                var nextScan =
                    effective.Count == 0 ? null
                    : ReferenceEquals(effective, keys) ? scan
                    : scan with { Keys = effective };
                _isolatedAuthorities = nextScan is null
                    ? null
                    : new IsolationState(nextScan, renewal?.Sequence ?? 0, attemptNumber);
                if (effective.Count != 0)
                {
                    var failed = _discardedExecutions
                        .Where(item =>
                            item.Value.Key is { } key
                            && effective.Contains(key)
                            && item.Value.LocalCompletion.IsFaulted
                        )
                        .Select(item => item.Key)
                        .ToHashSet();
                    foreach (var execution in failed)
                        _discardedExecutions.Remove(execution);
                    DiscardExecutionsOnLane(active.Where(IsIsolated).ToHashSet());
                }
                var unfinished = _discardedExecutions
                    .Values.Where(item =>
                        item.Key is { } key
                        && effective.Contains(key)
                        && !item.LocalCompletion.IsCompletedSuccessfully
                    )
                    .Select(item => item.Key!.Value)
                    .ToHashSet();
                unfinished.UnionWith(deferred);
                return (true, effective, unfinished);
            })
            .ConfigureAwait(false);
        if (!applied.Applied)
            throw new OperationCanceledException(
                "The isolation scan does not belong to the active owner lease renewal.",
                cancellationToken
            );
        cancellationToken.ThrowIfCancellationRequested();
        var effectiveKeys = applied.Keys!;
        var unfinishedKeys = applied.Unfinished!;
        if (effectiveKeys.Count == 0)
            return unfinishedKeys;
        if (_store.AuthorityInvalidatedAsync is { } invalidate)
            foreach (var key in effectiveKeys)
                await invalidate(key).ConfigureAwait(false);
        if (HasPendingIsolatedCreation is { } pending)
            foreach (var key in effectiveKeys)
                if (
                    !unfinishedKeys.Contains(key) && pending(new HashSet<ZLinkAuthorityKey> { key })
                )
                    unfinishedKeys.Add(key);
        return unfinishedKeys;
    }

    private sealed class LocalDetachGroup(ZLinkLocationRuntime owner)
    {
        private readonly object _gate = new();
        private readonly List<TaskCompletionSource> _slots = [];

        internal TaskCompletionSource Add()
        {
            var slot = owner.CreateLocalDetachSlot();
            lock (_gate)
                _slots.Add(slot);
            return slot;
        }

        internal void CompleteAll(Exception? failure = null)
        {
            TaskCompletionSource[] slots;
            lock (_gate)
                slots = _slots.ToArray();
            owner.CompleteLocalDetaches(slots, failure);
        }
    }

    private sealed record DiscardedExecution(
        ZLinkAuthorityKey? Key,
        object? Parent,
        Task<ZLinkAuthoritySnapshot?> Snapshot,
        Task LocalCompletion,
        TaskCompletionSource LocalDetached,
        LocalDetachGroup DetachGroup
    );

    internal async ValueTask DiscardExecutionsAndWaitAsync(IReadOnlySet<object> executions)
    {
        var completions = await _lane
            .RunAsync(() =>
            {
                DiscardExecutionsOnLane(executions);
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
                var parentEntry = _discardedExecutions[parent];
                var completion = parentEntry.LocalCompletion;
                var detachGroup = parentEntry.DetachGroup;
                var captured = members
                    .Where(item => !_discardedExecutions.ContainsKey(item))
                    .Select(CaptureDiscardedExecutionOnLane)
                    .ToArray();
                foreach (var item in captured)
                    _discardedExecutions.Add(
                        item.Execution,
                        new DiscardedExecution(
                            item.Key,
                            item.Parent,
                            item.Snapshot,
                            completion,
                            detachGroup.Add(),
                            detachGroup
                        )
                    );
                ExecutionsDiscarded?.Invoke(members);
                return captured.Select(item => item.Snapshot).ToArray();
            })
            .ConfigureAwait(false);
        await Task.WhenAll(snapshots).ConfigureAwait(false);
    }

    private void DiscardExecutionsOnLane(
        IReadOnlySet<object> executions,
        long? onlyBeforeTerm = null
    )
    {
        var discarded = new HashSet<object>(
            onlyBeforeTerm is { } term
                ? executions.Where(execution => ExecutionTerm(execution) < term)
                : executions
        );
        if (discarded.Count == 0)
            return;
        foreach (
            var member in (
                CaptureExecutions?.Invoke() ?? new HashSet<object>()
            ).OfType<ZLinkActorRuntimeState>()
        )
            if (member.Activation is { } parent && discarded.Contains(parent))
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
        var detachGroup = new LocalDetachGroup(this);
        var localDetaches = new TaskCompletionSource[snapshots.Length];
        for (var i = 0; i < snapshots.Length; i++)
            localDetaches[i] = detachGroup.Add();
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
        for (var i = 0; i < snapshots.Length; i++)
        {
            var item = snapshots[i];
            _discardedExecutions.Add(
                item.Execution,
                new DiscardedExecution(
                    item.Key,
                    item.Parent,
                    item.Snapshot,
                    localCompletion,
                    localDetaches[i],
                    detachGroup
                )
            );
        }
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
                    DetachGroup = detachGroup,
                };

        async Task DiscardLocalAsync()
        {
            Exception? failure = null;
            try
            {
                await Task.WhenAll(snapshots.Select(item => item.Snapshot)).ConfigureAwait(false);
                if (DiscardExecutionsAsync is { } dispose)
                    await dispose(discarded).ConfigureAwait(false);
            }
            catch (Exception error)
            {
                failure = error;
                throw;
            }
            finally
            {
                detachGroup.CompleteAll(failure);
            }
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
                    && (
                        !TryGetLiveOwnerToken(out var owner)
                        || !await _store
                            .CleanupDiscardedAuthorityAsync(key, snapshot, owner, cancellationToken)
                            .AsTask()
                            .WaitAsync(cancellationToken)
                            .ConfigureAwait(false)
                    )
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
                .RunAsync(() => _discardedExecutions.Remove(execution))
                .ConfigureAwait(false);
        }
    }
}
