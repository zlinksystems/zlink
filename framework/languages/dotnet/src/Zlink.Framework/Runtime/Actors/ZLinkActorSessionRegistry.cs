using Microsoft.Extensions.DependencyInjection;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorSessionRegistry(
    IServiceProvider? services = null,
    Action<string>? handoffDiagnostic = null,
    TimeSpan? sessionBindingTombstoneRetention = null,
    ZLinkStateLane? lane = null,
    TimeProvider? timeProvider = null,
    (TimeSpan MessageFollow, TimeSpan RequestTimeout)? sourceMembershipTiming = null
)
{
    private readonly ZLinkStateLane _lane = lane ?? new();
    private readonly ZLinkLocationRuntime? _locations =
        services?.GetService<ZLinkLocationRuntime>();
    private readonly Dictionary<ZLinkActorId, ZLinkActorRuntimeState> _states = [];
    private readonly Dictionary<
        SourceMembershipKey,
        SourceMembershipEntry
    > _matchableSourceMembershipNotices = [];
    private readonly Dictionary<
        SourceMembershipNotice,
        SourceMembershipEntry
    > _receivedSourceMembershipNotices = new(ReferenceEqualityComparer.Instance);

    internal sealed record SourceMembershipNotice(
        (string ActorId, ulong ObjectGeneration) ActorRef,
        (string SpotId, ulong ObjectGeneration) PreviousMembership,
        ulong PreviousAuthorityOwnerGeneration,
        RoutingId TargetNodeRid,
        ulong TargetNodeGeneration,
        IZLinkActor Actor,
        ZLinkSpotActivation? UserSpot,
        ZLinkEntrySpotActivation? EntrySpot,
        TimeSpan JoinDeadline = default
    )
    {
        internal SourceMembershipKey Key =>
            new(TargetNodeRid, TargetNodeGeneration, ActorRef, PreviousMembership);
    }

    internal readonly record struct SourceMembershipKey(
        RoutingId Sender,
        ulong Generation,
        (string ActorId, ulong ObjectGeneration) Actor,
        (string SpotId, ulong ObjectGeneration) PreviousMembership
    );

    internal readonly record struct SourceMembershipReceipt(
        SourceMembershipKey Key,
        ulong AuthorityOwnerGeneration,
        TimeSpan ArrivedAt
    );

    private sealed class SourceMembershipEntry(
        SourceMembershipNotice notice,
        SourceMembershipPhase phase,
        TaskCompletionSource<SourceMembershipReceipt?>? receipt
    )
    {
        internal SourceMembershipNotice Notice { get; } = notice;
        internal SourceMembershipPhase Phase { get; set; } = phase;
        internal ITimer? Expiration { get; set; }
        internal TaskCompletionSource<SourceMembershipReceipt?>? Receipt { get; } = receipt;
    }

    private enum SourceMembershipPhase
    {
        AwaitingSettlement,
        Received,
        Committed,
    }

    internal async ValueTask<Action> RegisterSourceMembershipNoticeAsync(
        SourceMembershipNotice notice
    )
    {
        await RegisterMatchableSourceMembershipNoticeAsync(notice).ConfigureAwait(false);
        return CreateSourceMembershipRelease(notice);
    }

    internal ValueTask SealSourceMembershipNoticeAsync(
        SourceMembershipNotice notice,
        ZLinkActorHandoffState handoff,
        IDisposable shutdownToken
    )
    {
        var receipt = new TaskCompletionSource<SourceMembershipReceipt?>(
            TaskCreationOptions.RunContinuationsAsynchronously
        );
        return handoff.SealCaptureAsync(
            shutdownToken,
            CreateSourceMembershipRelease(notice),
            () => RegisterMatchableSourceMembershipNoticeAsync(notice, receipt)
        );
    }

    private ValueTask RegisterMatchableSourceMembershipNoticeAsync(
        SourceMembershipNotice notice,
        TaskCompletionSource<SourceMembershipReceipt?>? receipt = null
    ) =>
        _lane.RunAsync(() =>
            StoreMatchableSourceMembershipNotice(
                notice,
                SourceMembershipPhase.AwaitingSettlement,
                receipt
            )
        );

    private Action CreateSourceMembershipRelease(SourceMembershipNotice notice)
    {
        var registered = new WeakReference<SourceMembershipNotice>(notice);
        return () =>
            _lane.TryPost(() =>
            {
                if (
                    registered.TryGetTarget(out var expected)
                    && FindSourceMembershipNotice(expected) is { } entry
                )
                    RemoveSourceMembershipNotice(entry);
            });
    }

    internal ValueTask<(
        bool Matched,
        SourceMembershipNotice? Ready
    )> ReceiveSourceMembershipNoticeAsync(
        RoutingId sender,
        ulong senderGeneration,
        Pb.ActorLeft command
    ) =>
        _lane.RunAsync<(bool, SourceMembershipNotice?)>(() =>
        {
            var key = new SourceMembershipKey(
                sender,
                senderGeneration,
                (command.ActorId, command.ActorObjectGeneration),
                (command.PreviousMembershipSpotId, command.PreviousMembershipSpotObjectGeneration)
            );
            if (
                !_matchableSourceMembershipNotices.TryGetValue(key, out var entry)
                || command.CurrentAuthorityOwnerGeneration
                    <= entry.Notice.PreviousAuthorityOwnerGeneration
            )
                return (false, null);

            var result = ObserveSourceMembership(entry, SourceMembershipPhase.Received);
            if (entry.Receipt is { } receipt)
            {
                // The sealed capture now owns this receipt until source settlement.
                entry.Expiration?.Dispose();
                entry.Expiration = null;
                receipt.TrySetResult(
                    new(
                        key,
                        command.CurrentAuthorityOwnerGeneration,
                        (timeProvider ?? TimeProvider.System).GetElapsedTime(0)
                    )
                );
            }
            return result;
        });

    internal ValueTask<SourceMembershipNotice?> ConfirmSourceMembershipCommitAsync(
        SourceMembershipNotice notice
    ) =>
        _lane.RunAsync<SourceMembershipNotice?>(() =>
            FindSourceMembershipNotice(notice) is { } entry
                ? ObserveSourceMembership(entry, SourceMembershipPhase.Committed).Ready
                : null
        );

    private (bool Matched, SourceMembershipNotice? Ready) ObserveSourceMembership(
        SourceMembershipEntry entry,
        SourceMembershipPhase observed
    )
    {
        if (entry.Phase == observed)
            return (false, null);
        if (entry.Phase == SourceMembershipPhase.AwaitingSettlement)
        {
            if (observed == SourceMembershipPhase.Committed)
                StoreMatchableSourceMembershipNotice(entry.Notice, observed);
            else
            {
                // Settlement owns the received notice from here.
                _matchableSourceMembershipNotices.Remove(entry.Notice.Key);
                entry.Phase = observed;
                _receivedSourceMembershipNotices.Add(entry.Notice, entry);
            }
            return (true, null);
        }

        RemoveSourceMembershipNotice(entry);
        return (true, entry.Notice);
    }

    internal ValueTask<Task<SourceMembershipReceipt?>?> ObserveSourceMembershipReceiptAsync(
        SourceMembershipNotice notice
    ) => _lane.RunAsync(() => FindSourceMembershipNotice(notice)?.Receipt?.Task);

    // Posted like expiry and retirement: a closed registry already dropped its notices, so
    // discarding never throws over the settlement outcome or stop failure being reported.
    internal void DiscardSourceMembershipNotice(SourceMembershipNotice notice) =>
        _lane.TryPost(() =>
        {
            if (FindSourceMembershipNotice(notice) is { } entry)
                RemoveSourceMembershipNotice(entry);
        });

    internal ValueTask<int> CountSourceMembershipNoticesAsync() =>
        _lane.RunAsync(() =>
            _matchableSourceMembershipNotices.Count + _receivedSourceMembershipNotices.Count
        );

    private SourceMembershipEntry? FindSourceMembershipNotice(SourceMembershipNotice notice)
    {
        if (_receivedSourceMembershipNotices.TryGetValue(notice, out var received))
            return received;
        return
            _matchableSourceMembershipNotices.TryGetValue(notice.Key, out var current)
            && ReferenceEquals(current.Notice, notice)
            ? current
            : null;
    }

    private void StoreMatchableSourceMembershipNotice(
        SourceMembershipNotice notice,
        SourceMembershipPhase phase,
        TaskCompletionSource<SourceMembershipReceipt?>? receipt = null
    )
    {
        var key = notice.Key;
        var entry = new SourceMembershipEntry(notice, phase, receipt);
        if (sourceMembershipTiming is { } timing)
        {
            var clock = timeProvider ?? TimeProvider.System;
            var joinRemaining = notice.JoinDeadline - clock.GetElapsedTime(0);
            var retained =
                joinRemaining > timing.MessageFollow ? joinRemaining : timing.MessageFollow;
            entry.Expiration = clock.CreateTimer(
                _ => ExpireSourceMembershipNotice(entry),
                null,
                retained + timing.RequestTimeout,
                Timeout.InfiniteTimeSpan
            );
        }

        if (_matchableSourceMembershipNotices.TryGetValue(key, out var replaced))
            RemoveSourceMembershipNotice(replaced);
        _matchableSourceMembershipNotices.Add(key, entry);
    }

    private void ExpireSourceMembershipNotice(SourceMembershipEntry expected) =>
        _lane.TryPost(() =>
        {
            if (
                expected.Expiration is null
                || !ReferenceEquals(FindSourceMembershipNotice(expected.Notice), expected)
            )
                return;

            RemoveSourceMembershipNotice(expected);
            var key = expected.Notice.Key;
            handoffDiagnostic?.Invoke(
                $"source_leave_expired actor={key.Actor.ActorId} sender={key.Sender} generation={key.Generation}"
            );
        });

    private void RemoveSourceMembershipNotice(SourceMembershipEntry entry)
    {
        if (entry.Phase == SourceMembershipPhase.Received)
            _receivedSourceMembershipNotices.Remove(entry.Notice);
        else
            _matchableSourceMembershipNotices.Remove(entry.Notice.Key);
        entry.Expiration?.Dispose();
        entry.Receipt?.TrySetResult(null);
    }

    internal void RetireSourceMembershipNotices(RoutingId sender, ulong senderGeneration) =>
        _lane.TryPost(() =>
        {
            foreach (var (key, entry) in _matchableSourceMembershipNotices)
                if (
                    entry.Receipt is null
                    && key.Sender == sender
                    && key.Generation == senderGeneration
                )
                    RemoveSourceMembershipNotice(entry);

            foreach (var (notice, entry) in _receivedSourceMembershipNotices)
                if (
                    entry.Receipt is null
                    && notice.TargetNodeRid == sender
                    && notice.TargetNodeGeneration == senderGeneration
                )
                    RemoveSourceMembershipNotice(entry);
        });

    public ZLinkActorRuntimeState GetOrCreate(ZLinkActorId actorId) =>
        AwaitStateLane(GetOrCreateAsync(actorId));

    internal ValueTask<ZLinkActorRuntimeState> GetOrCreateAsync(ZLinkActorId actorId) =>
        _lane.RunAsync(() =>
        {
            _locations?.EnsureAuthorityAvailable(ZLinkAuthorityKeyKind.Actor, actorId.Value);
            if (_states.TryGetValue(actorId, out var existing))
                return existing;

            var created = new ZLinkActorRuntimeState(
                actorId,
                handoffDiagnostic: handoffDiagnostic,
                sessionBindingTombstoneRetention: sessionBindingTombstoneRetention,
                services: services
            );
            created.IsolationCreationRenewal = long.MaxValue;
            created._dispatchMailbox.ExecutionAllowed = () => created.ExecutionStatus;
            _states.Add(actorId, created);
            Interlocked.MemoryBarrier();
            created.IsolationCreationRenewal = _locations?.CurrentIsolationRenewalSequence() ?? 0;
            return created;
        });

    public bool TryGet(ZLinkActorId actorId, out ZLinkActorRuntimeState state)
    {
        var lookup = AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var found = _states.TryGetValue(actorId, out var current);
                return (found, current);
            })
        );
        state = lookup.current!;
        return lookup.found;
    }

    public bool TryRemove(ZLinkActorId actorId, ZLinkActorRuntimeState state)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _states.TryGetValue(actorId, out var existing)
                    && ReferenceEquals(existing, state)
                    && state.SessionId is null
                    && state.Activation is null
                )
                    return _states.Remove(actorId);
                return false;
            })
        );
    }

    public void RemoveIfCurrent(ZLinkActorId actorId, ZLinkActorRuntimeState state)
    {
        AwaitStateLane(
            _lane.RunAsync(() =>
            {
                if (
                    _states.TryGetValue(actorId, out var existing)
                    && ReferenceEquals(existing, state)
                )
                    _states.Remove(actorId);
            })
        );
    }

    public async ValueTask ResetGenerationAsync(
        CancellationToken cancellationToken = default,
        Action<Exception>? detachedCleanupFailure = null,
        Func<Task, ValueTask>? join = null
    )
    {
        // The reset call itself is the force-stop admission boundary. Fence
        // the snapshot before clearing it so the registry cannot publish a
        // successor while the previous runtime generation is still usable.
        var states = await _lane
            .RunAsync(() =>
            {
                var snapshot = _states.Values.ToArray();
                foreach (var state in snapshot)
                    state.FenceRuntimeGeneration(ZLinkObjectExecutionStatus.Stopped);
                _states.Clear();
                foreach (var entry in _matchableSourceMembershipNotices.Values)
                    RemoveSourceMembershipNotice(entry);
                foreach (var entry in _receivedSourceMembershipNotices.Values)
                    RemoveSourceMembershipNotice(entry);
                return snapshot;
            })
            .ConfigureAwait(false);
        var cleanup = Task.WhenAll(
            states.Select(static state =>
                state.InvalidateRuntimeGenerationAfterDispatchesAsync().AsTask()
            )
        );
        if (join is not null)
        {
            await join(cleanup).ConfigureAwait(false);
            return;
        }
        if (!cancellationToken.CanBeCanceled)
        {
            await cleanup.ConfigureAwait(false);
            return;
        }

        try
        {
            await cleanup.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _ = ObserveDetachedCleanupAsync(cleanup, detachedCleanupFailure);
            throw;
        }
    }

    private static async Task ObserveDetachedCleanupAsync(
        Task cleanup,
        Action<Exception>? reportFailure
    )
    {
        try
        {
            await cleanup.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            reportFailure?.Invoke(exception);
        }
    }

    public ZLinkActorRuntimeState[] Snapshot()
    {
        return AwaitStateLane(SnapshotAsync());
    }

    internal ValueTask<ZLinkActorRuntimeState[]> SnapshotAsync() =>
        _lane.RunAsync(() => _states.Values.ToArray());

    /// <summary>Actors activated on the named MeshNode, counted without copying the registry.</summary>
    public int CountActive(string meshName)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
                _states.Values.Count(state =>
                    state.Actor is not null
                    && StringComparer.Ordinal.Equals(state.MeshName, meshName)
                )
            )
        );
    }
}
