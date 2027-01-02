using Zlink.Framework.Runtime.Locations;

namespace Zlink.Framework.Runtime.Host;

/// <summary>
/// Coordinates actor target discovery and managed handoff during runtime drain.
/// </summary>
internal sealed class ZLinkActorDrainCoordinator(
    ZLinkStandaloneActorRelocationRuntime relocation,
    ZLinkActorSessionManager actorSessions,
    ZLinkFrameworkRuntime runtime
)
{
    public async ValueTask<ZLinkFrameworkRelocationReason?> PreflightAsync(
        ZLinkRetirePreflightPlan plan,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    )
    {
        var states = StandaloneActors(actorSessions.SnapshotStates());
        var active = new List<ZLinkActorRuntimeState>(states.Length);
        foreach (var state in states)
            if (
                (
                    await state.GetRelocationDecisionAsync(cancellationToken).ConfigureAwait(false)
                ).Eligibility != ZLinkRelocationEligibility.Skip
            )
                active.Add(state);
        if (active.Count == 0)
            return null;

        foreach (
            var group in active
                .Where(static state => !string.IsNullOrWhiteSpace(state.ActorType))
                .GroupBy(static state => (ActorType: state.ActorType!, MeshName: state.MeshName))
        )
        {
            var actorType = group.Key.ActorType;
            var meshName = group.Key.MeshName ?? ResolveMeshName(runtime.Registration, actorType);
            if (meshName is null)
                continue;
            var sourceNode = runtime.Registration.SpotNodes.Values.Single(node =>
                StringComparer.Ordinal.Equals(
                    node.SpotMeshChannelName ?? node.SpotNodeName,
                    meshName
                )
            );
            if (
                sourceNode.ActorRelocations[actorType].PolicyKind
                == ZLinkObjectRelocationRegistration.DisabledPolicy
            )
                return ZLinkFrameworkRelocationReason.RelocationDisabled;
            var targets = await ResolveTargetCandidatesAsync(
                    meshName,
                    actorType,
                    selection,
                    cancellationToken
                )
                .ConfigureAwait(false);
            foreach (var state in group)
            {
                if (state.Actor is null || state.NativeActorRef is not { } actorRef)
                    continue;
                var capacity = new ZLinkCapacityVector(1, 0, null);
                if (
                    !targets.Any(target =>
                        target.Target.NodeRid != actorRef.NodeRid
                        && plan.TryReserve(target.Descriptor, capacity)
                    )
                )
                    return ZLinkFrameworkRelocationReason.TargetUnavailable;
            }
        }
        return null;
    }

    public async ValueTask<ZLinkActorDrainResult> DrainAsync(
        ZLinkRelocationTargetSelection selection,
        DateTimeOffset absoluteDeadline,
        CancellationToken cancellationToken
    )
    {
        ZLinkLocationOwnerToken? sourceOwner =
            runtime.LocationRuntime?.TryGetLiveOwnerToken(out var liveSourceOwner) == true
                ? liveSourceOwner
                : null;
        bool IsSourceOwnerLeaseLost()
        {
            var locations = runtime.LocationRuntime;
            if (locations is null)
                return false;
            return sourceOwner is { } expected
                ? !locations.IsOwnerLeaseValid(expected)
                : !locations.HasOwnerLease;
        }
        var allStates = ActorsForDrain(actorSessions.SnapshotStates());
        var seenStates = new HashSet<ZLinkActorRuntimeState>(ReferenceEqualityComparer.Instance);
        var activeStates = new List<ZLinkActorRuntimeState>(allStates.Length);
        foreach (var state in allStates)
        {
            seenStates.Add(state);
            if (
                (
                    await state.GetRelocationDecisionAsync(cancellationToken).ConfigureAwait(false)
                ).Eligibility != ZLinkRelocationEligibility.Skip
            )
                activeStates.Add(state);
        }
        foreach (var discardedState in actorSessions.SnapshotDiscardedDuringRelocation())
        {
            if (seenStates.Add(discardedState))
                activeStates.Add(discardedState);
        }
        if (activeStates.Count == 0)
            return new ZLinkActorDrainResult(
                true,
                null,
                0,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );

        var states = activeStates.ToArray();

        var targetsByKey =
            new Dictionary<(string MeshName, string ActorType), ZLinkActorDrainCandidate[]>();
        foreach (
            var key in states
                .Where(static state => !string.IsNullOrWhiteSpace(state.ActorType))
                .Select(state =>
                    (
                        MeshName: state.MeshName
                            ?? ResolveMeshName(runtime.Registration, state.ActorType!)
                            ?? string.Empty,
                        ActorType: state.ActorType!
                    )
                )
                .Where(static key => key.MeshName.Length > 0)
                .Distinct()
        )
        {
            targetsByKey[key] = (
                await ResolveTargetCandidatesAsync(
                        key.MeshName,
                        key.ActorType,
                        selection,
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            );
        }

        var nextTarget = -1;
        var moves = states.Select(state => MoveActorAsync(state).AsTask()).ToArray();
        var outcomes = await Task.WhenAll(moves).ConfigureAwait(false);
        var committedUnitCount = checked(
            (ulong)outcomes.Sum(static outcome => checked((long)outcome.Result.CommittedUnitCount))
        );
        var authorityError =
            outcomes.Any(static outcome => outcome.Result.AuthorityError)
            || (
                outcomes.Any(static outcome => outcome.Result.DiscardedByExecutionRightLoss)
                && IsSourceOwnerLeaseLost()
            );
        var commitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted;
        foreach (var outcome in outcomes)
            commitKnowledge = ZLinkRelocationDrainAggregation.CombineCommitKnowledge(
                commitKnowledge,
                outcome.Result.CommitKnowledge,
                committedUnitCount
            );
        var terminal = outcomes.FirstOrDefault(static outcome =>
            outcome.Result.AuthorityError && outcome.Result.TerminalReason is not null
        );
        if (terminal.Result.TerminalReason is null)
            terminal = outcomes.FirstOrDefault(static outcome =>
                outcome.Result.TerminalReason is not null
            );
        var hasNonCancelUnknownCommit = outcomes.Any(static outcome =>
            outcome.Cancellation is null
            && ZLinkRelocationDrainAggregation.IsNonCancelUnknownCommit(
                outcome.Result.CommitKnowledge
            )
        );
        var cancellation = outcomes
            .Select(static outcome => outcome.Cancellation)
            .FirstOrDefault(static error => error is not null);
        ZLinkRelocationDrainAggregation.ThrowIfCancellationOnly(
            cancellation,
            authorityError,
            committedUnitCount,
            hasNonCancelUnknownCommit
        );
        var sourceTerminalized = outcomes.All(static outcome => outcome.Result.SourceTerminalized);
        return new ZLinkActorDrainResult(
            outcomes.All(static outcome => outcome.Result.Completed),
            terminal.Result.TerminalReason,
            committedUnitCount,
            commitKnowledge,
            sourceTerminalized,
            authorityError,
            hasNonCancelUnknownCommit,
            outcomes.Any(static outcome => outcome.Result.WaitingForTarget)
        );

        async ValueTask<(
            ZLinkActorDrainResult Result,
            OperationCanceledException? Cancellation
        )> MoveActorAsync(ZLinkActorRuntimeState actorState)
        {
            try
            {
                return (await MoveActorCoreAsync(actorState).ConfigureAwait(false), null);
            }
            catch (OperationCanceledException error)
                when (cancellationToken.IsCancellationRequested)
            {
                return (
                    new ZLinkActorDrainResult(
                        false,
                        ZLinkFrameworkRelocationReason.RelocationFailed,
                        0,
                        ZLinkRelocationCommitKnowledge.Unknown,
                        false
                    ),
                    error
                );
            }
        }

        async ValueTask<ZLinkActorDrainResult> MoveActorCoreAsync(ZLinkActorRuntimeState actorState)
        {
            if (actorState.Handoff.IsSourceMigrationInProgress)
            {
                bool Migrated() =>
                    actorState.Handoff.IsSourceMigrationCommitted && actorState.Actor is null;

                try
                {
                    await actorState
                        .Handoff.WaitForSourceCompletionAsync(cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                    when (cancellationToken.IsCancellationRequested && Migrated())
                {
                    // Preserve a confirmed migration even when cancellation won the wait.
                }
                if (Migrated())
                {
                    return new ZLinkActorDrainResult(
                        true,
                        null,
                        1,
                        ZLinkRelocationCommitKnowledge.Committed,
                        true
                    );
                }
            }

            if (actorState.IsDiscardedByExecutionRightLoss)
                return new ZLinkActorDrainResult(
                    false,
                    ZLinkFrameworkRelocationReason.RelocationFailed,
                    0,
                    ZLinkRelocationCommitKnowledge.NotCommitted,
                    true,
                    IsSourceOwnerLeaseLost(),
                    DiscardedByExecutionRightLoss: true
                );
            var actor = actorState.Actor;
            var sourceNode = actorState.NativeActorRef?.NodeRid;
            var actorType = actorState.ActorType;
            if (actor is null || sourceNode is null || string.IsNullOrWhiteSpace(actorType))
                return new ZLinkActorDrainResult(
                    true,
                    null,
                    0,
                    ZLinkRelocationCommitKnowledge.NotCommitted,
                    true
                );
            var meshName = actorState.MeshName ?? ResolveMeshName(runtime.Registration, actorType);
            if (
                meshName is null
                || !targetsByKey.TryGetValue((meshName, actorType), out var targets)
            )
                return ZLinkActorDrainResult.PendingTarget;
            var shellPlan = actorState.LiveActivation?.PerActorShellRelocationPlan;
            var eligible = shellPlan is null
                ? targets.Where(target => target.Target.NodeRid != sourceNode.Value).ToArray()
                : targets
                    .Where(target =>
                        target.Descriptor.Rid == shellPlan.TargetNodeRid
                        && target.Descriptor.LifecycleGeneration
                            == shellPlan.TargetNodeLifecycleGeneration
                        && target.Descriptor.OwnerId == shellPlan.TargetOwner.OwnerId
                        && target.Descriptor.LeaseGeneration
                            == checked((long)shellPlan.TargetOwner.LeaseGeneration)
                    )
                    .ToArray();
            if (eligible.Length == 0)
                return ZLinkActorDrainResult.PendingTarget;

            var start = shellPlan is null
                ? (Interlocked.Increment(ref nextTarget) & int.MaxValue) % eligible.Length
                : 0;
            var hadRetriableFailure = false;
            for (var attempt = 0; attempt < eligible.Length; attempt++)
            {
                var candidate = eligible[(start + attempt) % eligible.Length];
                var target = candidate.Target;
                try
                {
                    var result = await relocation
                        .RelocateSourceAsync(
                            actorState,
                            candidate.Descriptor,
                            absoluteDeadline,
                            cancellationToken,
                            sourceOwner
                        )
                        .ConfigureAwait(false);
                    //  Deferred는 "지금은 못 옮긴다"이므로 재시도가 의도된
                    //  경로다. 다만 이 분기만 표시가 없어, 영구 deferred일 때
                    //  호출자가 deadline을 소진하고 `DeadlineExceeded`로 보고할
                    //  뿐 왜 못 옮겼는지 알 수 없었다. TargetRejected 쪽과 같게
                    //  표시를 남긴다.
                    if (result == ZLinkStandaloneActorRelocationResult.Skipped)
                        return new ZLinkActorDrainResult(
                            true,
                            null,
                            0,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        );
                    if (result == ZLinkStandaloneActorRelocationResult.Deferred)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"relocation_actor_deferred actor={actorState.ActorId} target={candidate.Descriptor.Rid}"
                        );
                        return new ZLinkActorDrainResult(
                            false,
                            null,
                            0,
                            ZLinkRelocationCommitKnowledge.NotCommitted,
                            true
                        );
                    }
                    if (result == ZLinkStandaloneActorRelocationResult.TargetRejected)
                    {
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"drain handoff rejected actor={actorState.ActorId} target={target.NodeRid} result=rejected"
                        );
                        continue;
                    }
                    return new ZLinkActorDrainResult(
                        true,
                        null,
                        1,
                        ZLinkRelocationCommitKnowledge.Committed,
                        true
                    );
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (ZLinkActorRelocationFailureException error)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"drain handoff terminal actor={actorState.ActorId} target={target.NodeRid} reason={error.Reason} commit={error.CommitKnowledge} message={error.Message}"
                    );
                    return new ZLinkActorDrainResult(
                        false,
                        error.Reason,
                        error.CommitKnowledge == ZLinkRelocationCommitKnowledge.Committed
                            ? 1UL
                            : 0UL,
                        error.CommitKnowledge,
                        error.SourceTerminalized,
                        error.AuthorityError
                            || error.InnerException is ZLinkAuthorityGenerationExhaustedException,
                        DiscardedByExecutionRightLoss: error.DiscardedByExecutionRightLoss
                    );
                }
                catch (ZLinkFrameworkException error)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"drain handoff rejected actor={actorState.ActorId} target={target.NodeRid} kind={error.Kind} message={error.Message}"
                    );
                    if (!IsTargetLocalRetriable(error))
                        return new ZLinkActorDrainResult(
                            false,
                            ZLinkActorRelocationFailureException.MapReason(error),
                            0,
                            ZLinkActorRelocationFailureException.MapCommitKnowledge(error),
                            ZLinkActorRelocationFailureException.GetSourceTerminalized(error)
                        );
                    hadRetriableFailure = true;
                }
                catch (ZlinkSubmitException error)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"drain handoff submit deferred actor={actorState.ActorId} target={target.NodeRid} message={error.Message}"
                    );
                    // A native route request can be temporarily busy. The
                    // next bounded drain pass retries with a refreshed view.
                    hadRetriableFailure = true;
                }
                catch (TimeoutException error)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"drain handoff timed out actor={actorState.ActorId} target={target.NodeRid} message={error.Message}"
                    );
                    // Target availability can change during one request. The
                    // global drain deadline, not one request timeout, owns the
                    // terminal DeadlineExceeded decision.
                    hadRetriableFailure = true;
                }
                catch (Exception error)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"drain handoff terminal actor={actorState.ActorId} target={target.NodeRid} message={error.Message}"
                    );
                    return new ZLinkActorDrainResult(
                        false,
                        ZLinkActorRelocationFailureException.MapReason(error),
                        0,
                        ZLinkActorRelocationFailureException.MapCommitKnowledge(error),
                        ZLinkActorRelocationFailureException.GetSourceTerminalized(error),
                        error is ZLinkAuthorityGenerationExhaustedException
                    );
                }
            }

            if (hadRetriableFailure)
                return new ZLinkActorDrainResult(
                    false,
                    null,
                    0,
                    ZLinkRelocationCommitKnowledge.NotCommitted,
                    true
                );

            //  후보가 모두 명시적으로 거부했고 일시 실패는 없었다. 이 경우에만
            //  `TargetUnavailable`을 반환한다. 일시 실패가 있으면 위에서 terminal
            //  reason 없이 반환해 drain executor가 남은 기한 동안 다시 시도한다.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"relocation_actor_no_target_accepted actor={actorState.ActorId}"
            );
            return new ZLinkActorDrainResult(
                false,
                ZLinkFrameworkRelocationReason.TargetUnavailable,
                0,
                ZLinkRelocationCommitKnowledge.NotCommitted,
                true
            );
        }
    }

    internal static bool IsTargetLocalRetriable(ZLinkFrameworkException error) =>
        error.RetryAdvice != ZLinkRetryAdvice.DoNotRetry
        && error.Kind
            is ZLinkFrameworkErrorKind.Unavailable
                or ZLinkFrameworkErrorKind.DeadlineExceeded;

    internal static ZLinkActorRuntimeState[] StandaloneActors(
        IEnumerable<ZLinkActorRuntimeState> states
    ) => states.Where(static state => state.LiveActivation is null).ToArray();

    internal static ZLinkActorRuntimeState[] ActorsForDrain(
        IEnumerable<ZLinkActorRuntimeState> states
    ) =>
        states
            .Where(static state =>
                state.LiveActivation is null
                || state.LiveActivation.ExecutionMode == ZLinkUserSpotExecutionMode.PerActor
                    && state.LiveActivation.PerActorShellRelocationPlan is not null
            )
            .ToArray();

    internal static string? ResolveMeshName(
        ZLinkFrameworkRegistration registration,
        string actorType
    )
    {
        ZLinkSpotNodeRegistration? match = null;
        foreach (var node in registration.SpotNodes.Values)
        {
            if (!node.ActorFactories.ContainsKey(actorType))
                continue;
            if (match is not null)
                return null;
            match = node;
        }
        return match is null ? null : match.SpotMeshChannelName ?? match.SpotNodeName;
    }

    private async ValueTask<ZLinkActorDrainCandidate[]> ResolveTargetCandidatesAsync(
        string meshName,
        string actorType,
        ZLinkRelocationTargetSelection selection,
        CancellationToken cancellationToken
    )
    {
        var sourceNode = runtime.Registration.SpotNodes.Values.Single(node =>
            StringComparer.Ordinal.Equals(node.SpotMeshChannelName ?? node.SpotNodeName, meshName)
        );
        var sourcePolicy = sourceNode.ActorRelocations[actorType];
        var requiredPolicy = sourcePolicy.PolicyKind switch
        {
            ZLinkObjectRelocationRegistration.DisabledPolicy =>
                ZLinkObjectMaintenancePolicyKind.Disabled,
            ZLinkObjectRelocationRegistration.RecreatePolicy =>
                ZLinkObjectMaintenancePolicyKind.Recreate,
            ZLinkObjectRelocationRegistration.SnapshotPolicy =>
                ZLinkObjectMaintenancePolicyKind.Snapshot,
            _ => throw new ZLinkConfigurationException(
                $"Unknown relocation policy kind '{sourcePolicy.PolicyKind}'."
            ),
        };
        if (requiredPolicy == ZLinkObjectMaintenancePolicyKind.Disabled)
            return [];
        var descriptors = await runtime
            .ListRelocationTargetsAsync(meshName, selection, cancellationToken)
            .ConfigureAwait(false);
        var targets = new Dictionary<RoutingId, ZLinkActorDrainCandidate>();
        foreach (var descriptor in descriptors)
            if (
                !string.IsNullOrWhiteSpace(descriptor.EntrySpotId)
                && ZLinkSpotRetireTargetRuntime.HasHeadroom(descriptor.Capacity.Actors, 1)
                && descriptor.ObjectCapabilities.Any(capability =>
                    capability.ObjectKind == ZLinkPlacementObjectKind.Actor
                    && StringComparer.Ordinal.Equals(capability.StableType, actorType)
                    && capability.Policy == requiredPolicy
                    && (
                        requiredPolicy != ZLinkObjectMaintenancePolicyKind.Snapshot
                        || capability.HasSnapshotAdapter
                    )
                )
            )
                targets[descriptor.Rid] = new ZLinkActorDrainCandidate(
                    descriptor,
                    new ZLinkActorDrainTarget(descriptor.Rid, descriptor.EntrySpotId)
                );
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"drain targets actorType={actorType} mesh={meshName} peers={descriptors.Count} accepting={targets.Count}"
        );
        return targets.Values.ToArray();
    }
}

internal readonly record struct ZLinkActorDrainTarget(RoutingId NodeRid, string EntrySpotId);

internal readonly record struct ZLinkActorDrainCandidate(
    ZLinkMeshNodeDescriptor Descriptor,
    ZLinkActorDrainTarget Target
);

internal readonly record struct ZLinkActorDrainResult(
    bool Completed,
    ZLinkFrameworkRelocationReason? TerminalReason,
    ulong CommittedUnitCount,
    ZLinkRelocationCommitKnowledge CommitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted,
    bool SourceTerminalized = false,
    bool AuthorityError = false,
    bool HasNonCancelUnknownCommit = false,
    bool WaitingForTarget = false,
    bool DiscardedByExecutionRightLoss = false
)
{
    internal static ZLinkActorDrainResult PendingTarget =>
        new(false, null, 0, SourceTerminalized: true, WaitingForTarget: true);

    internal bool HasCommitted => CommittedUnitCount != 0;

    internal bool HasUnknownCommit => CommitKnowledge == ZLinkRelocationCommitKnowledge.Unknown;
}

internal sealed class ZLinkActorRelocationFailureException : Exception
{
    internal ZLinkActorRelocationFailureException(
        ZLinkFrameworkRelocationReason reason,
        ZLinkRelocationCommitKnowledge commitKnowledge,
        bool sourceTerminalized,
        Exception innerException,
        bool authorityError = false,
        bool discardedByExecutionRightLoss = false
    )
        : base(
            $"Actor relocation failed. reason={reason} commit={commitKnowledge}.",
            innerException
        )
    {
        Reason = reason;
        CommitKnowledge = commitKnowledge;
        SourceTerminalized = sourceTerminalized;
        AuthorityError = authorityError;
        DiscardedByExecutionRightLoss = discardedByExecutionRightLoss;
    }

    internal ZLinkFrameworkRelocationReason Reason { get; }

    internal ZLinkRelocationCommitKnowledge CommitKnowledge { get; }

    internal bool SourceTerminalized { get; }

    internal bool AuthorityError { get; }

    internal bool DiscardedByExecutionRightLoss { get; }

    internal static bool IsRetryableTargetFailure(Exception error) =>
        error switch
        {
            ZLinkFrameworkException framework => framework.RetryAdvice
                != ZLinkRetryAdvice.DoNotRetry,
            ZlinkSubmitException => true,
            TimeoutException => true,
            _ => false,
        };

    internal static ZLinkFrameworkRelocationReason MapReason(Exception error) =>
        error switch
        {
            ZLinkActorRelocationFailureException failure => failure.Reason,
            OperationCanceledException => ZLinkFrameworkRelocationReason.DeadlineExceeded,
            ZLinkRelocationDataLostException => ZLinkFrameworkRelocationReason.StateIncompatible,
            ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DeadlineExceeded } =>
                ZLinkFrameworkRelocationReason.DeadlineExceeded,
            //  A correlated failure reply from the target (FrameworkFailureCode
            //  set) is the target's explicit Restore refusal before relay-ready,
            //  including the Shutdown admission seal (host relocation flow 05).
            //  It is not a Store failure.
            ZLinkFrameworkException
            {
                Kind: ZLinkFrameworkErrorKind.Unavailable,
                FrameworkFailureCode: > 0
            } => ZLinkFrameworkRelocationReason.RelocationFailed,
            ZLinkFrameworkException
            {
                Kind: ZLinkFrameworkErrorKind.Unavailable or ZLinkFrameworkErrorKind.NotFound
            } => ZLinkFrameworkRelocationReason.StoreUnavailable,
            ZLinkFrameworkException
            {
                Kind: ZLinkFrameworkErrorKind.DataLost
                    or ZLinkFrameworkErrorKind.ProtocolError
                    or ZLinkFrameworkErrorKind.TypeMismatch
                    or ZLinkFrameworkErrorKind.InvalidOperation
                    or ZLinkFrameworkErrorKind.Rejected
            } => ZLinkFrameworkRelocationReason.StateIncompatible,
            ZLinkConfigurationException => ZLinkFrameworkRelocationReason.StateIncompatible,
            _ => ZLinkFrameworkRelocationReason.RelocationFailed,
        };

    internal static ZLinkRelocationCommitKnowledge MapCommitKnowledge(Exception error) =>
        error is ZLinkActorRelocationFailureException failure
            ? failure.CommitKnowledge
            : ZLinkRelocationCommitKnowledge.Unknown;

    internal static bool GetSourceTerminalized(Exception error) =>
        error is ZLinkActorRelocationFailureException failure ? failure.SourceTerminalized : false;
}

internal readonly record struct ZLinkRelocationWorkloadDrainResult(
    bool Completed,
    ZLinkFrameworkRelocationReason? TerminalReason,
    ulong CommittedUnitCount,
    bool SourceTerminalized = false,
    ZLinkRelocationCommitKnowledge CommitKnowledge = ZLinkRelocationCommitKnowledge.NotCommitted,
    bool AuthorityError = false,
    bool HasNonCancelUnknownCommit = false,
    bool WaitingForTarget = false
)
{
    internal bool HasCommitted => CommittedUnitCount != 0;

    internal bool HasUnknownCommit => CommitKnowledge == ZLinkRelocationCommitKnowledge.Unknown;
}
