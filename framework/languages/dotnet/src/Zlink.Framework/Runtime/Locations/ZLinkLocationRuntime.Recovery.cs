using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Spots;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkLocationRuntime
{
    internal Func<
        object,
        ValueTask<ZLinkAuthoritySnapshot?>
    >? ReadPreservedAuthorityAsync { get; set; }

    internal Func<
        ZLinkActorRuntimeState,
        ValueTask<bool>
    >? IsAuthorityWriteInProgressAsync { get; set; }

    /// <summary>
    /// Records a recovered snapshot. With an expected version, it replaces only the record that
    /// recovery compared, so a newer write of this host stays recorded.
    /// </summary>
    internal Func<
        object,
        ZLinkAuthoritySnapshot,
        string?,
        ValueTask
    >? ApplyRecoveredAuthorityAsync { get; set; }

    internal Func<
        CancellationToken,
        ValueTask<IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>>
    >? SubmitRecoveryDescriptorsAsync { get; set; }

    private enum RecoveryDecision
    {
        Keep,

        // Not decidable now: the object stays preserved and the next heartbeat confirms it again.
        Defer,
        OwnerChanged,
        RetentionLimit,
    }

    private async ValueTask<ZLinkOwnerLeaseRecovery> EvaluateOwnerRecoveryAsync(
        ZLinkLocationOwnerToken owner,
        ZLinkStoreOutageEpisode? episode,
        CancellationToken cancellationToken,
        ZLinkOwnerLeaseReadResult? exact = null
    )
    {
        exact ??= await _store
            .ReadOwnerLeaseAsync(owner.OwnerId, cancellationToken)
            .ConfigureAwait(false);
        return await _lane
            .RunAsync(() =>
            {
                // Reads cannot decide recovery for a replaced owner or outage episode.
                if (
                    _ownerToken != owner
                    || GetHealthSnapshot().StoreOutage?.ObservedAt != episode?.ObservedAt
                )
                    return ZLinkOwnerLeaseRecovery.NotYet;
                if (exact is ZLinkOwnerLeaseReadResult.Found changed && changed.Token != owner)
                    return ZLinkOwnerLeaseRecovery.Impossible;
                var deadline = _lastSuccessfulLease?.Deadline;
                // Admission excludes margin; reclaim requires lease lifetime plus margin.
                if (
                    deadline is null
                    || _time.GetElapsedTime(deadline.LeaseOperationStartedAt)
                        < deadline.Lifetime
                            + _options.OwnerLeaseFencingMargin
                            + _options.OwnerLeaseFencingMargin
                )
                    return ZLinkOwnerLeaseRecovery.NotYet;
                return
                    exact is ZLinkOwnerLeaseReadResult.Missing
                    || exact is ZLinkOwnerLeaseReadResult.Found found
                        && found.LeaseExpiresAt <= found.StoreNow
                    ? ZLinkOwnerLeaseRecovery.Reclaimable
                    : ZLinkOwnerLeaseRecovery.NotYet;
            })
            .ConfigureAwait(false);
    }

    private ValueTask DiscardRecoveryAsync(
        ZLinkStoreOutageEpisode episode,
        ZLinkLocationOwnerToken owner
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                GetHealthSnapshot().StoreOutage is not { Discarded: false } current
                || current.ObservedAt != episode.ObservedAt
                || _ownerToken != owner
            )
                return;
            _ownerAdmissionDeadline = null;
            ScheduleOwnerDeadlinesOnLane(
                current with
                {
                    Discarded = true,
                },
                admissionRemaining: null
            );
            DiscardExecutionsOnLane(current.Executions, ZLinkExecutionDiscardReason.OwnerChanged);
        });

    private bool IsBeforeRecoveryDeadline(
        ZLinkStoreOutageEpisode episode,
        TimeSpan allowance = default
    )
    {
        if (
            GetHealthSnapshot().StoreOutage is not { Discarded: false } current
            || current.ObservedAt != episode.ObservedAt
        )
            return false;

        var remaining = episode.RemainingTime(_time);
        return allowance == TimeSpan.Zero ? remaining > TimeSpan.Zero : remaining >= allowance;
    }

    private void FinishRecoveryOnLane()
    {
        var episode = GetHealthSnapshot().StoreOutage;
        var admissionRemaining = OwnerAdmissionRemaining();
        if (
            episode is { Executions.Count: 0 }
            && admissionRemaining > TimeSpan.Zero
            && IsBeforeRecoveryDeadline(episode)
        )
            episode = null;
        ScheduleOwnerDeadlinesOnLane(episode, admissionRemaining);
    }

    private async ValueTask RecoverPreservedExecutionsAsync(
        ZLinkStoreOutageEpisode episode,
        ZLinkLocationOwnerToken owner,
        ZLinkLocationOwnerToken? renewingOwner,
        IReadOnlyDictionary<ZLinkMeshNodeDescriptorKey, Task<bool>>? publications
    )
    {
        // A late completion of an operation started before the outage cannot confirm recovery.
        if (renewingOwner is null && owner == episode.Owner)
            return;
        await _lane.RunAsync(() => episode.BeginRecovery(owner)).ConfigureAwait(false);
        using var timeout = new CancellationTokenSource(_options.OwnerLeaseRenewTimeout, _time);
        var executions = await Task.WhenAll(
                episode.Executions.Select(async execution =>
                    (
                        Execution: execution,
                        Preserved: ReadPreservedAuthorityAsync is { } read
                            ? await read(execution).ConfigureAwait(false)
                            : null
                    )
                )
            )
            .ConfigureAwait(false);
        var descriptors =
            owner == episode.Owner
                ? executions
                    .Where(item => item.Preserved is not null)
                    .Select(item => item.Preserved!.Allocation.Descriptor.MeshName)
                    .Distinct(StringComparer.Ordinal)
                    .ToDictionary(
                        mesh => mesh,
                        mesh => _store.ListAllMeshNodesAsync(mesh, timeout.Token).AsTask(),
                        StringComparer.Ordinal
                    )
                : new Dictionary<string, Task<IReadOnlyList<ZLinkMeshNodeDescriptor>>>(
                    StringComparer.Ordinal
                );
        await Task.WhenAll(
                executions.Select(item => RecoverAndConfirmAsync(item.Execution, item.Preserved))
            )
            .ConfigureAwait(false);
        await _lane.RunAsync(FinishRecoveryOnLane).ConfigureAwait(false);

        async Task RecoverAndConfirmAsync(object execution, ZLinkAuthoritySnapshot? preserved)
        {
            var descriptorKey =
                preserved?.Allocation.Descriptor
                ?? (
                    execution is ZLinkSpotActivation spot
                        ? new ZLinkMeshNodeDescriptorKey(spot.MeshName, spot.NodeRid)
                        : (ZLinkMeshNodeDescriptorKey?)null
                );
            var descriptorConfirmation =
                owner == episode.Owner ? Task.FromResult(true)
                : descriptorKey is { } key
                && publications is not null
                && publications.TryGetValue(key, out var confirmation)
                    ? confirmation
                : Task.FromResult(false);
            RecoveryDecision decision;
            try
            {
                decision =
                    descriptorConfirmation.IsCompletedSuccessfully
                    && !await descriptorConfirmation.ConfigureAwait(false)
                        ? RecoveryDecision.OwnerChanged
                        : await RecoverExecutionAsync(execution, preserved).ConfigureAwait(false);
                if (
                    decision == RecoveryDecision.Keep
                    && !await descriptorConfirmation.ConfigureAwait(false)
                )
                    decision = RecoveryDecision.OwnerChanged;
            }
            catch (Exception error)
                when (error
                        is TimeoutException
                            or OperationCanceledException
                            or ZLinkDescriptorPublicationUnconfirmedException
                    || error
                        is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
                )
            {
                // The next heartbeat uses the same snapshot, publication and exact confirmation.
                decision = RecoveryDecision.Defer;
            }
            await _lane.RunAsync(() => SettleOnLane(execution, decision)).ConfigureAwait(false);
        }

        void SettleOnLane(object execution, RecoveryDecision decision)
        {
            if (HasEnded(execution))
            {
                // An object that ended, or whose Close is committed, finishes its own lifecycle.
                // Work that Close still has to end may have been held by the recovery gate.
                episode.CompleteExecution(execution);
                if (execution is ZLinkSpotActivation { IsDisposed: false })
                    ExecutionResumed?.Invoke(execution);
                return;
            }
            // After T, FinishRecoveryOnLane discards everything that is still preserved.
            if (decision == RecoveryDecision.Defer || !IsBeforeRecoveryDeadline(episode))
                return;
            if (decision == RecoveryDecision.Keep)
            {
                episode.CompleteExecution(execution, recovered: true);
                ExecutionResumed?.Invoke(execution);
                return;
            }
            DiscardExecutionsOnLane(
                new HashSet<object> { execution },
                decision == RecoveryDecision.RetentionLimit
                    ? ZLinkExecutionDiscardReason.RetentionLimit
                    : ZLinkExecutionDiscardReason.OwnerChanged
            );
            episode.CompleteExecution(execution);
        }

        async Task<RecoveryDecision> RecoverExecutionAsync(
            object execution,
            ZLinkAuthoritySnapshot? preserved
        )
        {
            if (!IsBeforeRecoveryDeadline(episode) || HasEnded(execution))
                return RecoveryDecision.Defer;
            if (execution is ZLinkSpotActivation { SpotKind: ZLinkSpotKind.Entry })
                return RecoveryDecision.Keep;
            if (preserved is null)
                return RecoveryDecision.OwnerChanged;
            var key = execution is ZLinkActorRuntimeState actor
                ? ZLinkActorAuthorityPayloadCodec.AuthorityKey(actor.ActorId)
                : ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(
                    ((ZLinkSpotActivation)execution).SpotId
                );
            if (owner == episode.Owner)
                return await ConfirmSameTokenAsync(execution, key, preserved).ConfigureAwait(false);
            if (await ReadStoredAsync(key).ConfigureAwait(false) is not { } snapshot)
                return RecoveryDecision.OwnerChanged;
            if (
                snapshot.ObjectGeneration != preserved.ObjectGeneration
                || snapshot.AuthorityOwnerGeneration != preserved.AuthorityOwnerGeneration
                || snapshot.OwnerId != episode.Owner.OwnerId
                || snapshot.Allocation != preserved.Allocation
                || snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            )
                return RecoveryDecision.OwnerChanged;
            var payload = ReplacementPayload(execution, preserved, owner);
            if (payload.IsEmpty)
                return RecoveryDecision.OwnerChanged;
            // §10: an applied write whose response was lost is confirmed by its exact intended value.
            if (
                snapshot.OwnerLeaseGeneration == owner.LeaseGeneration
                && snapshot.Payload.Span.SequenceEqual(payload.Span)
            )
            {
                if (ApplyRecoveredAuthorityAsync is { } confirm)
                    await confirm(execution, snapshot, null).ConfigureAwait(false);
                return RecoveryDecision.Keep;
            }
            if (
                snapshot.StoreVersion != preserved.StoreVersion
                || snapshot.OwnerLeaseGeneration != episode.Owner.LeaseGeneration
            )
                return RecoveryDecision.OwnerChanged;
            if (HasEnded(execution))
                return RecoveryDecision.Defer;
            if (!IsBeforeRecoveryDeadline(episode, _options.OwnerLeaseRenewTimeout))
                return RecoveryDecision.RetentionLimit;
            ZLinkAuthoritySnapshot confirmed;
            try
            {
                var exchanged = await _store
                    .CompareExchangeAuthorityAsync(
                        key,
                        preserved.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            owner,
                            null
                        ),
                        timeout.Token
                    )
                    .AsTask()
                    .WaitAsync(timeout.Token)
                    .ConfigureAwait(false);
                if (exchanged is not ZLinkAuthorityCompareExchangeResult.Stored stored)
                    return RecoveryDecision.OwnerChanged;
                confirmed = stored.Snapshot;
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, timeout.Token))
            {
                var confirmation = await _store
                    .ReadAuthorityAsync(key, timeout.Token)
                    .ConfigureAwait(false);
                if (
                    confirmation is ZLinkAuthorityReadResult.Found unchanged
                    && unchanged.Snapshot.StoreVersion == preserved.StoreVersion
                    && unchanged.Snapshot.OwnerId == preserved.OwnerId
                    && unchanged.Snapshot.OwnerLeaseGeneration == preserved.OwnerLeaseGeneration
                )
                    throw;
                if (
                    confirmation is not ZLinkAuthorityReadResult.Found observed
                    || observed.Snapshot.ObjectGeneration != preserved.ObjectGeneration
                    || observed.Snapshot.AuthorityOwnerGeneration
                        != preserved.AuthorityOwnerGeneration
                    || observed.Snapshot.OwnerId != owner.OwnerId
                    || observed.Snapshot.OwnerLeaseGeneration != owner.LeaseGeneration
                    || observed.Snapshot.Allocation != preserved.Allocation
                    || !observed.Snapshot.Payload.Span.SequenceEqual(payload.Span)
                )
                    return RecoveryDecision.OwnerChanged;
                confirmed = observed.Snapshot;
            }
            if (ApplyRecoveredAuthorityAsync is { } apply)
                await apply(execution, confirmed, null).ConfigureAwait(false);
            return RecoveryDecision.Keep;
        }

        async Task<ZLinkAuthoritySnapshot?> ReadStoredAsync(ZLinkAuthorityKey key)
        {
            timeout.Token.ThrowIfCancellationRequested();
            var read = await _store
                .ReadAuthorityAsync(key, timeout.Token)
                .AsTask()
                .WaitAsync(timeout.Token)
                .ConfigureAwait(false);
            return (read as ZLinkAuthorityReadResult.Found)?.Snapshot;
        }

        // The host keeps writing while recovery confirms. Its record is read before the Store, so
        // the Store value is never older than the record. A difference is final only when a second
        // read of both finds neither of them changed and, before that read, the object was steady
        // and had no membership write waiting for its result. A Leave whose reply is lost for good
        // ends its write without a record, so this check does not cover it.
        async Task<RecoveryDecision> ConfirmSameTokenAsync(
            object execution,
            ZLinkAuthorityKey key,
            ZLinkAuthoritySnapshot preserved
        )
        {
            ZLinkAuthoritySnapshot? recorded = preserved;
            var stored = await ReadStoredAsync(key).ConfigureAwait(false);
            while (true)
            {
                if (IsRelocating(execution, stored))
                    return RecoveryDecision.Defer;
                if (HasSameContent(recorded, stored, owner))
                    break;
                var steady =
                    IsSteady(execution)
                    && !(
                        execution is ZLinkActorRuntimeState writer
                        && IsAuthorityWriteInProgressAsync is { } isWriting
                        && await isWriting(writer).ConfigureAwait(false)
                    );
                var (previousStored, previousRecorded) = (stored, recorded);
                recorded = await ReadPreservedAuthorityAsync!(execution).ConfigureAwait(false);
                stored = await ReadStoredAsync(key).ConfigureAwait(false);
                if (
                    stored?.StoreVersion == previousStored?.StoreVersion
                    && recorded?.StoreVersion == previousRecorded?.StoreVersion
                )
                    return steady ? RecoveryDecision.OwnerChanged : RecoveryDecision.Defer;
            }
            var meshDescriptors = await descriptors[preserved.Allocation.Descriptor.MeshName]
                .ConfigureAwait(false);
            if (
                !meshDescriptors.Any(descriptor =>
                    ZLinkAuthorityMutation.MatchesPreservedDescriptor(preserved, descriptor)
                    && descriptor.LeaseGeneration == owner.LeaseGeneration
                )
            )
                return RecoveryDecision.OwnerChanged;
            // The next CAS of this object expects the version that the Store has now.
            if (
                stored!.StoreVersion != recorded!.StoreVersion
                && ApplyRecoveredAuthorityAsync is { } apply
            )
                await apply(execution, stored, recorded.StoreVersion).ConfigureAwait(false);
            return RecoveryDecision.Keep;
        }
    }

    private static bool HasSameContent(
        ZLinkAuthoritySnapshot? recorded,
        ZLinkAuthoritySnapshot? stored,
        ZLinkLocationOwnerToken owner
    ) =>
        recorded is not null
        && stored is not null
        && stored.OwnerId == owner.OwnerId
        && stored.OwnerLeaseGeneration == owner.LeaseGeneration
        && stored.Allocation.State == ZLinkPlacementAllocationState.Active
        && stored.OwnerId == recorded.OwnerId
        && stored.OwnerLeaseGeneration == recorded.OwnerLeaseGeneration
        && stored.ObjectGeneration == recorded.ObjectGeneration
        && stored.AuthorityOwnerGeneration == recorded.AuthorityOwnerGeneration
        && stored.Allocation == recorded.Allocation
        && stored.Payload.Span.SequenceEqual(recorded.Payload.Span);

    // The relocation flow settles these objects (§5.1, relocation flow §9). Member records keep
    // Prepared after an aborted aggregate, so Prepared without an open aggregate counts only while
    // this Actor's own relocation is running.
    private static bool IsRelocating(object execution, ZLinkAuthoritySnapshot? stored) =>
        stored
            is { HasOpenAggregate: true }
                or { Relocation.Phase: Pb.RelocationPhase.Preparing or Pb.RelocationPhase.Captured }
        || stored is { Relocation.Phase: Pb.RelocationPhase.Prepared }
            && execution is ZLinkActorRuntimeState actor
            && IsRelocationLifecycleOwned(actor);

    private static bool IsSteady(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => IsSteadyActor(actor),
            ZLinkSpotActivation spot => IsSteadySpot(spot),
            _ => true,
        };

    private static bool HasEnded(object execution) =>
        execution switch
        {
            ZLinkActorRuntimeState actor => actor.ContextInvalidated,
            ZLinkSpotActivation spot => spot.IsDisposed || spot.HasCommittedClose,
            _ => true,
        };

    private static ReadOnlyMemory<byte> ReplacementPayload(
        object execution,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkLocationOwnerToken owner
    )
    {
        if (
            execution is ZLinkActorRuntimeState
            && ZLinkActorAuthorityPayloadCodec.IsSteadyReady(snapshot.Payload.Span)
            && ZLinkActorAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var actor)
        )
            return ZLinkActorOwnershipCoordinator.EncodeAuthorityPayload(
                snapshot.Payload,
                actor with
                {
                    OwnerLeaseGeneration = checked((ulong)owner.LeaseGeneration),
                }
            );
        if (
            execution is ZLinkSpotActivation { SpotKind: ZLinkSpotKind.Instance }
            && ZLinkInstanceSpotAuthorityPayloadCodec.TryDecode(
                snapshot.Payload.Span,
                out var instance
            )
            && instance.State == ZLinkInstanceSpotAuthorityState.Ready
        )
            return ZLinkInstanceSpotAuthorityPayloadCodec.Encode(
                instance with
                {
                    OwnerLeaseGeneration = checked((ulong)owner.LeaseGeneration),
                }
            );
        if (
            execution is ZLinkSpotActivation
            && ZLinkUserSpotAuthorityPayloadCodec.TryDecode(snapshot.Payload.Span, out var spot)
            && spot.State == ZLinkUserSpotAuthorityState.Ready
        )
            return ZLinkUserSpotAuthorityPayloadCodec.Encode(
                spot with
                {
                    OwnerLeaseGeneration = checked((ulong)owner.LeaseGeneration),
                }
            );
        return default;
    }
}
