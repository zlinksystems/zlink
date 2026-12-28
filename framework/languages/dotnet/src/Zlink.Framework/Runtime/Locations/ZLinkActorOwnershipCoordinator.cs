using System.Buffers.Binary;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal readonly record struct ZLinkCommittedActorAuthority(
    ulong AuthorityOwnerGeneration,
    ZLinkMeshName MeshName,
    ulong NodeGeneration,
    ulong OwnerLeaseGeneration,
    ZLinkAuthoritySnapshot Snapshot
);

internal enum ZLinkActorClaimStatus
{
    Claimed = 1,
    AlreadyOwned = 2,
    Conflict = 3,
    StoreFailure = 4,
}

internal readonly record struct ZLinkActorClaimResult(
    ZLinkActorClaimStatus Status,
    ZLinkActorLocation? Existing,
    ulong ObjectGeneration = 0
);

internal readonly record struct ZLinkActorClaimActivation<TActor>(
    TActor? Activated,
    ZLinkActorLocation? ExistingLocation
)
    where TActor : class;

internal sealed class ZLinkActorOwnershipCoordinator(
    ZLinkLocationRuntime runtime,
    ZLinkStoreLocationResolvers resolver
) : IZLinkActorLocationLifecycle, IAsyncDisposable, IDisposable
{
    private readonly ZLinkStateLane _lane = new();
    private readonly SemaphoreSlim _backgroundDrainGate = new(1, 1);
    private readonly Dictionary<ZLinkActorId, TrackedActor> _actors = [];

    // Release and reconciliation work, which can outlive its record in _actors.
    private readonly HashSet<Task> _backgroundTasks = [];

    // Store writes in progress. Disposal waits for them because they come back to the lane.
    private int _activeWrites;
    private TaskCompletionSource? _writesDrained;
    private CancellationTokenSource _reconciliationStop = new();
    private bool _backgroundStopping;
    private bool _disposed;
    private TaskCompletionSource? _disposeCompletion;

    /// <summary>
    /// Raised with the deactivation of a record that a write found to be no longer owned here. The
    /// record is already out of tracking.
    /// </summary>
    internal event Action<Func<CancellationToken, ValueTask>>? OwnershipLost;

    public async ValueTask<
        ZLinkActorClaimActivation<TActor>
    > ExecuteActorClaimThenActivateAsync<TActor>(
        ZLinkMeshName meshName,
        string actorType,
        ZLinkActorId actorId,
        RoutingId nodeRid,
        Func<CancellationToken, ValueTask>? deactivate,
        Func<CancellationToken, ValueTask<TActor>> activate,
        CancellationToken cancellationToken,
        ZLinkActorClaimMode claimMode = ZLinkActorClaimMode.NewOwner
    )
        where TActor : class
    {
        if (claimMode == ZLinkActorClaimMode.StagedRelocation)
            return new ZLinkActorClaimActivation<TActor>(
                await activate(cancellationToken).ConfigureAwait(false),
                null
            );

        var claim = await ClaimActorCoreAsync(
                meshName,
                actorType,
                actorId,
                nodeRid,
                deactivate,
                cancellationToken
            )
            .ConfigureAwait(false);
        switch (claim.Status)
        {
            case ZLinkActorClaimStatus.AlreadyOwned:
                return new ZLinkActorClaimActivation<TActor>(null, null);

            case ZLinkActorClaimStatus.Conflict:
                return new ZLinkActorClaimActivation<TActor>(null, claim.Existing);

            case ZLinkActorClaimStatus.StoreFailure:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    $"Actor '{actorId}' cannot be created because the location store is unavailable."
                );
        }

        try
        {
            runtime.EnsureOwnerAdmissionOpen();
            var activated = await activate(cancellationToken).ConfigureAwait(false);
            runtime.EnsureOwnerAdmissionOpen();
            return new ZLinkActorClaimActivation<TActor>(activated, null);
        }
        catch (Exception activationFailure)
        {
            // The claim preceded the failed activation; without a rollback
            // the key would stay owned by an instance that never existed.
            await MarkActivationFailedAsync(actorId, claim.ObjectGeneration).ConfigureAwait(false);
            try
            {
                await ReleaseActorAsync(actorId, claim.ObjectGeneration, CancellationToken.None)
                    .ConfigureAwait(false);
            }
            catch (Exception releaseFailure)
            {
                await StartActivationFailureReconciliationAsync(actorId, claim.ObjectGeneration)
                    .ConfigureAwait(false);
                throw new AggregateException(activationFailure, releaseFailure);
            }
            throw;
        }
    }

    private async ValueTask<ZLinkActorClaimResult> ClaimActorCoreAsync(
        ZLinkMeshName meshName,
        string actorType,
        ZLinkActorId actorId,
        RoutingId nodeRid,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken
    )
    {
        var canonical = actorId;
        while (
            await _lane
                .RunAsync(() =>
                    _actors.TryGetValue(canonical, out var tracked) && tracked.ActivationFailed
                        ? tracked.Snapshot.ObjectGeneration
                        : (ulong?)null
                )
                .ConfigureAwait(false)
                is { } failedGeneration
        )
        {
            try
            {
                await ReleaseActorAsync(actorId, failedGeneration, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                return new ZLinkActorClaimResult(ZLinkActorClaimStatus.StoreFailure, null);
            }
        }

        ZLinkAuthorityReadResult read;
        try
        {
            read = await runtime
                .Store.ReadAuthorityAsync(
                    ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value),
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch
        {
            return new ZLinkActorClaimResult(ZLinkActorClaimStatus.StoreFailure, null);
        }

        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || !ZLinkActorAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var authority
            )
        )
            return read is ZLinkAuthorityReadResult.Missing
                ? new ZLinkActorClaimResult(ZLinkActorClaimStatus.StoreFailure, null)
                : new ZLinkActorClaimResult(ZLinkActorClaimStatus.Conflict, null);

        if (
            !string.Equals(authority.ActorId, actorId.Value, StringComparison.Ordinal)
            || !string.Equals(authority.StableType, actorType, StringComparison.Ordinal)
            || !string.Equals(authority.MeshName, meshName.Value, StringComparison.Ordinal)
            || authority.NodeRid != nodeRid
        )
            return new ZLinkActorClaimResult(
                ZLinkActorClaimStatus.Conflict,
                ToLocation(found.Snapshot, authority)
            );

        var claimed = await _lane
            .RunAsync(() => TrackOnLane(canonical, found.Snapshot, authority, deactivate) is null)
            .ConfigureAwait(false);
        return new ZLinkActorClaimResult(
            claimed ? ZLinkActorClaimStatus.Claimed : ZLinkActorClaimStatus.AlreadyOwned,
            null,
            found.Snapshot.ObjectGeneration
        );
    }

    public async ValueTask PublishActorRefAsync(
        ZLinkActorId actorId,
        ActorRef actorRef,
        CancellationToken cancellationToken = default
    )
    {
        await RenewOwnedActorAsync(actorId, static payload => payload, actorRef, cancellationToken)
            .ConfigureAwait(false);
    }

    internal async ValueTask AdoptCommittedActorAuthorityAsync(
        ZLinkActorId actorId,
        string actorType,
        ActorRef actorRef,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    )
    {
        var stopToken = await _lane
            .RunAsync(() =>
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                return _reconciliationStop.Token;
            })
            .ConfigureAwait(false);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            stopToken
        );
        var readToken = linked.Token;
        var owner = runtime.OwnerToken;
        var delay =
            runtime.PollingInterval > TimeSpan.Zero
                ? runtime.PollingInterval
                : TimeSpan.FromMilliseconds(50);
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value);
        ZLinkAuthorityReadResult read;
        while (true)
        {
            await _lane
                .RunAsync(() =>
                    ThrowIfAdoptionStoppedOrLeaseLostOnLane(actorId, owner, cancellationToken)
                )
                .ConfigureAwait(false);
            try
            {
                read = await runtime.Store.ReadAuthorityAsync(key, readToken).ConfigureAwait(false);
                break;
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsTransientReadFailure(error, readToken))
            {
                if (!runtime.IsOwnerLeaseValid(owner))
                    throw;
                try
                {
                    await Task.Delay(delay, runtime.TimeProvider, readToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                    when (!cancellationToken.IsCancellationRequested
                        && stopToken.IsCancellationRequested
                    )
                {
                    throw AdoptionShuttingDown(actorId);
                }
            }
            catch (Exception error)
                when ((
                        error is OperationCanceledException
                        || ZLinkLocationStoreFailure.IsTransientReadFailure(
                            error,
                            CancellationToken.None
                        )
                    )
                    && !cancellationToken.IsCancellationRequested
                    && stopToken.IsCancellationRequested
                )
            {
                throw AdoptionShuttingDown(actorId);
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw;
            }
        }
        await _lane
            .RunAsync(() =>
                ThrowIfAdoptionStoppedOrLeaseLostOnLane(actorId, owner, cancellationToken)
            )
            .ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' committed creation authority is missing.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );

        await AdoptCommittedActorAuthorityAsync(
                actorId,
                actorType,
                actorRef,
                found.Snapshot,
                deactivate,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask AdoptCommittedActorAuthorityAsync(
        string actorId,
        string actorType,
        ActorRef actorRef,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    ) =>
        AdoptCommittedActorAuthorityAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            actorType,
            actorRef,
            deactivate,
            cancellationToken
        );

    internal async ValueTask AdoptCommittedActorAuthorityAsync(
        ZLinkActorId actorId,
        string actorType,
        ActorRef actorRef,
        ZLinkAuthoritySnapshot snapshot,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    )
    {
        var owner = runtime.OwnerToken;
        if (
            await IsAdoptedAsync(actorId, actorType, actorRef, snapshot, owner, cancellationToken)
                .ConfigureAwait(false)
        )
            return;

        if (
            snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || snapshot.ObjectGeneration != actorRef.ObjectGeneration
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                snapshot.Payload.Span,
                out var authority
            )
            || authority.State != ZLinkActorAuthorityState.Ready
            || !string.Equals(authority.ActorId, actorId.Value, StringComparison.Ordinal)
            || !string.Equals(authority.StableType, actorType, StringComparison.Ordinal)
            || !string.Equals(authority.MeshName, actorRef.MeshName, StringComparison.Ordinal)
            || authority.NodeRid != actorRef.NodeRid
            || !string.Equals(snapshot.OwnerId, owner.OwnerId, StringComparison.Ordinal)
            || snapshot.OwnerLeaseGeneration != owner.LeaseGeneration
            || !string.Equals(authority.OwnerId, owner.OwnerId, StringComparison.Ordinal)
            || authority.OwnerLeaseGeneration != checked((ulong)owner.LeaseGeneration)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' committed creation authority does not belong to this runtime.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );

        await TrackAdoptedActorAuthorityAsync(
                actorId,
                owner,
                snapshot,
                authority,
                deactivate,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask AdoptCommittedActorAuthorityAsync(
        string actorId,
        string actorType,
        ActorRef actorRef,
        ZLinkAuthoritySnapshot snapshot,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    ) =>
        AdoptCommittedActorAuthorityAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            actorType,
            actorRef,
            snapshot,
            deactivate,
            cancellationToken
        );

    private void ThrowIfAdoptionStoppedOrLeaseLostOnLane(
        ZLinkActorId actorId,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_backgroundStopping || _reconciliationStop.IsCancellationRequested)
            throw AdoptionShuttingDown(actorId);
        if (!runtime.IsOwnerLeaseValid(owner))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' owner lease is no longer valid during committed authority adoption.",
                ZLinkRetryAdvice.DoNotRetry
            );
    }

    private static ZLinkFrameworkException AdoptionShuttingDown(ZLinkActorId actorId) =>
        new(
            ZLinkFrameworkErrorKind.ShuttingDown,
            $"Actor '{actorId}' authority adoption stopped because the runtime is shutting down.",
            ZLinkRetryAdvice.DoNotRetry
        );

    private void TrackOrRefreshOnLane(
        ZLinkActorId actorId,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload,
        Func<CancellationToken, ValueTask>? deactivate
    )
    {
        if (
            TrackOnLane(actorId, snapshot, payload, deactivate) is not { } tracked
            || !tracked.Snapshot.HasSameOwnership(snapshot)
        )
            return;
        tracked.Snapshot = snapshot;
        tracked.Payload = payload;
    }

    private ValueTask TrackAdoptedActorAuthorityAsync(
        ZLinkActorId actorId,
        ZLinkLocationOwnerToken owner,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken
    ) =>
        _lane.RunAsync(() =>
        {
            ThrowIfAdoptionStoppedOrLeaseLostOnLane(actorId, owner, cancellationToken);
            TrackOrRefreshOnLane(actorId, snapshot, payload, deactivate);
        });

    private ValueTask<bool> IsAdoptedAsync(
        ZLinkActorId actorId,
        string actorType,
        ActorRef actorRef,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken
    ) =>
        _lane.RunAsync(() =>
        {
            ThrowIfAdoptionStoppedOrLeaseLostOnLane(actorId, owner, cancellationToken);
            if (
                TrackedIncarnationOnLane(
                    actorId,
                    actorRef.ObjectGeneration,
                    snapshot.AuthorityOwnerGeneration
                )
                is not { } tracked
            )
                return false;
            // The caller goes on to serve the Actor, so a record of a later stay refuses it.
            if (
                !tracked.Snapshot.HasSameOwnership(snapshot)
                || tracked.Payload.NodeRid != actorRef.NodeRid
                || !string.Equals(tracked.Payload.StableType, actorType, StringComparison.Ordinal)
            )
                throw AlreadyTracked(actorId);
            return true;
        });

    /// <summary>
    /// The rule for registering an Actor that may already be tracked (Location runtime §3.2,
    /// §5.1). A record that is as new as the registration, or newer, is kept and returned. Null
    /// means that a new record takes the place: the tracked one is an ended incarnation, or the
    /// same one from before it moved away. An ended incarnation is refused.
    /// </summary>
    private TrackedActor? TrackedIncarnationOnLane(
        ZLinkActorId actorId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration
    )
    {
        if (
            !_actors.TryGetValue(actorId, out var tracked)
            || tracked.Snapshot.ObjectGeneration < objectGeneration
        )
            return null;
        if (tracked.Snapshot.ObjectGeneration > objectGeneration)
            throw AlreadyTracked(actorId);
        return tracked.Snapshot.AuthorityOwnerGeneration < authorityOwnerGeneration
            ? null
            : tracked;
    }

    /// <summary>Returns the record that was kept, or null when a new one was installed.</summary>
    private TrackedActor? TrackOnLane(
        ZLinkActorId actorId,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload,
        Func<CancellationToken, ValueTask>? deactivate
    )
    {
        if (
            TrackedIncarnationOnLane(
                actorId,
                snapshot.ObjectGeneration,
                snapshot.AuthorityOwnerGeneration
            ) is
            { } tracked
        )
            return tracked;
        ObjectDisposedException.ThrowIf(_disposed, this);
        _actors[actorId] = new TrackedActor(snapshot, payload, deactivate);
        return null;
    }

    private static ZLinkFrameworkException AlreadyTracked(ZLinkActorId actorId) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Actor '{actorId}' is already tracked with another authority.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );

    internal async ValueTask NotifyActorJoinedSpotAsync(
        ZLinkActorId actorId,
        ZLinkSpotId spotId,
        ulong spotGeneration,
        CancellationToken cancellationToken = default,
        ActorRef? expectedActorRef = null
    )
    {
        await RenewOwnedActorAsync(
                actorId,
                payload =>
                    payload with
                    {
                        CurrentSpotKind = ZLinkSpotKind.User,
                        CurrentSpotId = spotId.Value,
                        CurrentSpotGeneration = spotGeneration,
                    },
                expectedActorRef: expectedActorRef,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask NotifyActorJoinedSpotAsync(
        string actorId,
        string spotId,
        ulong spotGeneration,
        CancellationToken cancellationToken = default,
        ActorRef? expectedActorRef = null
    ) =>
        NotifyActorJoinedSpotAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            ZLinkSpotId.FromBoundary(spotId, nameof(spotId)),
            spotGeneration,
            cancellationToken,
            expectedActorRef
        );

    internal async ValueTask<(
        ZLinkAuthoritySnapshot Authority,
        ZLinkActorRelocationAuthorityPayload Phase
    )?> ReadTransferredActorAuthorityPhaseAsync(
        ZLinkActorId actorId,
        ActorRef actorRef,
        CancellationToken cancellationToken = default
    )
    {
        var read = await runtime
            .Store.ReadAuthorityAsync(
                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value),
                cancellationToken
            )
            .ConfigureAwait(false);
        return
            read is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.ObjectGeneration == actorRef.ObjectGeneration
            && TryDecodeRelocationPhase(found.Snapshot.Payload, out var phase, out _)
            ? (found.Snapshot, phase)
            : null;
    }

    internal ValueTask<(
        ZLinkAuthoritySnapshot Authority,
        ZLinkActorRelocationAuthorityPayload Phase
    )?> ReadTransferredActorAuthorityPhaseAsync(
        string actorId,
        ActorRef actorRef,
        CancellationToken cancellationToken = default
    ) =>
        ReadTransferredActorAuthorityPhaseAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            actorRef,
            cancellationToken
        );

    internal async ValueTask<ZLinkCommittedActorAuthority> CommitTransferredActorAuthorityAsync(
        ZLinkActorId actorId,
        ActorRef actorRef,
        ZLinkMeshName meshName,
        ZLinkSpotId spotId,
        ulong spotGeneration,
        ZLinkSpotKind spotKind,
        Guid relocationId,
        ZLinkRemoteActorBoundSessionRoute boundSessionRoute,
        ZLinkRelocationManifestReference relocationReference,
        ZLinkRelocationEnvelope relocationRoot,
        ulong targetAttemptGeneration,
        ulong targetAuthorityOwnerGeneration,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    )
    {
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value);
        var read = await runtime
            .Store.ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                found.Snapshot.Payload.Span,
                out var authority
            )
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' does not have readable authority during handoff."
            );

        var snapshot = found.Snapshot;
        if (snapshot.ObjectGeneration != actorRef.ObjectGeneration)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                $"Actor '{actorId}' authority generation changed during handoff."
            );
        if (
            authority.NodeRid == actorRef.NodeRid
            && string.Equals(authority.CurrentSpotId, spotId.Value, StringComparison.Ordinal)
            && authority.CurrentSpotGeneration == spotGeneration
            && authority.CurrentSpotKind == spotKind
        )
        {
            if (snapshot.AuthorityOwnerGeneration != targetAuthorityOwnerGeneration)
                throw new ZLinkRelocationDataLostException(
                    $"Actor '{actorId}' committed authority does not match its expected target generation."
                );
            if (
                !ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                    snapshot.Payload.Span,
                    out var existingPublication
                )
                || !string.Equals(
                    existingPublication.Reference,
                    relocationReference.Reference,
                    StringComparison.Ordinal
                )
                || existingPublication.ChecksumCrc32c != relocationReference.ChecksumCrc32c
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DataLost,
                    $"Actor '{actorId}' committed authority references another relocation root.",
                    retryAdvice: ZLinkRetryAdvice.DoNotRetry
                );
            await TrackCommittedActorAuthorityAsync(actorId, snapshot, authority, deactivate)
                .ConfigureAwait(false);
            return new ZLinkCommittedActorAuthority(
                snapshot.AuthorityOwnerGeneration,
                ZLinkMeshName.FromBoundary(authority.MeshName, nameof(authority.MeshName)),
                authority.NodeGeneration,
                authority.OwnerLeaseGeneration,
                snapshot
            );
        }

        var descriptors = await resolver
            .ListLiveMeshNodesAsync(meshName.Value, cancellationToken)
            .ConfigureAwait(false);
        var target = descriptors.SingleOrDefault(descriptor => descriptor.Rid == actorRef.NodeRid);
        if (
            target is null
            || target.State == ZLinkFrameworkRuntimeState.Draining
            || target.LifecycleGeneration == 0
            || string.IsNullOrWhiteSpace(target.OwnerId)
            || target.LeaseGeneration <= 0
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"Actor '{actorId}' handoff target is not a live mesh node."
            );

        var targetOwner = new ZLinkLocationOwnerToken(target.OwnerId, target.LeaseGeneration);
        if (
            targetAttemptGeneration is 0 or > long.MaxValue
            || targetAuthorityOwnerGeneration <= snapshot.AuthorityOwnerGeneration
            || targetAuthorityOwnerGeneration > long.MaxValue
        )
            throw new ZLinkRelocationDataLostException(
                $"Actor '{actorId}' handoff has an invalid expected authority generation."
            );

        var applicationPayload = ZLinkActorAuthorityPayloadCodec.Encode(
            authority with
            {
                State = ZLinkActorAuthorityState.Ready,
                CurrentSpotId = spotId.Value,
                CurrentSpotGeneration = spotGeneration,
                CurrentSpotKind = spotKind,
                OwnerId = targetOwner.OwnerId,
                OwnerLeaseGeneration = checked((ulong)targetOwner.LeaseGeneration),
                MeshName = meshName.Value,
                NodeRid = target.Rid,
                NodeGeneration = target.LifecycleGeneration,
            }
        );
        var relocationBytes = relocationId.ToByteArray(bigEndian: true);
        var authorityPayload = ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
            applicationPayload,
            new ZLinkCanonicalRelocationAuthorityState(
                System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                    relocationBytes.AsSpan(0, 8)
                ),
                System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(
                    relocationBytes.AsSpan(8, 8)
                ),
                targetAttemptGeneration,
                authority.NodeRid.ToHex(),
                authority.NodeGeneration,
                snapshot.OwnerId,
                checked((ulong)snapshot.OwnerLeaseGeneration),
                target.Rid.ToHex(),
                target.LifecycleGeneration,
                targetOwner.OwnerId,
                checked((ulong)targetOwner.LeaseGeneration),
                snapshot.OwnerId,
                checked((ulong)snapshot.OwnerLeaseGeneration),
                authority.NodeRid.ToHex(),
                authority.NodeGeneration,
                ZLinkServiceWireCodec.ToPersistedRelocationPhase(Pb.RelocationPhase.Activated),
                0
            )
            {
                AggregateGeneration = relocationRoot.AggregateGeneration,
                CoordinatorExpectedAuthorityStoreVersion = snapshot.StoreVersion,
                RelocationReference = relocationReference.Reference,
                RelocationChecksumCrc32c = relocationReference.ChecksumCrc32c,
            },
            relocationRoot
        );

        var targetAllocation = snapshot.Allocation with
        {
            State = ZLinkPlacementAllocationState.Active,
            Descriptor = new ZLinkMeshNodeDescriptorKey(target.MeshName, target.Rid),
            DescriptorLifecycleGeneration = target.LifecycleGeneration,
        };
        var result = await runtime
            .Store.CompareExchangeAuthorityAsync(
                key,
                snapshot.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    authorityPayload,
                    ZLinkAuthorityGenerationTransition.NewOwner,
                    targetOwner,
                    targetAllocation,
                    targetAuthorityOwnerGeneration
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        switch (result)
        {
            case ZLinkAuthorityCompareExchangeResult.Stored stored:
                if (stored.Snapshot.AuthorityOwnerGeneration != targetAuthorityOwnerGeneration)
                    throw new ZLinkRelocationDataLostException(
                        $"Actor '{actorId}' authority commit did not preserve the expected target generation."
                    );
                await TrackCommittedActorAuthorityAsync(
                        actorId,
                        stored.Snapshot,
                        authority with
                        {
                            State = ZLinkActorAuthorityState.Ready,
                            CurrentSpotId = spotId.Value,
                            CurrentSpotGeneration = spotGeneration,
                            CurrentSpotKind = spotKind,
                            OwnerId = targetOwner.OwnerId,
                            OwnerLeaseGeneration = checked((ulong)targetOwner.LeaseGeneration),
                            MeshName = meshName.Value,
                            NodeRid = target.Rid,
                            NodeGeneration = target.LifecycleGeneration,
                        },
                        deactivate
                    )
                    .ConfigureAwait(false);
                return new ZLinkCommittedActorAuthority(
                    stored.Snapshot.AuthorityOwnerGeneration,
                    meshName,
                    target.LifecycleGeneration,
                    checked((ulong)targetOwner.LeaseGeneration),
                    stored.Snapshot
                );

            case ZLinkAuthorityCompareExchangeResult.Conflict { MembershipFailure: { } failure }:
                throw new ZLinkFrameworkException(
                    failure,
                    $"Actor '{actorId}' target membership authority rejected the commit."
                );

            case ZLinkAuthorityCompareExchangeResult.Conflict conflict:
                if (
                    TryResolveCommittedAuthority(
                        conflict.Current,
                        actorRef,
                        spotId,
                        spotGeneration,
                        spotKind,
                        relocationId,
                        relocationReference,
                        out var currentSnapshot,
                        out var currentAuthority
                    )
                )
                {
                    if (currentSnapshot.AuthorityOwnerGeneration != targetAuthorityOwnerGeneration)
                        throw new ZLinkRelocationDataLostException(
                            $"Actor '{actorId}' reconciled authority does not match its expected target generation."
                        );
                    await TrackCommittedActorAuthorityAsync(
                            actorId,
                            currentSnapshot,
                            currentAuthority,
                            deactivate
                        )
                        .ConfigureAwait(false);
                    return new ZLinkCommittedActorAuthority(
                        currentSnapshot.AuthorityOwnerGeneration,
                        ZLinkMeshName.FromBoundary(
                            currentAuthority.MeshName,
                            nameof(currentAuthority.MeshName)
                        ),
                        currentAuthority.NodeGeneration,
                        currentAuthority.OwnerLeaseGeneration,
                        currentSnapshot
                    );
                }
                //  The message says the authority changed but not how, so
                //  the axis that actually moved never reaches a log.
                Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"handoff_cas_conflict actor={actorId} expected_version={snapshot.StoreVersion} expected_target_gen={targetAuthorityOwnerGeneration} current={conflict.Current.GetType().Name} current_detail={DescribeAuthority(conflict.Current)}"
                );
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' authority changed during handoff commit.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );

            case ZLinkAuthorityCompareExchangeResult.GenerationExhausted:
                throw new ZLinkAuthorityGenerationExhaustedException(
                    $"committing Actor '{actorId}' handoff authority"
                );

            default:
                throw new InvalidOperationException(
                    "The authority store returned an invalid Actor handoff result."
                );
        }
    }

    internal ValueTask<ZLinkCommittedActorAuthority> CommitTransferredActorAuthorityAsync(
        string actorId,
        ActorRef actorRef,
        string meshName,
        string spotId,
        ulong spotGeneration,
        ZLinkSpotKind spotKind,
        Guid relocationId,
        ZLinkRemoteActorBoundSessionRoute boundSessionRoute,
        ZLinkRelocationManifestReference relocationReference,
        ZLinkRelocationEnvelope relocationRoot,
        ulong targetAttemptGeneration,
        ulong targetAuthorityOwnerGeneration,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    ) =>
        CommitTransferredActorAuthorityAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            actorRef,
            ZLinkMeshName.FromBoundary(meshName, nameof(meshName)),
            ZLinkSpotId.FromBoundary(spotId, nameof(spotId)),
            spotGeneration,
            spotKind,
            relocationId,
            boundSessionRoute,
            relocationReference,
            relocationRoot,
            targetAttemptGeneration,
            targetAuthorityOwnerGeneration,
            deactivate,
            cancellationToken
        );

    //  Renders an authority read for a trace line without assuming it was found.
    private static string DescribeAuthority(ZLinkAuthorityReadResult read)
    {
        return read is ZLinkAuthorityReadResult.Found found
            ? $"owner={found.Snapshot.OwnerId} lease={found.Snapshot.OwnerLeaseGeneration} "
                + $"object_gen={found.Snapshot.ObjectGeneration} "
                + $"authority_gen={found.Snapshot.AuthorityOwnerGeneration} "
                + $"version={found.Snapshot.StoreVersion}"
            : "missing";
    }

    private static bool TryResolveCommittedAuthority(
        ZLinkAuthorityReadResult current,
        ActorRef actorRef,
        ZLinkSpotId spotId,
        ulong spotGeneration,
        ZLinkSpotKind spotKind,
        Guid relocationId,
        ZLinkRelocationManifestReference relocationReference,
        out ZLinkAuthoritySnapshot snapshot,
        out ZLinkActorAuthorityPayload authority
    )
    {
        if (
            current is ZLinkAuthorityReadResult.Found canonicalFound
            && canonicalFound.Snapshot.ObjectGeneration == actorRef.ObjectGeneration
            && ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                canonicalFound.Snapshot.Payload.Span,
                out var canonical
            )
        )
        {
            Span<byte> relocationBytes = stackalloc byte[16];
            relocationId.TryWriteBytes(relocationBytes, bigEndian: true, out _);
            var relocationMatches =
                BinaryPrimitives.ReadUInt64BigEndian(relocationBytes) == canonical.RelocationHigh
                && BinaryPrimitives.ReadUInt64BigEndian(relocationBytes[8..])
                    == canonical.RelocationLow;
            if (
                relocationMatches
                && string.Equals(
                    canonical.RelocationReference,
                    relocationReference.Reference,
                    StringComparison.Ordinal
                )
                && canonical.RelocationChecksumCrc32c == relocationReference.ChecksumCrc32c
                && ZLinkActorAuthorityPayloadCodec.TryDecode(
                    canonical.SteadyAuthorityPayload.Span,
                    out authority
                )
                && authority.NodeRid == actorRef.NodeRid
                && string.Equals(authority.CurrentSpotId, spotId.Value, StringComparison.Ordinal)
                && authority.CurrentSpotGeneration == spotGeneration
                && authority.CurrentSpotKind == spotKind
            )
            {
                snapshot = canonicalFound.Snapshot;
                return true;
            }
        }

        if (
            current is ZLinkAuthorityReadResult.Found found
            && found.Snapshot.ObjectGeneration == actorRef.ObjectGeneration
            && TryDecodeRelocationPhase(found.Snapshot.Payload, out var phase, out var publication)
            && phase.RelocationId == relocationId
            && publication is not null
            && string.Equals(
                publication.Reference,
                relocationReference.Reference,
                StringComparison.Ordinal
            )
            && publication.ChecksumCrc32c == relocationReference.ChecksumCrc32c
            && publication.AggregateId == relocationReference.AggregateId
            && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                found.Snapshot.Payload.Span,
                out authority
            )
            && authority.NodeRid == actorRef.NodeRid
            && string.Equals(authority.CurrentSpotId, spotId.Value, StringComparison.Ordinal)
            && authority.CurrentSpotGeneration == spotGeneration
            && authority.CurrentSpotKind == spotKind
        )
        {
            snapshot = found.Snapshot;
            return true;
        }

        snapshot = null!;
        authority = null!;
        return false;
    }

    /// <summary>Registers the authority that the caller commits.</summary>
    internal ValueTask TrackCommittedActorAuthorityAsync(
        ZLinkActorId actorId,
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload,
        Func<CancellationToken, ValueTask>? deactivate
    ) => _lane.RunAsync(() => TrackOrRefreshOnLane(actorId, snapshot, payload, deactivate));

    internal async ValueTask NotifyActorMovedToEntrySpotAsync(
        ZLinkActorId actorId,
        RoutingId targetNodeRid,
        CancellationToken cancellationToken = default
    )
    {
        await RenewOwnedActorAsync(
                actorId,
                payload =>
                    payload.NodeRid != targetNodeRid
                        ? throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.Unavailable,
                            $"Actor '{actorId}' owner changed before its Entry Spot update."
                        )
                        : RestoreEntrySpotCore(actorId, payload),
                expectedActorRef: null,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask NotifyActorMovedToEntrySpotAsync(
        string actorId,
        RoutingId targetNodeRid,
        CancellationToken cancellationToken = default
    ) =>
        NotifyActorMovedToEntrySpotAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            targetNodeRid,
            cancellationToken
        );

    internal async ValueTask NotifyActorLeftSpotAsync(
        ZLinkActorId actorId,
        CancellationToken cancellationToken = default
    )
    {
        await RenewOwnedActorAsync(
                actorId,
                payload => RestoreEntrySpotCore(actorId, payload),
                expectedActorRef: null,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask NotifyActorLeftSpotAsync(
        string actorId,
        CancellationToken cancellationToken = default
    ) =>
        NotifyActorLeftSpotAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            cancellationToken
        );

    internal async ValueTask NotifyActorLeftSpotAsync(
        ZLinkActorId actorId,
        ZLinkSpotId targetEntrySpotId,
        ulong targetEntrySpotGeneration,
        CancellationToken cancellationToken = default
    )
    {
        if (targetEntrySpotGeneration == 0)
            throw new ArgumentOutOfRangeException(nameof(targetEntrySpotGeneration));
        await RenewOwnedActorAsync(
                actorId,
                payload =>
                    payload with
                    {
                        CurrentSpotKind = ZLinkSpotKind.Entry,
                        CurrentSpotId = targetEntrySpotId.Value,
                        CurrentSpotGeneration = targetEntrySpotGeneration,
                    },
                expectedActorRef: null,
                cancellationToken: cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal ValueTask NotifyActorLeftSpotAsync(
        string actorId,
        string targetEntrySpotId,
        ulong targetEntrySpotGeneration,
        CancellationToken cancellationToken = default
    ) =>
        NotifyActorLeftSpotAsync(
            ZLinkActorId.FromBoundary(actorId, nameof(actorId)),
            ZLinkSpotId.FromBoundary(targetEntrySpotId, nameof(targetEntrySpotId)),
            targetEntrySpotGeneration,
            cancellationToken
        );

    private ZLinkActorAuthorityPayload RestoreEntrySpotCore(
        ZLinkActorId actorId,
        ZLinkActorAuthorityPayload payload
    )
    {
        if (
            !_actors.TryGetValue(actorId, out var tracked)
            || string.IsNullOrEmpty(tracked.EntrySpotId)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' Entry Spot identity is unavailable."
            );
        return payload with
        {
            CurrentSpotKind = ZLinkSpotKind.Entry,
            CurrentSpotId = tracked.EntrySpotId,
            CurrentSpotGeneration = tracked.EntrySpotGeneration,
        };
    }

    internal async ValueTask<bool> PublishClosingAsync(
        ZLinkActorRuntimeState actor,
        ZLinkBackendActorRef actorRef
    )
    {
        var actorId = actor.RuntimeActorId;
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value);
        var tracked = await _lane
            .RunAsync(() =>
            {
                if (_actors.TryGetValue(actorId, out var current))
                    _activeWrites++;
                return current;
            })
            .ConfigureAwait(false);
        if (tracked is null)
        {
            if (
                await runtime.Store.ReadAuthorityAsync(key).ConfigureAwait(false)
                is ZLinkAuthorityReadResult.Missing
            )
                return false;
            throw DestroyAuthorityChanged(actorId);
        }

        try
        {
            return await PublishTrackedClosingAsync(actorId, key, tracked, actorRef)
                .ConfigureAwait(false);
        }
        finally
        {
            await EndWriteAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask<bool> PublishTrackedClosingAsync(
        ZLinkActorId actorId,
        ZLinkAuthorityKey key,
        TrackedActor tracked,
        ZLinkBackendActorRef actorRef
    )
    {
        await tracked.WriteGate.WaitAsync().ConfigureAwait(false);
        try
        {
            var snapshot = await _lane
                .RunAsync(() =>
                    _actors.GetValueOrDefault(actorId) == tracked ? tracked.Snapshot : null
                )
                .ConfigureAwait(false);
            if (
                snapshot is null
                || snapshot.ObjectGeneration != actorRef.Generation
                || tracked.Payload.NodeRid != actorRef.NodeRid
                || snapshot.Relocation is not null
            )
                throw DestroyAuthorityChanged(actorId);
            if (ZLinkActorAuthorityPayloadCodec.IsClosing(snapshot))
                return true;
            if (!ZLinkActorAuthorityPayloadCodec.IsSteadyReady(snapshot.Payload.Span))
                throw DestroyAuthorityChanged(actorId);

            var payload = tracked.Payload with { State = ZLinkActorAuthorityState.Closing };
            var encoded = ZLinkActorAuthorityPayloadCodec.Encode(payload);
            ZLinkAuthorityCompareExchangeResult exchanged;
            try
            {
                exchanged = await runtime
                    .Store.CompareExchangeAuthorityAsync(
                        key,
                        snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            encoded,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        ),
                        CancellationToken.None
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception failure)
                when (ZLinkLocationStoreFailure.IsIndeterminate(failure, CancellationToken.None))
            {
                var read = await runtime.Store.ReadAuthorityAsync(key).ConfigureAwait(false);
                if (
                    read is not ZLinkAuthorityReadResult.Found found
                    || !IsPublishedClosing(found.Snapshot)
                )
                    throw;
                exchanged = new ZLinkAuthorityCompareExchangeResult.Stored(found.Snapshot);
            }
            var closing = exchanged switch
            {
                ZLinkAuthorityCompareExchangeResult.Stored stored => stored.Snapshot,
                ZLinkAuthorityCompareExchangeResult.Conflict
                {
                    Current: ZLinkAuthorityReadResult.Found found
                } when IsPublishedClosing(found.Snapshot) => found.Snapshot,
                _ => throw DestroyAuthorityChanged(actorId),
            };

            await _lane
                .RunAsync(() =>
                {
                    tracked.Payload = payload;
                    tracked.Snapshot = closing;
                })
                .ConfigureAwait(false);
            return true;

            bool IsPublishedClosing(ZLinkAuthoritySnapshot observed) =>
                observed.StoreVersion != snapshot.StoreVersion
                && observed.ObjectGeneration == snapshot.ObjectGeneration
                && observed.AuthorityOwnerGeneration == snapshot.AuthorityOwnerGeneration
                && observed.OwnerId == snapshot.OwnerId
                && observed.OwnerLeaseGeneration == snapshot.OwnerLeaseGeneration
                && observed.Allocation == snapshot.Allocation
                && observed.Relocation is null
                && observed.Payload.Span.SequenceEqual(encoded);
        }
        finally
        {
            tracked.WriteGate.Release();
        }
    }

    private static ZLinkFrameworkException DestroyAuthorityChanged(ZLinkActorId actorId) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Actor '{actorId}' authority changed before destroy."
        );

    public async ValueTask ReleaseActorAsync(
        ZLinkActorId actorId,
        CancellationToken cancellationToken = default
    ) =>
        await ReleaseActorCoreAsync(
                actorId,
                static _ => true,
                cancellationToken,
                CancellationToken.None
            )
            .ConfigureAwait(false);

    /// <summary>Releases that incarnation only; a later one keeps its authority.</summary>
    internal async ValueTask ReleaseActorAsync(
        ZLinkActorId actorId,
        ulong objectGeneration,
        CancellationToken cancellationToken
    ) =>
        await ReleaseActorCoreAsync(
                actorId,
                tracked => tracked.Snapshot.ObjectGeneration == objectGeneration,
                cancellationToken,
                CancellationToken.None
            )
            .ConfigureAwait(false);

    /// <summary>Returns whether a tracked record matched and is released.</summary>
    private async ValueTask<bool> ReleaseActorCoreAsync(
        ZLinkActorId actorId,
        Predicate<TrackedActor> matches,
        CancellationToken cancellationToken,
        CancellationToken storeCancellationToken
    )
    {
        var canonical = actorId;
        var release = await _lane
            .RunAsync(() =>
            {
                if (!_actors.TryGetValue(canonical, out var tracked) || !matches(tracked))
                    return null;
                cancellationToken.ThrowIfCancellationRequested();
                TaskCompletionSource? releaseCompletion = null;
                if (tracked.ReleaseTask is null)
                {
                    releaseCompletion = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                    tracked.ReleaseTask = releaseCompletion.Task;
                    AddBackgroundTaskOnLane(releaseCompletion.Task);
                    _activeWrites++;
                }

                return new ReleaseStart(tracked, releaseCompletion, tracked.ReleaseTask);
            })
            .ConfigureAwait(false);
        if (release is null)
            return false;

        if (release.ReleaseCompletion is { } completion)
        {
            Exception? failure = null;
            try
            {
                await ReleaseTrackedActorAsync(canonical, release.Tracked, storeCancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                failure = exception;
            }

            await _lane
                .RunAsync(() =>
                {
                    if (failure is not null)
                        release.Tracked.ReleaseTask = null;
                    EndWriteOnLane();
                })
                .ConfigureAwait(false);
            if (failure is null)
                completion.TrySetResult();
            else
                completion.TrySetException(failure);
        }

        await release.ReleaseTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Releases the source side of a committed actor move with the source
    /// authority snapshot as a fallback fence. Ownership-loss notification
    /// can remove the source from the local tracking map before the explicit
    /// handoff cleanup runs; that cleanup still has to submit the old
    /// conditional delete so the Store, rather than local timing, decides
    /// whether the source row may be removed.
    /// </summary>
    internal async ValueTask ReleaseActorAfterMoveAsync(
        ZLinkActorId actorId,
        ZLinkAuthoritySnapshot expectedSourceSnapshot,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        // An Actor that came back has a later owner generation and is not the moved source.
        if (
            await ReleaseActorCoreAsync(
                    actorId,
                    tracked =>
                        tracked.Snapshot.ObjectGeneration == expectedSourceSnapshot.ObjectGeneration
                        && tracked.Snapshot.AuthorityOwnerGeneration
                            == expectedSourceSnapshot.AuthorityOwnerGeneration,
                    cancellationToken,
                    cancellationToken
                )
                .ConfigureAwait(false)
        )
            return;

        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value);
        var result = await runtime
            .Store.CompareExchangeAuthorityAsync(
                key,
                expectedSourceSnapshot.StoreVersion,
                new ZLinkAuthorityMutation.Delete(),
                cancellationToken
            )
            .ConfigureAwait(false);
        switch (result)
        {
            case ZLinkAuthorityCompareExchangeResult.Deleted:
                return;

            case ZLinkAuthorityCompareExchangeResult.Conflict
            {
                Current: ZLinkAuthorityReadResult.Missing
            }:
                return;

            case ZLinkAuthorityCompareExchangeResult.Conflict
            {
                Current: ZLinkAuthorityReadResult.Found current
            } when HasMovedOn(expectedSourceSnapshot, current.Snapshot):
                return;

            case ZLinkAuthorityCompareExchangeResult.GenerationExhausted:
                throw new ZLinkAuthorityGenerationExhaustedException(
                    $"releasing moved Actor '{actorId}' source authority"
                );

            default:
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{actorId}' source authority changed before handoff cleanup.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
        }
    }

    internal ValueTask<bool> OwnsActorAsync(ZLinkActorId actorId) =>
        _lane.RunAsync(() => _actors.ContainsKey(actorId));

    internal ValueTask ResetGenerationAsync() => _lane.RunAsync(_actors.Clear);

    private ValueTask MarkActivationFailedAsync(ZLinkActorId actorId, ulong objectGeneration) =>
        _lane.RunAsync(() =>
        {
            if (
                _actors.TryGetValue(actorId, out var tracked)
                && tracked.Snapshot.ObjectGeneration == objectGeneration
            )
                tracked.ActivationFailed = true;
        });

    private ValueTask StartActivationFailureReconciliationAsync(
        ZLinkActorId actorId,
        ulong objectGeneration
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                !_actors.TryGetValue(actorId, out var tracked)
                || tracked.Snapshot.ObjectGeneration != objectGeneration
                || Interlocked.Exchange(ref tracked.ReconciliationStarted, 1) != 0
            )
                return;
            if (_disposed || _backgroundStopping)
            {
                Interlocked.Exchange(ref tracked.ReconciliationStarted, 0);
                return;
            }
            using (ExecutionContext.SuppressFlow())
                AddBackgroundTaskOnLane(
                    ReconcileActivationFailureAsync(
                        actorId,
                        objectGeneration,
                        tracked,
                        _reconciliationStop.Token
                    )
                );
        });

    private async Task ReconcileActivationFailureAsync(
        ZLinkActorId actorId,
        ulong objectGeneration,
        TrackedActor tracked,
        CancellationToken stopToken
    )
    {
        await Task.Yield();
        try
        {
            await ZLinkReconciliationRunner
                .RunAsync(
                    token => ReleaseActorAsync(actorId, objectGeneration, token),
                    exception =>
                        ZLinkFrameworkDebugLog.SpotDiscovery(
                            $"failed actor activation claim release retry for '{actorId}': {exception.Message}"
                        ),
                    stopToken,
                    exception => !ZLinkLocationStoreFailure.IsUnavailable(exception, stopToken)
                )
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested) { }
        finally
        {
            Interlocked.Exchange(ref tracked.ReconciliationStarted, 0);
        }
    }

    public ValueTask DisposeAsync()
    {
        var completion = Volatile.Read(ref _disposeCompletion);
        if (completion is null)
        {
            var candidate = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously
            );
            completion =
                Interlocked.CompareExchange(ref _disposeCompletion, candidate, null) ?? candidate;
            if (ReferenceEquals(completion, candidate))
                _ = CompleteDisposeAsync(candidate);
        }
        return new ValueTask(completion.Task);
    }

    public void Dispose() => Task.Run(() => DisposeAsync().AsTask()).GetAwaiter().GetResult();

    private async Task CompleteDisposeAsync(TaskCompletionSource completion)
    {
        try
        {
            await DisposeCoreAsync().ConfigureAwait(false);
            completion.TrySetResult();
        }
        catch (Exception exception)
        {
            completion.TrySetException(exception);
        }
    }

    private async Task DisposeCoreAsync()
    {
        var reconciliationStop = await _lane
            .RunAsync(() =>
            {
                _disposed = true;
                return _reconciliationStop;
            })
            .ConfigureAwait(false);
        reconciliationStop.Cancel();
        await DrainBackgroundWorkCoreAsync().ConfigureAwait(false);

        var writesDrained = await _lane
            .RunAsync(() =>
            {
                _actors.Clear();
                if (_activeWrites != 0)
                    _writesDrained = new TaskCompletionSource(
                        TaskCreationOptions.RunContinuationsAsynchronously
                    );
                return _writesDrained;
            })
            .ConfigureAwait(false);
        if (writesDrained is not null)
            await writesDrained.Task.ConfigureAwait(false);

        await _lane.DisposeAsync().ConfigureAwait(false);
        reconciliationStop.Dispose();
        _backgroundDrainGate.Dispose();
    }

    private void AddBackgroundTaskOnLane(Task task)
    {
        _backgroundTasks.RemoveWhere(static item => item.IsCompleted);
        _backgroundTasks.Add(task);
    }

    private ValueTask EndWriteAsync() => _lane.RunAsync(EndWriteOnLane);

    private void EndWriteOnLane()
    {
        if (--_activeWrites == 0)
            _writesDrained?.TrySetResult();
    }

    internal ValueTask PauseBackgroundWorkAsync() => DrainBackgroundWorkCoreAsync();

    internal async ValueTask ResumeBackgroundWorkAsync()
    {
        var stopped = await _lane
            .RunAsync<CancellationTokenSource?>(() =>
            {
                if (_disposed || !_backgroundStopping)
                    return null;
                CancellationTokenSource? prior = null;
                if (_reconciliationStop.IsCancellationRequested)
                {
                    prior = _reconciliationStop;
                    _reconciliationStop = new CancellationTokenSource();
                }
                _backgroundStopping = false;
                return prior;
            })
            .ConfigureAwait(false);
        stopped?.Dispose();
    }

    private async ValueTask DrainBackgroundWorkCoreAsync()
    {
        await _backgroundDrainGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            var background = await _lane
                .RunAsync(() =>
                {
                    var stop = _reconciliationStop;
                    _backgroundStopping = true;
                    if (!stop.IsCancellationRequested)
                        stop.Cancel();
                    return new BackgroundDrainStart(stop, _backgroundTasks.ToArray());
                })
                .ConfigureAwait(false);

            if (background.Tasks.Length != 0)
                try
                {
                    await Task.WhenAll(background.Tasks).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (background.Stop.IsCancellationRequested)
                { }
                catch (Exception exception)
                {
                    ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"actor ownership background drain failed: {exception.Message}"
                    );
                }

            await _lane.RunAsync(() => _backgroundStopping = true).ConfigureAwait(false);
        }
        finally
        {
            _backgroundDrainGate.Release();
        }
    }

    // The record says which registration the write belonged to. An Actor that was created again
    // or came back has another record under the same ID.
    private async ValueTask LoseOwnershipAsync(ZLinkActorId actorId, TrackedActor tracked)
    {
        var deactivate = await _lane
            .RunAsync(() =>
            {
                if (
                    !_actors.TryGetValue(actorId, out var current)
                    || !ReferenceEquals(current, tracked)
                )
                    return null;
                _actors.Remove(actorId);
                return tracked.Deactivate;
            })
            .ConfigureAwait(false);
        if (deactivate is not null)
            OwnershipLost?.Invoke(deactivate);
    }

    private async ValueTask RenewOwnedActorAsync(
        ZLinkActorId actorId,
        Func<ZLinkActorAuthorityPayload, ZLinkActorAuthorityPayload> mutate,
        ActorRef? expectedActorRef,
        CancellationToken cancellationToken
    )
    {
        var canonical = actorId;
        var tracked = await _lane
            .RunAsync(() =>
            {
                if (!_actors.TryGetValue(canonical, out var current))
                {
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NotFound,
                        $"Actor '{actorId}' is not tracked by this location owner."
                    );
                }

                if (current.ReleaseTask is not null)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NotFound,
                        $"Actor '{actorId}' location is being released."
                    );
                _activeWrites++;
                return current;
            })
            .ConfigureAwait(false);

        try
        {
            await RenewTrackedActorAsync(
                    actorId,
                    tracked,
                    mutate,
                    expectedActorRef,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            await EndWriteAsync().ConfigureAwait(false);
        }
    }

    private async ValueTask RenewTrackedActorAsync(
        ZLinkActorId actorId,
        TrackedActor tracked,
        Func<ZLinkActorAuthorityPayload, ZLinkActorAuthorityPayload> mutate,
        ActorRef? expectedActorRef,
        CancellationToken cancellationToken
    )
    {
        var canonical = actorId;
        await tracked.WriteGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var original = await _lane
                .RunAsync(() => new RenewAttempt(tracked.Snapshot, tracked.Payload))
                .ConfigureAwait(false);
            var objectGeneration =
                expectedActorRef?.ObjectGeneration ?? original.Snapshot.ObjectGeneration;
            var authorityKey = ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value);
            string? firstStoreVersion = null;
            for (; ; )
            {
                cancellationToken.ThrowIfCancellationRequested();
                var read = await runtime
                    .Store.ReadAuthorityAsync(authorityKey, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    read is not ZLinkAuthorityReadResult.Found found
                    || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        found.Snapshot.Payload.Span,
                        out var payload
                    )
                )
                    break;
                firstStoreVersion ??= found.Snapshot.StoreVersion;
                var update = await _lane
                    .RunAsync(() =>
                    {
                        if (
                            !_actors.TryGetValue(canonical, out var current)
                            || !ReferenceEquals(current, tracked)
                        )
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.Unavailable,
                                $"Actor '{actorId}' is no longer tracked by this location owner."
                            );
                        if (tracked.ReleaseTask is not null)
                            throw new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.NotFound,
                                $"Actor '{actorId}' location is being released."
                            );

                        var snapshot = found.Snapshot;
                        if (snapshot.ObjectGeneration != objectGeneration)
                            return (RenewAttempt?)
                                new RenewAttempt(
                                    snapshot,
                                    payload,
                                    ZLinkFrameworkErrorKind.InvalidOperation
                                );
                        if (
                            snapshot.StoreVersion != firstStoreVersion
                            || snapshot.OwnerId != original.Snapshot.OwnerId
                            || snapshot.OwnerLeaseGeneration
                                != original.Snapshot.OwnerLeaseGeneration
                            || snapshot.AuthorityOwnerGeneration
                                != original.Snapshot.AuthorityOwnerGeneration
                            || payload != original.Proposed
                            || (
                                expectedActorRef is { } actorRef
                                && actorRef.NodeRid != payload.NodeRid
                            )
                        )
                            return (RenewAttempt?)null;
                        var proposed = mutate(payload);
                        if (
                            proposed.CurrentSpotKind == ZLinkSpotKind.User
                            && (
                                proposed.CurrentSpotId != payload.CurrentSpotId
                                || proposed.CurrentSpotGeneration != payload.CurrentSpotGeneration
                                || payload.CurrentSpotKind != ZLinkSpotKind.User
                            )
                        )
                        {
                            if (ZLinkAuthorityRelocation.FinishingTarget(snapshot) is not null)
                                throw new ZLinkFrameworkException(
                                    ZLinkFrameworkErrorKind.Unavailable,
                                    $"Actor '{actorId}' still has a committed target publication."
                                );
                            if (
                                !ZLinkActorAuthorityPayloadCodec.IsSteadyReady(
                                    snapshot.Payload.Span
                                )
                            )
                                return (RenewAttempt?)null;
                        }
                        return (RenewAttempt?)new RenewAttempt(snapshot, proposed);
                    })
                    .ConfigureAwait(false);

                if (update is not { } attempt)
                    break;
                if (attempt.Failure is { } failureKind)
                {
                    // A caller with an old ActorRef says nothing about the tracked Actor. The
                    // Store does, when it names another incarnation or another owner.
                    if (
                        attempt.Snapshot.ObjectGeneration != original.Snapshot.ObjectGeneration
                        || attempt.Snapshot.AuthorityOwnerGeneration
                            != original.Snapshot.AuthorityOwnerGeneration
                    )
                        await LoseOwnershipAsync(actorId, tracked).ConfigureAwait(false);
                    throw new ZLinkFrameworkException(
                        failureKind,
                        $"Actor '{actorId}' generation no longer matches its authority."
                    );
                }
                if (ReferenceEquals(attempt.Proposed, payload))
                    return;

                ZLinkAuthorityCompareExchangeResult result;
                try
                {
                    result = await runtime
                        .Store.CompareExchangeAuthorityAsync(
                            authorityKey,
                            attempt.Snapshot.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                EncodeAuthorityPayload(attempt.Snapshot.Payload, attempt.Proposed),
                                ZLinkAuthorityGenerationTransition.Preserve,
                                TargetOwner: null,
                                TargetAllocation: null
                            ),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception error)
                    when (ZLinkLocationStoreFailure.IsIndeterminate(error, CancellationToken.None))
                {
                    var confirmed = await ConfirmMembershipAsync(attempt).ConfigureAwait(false);
                    if (confirmed is null)
                        throw;
                    result = new ZLinkAuthorityCompareExchangeResult.Stored(confirmed);
                }
                if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                {
                    await _lane
                        .RunAsync(() =>
                        {
                            if (
                                _actors.TryGetValue(canonical, out var current)
                                && ReferenceEquals(current, tracked)
                            )
                            {
                                tracked.Payload = attempt.Proposed;
                                tracked.Snapshot = stored.Snapshot;
                            }
                        })
                        .ConfigureAwait(false);
                    return;
                }

                if (
                    result is ZLinkAuthorityCompareExchangeResult.Conflict
                    {
                        MembershipFailure: { } failure
                    }
                )
                    throw new ZLinkFrameworkException(
                        failure,
                        $"Actor '{actorId}' target membership authority rejected the commit."
                    );
                if (result is ZLinkAuthorityCompareExchangeResult.GenerationExhausted)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InternalFailure,
                        $"Actor '{actorId}' authority generation is exhausted."
                    );
                if (result is not ZLinkAuthorityCompareExchangeResult.Conflict)
                    break;
            }

            await LoseOwnershipAsync(actorId, tracked).ConfigureAwait(false);
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Actor '{actorId}' authority changed before its update.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        }
        finally
        {
            tracked.WriteGate.Release();
        }

        async ValueTask<ZLinkAuthoritySnapshot?> ConfirmMembershipAsync(RenewAttempt attempt)
        {
            for (; ; )
            {
                var renewed = new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                );
                void OnRenewed(ZLinkOwnerLeaseRenewal _) => renewed.TrySetResult();
                runtime.OwnerLeaseRenewed += OnRenewed;
                try
                {
                    try
                    {
                        var read = await runtime
                            .Store.ReadAuthorityAsync(
                                ZLinkActorAuthorityPayloadCodec.AuthorityKey(actorId.Value),
                                _reconciliationStop.Token
                            )
                            .ConfigureAwait(false);
                        if (read is ZLinkAuthorityReadResult.Found found)
                        {
                            var snapshot = found.Snapshot;
                            if (snapshot.StoreVersion == attempt.Snapshot.StoreVersion)
                                return null;
                            if (
                                snapshot.ObjectGeneration == attempt.Snapshot.ObjectGeneration
                                && snapshot.AuthorityOwnerGeneration
                                    == attempt.Snapshot.AuthorityOwnerGeneration
                                && snapshot.OwnerId == attempt.Snapshot.OwnerId
                                && snapshot.OwnerLeaseGeneration
                                    == attempt.Snapshot.OwnerLeaseGeneration
                                && snapshot.Allocation == attempt.Snapshot.Allocation
                                && snapshot.Payload.Span.SequenceEqual(
                                    EncodeAuthorityPayload(
                                        attempt.Snapshot.Payload,
                                        attempt.Proposed
                                    ).Span
                                )
                            )
                                return snapshot;
                        }
                        await LoseOwnershipAsync(actorId, tracked).ConfigureAwait(false);
                        return null;
                    }
                    catch (Exception error)
                        when (ZLinkLocationStoreFailure.IsIndeterminate(
                                error,
                                _reconciliationStop.Token
                            )
                        )
                    {
                        await renewed
                            .Task.WaitAsync(_reconciliationStop.Token)
                            .ConfigureAwait(false);
                    }
                }
                finally
                {
                    runtime.OwnerLeaseRenewed -= OnRenewed;
                }
            }
        }
    }

    private async Task ReleaseTrackedActorAsync(
        ZLinkActorId canonical,
        TrackedActor tracked,
        CancellationToken cancellationToken
    )
    {
        await tracked.WriteGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var snapshot = await _lane
                .RunAsync(() =>
                {
                    if (
                        !_actors.TryGetValue(canonical, out var current)
                        || !ReferenceEquals(current, tracked)
                    )
                        return null;
                    return tracked.Snapshot;
                })
                .ConfigureAwait(false);
            if (snapshot is null)
                return;

            var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(canonical.Value);
            var result = await runtime
                .Store.CompareExchangeAuthorityAsync(
                    key,
                    snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Delete(),
                    cancellationToken
                )
                .ConfigureAwait(false);
            var transferred =
                tracked.Payload.State != ZLinkActorAuthorityState.Closing
                && result
                    is ZLinkAuthorityCompareExchangeResult.Conflict
                    {
                        Current: ZLinkAuthorityReadResult.Found transferredRead
                    }
                && transferredRead.Snapshot.ObjectGeneration == snapshot.ObjectGeneration
                && transferredRead.Snapshot.AuthorityOwnerGeneration
                    > snapshot.AuthorityOwnerGeneration
                && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    transferredRead.Snapshot.Payload.Span,
                    out var currentAuthority
                )
                && currentAuthority.NodeRid != tracked.Payload.NodeRid;
            if (
                result
                    is not (
                        ZLinkAuthorityCompareExchangeResult.Deleted
                        or ZLinkAuthorityCompareExchangeResult.Conflict
                        {
                            Current: ZLinkAuthorityReadResult.Missing
                        }
                    )
                && !transferred
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    $"Actor '{canonical}' authority changed before release.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );

            await _lane
                .RunAsync(() =>
                {
                    if (
                        _actors.TryGetValue(canonical, out var current)
                        && ReferenceEquals(current, tracked)
                    )
                        _actors.Remove(canonical);
                })
                .ConfigureAwait(false);
        }
        finally
        {
            tracked.WriteGate.Release();
        }
    }

    // Any later owner or incarnation ends the moved source, also when it is on this node again.
    private static bool HasMovedOn(ZLinkAuthoritySnapshot source, ZLinkAuthoritySnapshot current) =>
        current.ObjectGeneration > source.ObjectGeneration
        || current.ObjectGeneration == source.ObjectGeneration
            && current.AuthorityOwnerGeneration > source.AuthorityOwnerGeneration;

    internal static ReadOnlyMemory<byte> EncodeAuthorityPayload(
        ReadOnlyMemory<byte> current,
        ZLinkActorAuthorityPayload payload
    )
    {
        var applicationPayload = ZLinkActorAuthorityPayloadCodec.Encode(payload);
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(current.Span, out var canonical))
        {
            var updatedSteady = EncodeAuthorityPayload(canonical.SteadyAuthorityPayload, payload);
            return ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceSteadyAuthorityPayload(
                current.Span,
                updatedSteady.Span
            );
        }
        if (ZLinkRelocationAuthorityPayloadCodec.TryDecode(current.Span, out var relocation))
        {
            if (relocation.IsCanonical)
                throw new InvalidOperationException(
                    "Canonical Actor authority mutations must use the relocation progress coordinator."
                );
            var nested = ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
                relocation.ApplicationPayload.Span,
                out var phase
            )
                ? ZLinkActorRelocationAuthorityPayloadCodec.Encode(
                    phase with
                    {
                        ApplicationPayload = applicationPayload,
                    }
                )
                : applicationPayload;
            return ZLinkRelocationAuthorityPayloadCodec.Encode(
                relocation with
                {
                    ApplicationPayload = nested,
                }
            );
        }
        return ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
            current.Span,
            out var directPhase
        )
            ? ZLinkActorRelocationAuthorityPayloadCodec.Encode(
                directPhase with
                {
                    ApplicationPayload = applicationPayload,
                }
            )
            : applicationPayload;
    }

    private static bool TryDecodeRelocationPhase(
        ReadOnlyMemory<byte> payload,
        out ZLinkActorRelocationAuthorityPayload phase,
        out ZLinkRelocationAuthorityPayload? publication
    )
    {
        if (ZLinkRelocationAuthorityPayloadCodec.TryDecode(payload.Span, out var outer))
        {
            publication = outer;
            if (outer.IsCanonical)
            {
                phase = null!;
                return false;
            }
            return ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
                outer.ApplicationPayload.Span,
                out phase
            );
        }
        publication = null;
        return ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(payload.Span, out phase);
    }

    internal ValueTask<ZLinkAuthoritySnapshot?> ReadPreservedAuthorityAsync(
        ZLinkActorRuntimeState actor
    )
    {
        var generation = actor.NativeActorRef?.Generation;
        return _lane.RunAsync(() =>
            _actors.TryGetValue(actor.RuntimeActorId, out var tracked)
            && generation == tracked.Snapshot.ObjectGeneration
                ? tracked.Snapshot
                : null
        );
    }

    internal ValueTask ForgetTrackedAsync(
        ZLinkActorRuntimeState actor,
        ZLinkAuthoritySnapshot discarded
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                _actors.TryGetValue(actor.RuntimeActorId, out var tracked)
                && tracked.Snapshot.ObjectGeneration == discarded.ObjectGeneration
                && tracked.Snapshot.AuthorityOwnerGeneration == discarded.AuthorityOwnerGeneration
            )
                _actors.Remove(actor.RuntimeActorId);
        });

    /// <summary>
    /// Writes an Actor authority and records the stored snapshot as one step of the Actor's write
    /// gate. Relocation normalization runs after dispatch opens, so a membership write of the same
    /// row can otherwise be recorded between that write and its record.
    /// </summary>
    internal ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkAuthorityMutation mutation,
        CancellationToken cancellationToken
    ) =>
        RecordInWriteGateAsync(
            key,
            () =>
                store.CompareExchangeAuthorityAsync(
                    key,
                    expectedStoreVersion,
                    mutation,
                    cancellationToken
                ),
            static result => (result as ZLinkAuthorityCompareExchangeResult.Stored)?.Snapshot,
            cancellationToken
        );

    /// <summary>
    /// Reads back a write whose reply was lost, under the same gate, so the recorded snapshot is
    /// the latest write of this host.
    /// </summary>
    internal ValueTask<ZLinkAuthorityReadResult> ReadBackAuthorityAsync(
        IZLinkLocationRepository store,
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    ) =>
        RecordInWriteGateAsync(
            key,
            () => store.ReadAuthorityAsync(key, cancellationToken),
            static result => (result as ZLinkAuthorityReadResult.Found)?.Snapshot,
            cancellationToken
        );

    private async ValueTask<TResult> RecordInWriteGateAsync<TResult>(
        ZLinkAuthorityKey key,
        Func<ValueTask<TResult>> operation,
        Func<TResult, ZLinkAuthoritySnapshot?> recorded,
        CancellationToken cancellationToken
    )
    {
        var actorId = ZLinkActorId.FromBoundary(
            ZLinkAuthorityKeyCodec.DecodeActor(key),
            nameof(key)
        );
        var tracked = await _lane
            .RunAsync(() =>
            {
                if (_actors.TryGetValue(actorId, out var current))
                    _activeWrites++;
                return current;
            })
            .ConfigureAwait(false);
        // Without a record nothing comes back to the lane.
        if (tracked is null)
            return await operation().ConfigureAwait(false);
        try
        {
            await tracked.WriteGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                var result = await operation().ConfigureAwait(false);
                if (recorded(result) is { } snapshot)
                    await UpdateTrackedSnapshotAsync(actorId, snapshot).ConfigureAwait(false);
                return result;
            }
            finally
            {
                tracked.WriteGate.Release();
            }
        }
        finally
        {
            await EndWriteAsync().ConfigureAwait(false);
        }
    }

    internal ValueTask UpdateTrackedSnapshotAsync(
        ZLinkActorId actorId,
        ZLinkAuthoritySnapshot snapshot
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                _actors.TryGetValue(actorId, out var tracked)
                && tracked.Snapshot.HasSameOwnership(snapshot)
            )
            {
                tracked.Snapshot = snapshot;
                if (
                    ZLinkActorAuthorityPayloadCodec.TryDecode(
                        snapshot.Payload.Span,
                        out var payload
                    )
                )
                    tracked.Payload = payload;
            }
        });

    internal ValueTask UpdateTrackedSnapshotAsync(
        string actorId,
        ZLinkAuthoritySnapshot snapshot
    ) => UpdateTrackedSnapshotAsync(ZLinkActorId.FromBoundary(actorId, nameof(actorId)), snapshot);

    private static ZLinkActorLocation ToLocation(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload
    ) =>
        new(
            payload.MeshName,
            payload.ActorId,
            payload.StableType,
            new ActorRef(
                payload.ActorId,
                snapshot.ObjectGeneration,
                payload.MeshName,
                payload.NodeRid
            ),
            payload.NodeRid,
            payload.NodeGeneration,
            payload.CurrentSpotId,
            payload.CurrentSpotGeneration,
            payload.CurrentSpotKind,
            payload.OwnerId,
            snapshot.OwnerLeaseGeneration,
            snapshot.StoreNow
        );

    private sealed class TrackedActor(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkActorAuthorityPayload payload,
        Func<CancellationToken, ValueTask>? deactivate
    )
    {
        public ZLinkAuthoritySnapshot Snapshot { get; set; } = snapshot;

        public ZLinkActorAuthorityPayload Payload { get; set; } = payload;

        public string EntrySpotId { get; } =
            payload.CurrentSpotKind == ZLinkSpotKind.Entry ? payload.CurrentSpotId : string.Empty;

        public ulong EntrySpotGeneration { get; } =
            payload.CurrentSpotKind == ZLinkSpotKind.Entry ? payload.CurrentSpotGeneration : 0;

        public Func<CancellationToken, ValueTask>? Deactivate { get; } = deactivate;

        public SemaphoreSlim WriteGate { get; } = new(1, 1);

        public Task? ReleaseTask { get; set; }

        public bool ActivationFailed { get; set; }

        public int ReconciliationStarted;
    }

    private sealed record ReleaseStart(
        TrackedActor Tracked,
        TaskCompletionSource? ReleaseCompletion,
        Task ReleaseTask
    );

    private readonly record struct RenewAttempt(
        ZLinkAuthoritySnapshot Snapshot,
        ZLinkActorAuthorityPayload Proposed,
        ZLinkFrameworkErrorKind? Failure = null
    );

    private readonly record struct BackgroundDrainStart(CancellationTokenSource Stop, Task[] Tasks);
}
