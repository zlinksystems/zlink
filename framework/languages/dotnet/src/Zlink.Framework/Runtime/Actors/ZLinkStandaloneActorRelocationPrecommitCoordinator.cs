using System.Buffers.Binary;
using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

/// <summary>
/// Persists the standalone Actor source capture and the target-owned cutover
/// CAS. Target preparation never reserves Location Store capacity or changes
/// the source-owned authority row.
/// </summary>
internal sealed class ZLinkStandaloneActorRelocationPrecommitCoordinator(
    IZLinkLocationRepository store
)
{
    internal const string DirectTransferReference = "pending";
    internal const string ActiveHandoffPublicationMessage =
        "Actor authority still has an active handoff publication.";
    private const int MaxConflictRetries = 8;

    internal static bool IsDirectTransferReference(string reference, uint checksumCrc32c) =>
        checksumCrc32c == 0 && StringComparer.Ordinal.Equals(reference, DirectTransferReference);

    // Location runtime §10: Preserve fences the previous target. Replace its terminal
    // record only with the same source's version-checked Preparing write.
    internal static bool CanBeginPreparing(
        ZLinkAuthoritySnapshot source,
        ZLinkActorAuthorityPayload authority
    ) =>
        source.Relocation is null
        || (
            source.Relocation is { Phase: Pb.RelocationPhase.Aborted, Source: var fence }
            && fence.OwnerId == source.OwnerId
            && fence.OwnerLeaseGeneration == (ulong)source.OwnerLeaseGeneration
            && fence.NodeRid == authority.NodeRid.ToHex()
            && fence.NodeGeneration == authority.NodeGeneration
        );

    internal ValueTask<ZLinkAuthoritySnapshot> BeginPreparingAsync(
        ZLinkAuthoritySnapshot source,
        ZLinkActorAuthorityPayload sourceAuthority,
        Guid relocationId,
        long applicationVersion,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(sourceAuthority);
        if (
            source.Relocation?.RelocationId == relocationId
            || !CanBeginPreparing(source, sourceAuthority)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                ActiveHandoffPublicationMessage,
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        var (high, low) = RelocationParts(relocationId);
        var state = new ZLinkCanonicalRelocationAuthorityState(
            high,
            low,
            TargetAttemptGeneration: 0,
            sourceAuthority.NodeRid.ToHex(),
            sourceAuthority.NodeGeneration,
            source.OwnerId,
            checked((ulong)source.OwnerLeaseGeneration),
            TargetNodeRid: string.Empty,
            TargetNodeGeneration: 0,
            TargetOwnerId: string.Empty,
            TargetOwnerLeaseGeneration: 0,
            source.OwnerId,
            checked((ulong)source.OwnerLeaseGeneration),
            sourceAuthority.NodeRid.ToHex(),
            sourceAuthority.NodeGeneration,
            Phase: 1,
            applicationVersion
        )
        {
            CoordinatorExpectedAuthorityStoreVersion = source.StoreVersion,
            RelocationReference = DirectTransferReference,
        };
        var key = ZLinkActorAuthorityPayloadCodec.AuthorityKey(sourceAuthority.ActorId);
        var digest = ZLinkDirectRelocationInventory.Digest(
            key,
            source.StoreVersion,
            source.Payload
        );
        var relocation = ZLinkAuthorityRelocation.FromState(relocationId, state, digest);
        return StoreAsync(
            key,
            source,
            new ZLinkAuthorityMutation.Put(
                source.Payload,
                ZLinkAuthorityGenerationTransition.Preserve,
                null,
                null
            )
            {
                Relocation = relocation,
            },
            current => Matches(current, relocationId, phase: 1, source, target: null, attempt: 0),
            cancellationToken,
            forceStopToken
        );
    }

    internal async ValueTask<ZLinkAuthoritySnapshot> CaptureAsync(
        ZLinkAuthoritySnapshot preparing,
        ZLinkRelocationEnvelope root,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken = default
    )
    {
        var projection = RequirePhase(preparing, root.AggregateId, 1);
        var participant = root.Participants.Single();
        if (
            preparing.Relocation is not { } record
            || record.SourceInventorySha256
                != Convert.ToHexString(root.InventoryDigest.Span).ToLowerInvariant()
        )
            throw DataLost("Standalone Actor capture changed its sealed inventory digest.");
        var relocation = record with { Phase = Pb.RelocationPhase.Captured };
        return await StoreAsync(
                participant.AuthorityKey,
                preparing,
                new ZLinkAuthorityMutation.Put(
                    projection.SteadyAuthorityPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    Relocation = relocation,
                },
                current =>
                    Matches(
                        current,
                        root.AggregateId,
                        phase: ZLinkServiceWireCodec.ToPersistedRelocationPhase(
                            Pb.RelocationPhase.Captured
                        ),
                        preparing,
                        target: null,
                        attempt: 0
                    ),
                cancellationToken,
                forceStopToken
            )
            .ConfigureAwait(false);
    }

    internal static void VerifyCapturedInventory(
        ZLinkAuthoritySnapshot captured,
        ZLinkAuthorityKey key,
        string expectedStoreVersion
    )
    {
        if (captured.Relocation is not { } relocation)
            throw DataLost("Standalone Actor relocation has no captured inventory.");

        var digest = ZLinkDirectRelocationInventory.Digest(
            key,
            expectedStoreVersion,
            captured.Payload
        );
        if (digest != relocation.SourceInventorySha256)
            throw DataLost("Standalone Actor relocation differs from its captured inventory.");
    }

    internal ValueTask<ZLinkAuthoritySnapshot> PrepareTargetAsync(
        ZLinkAuthoritySnapshot source,
        ZLinkRelocationEnvelope envelope,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken = default
    )
    {
        var target = Attempt(prepare);
        if (
            source.Relocation is not { } relocation
            || !HoldsTargetCommitFence(source, envelope, prepare, acceptReplacement: true)
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.AlreadyExists,
                "The Actor representative authority has a different target attempt."
            );
        if (relocation.Target == target)
            return ValueTask.FromResult(source);

        var prepared = relocation with { Phase = Pb.RelocationPhase.Prepared, Target = target };
        return StoreAsync(
            envelope.Participants.Single().AuthorityKey,
            source,
            new ZLinkAuthorityMutation.Restore(
                source.Payload,
                new(source.OwnerId, source.OwnerLeaseGeneration)
            )
            {
                Relocation = prepared,
            },
            current => current.Relocation == prepared,
            cancellationToken,
            forceStopToken
        );
    }

    private static ZLinkAuthorityRelocation.TargetFence Attempt(
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    ) =>
        new(
            prepare.Target.NodeRid.ToHex(),
            prepare.Target.NodeGeneration,
            prepare.Target.OwnerId,
            prepare.Target.OwnerLeaseGeneration,
            prepare.TargetAttemptGeneration
        );

    internal ValueTask<ZLinkAuthoritySnapshot> CommitTargetAsync(
        ZLinkAuthoritySnapshot captured,
        ZLinkRelocationEnvelope root,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkActorAuthorityPayload targetAuthority,
        CancellationToken cancellationToken
    ) =>
        CommitTargetAsync(
            captured,
            root,
            prepare,
            targetAuthority,
            static () => true,
            TimeSpan.Zero,
            cancellationToken
        );

    /// <summary>
    /// Location runtime §10: the target owns its <c>NewOwner</c> CAS. It
    /// resubmits the same mutation with the same expected source StoreVersion
    /// and RelocationId after an uncertain response or an auxiliary-row
    /// conflict while the authority row still holds that source fence and the
    /// target owner lease is valid. This also covers the same-target
    /// resubmission after the source lease expired, because the Store fence is
    /// unchanged. The attempt ends only on a confirmed commit, a changed fence
    /// (source <c>Preserve</c> or another owner), the end of the target lease,
    /// or cancellation.
    /// </summary>
    internal async ValueTask<ZLinkAuthoritySnapshot> CommitTargetAsync(
        ZLinkAuthoritySnapshot captured,
        ZLinkRelocationEnvelope root,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        ZLinkActorAuthorityPayload targetAuthority,
        Func<bool> isTargetLeaseValid,
        TimeSpan resubmitInterval,
        CancellationToken cancellationToken,
        IReadOnlyList<ZLinkRelocationCompletionEntry>? acceptedReplies = null
    )
    {
        // A .NET source persists phases 1/2 while it captures its in-memory
        // handoff.  That is a recovery aid, not a service-wire precondition:
        // spec 52 makes the target the sole writer of the owner-changing CAS
        // after CUTOVER.  A foreign source therefore legitimately still has
        // its exact steady authority row here.  Admit that form only when the
        // envelope and PREPARE fence prove it is the same source attempt.
        var projection = RequireTargetCommitPrecondition(captured, root, prepare);
        var targetOwner = new ZLinkLocationOwnerToken(
            prepare.Target.OwnerId,
            checked((long)prepare.Target.OwnerLeaseGeneration)
        );
        if (
            prepare.RelocationId
                != new ZLinkServiceWireCodec.RelocationWireId(
                    projection.RelocationHigh,
                    projection.RelocationLow
                )
            || prepare.TargetAttemptGeneration == 0
            || prepare.Target.NodeRid != targetAuthority.NodeRid
            || prepare.Target.NodeGeneration != targetAuthority.NodeGeneration
            || !StringComparer.Ordinal.Equals(targetOwner.OwnerId, targetAuthority.OwnerId)
            || checked((ulong)targetOwner.LeaseGeneration) != targetAuthority.OwnerLeaseGeneration
        )
            throw DataLost("Target cutover changed its prepared attempt fence.");
        var state = projection.State with
        {
            Phase = ZLinkServiceWireCodec.ToPersistedRelocationPhase(Pb.RelocationPhase.Committed),
            TargetAttemptGeneration = prepare.TargetAttemptGeneration,
            TargetNodeRid = prepare.Target.NodeRid.ToHex(),
            TargetNodeGeneration = prepare.Target.NodeGeneration,
            TargetOwnerId = targetOwner.OwnerId,
            TargetOwnerLeaseGeneration = checked((ulong)targetOwner.LeaseGeneration),
        };
        var key = root.Participants.Single().AuthorityKey;
        var payload = ZLinkActorAuthorityPayloadCodec.Encode(targetAuthority);
        var relocation = ZLinkAuthorityRelocation.FromState(
            root.AggregateId,
            state,
            captured.Relocation?.SourceInventorySha256
                ?? ZLinkDirectRelocationInventory.Digest(
                    key,
                    state.CoordinatorExpectedAuthorityStoreVersion,
                    captured.Payload
                )
        );
        var mutation = new ZLinkAuthorityMutation.Put(
            payload,
            ZLinkAuthorityGenerationTransition.NewOwner,
            targetOwner,
            captured.Allocation with
            {
                State = ZLinkPlacementAllocationState.Active,
                Descriptor = new ZLinkMeshNodeDescriptorKey(
                    captured.Allocation.Descriptor.MeshName,
                    prepare.Target.NodeRid
                ),
                DescriptorLifecycleGeneration = prepare.Target.NodeGeneration,
            }
        )
        {
            Relocation = relocation,
            AcceptedReplies = acceptedReplies ?? [],
        };
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!isTargetLeaseValid())
                throw new ZLinkRelocationTargetSettledException(
                    "Standalone Actor target owner lease ended before its authority CAS was confirmed."
                );
            ZLinkAuthorityCompareExchangeResult? result;
            try
            {
                result = await store
                    .CompareExchangeAuthorityAsync(
                        key,
                        captured.StoreVersion,
                        mutation,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                //  §10: an uncertain response is not guessed; the same key and
                //  expected version are read again before any resubmission.
                result = null;
            }
            if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                return stored.Snapshot;
            if (
                result is ZLinkAuthorityCompareExchangeResult.Conflict
                {
                    MembershipFailure: { } failure
                }
            )
                throw new ZLinkFrameworkException(
                    failure,
                    "Standalone Actor target membership authority rejected the commit."
                );
            var current = result switch
            {
                ZLinkAuthorityCompareExchangeResult.Conflict conflict => conflict.Current,
                null => await TryReadAfterUncertainAsync(key, cancellationToken)
                    .ConfigureAwait(false),
                _ => throw new InvalidOperationException(
                    "Authority Store rejected the standalone Actor target CAS."
                ),
            };
            if (current is ZLinkAuthorityReadResult.Found found)
            {
                if (
                    MatchesCommitted(
                        found.Snapshot,
                        root.AggregateId,
                        captured,
                        targetOwner,
                        prepare
                    )
                )
                    return found.Snapshot;
                if (
                    !StringComparer.Ordinal.Equals(
                        found.Snapshot.StoreVersion,
                        captured.StoreVersion
                    )
                )
                    throw new ZLinkRelocationTargetSettledException(
                        "Standalone Actor target authority CAS lost its expected source fence."
                    );
            }
            else if (current is ZLinkAuthorityReadResult.Missing)
                throw DataLost("Standalone Actor target CAS lost its source authority.");
            await Task.Delay(resubmitInterval, cancellationToken).ConfigureAwait(false);
        }
    }

    // Location runtime §10. Keep the exact prepared version across retries.
    // Only a confirmed publication is returned to the activation owner.
    internal async ValueTask<ZLinkAuthoritySnapshot?> AbortTargetAsync(
        ZLinkAuthoritySnapshot prepared,
        ZLinkRelocationEnvelope root,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        Func<bool> isTargetLeaseValid,
        TimeSpan resubmitInterval,
        CancellationToken cancellationToken
    )
    {
        if (
            prepared.Relocation is not { Phase: Pb.RelocationPhase.Prepared }
            || !HoldsTargetCommitFence(prepared, root, prepare)
        )
            return null;
        var key = root.Participants.Single().AuthorityKey;
        var target = new ZLinkLocationOwnerToken(
            prepare.Target.OwnerId,
            checked((long)prepare.Target.OwnerLeaseGeneration)
        );
        while (isTargetLeaseValid())
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                if (
                    await TryPreserveSourceCoreAsync(
                            key,
                            prepared,
                            prepared.Payload,
                            cancellationToken
                        )
                        .AsTask()
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false)
                    is not null
                )
                    return null;
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                // The read below also reconciles a lost CAS reply.
            }
            cancellationToken.ThrowIfCancellationRequested();
            var current = await TryReadAfterUncertainAsync(key, cancellationToken)
                .AsTask()
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (current is ZLinkAuthorityReadResult.Found found)
            {
                if (MatchesCommitted(found.Snapshot, root.AggregateId, prepared, target, prepare))
                    return found.Snapshot;
                if (found.Snapshot.StoreVersion != prepared.StoreVersion)
                    return null;
            }
            else if (current is ZLinkAuthorityReadResult.Missing)
                return null;
            await Task.Delay(resubmitInterval, cancellationToken).ConfigureAwait(false);
        }
        return null;
    }

    private async ValueTask<ZLinkAuthorityReadResult?> TryReadAfterUncertainAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    )
    {
        try
        {
            return await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception error)
            when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
        {
            //  The Store is still unavailable: the result stays unknown and the
            //  target keeps the same fence while its lease is valid.
            return null;
        }
    }

    /// <summary>
    /// Location runtime §6.1: the source <c>Preserve</c> fence. One CAS on the
    /// StoreVersion the target's NewOwner CAS expects (the captured source
    /// attempt) that keeps the source owner and restores its steady payload.
    /// Returns the preserved record, or <c>null</c> when the record changed
    /// first (the caller reads it again). A Store failure propagates as an
    /// indeterminate result.
    /// </summary>
    internal async ValueTask<ZLinkAuthoritySnapshot?> TryPreserveSourceAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot captured,
        Guid relocationId,
        CancellationToken cancellationToken
    )
    {
        if (
            !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(captured, out var projection)
            || !SameRelocation(projection, relocationId)
        )
            throw DataLost("Standalone Actor source Preserve lost its captured source attempt.");
        return await TryPreserveSourceCoreAsync(
                key,
                captured,
                projection.SteadyAuthorityPayload,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask<ZLinkAuthoritySnapshot?> TryPreserveSourceCoreAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot captured,
        ReadOnlyMemory<byte> steadyAuthorityPayload,
        CancellationToken cancellationToken
    )
    {
        var prepared = captured.Relocation is { Phase: Pb.RelocationPhase.Prepared };
        var result = await store
            .CompareExchangeAuthorityAsync(
                key,
                captured.StoreVersion,
                new ZLinkAuthorityMutation.Put(
                    prepared ? captured.Payload : steadyAuthorityPayload,
                    ZLinkAuthorityGenerationTransition.Preserve,
                    null,
                    null
                )
                {
                    ClearRelocation = !prepared,
                    Relocation = prepared
                        ? captured.Relocation! with
                        {
                            Phase = Pb.RelocationPhase.Aborted,
                        }
                        : null,
                },
                cancellationToken
            )
            .ConfigureAwait(false);
        if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
            return stored.Snapshot;
        if (result is ZLinkAuthorityCompareExchangeResult.Conflict)
            return null;
        throw new InvalidOperationException(
            "Authority Store rejected the standalone Actor source Preserve."
        );
    }

    internal async ValueTask<ZLinkAuthoritySnapshot> AbortSourceAsync(
        ZLinkAuthorityKey key,
        Guid relocationId,
        CancellationToken cancellationToken,
        Action? onPreserved = null
    )
    {
        while (true)
        {
            var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
            if (read is not ZLinkAuthorityReadResult.Found found)
                throw DataLost(
                    "Standalone Actor source authority disappeared during precommit abort."
                );
            if (
                !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                    found.Snapshot,
                    out var projection
                )
            )
                return found.Snapshot;
            if (!IsSourcePrecommit(found.Snapshot, relocationId, projection))
                throw DataLost("Standalone Actor precommit abort lost its exact source fence.");
            var preserved = await TryPreserveSourceCoreAsync(
                    key,
                    found.Snapshot,
                    projection.SteadyAuthorityPayload,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (preserved is not null)
            {
                onPreserved?.Invoke();
                return preserved;
            }
            var afterConflict = await store
                .ReadAuthorityAsync(key, cancellationToken)
                .ConfigureAwait(false);
            if (
                afterConflict is not ZLinkAuthorityReadResult.Found current
                || !StringComparer.Ordinal.Equals(
                    current.Snapshot.StoreVersion,
                    found.Snapshot.StoreVersion
                )
            )
                continue;
            // The source row is unchanged. Recovery can use its exact
            // version and owner identity through Restore.
            var result = await store
                .CompareExchangeAuthorityAsync(
                    key,
                    found.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Restore(
                        projection.SteadyAuthorityPayload,
                        new ZLinkLocationOwnerToken(
                            found.Snapshot.OwnerId,
                            found.Snapshot.OwnerLeaseGeneration
                        )
                    )
                    {
                        ClearRelocation = true,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                return stored.Snapshot;
            if (result is not ZLinkAuthorityCompareExchangeResult.Conflict)
                throw new InvalidOperationException(
                    "Authority Store rejected standalone Actor precommit abort."
                );
        }
    }

    /// <summary>
    /// Removes an abandoned Preparing marker without racing a source that has
    /// already published Captured. A later phase, another relocation, or a
    /// steady row is left unchanged.
    /// </summary>
    internal async ValueTask<ZLinkAuthoritySnapshot> AbortPreparingAsync(
        ZLinkAuthorityKey key,
        Guid relocationId,
        CancellationToken cancellationToken
    )
    {
        for (var attempt = 0; attempt < MaxConflictRetries; attempt++)
        {
            var read = await store.ReadAuthorityAsync(key, cancellationToken).ConfigureAwait(false);
            if (read is not ZLinkAuthorityReadResult.Found found)
                throw DataLost(
                    "Standalone Actor Preparing authority disappeared during startup recovery."
                );
            if (
                !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                    found.Snapshot,
                    out var projection
                )
                || !SameRelocation(projection, relocationId)
                || projection.RuntimePhase != Pb.RelocationPhase.Preparing
            )
                return found.Snapshot;
            if (
                !StringComparer.Ordinal.Equals(
                    found.Snapshot.OwnerId,
                    projection.State.SourceOwnerId
                )
                || found.Snapshot.OwnerLeaseGeneration
                    != checked((long)projection.State.SourceOwnerLeaseGeneration)
            )
                throw DataLost("Standalone Actor Preparing abort lost its exact source fence.");
            var result = await store
                .CompareExchangeAuthorityAsync(
                    key,
                    found.Snapshot.StoreVersion,
                    new ZLinkAuthorityMutation.Put(
                        projection.SteadyAuthorityPayload,
                        ZLinkAuthorityGenerationTransition.Preserve,
                        null,
                        null
                    )
                    {
                        ClearRelocation = true,
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is ZLinkAuthorityCompareExchangeResult.Conflict)
                result = await store
                    .CompareExchangeAuthorityAsync(
                        key,
                        found.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Restore(
                            projection.SteadyAuthorityPayload,
                            new ZLinkLocationOwnerToken(
                                found.Snapshot.OwnerId,
                                found.Snapshot.OwnerLeaseGeneration
                            )
                        )
                        {
                            ClearRelocation = true,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                return stored.Snapshot;
            if (result is not ZLinkAuthorityCompareExchangeResult.Conflict)
                throw new InvalidOperationException(
                    "Authority Store rejected standalone Actor Preparing abort."
                );
        }
        throw Moving("Preparing abort conflicted after the bounded retry limit");
    }

    internal static bool IsExactSourceAuthority(
        ZLinkAuthorityReadResult current,
        ZLinkAuthoritySnapshot expected,
        ZLinkActorAuthorityPayload expectedPayload,
        bool requireStoreVersion
    )
    {
        return current is ZLinkAuthorityReadResult.Found found
            && (!requireStoreVersion || found.Snapshot.StoreVersion == expected.StoreVersion)
            && found.Snapshot.ObjectGeneration == expected.ObjectGeneration
            && found.Snapshot.AuthorityOwnerGeneration == expected.AuthorityOwnerGeneration
            && found.Snapshot.OwnerId == expected.OwnerId
            && found.Snapshot.OwnerLeaseGeneration == expected.OwnerLeaseGeneration
            && ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                found.Snapshot.Payload.Span,
                out var payload
            )
            && payload == expectedPayload;
    }

    internal static bool IsSourcePrecommit(ZLinkAuthoritySnapshot snapshot, Guid relocationId) =>
        ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var projection)
        && IsSourcePrecommit(snapshot, relocationId, projection);

    private static bool IsSourcePrecommit(
        ZLinkAuthoritySnapshot snapshot,
        Guid relocationId,
        ZLinkCanonicalRelocationAuthorityProjection projection
    ) =>
        SameRelocation(projection, relocationId)
        && projection.RuntimePhase
            is Pb.RelocationPhase.Preparing
                or Pb.RelocationPhase.Captured
                or Pb.RelocationPhase.Prepared
                or Pb.RelocationPhase.Aborted
        && StringComparer.Ordinal.Equals(snapshot.OwnerId, projection.State.SourceOwnerId)
        && snapshot.OwnerLeaseGeneration > 0
        && (ulong)snapshot.OwnerLeaseGeneration == projection.State.SourceOwnerLeaseGeneration;

    private async ValueTask<ZLinkAuthoritySnapshot> StoreAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot expected,
        ZLinkAuthorityMutation mutation,
        Func<ZLinkAuthoritySnapshot, bool> reconcile,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken
    )
    {
        for (var attempt = 0; attempt < MaxConflictRetries; attempt++)
        {
            ZLinkAuthorityCompareExchangeResult result;
            try
            {
                result = await store
                    .CompareExchangeAuthorityAsync(
                        key,
                        expected.StoreVersion,
                        mutation,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken))
            {
                // Once the CAS outcome is uncertain, only forced teardown can cancel read-back.
                var readBack = await store
                    .ReadAuthorityAsync(key, forceStopToken)
                    .ConfigureAwait(false);
                if (readBack is ZLinkAuthorityReadResult.Found found && reconcile(found.Snapshot))
                    return found.Snapshot;
                throw;
            }

            if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                return stored.Snapshot;
            if (
                result
                    is ZLinkAuthorityCompareExchangeResult.Conflict
                    {
                        Current: ZLinkAuthorityReadResult.Found current
                    }
                && reconcile(current.Snapshot)
            )
                return current.Snapshot;
            // Provider CAS also fences auxiliary live-owner/capacity rows.
            // Their version can change while the authority row remains the
            // exact Store-confirmed value we expected. That conflict did not
            // select another relocation or owner, so retry this same local
            // precommit transition. A changed authority StoreVersion still
            // leaves this path immediately and is never overwritten.
            if (
                result
                    is ZLinkAuthorityCompareExchangeResult.Conflict
                    {
                        Current: ZLinkAuthorityReadResult.Found unchanged
                    }
                && StringComparer.Ordinal.Equals(
                    unchanged.Snapshot.StoreVersion,
                    expected.StoreVersion
                )
            )
                continue;
            break;
        }
        throw Moving("precommit authority compare-exchange conflicted");
    }

    private static ZLinkCanonicalRelocationAuthorityProjection RequirePhase(
        ZLinkAuthoritySnapshot snapshot,
        Guid relocationId,
        byte phase
    )
    {
        if (
            !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(snapshot, out var projection)
            || !SameRelocation(projection, relocationId)
            || projection.Phase != phase
        )
            throw DataLost($"Standalone Actor relocation is not in durable phase '{phase}'.");
        return projection;
    }

    /// <summary>
    /// Relocation flow §3: binds PREPARE to the current source authority.
    /// A captured record retains the original coordinator baseline separately
    /// from the snapshot version used by the target's NewOwner CAS.
    /// </summary>
    internal static bool HoldsTargetCommitFence(
        ZLinkAuthoritySnapshot current,
        ZLinkRelocationEnvelope root,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare,
        bool acceptReplacement = false
    )
    {
        var participant = root.Participants.Single();
        var (high, low) = RelocationParts(root.AggregateId);
        if (
            participant.AuthorityKey
                != ZLinkActorAuthorityPayloadCodec.AuthorityKey(prepare.Object.ObjectId)
            || current.Allocation.State != ZLinkPlacementAllocationState.Active
            || current.Allocation.ObjectKind != participant.ObjectKind
            || current.OwnerLeaseGeneration <= 0
            || participant.ObjectGeneration != current.ObjectGeneration
            || participant.AuthorityOwnerGeneration != current.AuthorityOwnerGeneration
            || prepare.Object.ObjectGeneration != current.ObjectGeneration
            || prepare.Object.ExpectedAuthorityOwnerGeneration != current.AuthorityOwnerGeneration
            || prepare.RelocationId.High != high
            || prepare.RelocationId.Low != low
            || !StringComparer.Ordinal.Equals(current.OwnerId, prepare.Coordinator.OwnerId)
            || checked((ulong)current.OwnerLeaseGeneration) != prepare.Coordinator.LeaseGeneration
            || prepare.SourceNodeRid != prepare.Coordinator.NodeRid
            || prepare.SourceNodeGeneration != prepare.Coordinator.NodeGeneration
            || prepare.SourceNodeRid != current.Allocation.Descriptor.Rid
            || prepare.SourceNodeGeneration != current.Allocation.DescriptorLifecycleGeneration
        )
            return false;

        if (current.Relocation is { } relocation)
            return relocation.HoldsRestoreSource(
                    root.AggregateId,
                    current,
                    new(
                        prepare.Coordinator.NodeRid.ToHex(),
                        prepare.Coordinator.NodeGeneration,
                        prepare.Coordinator.OwnerId,
                        prepare.Coordinator.LeaseGeneration
                    ),
                    prepare.Coordinator.ExpectedAuthorityStoreVersion
                )
                && (
                    acceptReplacement || relocation.Phase == Pb.RelocationPhase.Captured
                        ? relocation.AcceptsAttempt(Attempt(prepare))
                        : relocation.Target == Attempt(prepare)
                );

        var expected = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
            current.OwnerId,
            checked((ulong)current.OwnerLeaseGeneration),
            current.Allocation.Descriptor.Rid,
            current.Allocation.DescriptorLifecycleGeneration,
            current.StoreVersion
        );
        if (ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(current, out var canonical))
        {
            if (
                !SameRelocation(canonical, root.AggregateId)
                || canonical.RuntimePhase != Pb.RelocationPhase.Captured
                || canonical.State.SourceOwnerId != current.OwnerId
                || canonical.State.SourceOwnerLeaseGeneration != prepare.Coordinator.LeaseGeneration
                || canonical.State.SourceNodeRid != prepare.SourceNodeRid.ToHex()
                || canonical.State.SourceNodeGeneration != prepare.SourceNodeGeneration
                || canonical.AggregateGeneration != root.AggregateGeneration
            )
                return false;
            expected = new ZLinkServiceWireCodec.RelocationCoordinatorFence(
                canonical.State.CoordinatorOwnerId,
                canonical.State.CoordinatorLeaseGeneration,
                RoutingId.FromHex(canonical.State.CoordinatorNodeRid),
                canonical.State.CoordinatorNodeGeneration,
                canonical.State.CoordinatorExpectedAuthorityStoreVersion
            );
        }
        return prepare.Coordinator == expected;
    }

    private static ZLinkCanonicalRelocationAuthorityProjection RequireTargetCommitPrecondition(
        ZLinkAuthoritySnapshot captured,
        ZLinkRelocationEnvelope root,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        //  Location runtime §10: a record that no longer is the expected source
        //  fence (for example the source's Preserve) settles the attempt
        //  against this target even when its owner matches.
        if (!HoldsTargetCommitFence(captured, root, prepare))
            throw new ZLinkRelocationTargetSettledException(
                "Standalone Actor target cutover no longer holds its expected source fence."
            );
        if (
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                captured,
                out var canonical,
                root.AggregateGeneration
            )
        )
            return canonical;

        var (high, low) = RelocationParts(root.AggregateId);
        var state = new ZLinkCanonicalRelocationAuthorityState(
            high,
            low,
            0,
            prepare.SourceNodeRid.ToHex(),
            prepare.SourceNodeGeneration,
            captured.OwnerId,
            checked((ulong)captured.OwnerLeaseGeneration),
            string.Empty,
            0,
            string.Empty,
            0,
            prepare.Coordinator.OwnerId,
            prepare.Coordinator.LeaseGeneration,
            prepare.Coordinator.NodeRid.ToHex(),
            prepare.Coordinator.NodeGeneration,
            ZLinkServiceWireCodec.ToPersistedRelocationPhase(Pb.RelocationPhase.Captured),
            checked((long)prepare.ApplicationVersion)
        )
        {
            AggregateGeneration = root.AggregateGeneration,
            CoordinatorExpectedAuthorityStoreVersion = prepare
                .Coordinator
                .ExpectedAuthorityStoreVersion,
            RelocationReference = DirectTransferReference,
        };
        return new ZLinkCanonicalRelocationAuthorityProjection(
            high,
            low,
            0,
            string.Empty,
            0,
            ZLinkServiceWireCodec.ToPersistedRelocationPhase(Pb.RelocationPhase.Captured),
            string.Empty,
            0,
            checked((long)prepare.ApplicationVersion),
            captured.Payload,
            state
        )
        {
            AggregateGeneration = root.AggregateGeneration,
        };
    }

    private static bool Matches(
        ZLinkAuthoritySnapshot current,
        Guid relocationId,
        byte phase,
        ZLinkAuthoritySnapshot source,
        ZLinkLocationOwnerToken? target,
        ulong attempt
    )
    {
        if (
            !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(current, out var projection)
            || !SameRelocation(projection, relocationId)
            || projection.Phase != phase
            || projection.TargetAttemptGeneration != attempt
        )
            return false;
        var expectedOwner =
            target ?? new ZLinkLocationOwnerToken(source.OwnerId, source.OwnerLeaseGeneration);
        return StringComparer.Ordinal.Equals(current.OwnerId, expectedOwner.OwnerId)
            && current.OwnerLeaseGeneration == expectedOwner.LeaseGeneration;
    }

    private static bool MatchesCommitted(
        ZLinkAuthoritySnapshot current,
        Guid relocationId,
        ZLinkAuthoritySnapshot source,
        ZLinkLocationOwnerToken targetOwner,
        ZLinkServiceWireCodec.RelocationPrepareRecord prepare
    )
    {
        if (
            !Matches(
                current,
                relocationId,
                phase: ZLinkServiceWireCodec.ToPersistedRelocationPhase(
                    Pb.RelocationPhase.Committed
                ),
                source,
                targetOwner,
                prepare.TargetAttemptGeneration
            ) || !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(current, out var projection)
        )
            return false;
        if (
            current.Relocation is { } relocation
            && (
                relocation.Coordinator.ExpectedStoreVersion
                    != prepare.Coordinator.ExpectedAuthorityStoreVersion
                || relocation.Coordinator.NodeRid != prepare.Coordinator.NodeRid.ToHex()
                || relocation.Coordinator.NodeGeneration != prepare.Coordinator.NodeGeneration
                || relocation.Coordinator.OwnerId != prepare.Coordinator.OwnerId
                || relocation.Coordinator.OwnerLeaseGeneration
                    != prepare.Coordinator.LeaseGeneration
                || current.Allocation.Descriptor.Rid != prepare.Target.NodeRid
                || current.Allocation.DescriptorLifecycleGeneration != prepare.Target.NodeGeneration
            )
        )
            return false;
        return StringComparer.Ordinal.Equals(
                projection.State.TargetNodeRid,
                prepare.Target.NodeRid.ToHex()
            )
            && projection.State.TargetNodeGeneration == prepare.Target.NodeGeneration
            && StringComparer.Ordinal.Equals(projection.TargetOwnerId, targetOwner.OwnerId)
            && projection.TargetOwnerLeaseGeneration == checked((ulong)targetOwner.LeaseGeneration);
    }

    private static bool SameRelocation(
        ZLinkCanonicalRelocationAuthorityProjection projection,
        Guid relocationId
    )
    {
        var (high, low) = RelocationParts(relocationId);
        return projection.RelocationHigh == high && projection.RelocationLow == low;
    }

    internal static (ulong High, ulong Low) RelocationParts(Guid relocationId)
    {
        if (relocationId == Guid.Empty)
            throw new ArgumentOutOfRangeException(nameof(relocationId));
        Span<byte> bytes = stackalloc byte[16];
        relocationId.TryWriteBytes(bytes, bigEndian: true, out _);
        return (
            BinaryPrimitives.ReadUInt64BigEndian(bytes),
            BinaryPrimitives.ReadUInt64BigEndian(bytes[8..])
        );
    }

    private static ZLinkRelocationDataLostException DataLost(string message) => new(message);

    private static ZLinkFrameworkException Moving(string message) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Standalone Actor relocation {message}.",
            retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
        );
}
