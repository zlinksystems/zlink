using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Service;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Actors;

internal sealed record ZLinkStandaloneActorRelocationTargetFence(
    Guid RelocationId,
    ulong TargetAttemptGeneration,
    RoutingId NodeRid,
    ulong NodeGeneration,
    ZLinkLocationOwnerToken Owner
);

internal sealed record ZLinkStandaloneActorRelocationProgress(
    ZLinkAuthoritySnapshot Authority,
    ZLinkActorRelocationAuthorityPayload Phase,
    ZLinkRelocationEnvelope Root
)
{
    internal ZLinkCanonicalRelocationAuthorityProjection? Canonical { get; init; }
}

/// <summary>
/// Reads and advances the target-owned standalone Actor relocation phase.
/// </summary>
internal sealed class ZLinkStandaloneActorRelocationProgressCoordinator(
    IZLinkLocationRepository authorityStore,
    IZLinkRelocationRepository relocationStore,
    ZLinkStandaloneActorRelocationTargetFence? targetFence = null,
    ZLinkLocationLifecycle? locations = null
)
{
    private const int MaxConflictRetries = 8;
    private const string TargetFenceChangedMessage =
        "Standalone Actor relocation target attempt fence changed.";

    // Dispatch opens before the last phase is written, and an Actor with open dispatch is selected
    // for preservation when an outage is observed. Each stored phase is recorded, so its record
    // still matches the Store.
    private ValueTask<ZLinkAuthorityCompareExchangeResult> WriteAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkAuthorityMutation mutation,
        CancellationToken cancellationToken
    ) =>
        locations is null
            ? authorityStore.CompareExchangeAuthorityAsync(
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            )
            : locations.CompareExchangeAuthorityAsync(
                authorityStore,
                key,
                expectedStoreVersion,
                mutation,
                cancellationToken
            );

    private ValueTask<ZLinkAuthorityReadResult> ReadBackAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    ) =>
        locations is null
            ? authorityStore.ReadAuthorityAsync(key, cancellationToken)
            : locations.ReadBackAuthorityAsync(authorityStore, key, cancellationToken);

    internal ValueTask<ZLinkStandaloneActorRelocationProgress> ReadAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval = null
    ) => ReadWithRetryAsync(identity, targetOwner, cancellationToken, pollingInterval);

    internal ValueTask<(
        ZLinkStandaloneActorRelocationProgress? Progress,
        ZLinkAuthoritySnapshot? Normalized
    )> ReadOrNormalizedAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval = null
    ) =>
        ReadWithRetryCoreAsync(
            identity,
            targetOwner,
            allowNormalized: true,
            cancellationToken,
            pollingInterval
        );

    private async ValueTask<ZLinkStandaloneActorRelocationProgress> ReadWithRetryAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval
    ) =>
        (
            await ReadWithRetryCoreAsync(
                    identity,
                    targetOwner,
                    allowNormalized: false,
                    cancellationToken,
                    pollingInterval
                )
                .ConfigureAwait(false)
        ).Progress!;

    private async ValueTask<(
        ZLinkStandaloneActorRelocationProgress? Progress,
        ZLinkAuthoritySnapshot? Normalized
    )> ReadWithRetryCoreAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        bool allowNormalized,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval
    )
    {
        if (pollingInterval is not { TotalMilliseconds: > 0 } delay)
            return await ReadCurrentCoreAsync(
                    identity,
                    targetOwner,
                    allowNormalized,
                    cancellationToken
                )
                .ConfigureAwait(false);
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Standalone Actor target owner lease is no longer valid during replay read.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            try
            {
                return await ReadCurrentCoreAsync(
                        identity,
                        targetOwner,
                        allowNormalized,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (!IsTargetFenceError(error)
                    && ZLinkLocationStoreFailure.IsTransientReadFailure(error, cancellationToken)
                )
            {
                if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                    throw;
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool IsTargetFenceError(Exception error) =>
        error is ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.Unavailable }
        && string.Equals(error.Message, TargetFenceChangedMessage, StringComparison.Ordinal);

    internal async ValueTask<ZLinkStandaloneActorRelocationProgress> AdvanceCanonicalPhaseAsync(
        ZLinkRelocationEnvelope identity,
        Pb.RelocationPhase expected,
        Pb.RelocationPhase next,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval = null
    )
    {
        if (
            (expected, next)
            is not (

                (Pb.RelocationPhase.Committed, Pb.RelocationPhase.Activating)
                or
                (Pb.RelocationPhase.Activating, Pb.RelocationPhase.Activated)
            )
        )
            throw new ArgumentOutOfRangeException(
                nameof(next),
                "Canonical standalone Actor phases must advance by one durable boundary."
            );
        var retryTransient = pollingInterval is { TotalMilliseconds: > 0 };
        var delay = retryTransient ? pollingInterval!.Value : TimeSpan.Zero;
        var conflictRetries = 0;
        while (true)
        {
            var current = await ReadWithRetryAsync(
                    identity,
                    targetOwner,
                    cancellationToken,
                    pollingInterval
                )
                .ConfigureAwait(false);
            var canonical =
                current.Canonical
                ?? throw new ZLinkRelocationDataLostException(
                    "Standalone Actor canonical phase authority is unavailable."
                );
            if (canonical.RuntimePhase == next)
                return current;
            if (canonical.RuntimePhase != expected)
                throw new ZLinkRelocationDataLostException(
                    $"Canonical standalone Actor relocation phase is '{canonical.RuntimePhase}', expected '{expected}'."
                );
            var payload = current.Authority.Relocation is not null
                ? current.Authority.Payload
                : ZLinkCanonicalRelocationAuthorityStateCodec.ReplaceRelocationState(
                    current.Authority.Payload.Span,
                    canonical.State with
                    {
                        Phase = ZLinkServiceWireCodec.ToPersistedRelocationPhase(next),
                    },
                    current.Root
                );
            var relocation = current.Authority.Relocation is { } record
                ? record with
                {
                    Phase = next,
                }
                : null;
            ZLinkAuthorityCompareExchangeResult exchanged;
            try
            {
                exchanged = await WriteAsync(
                        identity.Participants.Single().AuthorityKey,
                        current.Authority.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
                            ZLinkAuthorityGenerationTransition.Preserve,
                            null,
                            null
                        )
                        {
                            Relocation = relocation,
                        },
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (retryTransient
                    && !IsTargetFenceError(error)
                    && (
                        ZLinkLocationStoreFailure.IsUnavailable(error, cancellationToken)
                        || ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken)
                    )
                )
            {
                if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                    throw;
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                continue;
            }
            if (exchanged is ZLinkAuthorityCompareExchangeResult.Stored)
                continue;
            if (exchanged is not ZLinkAuthorityCompareExchangeResult.Conflict)
                throw new InvalidOperationException(
                    "Authority Store rejected canonical standalone Actor phase progress."
                );
            if (++conflictRetries >= MaxConflictRetries)
                throw Moving("canonical phase advance conflicted after the bounded retry limit");
        }
    }

    internal async ValueTask<ZLinkAuthoritySnapshot> NormalizeSteadyAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken,
        TimeSpan? pollingInterval = null
    )
    {
        var retryTransient = pollingInterval is { TotalMilliseconds: > 0 };
        var delay = retryTransient ? pollingInterval!.Value : TimeSpan.Zero;
        var conflictRetries = 0;
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "Standalone Actor target owner lease is no longer valid during steady normalization.",
                    ZLinkRetryAdvice.DoNotRetry
                );
            ZLinkStandaloneActorRelocationProgress current;
            try
            {
                var read = await ReadCurrentOrNormalizedAsync(
                        identity,
                        targetOwner,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (read.Normalized is { } normalized)
                    return normalized;
                current = read.Progress!;
            }
            catch (Exception error)
                when (retryTransient
                    && !IsTargetFenceError(error)
                    && (
                        ZLinkLocationStoreFailure.IsUnavailable(error, cancellationToken)
                        || ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken)
                    )
                )
            {
                if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                    throw;
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                continue;
            }
            var phaseReady = current.Canonical is { } canonicalPhase
                ? canonicalPhase.RuntimePhase
                    is >= Pb.RelocationPhase.Activated
                        and <= Pb.RelocationPhase.Completed
                : current.Phase.Phase
                    is ZLinkActorRelocationAuthorityPhase.Activated
                        or ZLinkActorRelocationAuthorityPhase.Cleaning
                        or ZLinkActorRelocationAuthorityPhase.Completed;
            if (!phaseReady)
                throw new ZLinkRelocationDataLostException(
                    "Standalone Actor relocation is not ready for steady normalization."
                );
            var payload = current.Canonical is { } canonical
                ? canonical.SteadyAuthorityPayload
                : LegacySteadyPayload(current.Authority.Payload, current.Phase);
            var key = identity.Participants.Single().AuthorityKey;
            var authority = current.Authority;
            var relocation = authority.Relocation;
            if (relocation is { Phase: < Pb.RelocationPhase.Completed })
            {
                try
                {
                    var completed = await WriteAsync(
                            key,
                            authority.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                authority.Payload,
                                ZLinkAuthorityGenerationTransition.Preserve,
                                null,
                                null
                            )
                            {
                                Relocation = relocation with
                                {
                                    Phase = Pb.RelocationPhase.Completed,
                                },
                            },
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (completed is ZLinkAuthorityCompareExchangeResult.Conflict)
                    {
                        if (++conflictRetries >= MaxConflictRetries)
                            throw Moving(
                                "steady normalization conflicted after the bounded retry limit"
                            );
                        continue;
                    }
                    if (
                        completed is not ZLinkAuthorityCompareExchangeResult.Stored storedCompletion
                    )
                        throw new InvalidOperationException(
                            "Authority Store rejected Actor relocation completion."
                        );
                    authority = storedCompletion.Snapshot;
                    relocation = authority.Relocation;
                }
                catch (Exception error)
                    when (retryTransient
                        && !IsTargetFenceError(error)
                        && (
                            ZLinkLocationStoreFailure.IsUnavailable(error, cancellationToken)
                            || ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken)
                        )
                    )
                {
                    if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                        throw;
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    continue;
                }
            }
            // Direct transfer (spec 52 §3.1.7) carries the immutable root on
            // command 52 rather than through the Relocation Store.  Its
            // canonical authority has no tree pointer to load or delete.
            if (
                current.Canonical is { } directCanonical
                && ZLinkStandaloneActorRelocationPrecommitCoordinator.IsDirectTransferReference(
                    directCanonical.RelocationReference,
                    directCanonical.RelocationChecksumCrc32c
                )
            )
            {
                ZLinkAuthorityCompareExchangeResult direct;
                try
                {
                    direct = await WriteAsync(
                            key,
                            authority.StoreVersion,
                            new ZLinkAuthorityMutation.Put(
                                payload,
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
                }
                catch (Exception error)
                    when (retryTransient
                        && ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken)
                    )
                {
                    if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                        throw;
                    ZLinkAuthorityReadResult read;
                    try
                    {
                        read = await ReadBackAsync(key, cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception readError)
                        when (ZLinkLocationStoreFailure.IsUnavailable(readError, cancellationToken)
                            || ZLinkLocationStoreFailure.IsIndeterminate(
                                readError,
                                cancellationToken
                            )
                        )
                    {
                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                    if (
                        read is not ZLinkAuthorityReadResult.Found observed
                        || observed.Snapshot.ObjectGeneration != authority.ObjectGeneration
                        || observed.Snapshot.AuthorityOwnerGeneration
                            != authority.AuthorityOwnerGeneration
                        || observed.Snapshot.OwnerId != authority.OwnerId
                        || observed.Snapshot.OwnerLeaseGeneration != authority.OwnerLeaseGeneration
                    )
                        throw;

                    if (
                        observed.Snapshot.Relocation is null
                        && observed.Snapshot.Payload.Span.SequenceEqual(payload.Span)
                    )
                    {
                        return observed.Snapshot;
                    }
                    if (
                        observed.Snapshot.Relocation?.RelocationId == relocation?.RelocationId
                        && observed.Snapshot.Relocation?.Target == relocation?.Target
                    )
                    {
                        await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                        continue;
                    }
                    throw;
                }
                if (direct is ZLinkAuthorityCompareExchangeResult.Stored directStored)
                {
                    return directStored.Snapshot;
                }
                if (direct is ZLinkAuthorityCompareExchangeResult.Conflict)
                {
                    if (++conflictRetries >= MaxConflictRetries)
                        throw Moving(
                            "steady normalization conflicted after the bounded retry limit"
                        );
                    continue;
                }
                throw new InvalidOperationException(
                    "Authority Store rejected direct standalone Actor steady normalization."
                );
            }
            if (
                !ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                    current.Authority.Payload.Span,
                    out var publication
                )
            )
                throw new ZLinkRelocationDataLostException(
                    "Standalone Actor relocation root pointer disappeared during normalization."
                );
            var relocationReference =
                current.Canonical?.RelocationReference ?? publication.Reference;
            ZLinkAuthorityCompareExchangeResult exchanged;
            try
            {
                exchanged = await WriteAsync(
                        key,
                        authority.StoreVersion,
                        new ZLinkAuthorityMutation.Put(
                            payload,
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
            }
            catch (Exception error)
                when (retryTransient
                    && ZLinkLocationStoreFailure.IsIndeterminate(error, cancellationToken)
                )
            {
                if (locations is not null && !locations.IsOwnerLeaseValid(targetOwner))
                    throw;
                ZLinkAuthorityReadResult read;
                try
                {
                    read = await ReadBackAsync(key, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception readError)
                    when (ZLinkLocationStoreFailure.IsUnavailable(readError, cancellationToken)
                        || ZLinkLocationStoreFailure.IsIndeterminate(readError, cancellationToken)
                    )
                {
                    await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                    continue;
                }
                if (
                    read is ZLinkAuthorityReadResult.Found observed
                    && observed.Snapshot.ObjectGeneration == authority.ObjectGeneration
                    && observed.Snapshot.AuthorityOwnerGeneration
                        == authority.AuthorityOwnerGeneration
                    && observed.Snapshot.OwnerId == authority.OwnerId
                    && observed.Snapshot.OwnerLeaseGeneration == authority.OwnerLeaseGeneration
                    && observed.Snapshot.Relocation is null
                    && observed.Snapshot.Payload.Span.SequenceEqual(payload.Span)
                )
                {
                    await ReleaseUnreferencedRootAsync(relocationReference).ConfigureAwait(false);
                    return observed.Snapshot;
                }
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                continue;
            }
            if (exchanged is ZLinkAuthorityCompareExchangeResult.Stored stored)
            {
                await ReleaseUnreferencedRootAsync(relocationReference).ConfigureAwait(false);
                return stored.Snapshot;
            }
            if (exchanged is ZLinkAuthorityCompareExchangeResult.Conflict)
            {
                if (++conflictRetries >= MaxConflictRetries)
                    throw Moving("steady normalization conflicted after the bounded retry limit");
                continue;
            }
            throw new InvalidOperationException(
                "Authority Store rejected standalone Actor steady normalization."
            );
        }
    }

    private async ValueTask ReleaseUnreferencedRootAsync(string? reference)
    {
        if (reference is null)
            return;
        try
        {
            await ZLinkRelocationTreeStore
                .DeleteTreeAsync(relocationStore, reference, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (ZLinkLocationStoreFailure.IsIndeterminate(error, CancellationToken.None))
        {
            // The Store retention policy can remove the unreferenced root.
            ZLinkFrameworkDebugLog.SpotDiscovery(
                $"actor_relocation_root_cleanup_failed reference={reference} error={error.GetType().Name}: {error.Message}"
            );
        }
    }

    private async ValueTask<ZLinkStandaloneActorRelocationProgress> ReadCurrentAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken
    ) =>
        (
            await ReadCurrentCoreAsync(
                    identity,
                    targetOwner,
                    allowNormalized: false,
                    cancellationToken
                )
                .ConfigureAwait(false)
        ).Progress!;

    private ValueTask<(
        ZLinkStandaloneActorRelocationProgress? Progress,
        ZLinkAuthoritySnapshot? Normalized
    )> ReadCurrentOrNormalizedAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        CancellationToken cancellationToken
    ) => ReadCurrentCoreAsync(identity, targetOwner, allowNormalized: true, cancellationToken);

    private async ValueTask<(
        ZLinkStandaloneActorRelocationProgress? Progress,
        ZLinkAuthoritySnapshot? Normalized
    )> ReadCurrentCoreAsync(
        ZLinkRelocationEnvelope identity,
        ZLinkLocationOwnerToken targetOwner,
        bool allowNormalized,
        CancellationToken cancellationToken
    )
    {
        var participant = identity.Participants.Single();
        var read = await authorityStore
            .ReadAuthorityAsync(participant.AuthorityKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            read is not ZLinkAuthorityReadResult.Found found
            || found.Snapshot.OwnerId != targetOwner.OwnerId
            || found.Snapshot.OwnerLeaseGeneration != targetOwner.LeaseGeneration
        )
            throw new ZLinkRelocationDataLostException(
                "Standalone Actor relocation authority changed during replay."
            );
        if (
            allowNormalized
            && found.Snapshot.Relocation is null
            && found.Snapshot.ObjectGeneration == participant.ObjectGeneration
            && found.Snapshot.AuthorityOwnerGeneration >= participant.AuthorityOwnerGeneration
            && !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(found.Snapshot, out _)
            && !ZLinkRelocationAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out _)
            && ZLinkActorAuthorityPayloadCodec.TryDecode(found.Snapshot.Payload.Span, out _)
        )
            return (null, found.Snapshot);
        if (
            ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(
                found.Snapshot,
                out var directCanonical
            )
            && ZLinkStandaloneActorRelocationPrecommitCoordinator.IsDirectTransferReference(
                directCanonical.RelocationReference,
                directCanonical.RelocationChecksumCrc32c
            )
        )
        {
            if (
                directCanonical.RelocationHigh != identity.CanonicalRelocationHigh
                || directCanonical.RelocationLow != identity.CanonicalRelocationLow
            )
                throw new ZLinkRelocationDataLostException(
                    "Standalone Actor direct-transfer authority changed its relocation identity."
                );
            ValidateCanonicalFence(found.Snapshot, directCanonical);
            return (
                new ZLinkStandaloneActorRelocationProgress(
                    found.Snapshot,
                    CanonicalPhase(identity, directCanonical),
                    identity
                )
                {
                    Canonical = directCanonical,
                },
                null
            );
        }
        if (
            !ZLinkRelocationAuthorityPayloadCodec.TryDecode(
                found.Snapshot.Payload.Span,
                out var publication
            )
            || publication.AggregateId != identity.AggregateId
        )
            throw new ZLinkRelocationDataLostException(
                "Standalone Actor relocation authority changed during replay."
            );
        var root = await ZLinkRelocationTreeStore
            .GetAsync(
                relocationStore,
                publication.Reference,
                publication.ChecksumCrc32c,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (
            root.AggregateId != identity.AggregateId
            || root.CanonicalRelocationHigh != identity.CanonicalRelocationHigh
            || root.CanonicalRelocationLow != identity.CanonicalRelocationLow
            || !root.IsCanonicalStream
                && root.AggregateGeneration != 0
                && root.AggregateGeneration != publication.AggregateGeneration
        )
            throw new ZLinkRelocationDataLostException(
                "Standalone Actor replay root does not match its authority "
                    + $"(root={root.AggregateGeneration}, "
                    + $"authority={publication.AggregateGeneration}, "
                    + $"expected={identity.AggregateGeneration})."
            );
        root = root with { AggregateGeneration = publication.AggregateGeneration };
        ZLinkActorRelocationAuthorityPayload phase;
        ZLinkCanonicalRelocationAuthorityProjection? canonical = null;
        if (publication.IsCanonical)
        {
            if (
                !ZLinkCanonicalRelocationAuthorityStateCodec.TryRead(found.Snapshot, out canonical)
                || canonical.RelocationReference != publication.Reference
                || canonical.RelocationChecksumCrc32c != publication.ChecksumCrc32c
                || !ZLinkActorAuthorityPayloadCodec.TryDecode(
                    canonical.SteadyAuthorityPayload.Span,
                    out _
                )
            )
                throw new ZLinkRelocationDataLostException(
                    "Standalone Actor canonical authority or target phase seed is invalid."
                );
            ValidateCanonicalFence(found.Snapshot, canonical);
            phase = CanonicalPhase(identity, canonical);
        }
        else if (
            !ZLinkActorRelocationAuthorityPayloadCodec.TryDecode(
                publication.ApplicationPayload.Span,
                out phase
            )
            || phase.RelocationId != identity.AggregateId
        )
            throw new ZLinkRelocationDataLostException(
                "Standalone Actor legacy relocation phase is invalid."
            );
        return (
            new ZLinkStandaloneActorRelocationProgress(found.Snapshot, phase, root)
            {
                Canonical = canonical,
            },
            null
        );
    }

    private void ValidateCanonicalFence(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkCanonicalRelocationAuthorityProjection canonical
    )
    {
        var expected =
            targetFence
            ?? throw new InvalidOperationException(
                "Canonical standalone Actor progress requires an exact target fence."
            );
        Span<byte> id = stackalloc byte[16];
        expected.RelocationId.TryWriteBytes(id, bigEndian: true, out _);
        if (
            canonical.RelocationHigh
                != System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(id)
            || canonical.RelocationLow
                != System.Buffers.Binary.BinaryPrimitives.ReadUInt64BigEndian(id[8..])
            || canonical.TargetAttemptGeneration != expected.TargetAttemptGeneration
            || !StringComparer.Ordinal.Equals(
                canonical.State.TargetNodeRid,
                expected.NodeRid.ToHex()
            )
            || canonical.State.TargetNodeGeneration != expected.NodeGeneration
            || !StringComparer.Ordinal.Equals(canonical.TargetOwnerId, expected.Owner.OwnerId)
            || canonical.TargetOwnerLeaseGeneration
                != checked((ulong)expected.Owner.LeaseGeneration)
            || !StringComparer.Ordinal.Equals(snapshot.OwnerId, expected.Owner.OwnerId)
            || snapshot.OwnerLeaseGeneration != expected.Owner.LeaseGeneration
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                TargetFenceChangedMessage,
                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private static ZLinkActorRelocationAuthorityPayload CanonicalPhase(
        ZLinkRelocationEnvelope identity,
        ZLinkCanonicalRelocationAuthorityProjection canonical
    )
    {
        if (
            !ZLinkActorAuthorityPayloadCodec.TryDecode(
                canonical.SteadyAuthorityPayload.Span,
                out var authority
            )
        )
            throw new ZLinkRelocationDataLostException(
                "Standalone Actor canonical steady authority is invalid."
            );
        return new ZLinkActorRelocationAuthorityPayload(
            identity.AggregateId,
            CanonicalActorPhase(canonical.RuntimePhase),
            default,
            ZLinkActorAuthorityPayloadCodec.Encode(authority)
        );
    }

    private static ZLinkActorRelocationAuthorityPhase CanonicalActorPhase(
        Pb.RelocationPhase phase
    ) =>
        phase switch
        {
            Pb.RelocationPhase.Committed
            or Pb.RelocationPhase.Activating
            or Pb.RelocationPhase.Activated => ZLinkActorRelocationAuthorityPhase.Activated,
            Pb.RelocationPhase.Cleaning => ZLinkActorRelocationAuthorityPhase.Cleaning,
            Pb.RelocationPhase.Completed => ZLinkActorRelocationAuthorityPhase.Completed,
            _ => throw new ZLinkRelocationDataLostException(
                $"Canonical standalone Actor phase '{phase}' is not target-recoverable."
            ),
        };

    private static ReadOnlyMemory<byte> LegacySteadyPayload(
        ReadOnlyMemory<byte> current,
        ZLinkActorRelocationAuthorityPayload phase
    )
    {
        if (!ZLinkRelocationAuthorityPayloadCodec.TryDecode(current.Span, out var publication))
            throw new ZLinkRelocationDataLostException(
                "Legacy standalone Actor relocation publication disappeared."
            );
        return ZLinkRelocationAuthorityPayloadCodec.Encode(
            publication with
            {
                ApplicationPayload = ZLinkActorRelocationAuthorityPayloadCodec.Encode(
                    phase with
                    {
                        Phase = ZLinkActorRelocationAuthorityPhase.Steady,
                    }
                ),
            }
        );
    }

    private static ZLinkFrameworkException Moving(string reason) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Standalone Actor relocation {reason}.",
            retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
        );
}
