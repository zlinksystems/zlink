using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

internal sealed class ZLinkSpotLocationLifecycle(ZLinkLocationRuntime runtime)
{
    private readonly ZLinkStateLane _lane = new();
    private readonly Dictionary<ZLinkSpotId, TrackedSpot> _spots = [];

    internal async ValueTask<ZLinkLocationWriteStatus> ClaimAsync(
        ZLinkMeshName meshName,
        ZLinkSpotId spotId,
        ulong spotGeneration,
        string? spotType,
        RoutingId nodeRid,
        ulong nodeGeneration,
        ZLinkSpotKind spotKind,
        ulong authorityOwnerGeneration,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken = default
    )
    {
        runtime.EnsureOwnerAdmissionOpen();
        var lifecycleKind = ZLinkSpotLifecycleKind.FromBoundary(spotKind);
        if (lifecycleKind is ZLinkSpotLifecycleKind.Entry)
        {
            await TrackAsync(
                spotId,
                spotGeneration,
                snapshot: null,
                authorityOwnerGeneration,
                meshName,
                spotType,
                nodeRid,
                nodeGeneration,
                lifecycleKind,
                deactivate
            );
            return ZLinkLocationWriteStatus.Stored;
        }

        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId.Value);
        var read = await runtime
            .Store.ReadAuthorityAsync(key, cancellationToken)
            .ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            return ZLinkLocationWriteStatus.RejectedConflict;

        var snapshot = found.Snapshot;
        if (
            !MatchesReadySpot(
                snapshot,
                meshName,
                spotId,
                spotType,
                nodeRid,
                nodeGeneration,
                lifecycleKind
            )
            || authorityOwnerGeneration != 0
                && snapshot.AuthorityOwnerGeneration != authorityOwnerGeneration
            || snapshot.OwnerId != runtime.OwnerToken.OwnerId
            || snapshot.OwnerLeaseGeneration != runtime.OwnerToken.LeaseGeneration
        )
            return ZLinkLocationWriteStatus.RejectedConflict;

        await TrackAsync(
            spotId,
            snapshot.ObjectGeneration,
            snapshot,
            snapshot.AuthorityOwnerGeneration,
            meshName,
            spotType,
            nodeRid,
            nodeGeneration,
            lifecycleKind,
            deactivate
        );
        return ZLinkLocationWriteStatus.Stored;
    }

    internal ValueTask<ulong?> GetTrackedGenerationAsync(ZLinkSpotId spotId) =>
        _lane.RunAsync(() =>
            _spots.TryGetValue(spotId, out var tracked) ? tracked.SpotGeneration : (ulong?)null
        );

    internal async ValueTask<ZLinkLocationWriteStatus> TrackRelocatedAsync(
        ZLinkMeshName meshName,
        ZLinkSpotId spotId,
        ulong objectGeneration,
        ulong authorityOwnerGeneration,
        string stableType,
        RoutingId nodeRid,
        ulong nodeGeneration,
        ZLinkSpotKind spotKind,
        Func<CancellationToken, ValueTask>? deactivate,
        CancellationToken cancellationToken
    )
    {
        runtime.EnsureOwnerAdmissionOpen();
        var lifecycleKind = ZLinkSpotLifecycleKind.RelocatableFromBoundary(spotKind);
        var read = await runtime
            .Store.ReadAuthorityAsync(
                ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId.Value),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (read is not ZLinkAuthorityReadResult.Found found)
            return ZLinkLocationWriteStatus.RejectedConflict;
        var snapshot = found.Snapshot;
        var expectedKind = lifecycleKind.PlacementKind!.Value;
        if (
            snapshot.ObjectGeneration != objectGeneration
            || snapshot.AuthorityOwnerGeneration != authorityOwnerGeneration
            || snapshot.OwnerId != runtime.OwnerToken.OwnerId
            || snapshot.OwnerLeaseGeneration != runtime.OwnerToken.LeaseGeneration
            || snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || snapshot.Allocation.ObjectKind != expectedKind
            || snapshot.Allocation.StableType != stableType
            || snapshot.Allocation.Descriptor.MeshName != meshName.Value
            || snapshot.Allocation.Descriptor.Rid != nodeRid
            || snapshot.Allocation.DescriptorLifecycleGeneration != nodeGeneration
        )
            return ZLinkLocationWriteStatus.RejectedConflict;

        await TrackAsync(
            spotId,
            objectGeneration,
            snapshot,
            authorityOwnerGeneration,
            meshName,
            stableType,
            nodeRid,
            nodeGeneration,
            lifecycleKind,
            deactivate
        );
        return ZLinkLocationWriteStatus.Stored;
    }

    internal ValueTask ForgetTrackedAsync(ZLinkSpotId spotId, ulong objectGeneration) =>
        _lane.RunAsync(() =>
        {
            if (
                _spots.TryGetValue(spotId, out var tracked)
                && tracked.SpotGeneration == objectGeneration
            )
                _spots.Remove(spotId);
        });

    internal async ValueTask ReleaseAsync(
        ZLinkMeshName meshName,
        ZLinkSpotId spotId,
        CancellationToken cancellationToken = default,
        bool hostShutdown = false
    )
    {
        var tracked = await _lane
            .RunAsync(() => _spots.TryGetValue(spotId, out var current) ? current : null)
            .ConfigureAwait(false);
        if (tracked is null)
            return;

        if (tracked.StoreVersion is { } expectedVersion)
        {
            var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(spotId.Value);
            var result = await runtime
                .Store.CompareExchangeAuthorityAsync(
                    key,
                    expectedVersion,
                    new ZLinkAuthorityMutation.Delete(),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                result
                    is ZLinkAuthorityCompareExchangeResult.Conflict(
                        ZLinkAuthorityReadResult.Found current
                    )
                && current.Snapshot.ObjectGeneration == tracked.SpotGeneration
                && current.Snapshot.AuthorityOwnerGeneration == tracked.AuthorityOwnerGeneration
                && MatchesTrackedSpot(current.Snapshot, spotId, tracked)
                && await runtime.GetOwnerTokenForCleanupAsync().ConfigureAwait(false)
                    == new ZLinkLocationOwnerToken(
                        current.Snapshot.OwnerId,
                        current.Snapshot.OwnerLeaseGeneration
                    )
            )
            {
                result = await runtime
                    .Store.CompareExchangeAuthorityAsync(
                        key,
                        current.Snapshot.StoreVersion,
                        new ZLinkAuthorityMutation.Delete(),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            // A refused Delete leaves the row for its current owner or for conditional cleanup.
            if (
                !hostShutdown
                && result
                    is ZLinkAuthorityCompareExchangeResult.Conflict(ZLinkAuthorityReadResult.Found)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InvalidOperation,
                    $"Spot '{spotId.Value}' authority is owned by another runtime.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            if (result is ZLinkAuthorityCompareExchangeResult.GenerationExhausted)
                throw new ZLinkAuthorityGenerationExhaustedException(
                    $"removing Spot '{spotId.Value}' authority"
                );
        }

        await _lane
            .RunAsync(() =>
            {
                if (
                    _spots.TryGetValue(spotId, out var current) && ReferenceEquals(current, tracked)
                )
                    _spots.Remove(spotId);
            })
            .ConfigureAwait(false);
    }

    internal ValueTask<Func<CancellationToken, ValueTask>?> TakeOwnershipLostDeactivationAsync(
        string canonicalKey
    )
    {
        var spotId = TryDecodeCanonicalSpotId(canonicalKey);
        if (spotId is null)
            return ValueTask.FromResult<Func<CancellationToken, ValueTask>?>(null);
        var spotKey = spotId.Value;
        return _lane.RunAsync(() =>
        {
            if (!_spots.Remove(spotKey, out var spot))
                return null;
            return spot.Deactivate;
        });
    }

    internal ValueTask<ZLinkAuthoritySnapshot?> ReadPreservedAuthorityAsync(
        ZLinkSpotActivation spot
    ) =>
        _lane.RunAsync(() =>
            _spots.TryGetValue(spot.RuntimeSpotId, out var tracked)
            && spot.ObjectGeneration == tracked.SpotGeneration
                ? tracked.Snapshot
                : null
        );

    /// <summary>
    /// Records the snapshot that a confirmed authority write of this host left in the Store.
    /// Recovery compares this record with the Store (location runtime §5.1), and the next write
    /// expects its version, so every such write to a tracked Spot is recorded, including one that
    /// completes after an outage was observed.
    /// StoreVersion is opaque and cannot be ordered: a writer awaits this call before its next
    /// write to the same Spot.
    /// </summary>
    internal ValueTask RecordAuthorityWriteAsync(
        ZLinkSpotId spotId,
        ZLinkAuthoritySnapshot stored,
        string? expectedStoreVersion = null
    ) =>
        _lane.RunAsync(() =>
        {
            if (
                _spots.TryGetValue(spotId, out var tracked)
                && tracked.SpotGeneration == stored.ObjectGeneration
                && (
                    expectedStoreVersion is null
                    || tracked.Snapshot?.StoreVersion == expectedStoreVersion
                )
            )
                tracked.Snapshot = stored;
        });

    internal ValueTask ResetGenerationAsync() => _lane.RunAsync(_spots.Clear);

    private ValueTask TrackAsync(
        ZLinkSpotId spotId,
        ulong spotGeneration,
        ZLinkAuthoritySnapshot? snapshot,
        ulong authorityOwnerGeneration,
        ZLinkMeshName meshName,
        string? spotType,
        RoutingId nodeRid,
        ulong nodeGeneration,
        ZLinkSpotLifecycleKind spotKind,
        Func<CancellationToken, ValueTask>? deactivate
    )
    {
        return _lane.RunAsync(() =>
        {
            _spots[spotId] = new TrackedSpot(
                spotGeneration,
                snapshot,
                authorityOwnerGeneration,
                meshName,
                spotType,
                nodeRid,
                nodeGeneration,
                spotKind,
                deactivate
            );
        });
    }

    private static bool MatchesReadySpot(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkMeshName meshName,
        ZLinkSpotId spotId,
        string? spotType,
        RoutingId nodeRid,
        ulong nodeGeneration,
        ZLinkSpotLifecycleKind spotKind
    )
    {
        return spotKind.MatchesReady(snapshot, meshName, spotId, spotType, nodeRid, nodeGeneration);
    }

    private static ZLinkSpotId? TryDecodeCanonicalSpotId(string canonicalKey)
    {
        return ZLinkUserSpotAuthorityPayloadCodec.TryGetSpotId(
            new ZLinkAuthorityKey(canonicalKey),
            out var spotId
        )
            ? ZLinkSpotId.FromBoundary(spotId, nameof(spotId))
            : null;
    }

    private static bool MatchesTrackedSpot(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkSpotId spotId,
        TrackedSpot tracked
    )
    {
        return tracked.SpotKind.MatchesTracked(
            snapshot,
            spotId,
            tracked.MeshName,
            tracked.SpotType,
            tracked.NodeRid,
            tracked.NodeGeneration
        );
    }

    private sealed record TrackedSpot(
        ulong SpotGeneration,
        ZLinkAuthoritySnapshot? Snapshot,
        ulong AuthorityOwnerGeneration,
        ZLinkMeshName MeshName,
        string? SpotType,
        RoutingId NodeRid,
        ulong NodeGeneration,
        ZLinkSpotLifecycleKind SpotKind,
        Func<CancellationToken, ValueTask>? Deactivate
    )
    {
        internal ZLinkAuthoritySnapshot? Snapshot { get; set; } = Snapshot;
        internal string? StoreVersion => Snapshot?.StoreVersion;
    }
}
