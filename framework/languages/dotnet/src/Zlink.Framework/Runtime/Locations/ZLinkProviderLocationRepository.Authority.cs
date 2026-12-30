using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Spots;
using static Zlink.Framework.Runtime.Locations.ZLinkAggregateInventory;
using Aggregate = Zlink.Framework.Runtime.Locations.ZLinkAggregateInventory.Aggregate;
using AggregateParticipant = Zlink.Framework.Runtime.Locations.ZLinkAggregateInventory.Participant;
using ParticipantMarker = Zlink.Framework.Runtime.Locations.ZLinkAuthorityAggregateCodec.ParticipantMarker;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkProviderLocationRepository
{
    private static readonly TimeSpan AmbiguousReconciliationTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan WriteConflictRetryWindow = TimeSpan.FromSeconds(5);
    private const int WriteConflictRetryLimit = 64;
    private const int MaximumStoreConcurrency = 64;

    // 64 item × 1 MiB = scan page 하나의 최대 보관 bytes 64 MiB, 네 언어 같은 값(#66).
    private const int InventoryScanPageItems = 64;

    // Restarts of one inventory cleanup after an expired scan, a delete conflict or a changed
    // verified version; past this the cleanup is Unavailable (IOException), four languages alike (#66).
    private const int InventoryCleanupRestartLimit = 8;
    private readonly SemaphoreSlim aggregateRecoveryGate = new(1, 1);
    private int aggregateStagingRecoveryCompleted;

    private async ValueTask<ZLinkFrameworkErrorKind?> AddMembershipCommitConditionsAsync(
        ReadOnlyMemory<byte> payload,
        ZLinkAuthoritySnapshot current,
        List<ZLinkStoreCondition> conditions,
        CancellationToken cancellationToken,
        ZLinkAggregatePrepareRequest? aggregate = null
    )
    {
        if (
            current.Allocation.ObjectKind != ZLinkPlacementObjectKind.Actor
            || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(payload.Span, out var actor)
            || actor.CurrentSpotKind != ZLinkSpotKind.User
        )
            return null;
        if (
            ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                current.Payload.Span,
                out var previous
            )
            && previous.State == ZLinkActorAuthorityState.Ready
            && previous.CurrentSpotKind == ZLinkSpotKind.User
            && previous.CurrentSpotId == actor.CurrentSpotId
            && previous.CurrentSpotGeneration == actor.CurrentSpotGeneration
        )
            return null;
        var key = ZLinkUserSpotAuthorityPayloadCodec.AuthorityKey(actor.CurrentSpotId);
        var spot = await ReadAuthorityRecordAsync(
                key,
                knownMeta: null,
                projectCommittedAggregate: false,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (spot is null)
            return ZLinkFrameworkErrorKind.NotFound;
        if (
            spot.Snapshot.ObjectGeneration != actor.CurrentSpotGeneration
            || spot.Snapshot.Allocation.ObjectKind != ZLinkPlacementObjectKind.UserSpot
            || spot.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
            || !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(
                spot.Snapshot.Payload.Span,
                out var target
            )
            || target.State != ZLinkUserSpotAuthorityState.Ready
        )
            return ZLinkFrameworkErrorKind.Unavailable;
        var participant = aggregate?.Participants.SingleOrDefault(p => p.Key == key);
        if (
            spot.Meta.AggregateFence is { } fence
            && (
                aggregate is null
                || fence
                    != new ZLinkAggregateFence(aggregate.AggregateId, aggregate.AggregateGeneration)
            )
        )
        {
            var pending = await ReadAggregateAsync(AggregateKey(Prefix, fence), cancellationToken)
                .ConfigureAwait(false);
            if (pending?.Record.State is "prepared" or "committed")
                return ZLinkFrameworkErrorKind.Unavailable;
            if (pending is not null)
                AddCondition(
                    conditions,
                    new ZLinkStoreCondition.Version(AggregateKey(Prefix, fence), pending.Version)
                );
        }
        var token =
            participant?.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                ? aggregate!.TargetOwner
                : new ZLinkLocationOwnerToken(
                    spot.Snapshot.OwnerId,
                    spot.Snapshot.OwnerLeaseGeneration
                );
        var owner = await ReadLiveOwnerAsync(token, cancellationToken).ConfigureAwait(false);
        if (owner is null)
            return ZLinkFrameworkErrorKind.Unavailable;
        AddCondition(
            conditions,
            new ZLinkStoreCondition.Version(AuthorityMetaKey(key), spot.Version)
        );
        AddCondition(
            conditions,
            new ZLinkStoreCondition.Value(OwnerKey(token.OwnerId), owner.Value)
        );
        return null;
    }

    public ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    ) => ReadAuthorityAsync(key, requireTypedPayload: false, cancellationToken);

    public ValueTask<ZLinkAuthorityReadResult> ReadTypedAuthorityAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    ) => ReadAuthorityAsync(key, requireTypedPayload: true, cancellationToken);

    private async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
        ZLinkAuthorityKey key,
        bool requireTypedPayload,
        CancellationToken cancellationToken
    )
    {
        ValidateAuthorityKey(key);
        var stored = await ReadAuthorityRecordAsync(
                key,
                null,
                projectCommittedAggregate: true,
                cancellationToken,
                requireTypedPayload
            )
            .ConfigureAwait(false);
        ZLinkAuthorityReadResult result = stored is null
            ? new ZLinkAuthorityReadResult.Missing(
                await ReadStoreNowAsync(cancellationToken).ConfigureAwait(false)
            )
            : new ZLinkAuthorityReadResult.Found(stored.Snapshot);
        if (AuthorityObservedAsync is { } observed)
            await observed(key, stored?.Snapshot.StoreVersion).ConfigureAwait(false);
        return result;
    }

    public async ValueTask<ZLinkAuthorityCompareExchangeResult> CompareExchangeAuthorityAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkAuthorityMutation mutation,
        CancellationToken cancellationToken = default
    )
    {
        ValidateAuthorityKey(key);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedStoreVersion);
        ArgumentNullException.ThrowIfNull(mutation);
        ZLinkAuthorityMutation.Validate(mutation);

        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var metaKey = AuthorityMetaKey(key);
            var current = await ReadAuthorityRecordAsync(key, cancellationToken)
                .ConfigureAwait(false);
            if (
                current is null
                || current.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
                || current.Snapshot.StoreVersion != expectedStoreVersion
                || !mutation.MatchesRelocationToRemove(current.Snapshot)
            )
            {
                if (
                    mutation is ZLinkAuthorityMutation.Delete
                    && current is not null
                    && current.Snapshot.StoreVersion != expectedStoreVersion
                )
                {
                    // A source handoff cleanup can arrive after the target has
                    // published a newer authority version. Submit the old
                    // fence to the opaque provider so an in-flight cleanup
                    // remains observable and retryable. The expected version
                    // cannot match the target row, so this batch cannot delete
                    // the target's single authority row.
                    await _provider
                        .WriteAsync(
                            new ZLinkStoreWriteRequest(
                                [
                                    new ZLinkStoreCondition.Version(
                                        metaKey,
                                        new ZLinkStoreVersion(expectedStoreVersion)
                                    ),
                                ],
                                [new ZLinkStoreMutation.Delete(metaKey)]
                            ),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }

                if (Diagnostics.ZLinkFrameworkDebugLog.SpotDiscoveryEnabled)
                    Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                        $"cas_conflict_reason missing={current is null} "
                            + $"state={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(current?.Snapshot.Allocation.State)} "
                            + $"version_match={current is not null && current.Snapshot.StoreVersion == expectedStoreVersion} "
                            + $"fence={Diagnostics.ZLinkFrameworkDebugLog.OrAbsent(current?.Meta.AggregateFence)}"
                    );
                return current?.Meta.AggregateFence is not null
                    ? AggregatePreserveConflict(current)
                    : Conflict(current);
            }

            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Version(metaKey, current.Version),
            };
            List<ZLinkStoreCondition>? ownerCapacityConditions = null;
            ZLinkMeshNodeDescriptor? ownerTargetDescriptor = null;
            var mutations = new List<ZLinkStoreMutation>();
            var aggregateFence = current.Meta.AggregateFence;
            if (aggregateFence is { } fence)
            {
                if (
                    mutation
                        is not ZLinkAuthorityMutation.Put
                        {
                            GenerationTransition: ZLinkAuthorityGenerationTransition.Preserve,
                            TargetOwner: null,
                            ClearRelocation: false,
                        } preserve
                    || current.Snapshot.Relocation
                        is not {
                            Phase: Pb.RelocationPhase.Prepared or Pb.RelocationPhase.Captured,
                        } relocation
                    || relocation.RelocationId != fence.AggregateId
                    || relocation.Source.OwnerId != current.Snapshot.OwnerId
                    || relocation.Source.OwnerLeaseGeneration
                        != (ulong)current.Snapshot.OwnerLeaseGeneration
                    || preserve.Relocation
                        != (relocation with { Phase = Pb.RelocationPhase.Aborted })
                    || !current.Snapshot.Payload.Span.SequenceEqual(preserve.Payload.Span)
                )
                    return AggregatePreserveConflict(current);
                var aggregateKey = AggregateKey(Prefix, fence);
                var aggregate = await ReadAggregateAsync(aggregateKey, cancellationToken)
                    .ConfigureAwait(false);
                if (aggregate?.Record.State is not ("preparing" or "prepared"))
                    return AggregatePreserveConflict(
                        await ReadAuthorityRecordAsync(key, cancellationToken).ConfigureAwait(false)
                    );
                await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
                await AppendAggregateAbortWriteAsync(
                        fence,
                        aggregate,
                        conditions,
                        mutations,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }

            AuthorityMeta? meta = null;
            if (mutation is ZLinkAuthorityMutation.Restore restore)
            {
                if (
                    current.Snapshot.OwnerId != restore.ExpectedOwner.OwnerId
                    || current.Snapshot.OwnerLeaseGeneration
                        != restore.ExpectedOwner.LeaseGeneration
                )
                    return Conflict(current);
                if (
                    (
                        await AddMembershipCommitConditionsAsync(
                                restore.Payload,
                                current.Snapshot,
                                conditions,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    ) is
                    { } membershipFailure
                )
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current.Snapshot)
                    )
                    {
                        MembershipFailure = membershipFailure,
                    };
                meta = current.Meta with
                {
                    Payload = restore.Payload.ToArray(),
                    Aggregate = ApplyAuthorityRelocation(current, restore),
                };
            }
            else if (mutation is ZLinkAuthorityMutation.Delete)
            {
                var owner = await ReadLiveOwnerAsync(
                        new ZLinkLocationOwnerToken(
                            current.Snapshot.OwnerId,
                            current.Snapshot.OwnerLeaseGeneration
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (owner is null)
                    return Conflict(current);
                await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
                conditions.Add(
                    new ZLinkStoreCondition.Value(OwnerKey(owner.Token.OwnerId), owner.Value)
                );
                mutations.Add(new ZLinkStoreMutation.Delete(metaKey));
                AddCapacityMutations(mutations, current.Snapshot.Allocation, active: -1);
            }
            else
            {
                var put = (ZLinkAuthorityMutation.Put)mutation;
                if (
                    (
                        await AddMembershipCommitConditionsAsync(
                                put.Payload,
                                current.Snapshot,
                                conditions,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    ) is
                    { } membershipFailure
                )
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current.Snapshot)
                    )
                    {
                        MembershipFailure = membershipFailure,
                    };
                if (!ZLinkAuthorityMutation.MatchesPreservedOwner(current.Snapshot, put))
                    return Conflict(current);
                var changesOwner =
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.NewOwner;
                var targetOwner =
                    put.TargetOwner
                    ?? new ZLinkLocationOwnerToken(
                        current.Snapshot.OwnerId,
                        current.Snapshot.OwnerLeaseGeneration
                    );
                if (
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.Preserve
                    && put.TargetOwner is not null
                )
                {
                    var descriptorKey = MeshKey(
                        current.Snapshot.Allocation.Descriptor.MeshName,
                        current.Snapshot.Allocation.Descriptor.Rid
                    );
                    var descriptor = await _provider
                        .ReadAsync(descriptorKey, cancellationToken)
                        .ConfigureAwait(false);
                    if (
                        descriptor is not ZLinkStoreReadResult.Found foundDescriptor
                        || !ZLinkAuthorityMutation.MatchesPreservedDescriptor(
                            current.Snapshot,
                            DecodeDescriptor<ZLinkMeshNodeDescriptor>(
                                foundDescriptor.Value.Bytes
                            ).Descriptor
                        )
                    )
                        return Conflict(current);
                    AddCondition(
                        conditions,
                        new ZLinkStoreCondition.Version(
                            descriptorKey,
                            foundDescriptor.Value.Version
                        )
                    );
                }
                var liveOwner = await ReadLiveOwnerAsync(targetOwner, cancellationToken)
                    .ConfigureAwait(false);
                if (liveOwner is null)
                    return Conflict(current) with
                    {
                        MembershipFailure = ZLinkFrameworkErrorKind.Unavailable,
                    };

                AddCondition(
                    conditions,
                    new ZLinkStoreCondition.Value(OwnerKey(targetOwner.OwnerId), liveOwner.Value)
                );
                var nextAllocation = current.Snapshot.Allocation;
                if (changesOwner)
                {
                    var targetAllocation = put.TargetAllocation!;
                    if (
                        targetAllocation.ObjectKind != current.Snapshot.Allocation.ObjectKind
                        || !StringComparer.Ordinal.Equals(
                            targetAllocation.StableType,
                            current.Snapshot.Allocation.StableType
                        )
                        || targetAllocation.Capacity != current.Snapshot.Allocation.Capacity
                    )
                        return Conflict(current);
                    var targetDescriptorKey = MeshKey(
                        targetAllocation.Descriptor.MeshName,
                        targetAllocation.Descriptor.Rid
                    );
                    var targetDescriptorRead = await _provider
                        .ReadAsync(targetDescriptorKey, cancellationToken)
                        .ConfigureAwait(false);
                    if (
                        targetDescriptorRead is not ZLinkStoreReadResult.Found foundTargetDescriptor
                    )
                        return Conflict(current);
                    var targetDescriptor = DecodeDescriptor<ZLinkMeshNodeDescriptor>(
                        foundTargetDescriptor.Value.Bytes
                    ).Descriptor;
                    if (targetAllocation.Descriptor != current.Snapshot.Allocation.Descriptor)
                    {
                        ownerTargetDescriptor = targetDescriptor;
                        ownerCapacityConditions = CapacityReservationConditions(
                            targetDescriptor,
                            targetAllocation.Capacity
                        );
                        if (ownerCapacityConditions is null)
                            return Conflict(current);
                        conditions.AddRange(ownerCapacityConditions);
                    }
                    var deltas = new Dictionary<ZLinkStoreKey, long>();
                    var source = current.Snapshot.Allocation;
                    AccumulateCapacity(deltas, source.Descriptor, source.Capacity, active: -1);
                    AccumulateCapacity(
                        deltas,
                        targetAllocation.Descriptor,
                        targetAllocation.Capacity,
                        active: 1
                    );
                    AppendCapacityMutations(mutations, deltas);
                    nextAllocation = targetAllocation;
                }

                var nextObjectGeneration = current.Meta.ObjectGeneration;
                var nextAuthorityOwnerGeneration = current.Meta.AuthorityOwnerGeneration;
                var reincarnating =
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.Reincarnate;
                if (reincarnating)
                {
                    var objectCounter = await ReadGenerationCounterAsync(
                            ObjectGenerationCounterKey(key),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (objectCounter.Value == MaximumGeneration)
                        return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                    if (objectCounter.Value <= current.Meta.ObjectGeneration)
                        throw new InvalidDataException(
                            "The Location Store object counter precedes its authority."
                        );
                    nextObjectGeneration = objectCounter.Issue(conditions, mutations);
                }
                if (reincarnating || changesOwner)
                {
                    var counter = await ReadGenerationCounterAsync(
                            AuthorityOwnerGenerationCounterKey(key),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    if (counter.Value == MaximumGeneration)
                        return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                    if (
                        counter.Value <= current.Meta.AuthorityOwnerGeneration
                        || (
                            changesOwner
                            && put.TargetAuthorityOwnerGeneration != 0
                            && put.TargetAuthorityOwnerGeneration != counter.Value
                        )
                    )
                        return Conflict(current);
                    nextAuthorityOwnerGeneration = counter.Issue(conditions, mutations);
                }
                meta = current.Meta with
                {
                    Payload = put.Payload.ToArray(),
                    Aggregate = ApplyAuthorityRelocation(current, put),
                    ObjectGeneration = nextObjectGeneration,
                    AuthorityOwnerGeneration = nextAuthorityOwnerGeneration,
                    OwnerId = targetOwner.OwnerId,
                    OwnerLeaseGeneration = targetOwner.LeaseGeneration,
                    Allocation = nextAllocation,
                };
            }
            if (meta is not null)
            {
                // Source Preserve ends the fenced projection, so the new row version becomes visible.
                if (aggregateFence is not null)
                    meta = meta.WithoutParticipantFence();
                mutations.Add(new ZLinkStoreMutation.Put(metaKey, Encode(meta), null));
            }
            var acceptedReplies = (mutation as ZLinkAuthorityMutation.Put)?.AcceptedReplies;
            if (
                acceptedReplies is { Count: > 0 }
                && mutation is ZLinkAuthorityMutation.Put putWithReplies
            )
                AddAcceptedReplyRows(
                    putWithReplies.Relocation!.RelocationId,
                    putWithReplies.TargetOwner!.Value,
                    acceptedReplies,
                    conditions,
                    mutations
                );
            var result = await WriteRelocationCommitAsync(
                    conditions,
                    mutations,
                    acceptedReplies is { Count: > 0 },
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is not ZLinkStoreWriteResult.Applied applied)
            {
                if (aggregateFence is not null)
                    return AggregatePreserveConflict(
                        await ReadAuthorityRecordAsync(key, cancellationToken).ConfigureAwait(false)
                    );
                if (
                    ownerCapacityConditions is not null
                    && await IsReservationCapacityExceededAsync(
                            ownerTargetDescriptor!,
                            ownerCapacityConditions,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return Conflict(current);
                continue;
            }
            if (AuthorityObservedAsync is { } observed)
                await observed(key, meta is null ? null : applied.PutVersions[metaKey].Value)
                    .ConfigureAwait(false);
            return meta is null
                ? new ZLinkAuthorityCompareExchangeResult.Deleted(
                    current.Version.Value,
                    applied.StoreNow
                )
                : new ZLinkAuthorityCompareExchangeResult.Stored(
                    Snapshot(meta, applied.PutVersions[metaKey], applied.StoreNow, meta.Payload)
                );
        }
    }

    public async ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
        string prefix,
        ZLinkAuthorityScanCursor? cursor,
        int limit,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(prefix);
        if (limit is < 1 or > 1000)
            throw new ArgumentOutOfRangeException(nameof(limit));
        var keyPrefix = AuthorityMetaPrefix(prefix);
        var entries = new List<ZLinkAuthorityEntry>(limit);
        var next = cursor is null ? (ZLinkStoreScanCursor?)null : new(cursor.Value.Encoded);
        do
        {
            var result = await _provider
                .ScanAsync(new(keyPrefix, next, limit - entries.Count), cancellationToken)
                .ConfigureAwait(false);
            if (result is ZLinkStoreScanResult.Expired)
                return new ZLinkAuthorityScanResult.ScanExpired();

            var page = ((ZLinkStoreScanResult.Page)result).Value;
            foreach (var item in page.Items)
            {
                var stored = await ReadScannedAuthorityAsync(
                        item.Key,
                        item.Value,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (stored is not null)
                    entries.Add(new ZLinkAuthorityEntry(stored.Key, stored.Snapshot));
            }
            next = page.NextCursor;
        } while (entries.Count < limit && next is not null);
        return new ZLinkAuthorityScanResult.Page(
            new(entries, next is null ? null : new ZLinkAuthorityScanCursor(next.Value.Value))
        );
    }

    public ValueTask<ZLinkObjectReserveResult> ReserveAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken = default
    ) =>
        request.ObjectKind == ZLinkPlacementObjectKind.InstanceSpot
        && Diagnostics.ZLinkRuntimeMetrics.InstanceSpotTakeoversEnabled
            ? ReserveWithTakeoverMetricAsync(request, cancellationToken)
            : ReserveCoreAsync(request, cancellationToken);

    private async ValueTask<ZLinkObjectReserveResult> ReserveWithTakeoverMetricAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken
    )
    {
        Diagnostics.ZLinkInstanceSpotTakeoverOutcome? takeoverOutcome = null;
        try
        {
            var result = await ReserveCoreAsync(
                    request,
                    cancellationToken,
                    () => takeoverOutcome = Diagnostics.ZLinkInstanceSpotTakeoverOutcome.Failed
                )
                .ConfigureAwait(false);
            if (takeoverOutcome is not null)
                takeoverOutcome = result switch
                {
                    ZLinkObjectReserveResult.Reserved => Diagnostics
                        .ZLinkInstanceSpotTakeoverOutcome
                        .Claimed,
                    ZLinkObjectReserveResult.Conflict or ZLinkObjectReserveResult.AlreadyExists =>
                        Diagnostics.ZLinkInstanceSpotTakeoverOutcome.Lost,
                    _ => Diagnostics.ZLinkInstanceSpotTakeoverOutcome.Failed,
                };
            return result;
        }
        finally
        {
            if (takeoverOutcome is not null)
                Diagnostics.ZLinkRuntimeMetrics.RecordInstanceSpotTakeover(
                    request.TargetDescriptor.MeshName,
                    request.StableType,
                    takeoverOutcome.Value
                );
        }
    }

    private async ValueTask<ZLinkObjectReserveResult> ReserveCoreAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken,
        Action? noteTakeover = null
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateReservation(request);
        var reservationId = request.ReservationId ?? Guid.NewGuid().ToString("N");
        var pending = request.DescribeCreation(reservationId);
        string? reclaimVersion = null;
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = await ReadAuthorityRecordAsync(request.Key, cancellationToken)
                .ConfigureAwait(false);
            if (current is not null)
            {
                if (
                    current.Snapshot.Allocation.ObjectKind != request.ObjectKind
                    || current.Snapshot.Allocation.StableType != request.StableType
                )
                    return new ZLinkObjectReserveResult.TypeMismatch(current.Snapshot);
                if (reclaimVersion is not null && current.Snapshot.StoreVersion != reclaimVersion)
                    return new ZLinkObjectReserveResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current.Snapshot)
                    );
                var reclaim = await TryReclaimStaleAuthorityAsync(
                        current,
                        cancellationToken,
                        forCreation: true,
                        noteTakeover
                    )
                    .ConfigureAwait(false);
                if (reclaim == StaleAuthorityReclaimResult.Reclaimed)
                {
                    reclaimVersion = null;
                    continue;
                }
                if (reclaim == StaleAuthorityReclaimResult.Conflict)
                {
                    reclaimVersion = current.Snapshot.StoreVersion;
                    continue;
                }
                return current.Snapshot.Allocation.State == ZLinkPlacementAllocationState.Active
                    ? new ZLinkObjectReserveResult.AlreadyExists(current.Snapshot)
                    : new ZLinkObjectReserveResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current.Snapshot)
                    );
            }
            if (reclaimVersion is not null)
                return new ZLinkObjectReserveResult.Conflict(
                    new ZLinkAuthorityReadResult.Missing(
                        await ReadStoreNowAsync(cancellationToken).ConfigureAwait(false)
                    )
                );
            if (
                request.OperationId is { } existingOperationId
                && await ReadTerminalAsync(existingOperationId, cancellationToken)
                    .ConfigureAwait(false)
                    is not null
            )
                return new ZLinkObjectReserveResult.Conflict(
                    new ZLinkAuthorityReadResult.Missing(
                        await ReadStoreNowAsync(cancellationToken).ConfigureAwait(false)
                    )
                );
            var target = await ReadEligibleTargetAsync(
                    request.TargetDescriptor,
                    request.TargetNodeLifecycleGeneration,
                    request.TargetOwner,
                    request.ObjectKind,
                    request.StableType,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (target is null)
                return new ZLinkObjectReserveResult.Conflict(
                    new ZLinkAuthorityReadResult.Missing(
                        await ReadStoreNowAsync(cancellationToken).ConfigureAwait(false)
                    )
                );

            var capacityConditions = CapacityReservationConditions(
                target.Descriptor,
                request.Capacity
            );
            if (capacityConditions is null)
                return new ZLinkObjectReserveResult.PlacementCapacityExhausted();
            var objectCounter = await ReadGenerationCounterAsync(
                    ObjectGenerationCounterKey(request.Key),
                    cancellationToken
                )
                .ConfigureAwait(false);
            var authorityCounter = await ReadGenerationCounterAsync(
                    AuthorityOwnerGenerationCounterKey(request.Key),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                objectCounter.Value == MaximumGeneration
                || authorityCounter.Value == MaximumGeneration
            )
                return new ZLinkObjectReserveResult.GenerationExhausted();

            var objectGeneration = objectCounter.Value;
            var authorityOwnerGeneration = authorityCounter.Value;
            var allocation = new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.Reserved,
                request.ObjectKind,
                request.StableType,
                request.TargetDescriptor,
                request.TargetNodeLifecycleGeneration,
                request.Capacity
            );
            var meta = new AuthorityMeta(
                request.CreatingPayload.ToArray(),
                objectGeneration,
                authorityOwnerGeneration,
                request.TargetOwner.OwnerId,
                request.TargetOwner.LeaseGeneration,
                allocation,
                pending
            );
            var metaKey = AuthorityMetaKey(request.Key);
            var writerLease = WriterLeaseCondition();
            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Missing(metaKey),
                target.DescriptorCondition,
                target.OwnerCondition,
            };
            if (writerLease.Key != OwnerKey(request.TargetOwner.OwnerId))
                conditions.Add(writerLease);
            conditions.AddRange(capacityConditions);
            var mutations = new List<ZLinkStoreMutation>
            {
                new ZLinkStoreMutation.Put(metaKey, Encode(meta), null),
            };
            if (request.OperationId is { } operationId)
                conditions.Add(new ZLinkStoreCondition.Missing(TerminalKey(operationId)));
            objectCounter.Issue(conditions, mutations);
            authorityCounter.Issue(conditions, mutations);
            AddCapacityMutations(mutations, allocation, pending: 1);
            // A request that ended during these reads has nothing to settle: it submits no write.
            cancellationToken.ThrowIfCancellationRequested();
            request.OnReserving?.Invoke(objectGeneration);
            var result = await _provider
                .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), cancellationToken)
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Conflict)
            {
                if (
                    capacityConditions.Count != 0
                    && await ReservationAuthorityMatchesAsync(
                            new ZLinkStoreCondition.Missing(metaKey),
                            target,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                    && await IsReservationCapacityExceededAsync(
                            target.Descriptor,
                            capacityConditions,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                    return new ZLinkObjectReserveResult.PlacementCapacityExhausted();
                await RequireLiveWriterLeaseAsync(_provider, writerLease, cancellationToken)
                    .ConfigureAwait(false);
                continue;
            }
            var applied = (ZLinkStoreWriteResult.Applied)result;
            return new ZLinkObjectReserveResult.Reserved(
                new ZLinkObjectReservation(
                    request.Key,
                    applied.PutVersions[metaKey].Value,
                    objectGeneration,
                    authorityOwnerGeneration,
                    reservationId,
                    request.TargetDescriptor,
                    request.TargetNodeLifecycleGeneration,
                    request.TargetOwner
                )
            );
        }
    }

    public ValueTask<bool> CleanupDiscardedAuthorityAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot discarded,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    ) =>
        ZLinkAuthorityCleanup.CleanupDiscardedAsync(
            this,
            async (snapshot, ct) =>
            {
                var current = await ReadAuthorityRecordAsync(key, ct).ConfigureAwait(false);
                if (current is null || current.Snapshot.StoreVersion != snapshot.StoreVersion)
                    return false;
                return await TryReclaimStaleAuthorityAsync(current, ct, discarded: true)
                        .ConfigureAwait(false) == StaleAuthorityReclaimResult.Reclaimed;
            },
            key,
            discarded,
            owner,
            cancellationToken
        );

    private async ValueTask<StaleAuthorityReclaimResult> TryReclaimStaleAuthorityAsync(
        StoredAuthority current,
        CancellationToken cancellationToken,
        bool forCreation = false,
        Action? noteTakeover = null,
        ZLinkLocationOwnerToken? requiredOwner = null,
        bool discarded = false
    )
    {
        var active = current.Snapshot.Allocation.State == ZLinkPlacementAllocationState.Active;
        var actorClosing = ZLinkActorAuthorityPayloadCodec.IsClosing(current.Snapshot);
        if (active && !forCreation && !discarded && !actorClosing)
            return StaleAuthorityReclaimResult.NotReclaimable;

        // Relocation authority retains its own recovery protocol.
        if (current.Meta.AggregateFence is not null)
            return StaleAuthorityReclaimResult.RecoveryRequired;
        if (
            current.Snapshot.Relocation is not null
            || ZLinkRelocationAuthorityPayloadCodec.TryDecode(current.Snapshot.Payload.Span, out _)
        )
            return StaleAuthorityReclaimResult.RecoveryRequired;
        var descriptorKey = MeshKey(
            current.Snapshot.Allocation.Descriptor.MeshName,
            current.Snapshot.Allocation.Descriptor.Rid
        );
        var owners = new Dictionary<string, ZLinkStoreReadResult>(StringComparer.Ordinal)
        {
            [current.Snapshot.OwnerId] = await _provider
                .ReadAsync(OwnerKey(current.Snapshot.OwnerId), cancellationToken)
                .ConfigureAwait(false),
        };
        var currentOwner = new ZLinkLocationOwnerToken(
            current.Snapshot.OwnerId,
            current.Snapshot.OwnerLeaseGeneration
        );
        var ownerLive = IsOwnerLeaseLive(owners[current.Snapshot.OwnerId], currentOwner);
        var releaseWaitElapsed = true;
        var descriptorRead = await _provider
            .ReadAsync(descriptorKey, cancellationToken)
            .ConfigureAwait(false);
        if (
            requiredOwner is { } owner
            && (
                !ownerLive
                || owner.OwnerId != current.Snapshot.OwnerId
                || owner.LeaseGeneration != current.Snapshot.OwnerLeaseGeneration
            )
        )
            return StaleAuthorityReclaimResult.NotReclaimable;
        if (!ownerLive)
            noteTakeover?.Invoke();
        if (active && ownerLive)
            return StaleAuthorityReclaimResult.OwnerLive;

        var sourceDescriptor = descriptorRead is ZLinkStoreReadResult.Found descriptorFound
            ? DecodeDescriptor<ZLinkMeshNodeDescriptor>(descriptorFound.Value.Bytes).Descriptor
            : null;
        IReadOnlyList<StoredAuthority> members = [];
        var endedUserSpotId = active
            ? ZLinkAuthorityCleanup.RequireReclaimableAuthority(current.Snapshot)
            : null;
        var requiresReleaseWait = active && !ownerLive && !actorClosing && !discarded;
        if (requiresReleaseWait)
            _ownerLeaseReleaseWait.Observe(currentOwner, StoreNowOf(owners[currentOwner.OwnerId]));
        if (endedUserSpotId is not null && !discarded)
            members = await ReadEndedUserSpotMembersAsync(
                    endedUserSpotId,
                    current.Snapshot.ObjectGeneration,
                    cancellationToken
                )
                .ConfigureAwait(false);
        if (
            ownerLive
            && sourceDescriptor?.LifecycleGeneration
                == current.Snapshot.Allocation.DescriptorLifecycleGeneration
        )
            return StaleAuthorityReclaimResult.OwnerLive;
        ZLinkStoreCondition descriptorCondition = descriptorRead
            is ZLinkStoreReadResult.Found sourceRow
            ? new ZLinkStoreCondition.Version(descriptorKey, sourceRow.Value.Version)
            : new ZLinkStoreCondition.Missing(descriptorKey);
        if (!active && current.Meta.ReservedCreation is null)
            return StaleAuthorityReclaimResult.RecoveryRequired;

        var conditions = new List<ZLinkStoreCondition>
        {
            new ZLinkStoreCondition.Version(AuthorityMetaKey(current.Key), current.Version),
            descriptorCondition,
        };
        var mutations = new List<ZLinkStoreMutation>
        {
            new ZLinkStoreMutation.Delete(AuthorityMetaKey(current.Key)),
        };
        // §6.1: every remaining member must be an ended-owner member. Each one
        // is released in the same batch, fenced by its authority version and
        // by the observed state of its own owner lease.
        foreach (var member in members)
        {
            if (!owners.TryGetValue(member.Snapshot.OwnerId, out var memberOwner))
            {
                memberOwner = await _provider
                    .ReadAsync(OwnerKey(member.Snapshot.OwnerId), cancellationToken)
                    .ConfigureAwait(false);
                owners.Add(member.Snapshot.OwnerId, memberOwner);
            }
            var memberOwnerToken = new ZLinkLocationOwnerToken(
                member.Snapshot.OwnerId,
                member.Snapshot.OwnerLeaseGeneration
            );
            if (IsOwnerLeaseLive(memberOwner, memberOwnerToken))
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "User Spot still has a member with a live owner lease.",
                    ZLinkRetryAdvice.RetryAfterStateChange
                );
            }
            _ownerLeaseReleaseWait.Observe(memberOwnerToken, StoreNowOf(memberOwner));
            conditions.Add(
                new ZLinkStoreCondition.Version(AuthorityMetaKey(member.Key), member.Version)
            );
            mutations.Add(new ZLinkStoreMutation.Delete(AuthorityMetaKey(member.Key)));
        }
        foreach (var (ownerId, read) in owners)
            conditions.Add(
                read is ZLinkStoreReadResult.Found found
                    ? new ZLinkStoreCondition.Version(OwnerKey(ownerId), found.Value.Version)
                    : new ZLinkStoreCondition.Missing(OwnerKey(ownerId))
            );
        if (requiresReleaseWait)
        {
            releaseWaitElapsed = _ownerLeaseReleaseWait.HasElapsed(
                currentOwner,
                StoreNowOf(owners[currentOwner.OwnerId])
            );
        }
        foreach (var member in members)
            releaseWaitElapsed &= _ownerLeaseReleaseWait.HasElapsed(
                new ZLinkLocationOwnerToken(
                    member.Snapshot.OwnerId,
                    member.Snapshot.OwnerLeaseGeneration
                ),
                StoreNowOf(owners[member.Snapshot.OwnerId])
            );
        if (!releaseWaitElapsed)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The Location owner lease release wait has not elapsed.",
                ZLinkRetryAdvice.RetryAfterStateChange
            );
        await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
        var deltas = new Dictionary<ZLinkStoreKey, long>();
        foreach (var member in members)
        {
            var allocation = member.Snapshot.Allocation;
            AccumulateCapacity(deltas, allocation.Descriptor, allocation.Capacity, active: -1);
        }
        var released = current.Snapshot.Allocation;
        AccumulateCapacity(
            deltas,
            released.Descriptor,
            released.Capacity,
            pending: active ? 0 : -1,
            active: active ? -1 : 0
        );
        AppendCapacityMutations(mutations, deltas);
        if (members.Count != 0)
            conditions.Add(
                await AggregateIsolationConditionAsync(
                        members.Select(static member => member.Key).Append(current.Key),
                        cancellationToken
                    )
                    .ConfigureAwait(false)
            );
        var batch = new ZLinkStoreWriteRequest(conditions, mutations);
        if (!FitsProviderBatch(batch))
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "User Spot member release exceeds one Location Store batch.",
                ZLinkRetryAdvice.RetryAfterStateChange
            );

        var result = await _provider.WriteAsync(batch, cancellationToken).ConfigureAwait(false);
        if (result is not ZLinkStoreWriteResult.Applied)
            return StaleAuthorityReclaimResult.Conflict;
        return StaleAuthorityReclaimResult.Reclaimed;
    }

    private static bool IsOwnerLeaseLive(ZLinkStoreReadResult read, ZLinkLocationOwnerToken token)
    {
        if (read is not ZLinkStoreReadResult.Found found)
            return false;
        var owner = DecodeOwner(found.Value.Bytes);
        if (owner.OwnerId != token.OwnerId || found.Value.ExpiresAt is null)
            throw new InvalidDataException("The Location Store owner lease record is invalid.");
        return owner.LeaseGeneration == token.LeaseGeneration
            && found.Value.ExpiresAt > found.Value.StoreNow;
    }

    // Reads every Actor membership of one User Spot incarnation from one
    // complete snapshot scan. An expired snapshot restarts the scan; a Store
    // failure propagates. A member that is relocating, part of an aggregate or
    // not yet activated keeps the Spot (§6.1).
    private async ValueTask<IReadOnlyList<StoredAuthority>> ReadEndedUserSpotMembersAsync(
        string spotId,
        ulong objectGeneration,
        CancellationToken cancellationToken
    )
    {
        var prefix = AuthorityMetaPrefix(
            ZLinkAuthorityKeyCodec.Prefix(ZLinkAuthorityKeyKind.Actor)
        );
        var members = new List<StoredAuthority>();
        ZLinkStoreScanCursor? cursor = null;
        for (; ; )
        {
            var scan = await _provider
                .ScanAsync(
                    new ZLinkStoreScanRequest(
                        prefix,
                        cursor,
                        ZLinkPageRequestPolicy.MaximumPageSize
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                members.Clear();
                cursor = null;
                continue;
            }
            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            foreach (var item in page.Items)
            {
                var stored = await ReadScannedAuthorityAsync(
                        item.Key,
                        item.Value,
                        cancellationToken,
                        requireTypedPayload: true
                    )
                    .ConfigureAwait(false);
                if (
                    stored is null
                    || !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                        stored.Snapshot.Payload.Span,
                        out var member
                    )
                    || member.CurrentSpotKind != ZLinkSpotKind.User
                    || member.CurrentSpotId != spotId
                    || member.CurrentSpotGeneration != objectGeneration
                )
                    continue;
                if (
                    stored.Meta.AggregateFence is not null
                    || stored.Snapshot.Allocation.State != ZLinkPlacementAllocationState.Active
                    || stored.Snapshot.Relocation is not null
                    || !ZLinkActorAuthorityPayloadCodec.IsSteadyReady(stored.Snapshot.Payload.Span)
                )
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "User Spot still has a relocating or unactivated member.",
                        ZLinkRetryAdvice.RetryAfterStateChange
                    );
                members.Add(stored);
            }
            cursor = page.NextCursor;
            if (cursor is null)
                return members;
        }
    }

    public ValueTask<bool> ReleaseEndedReservationAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        bool forCreation = false,
        CancellationToken cancellationToken = default
    ) =>
        ReleaseEndedReservationAsync(
            key,
            expectedStoreVersion,
            forCreation,
            cancellationToken,
            null
        );

    private async ValueTask<bool> ReleaseEndedReservationAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        bool forCreation,
        CancellationToken cancellationToken,
        ZLinkLocationOwnerToken? requiredOwner
    )
    {
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = await ReadAuthorityRecordAsync(key, cancellationToken)
                .ConfigureAwait(false);
            if (current is null || current.Snapshot.StoreVersion != expectedStoreVersion)
                return false;
            var result = await TryReclaimStaleAuthorityAsync(
                    current,
                    cancellationToken,
                    forCreation,
                    requiredOwner: requiredOwner
                )
                .ConfigureAwait(false);
            if (result != StaleAuthorityReclaimResult.Conflict)
                return result == StaleAuthorityReclaimResult.Reclaimed;
        }
    }

    public ValueTask<ZLinkObjectCommitResult> CommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        CancellationToken cancellationToken = default
    ) => CompleteCommitAsync(reservation, readyPayload, null, cancellationToken);

    public ValueTask<ZLinkObjectCommitResult> CommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        DateTimeOffset operationDeadline,
        CancellationToken cancellationToken = default
    ) => CompleteCommitAsync(reservation, readyPayload, operationDeadline, cancellationToken);

    public ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
        ZLinkObjectReservation reservation,
        ZLinkObjectCreationCompletion completion,
        CancellationToken cancellationToken = default
    ) => CompleteCreationCoreAsync(reservation, completion, cancellationToken);

    private async ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationCoreAsync(
        ZLinkObjectReservation reservation,
        ZLinkObjectCreationCompletion completion,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(reservation);
        ArgumentNullException.ThrowIfNull(completion);
        var publication = completion switch
        {
            ZLinkObjectCreationCompletion.Created value => value.Terminal,
            ZLinkObjectCreationCompletion.Rejected value => value.Terminal,
            ZLinkObjectCreationCompletion.Failed value => value.Terminal,
            _ => throw new ArgumentOutOfRangeException(nameof(completion)),
        };
        ValidateTerminal(publication);
        var terminalKey = TerminalKey(publication.Operation);
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var existingTerminal = await ReadTerminalAsync(publication.Operation, cancellationToken)
                .ConfigureAwait(false);
            if (existingTerminal is not null)
                return new ZLinkObjectCreationCompleteResult.AlreadyCompleted(
                    existingTerminal.Record
                );

            var current = await ReadAuthorityRecordAsync(reservation.Key, cancellationToken)
                .ConfigureAwait(false);
            if (!MatchesReservation(current, reservation))
                return new ZLinkObjectCreationCompleteResult.Stale();
            var target = await ReadEligibleTargetAsync(
                    reservation.TargetDescriptor,
                    reservation.TargetNodeLifecycleGeneration,
                    reservation.TargetOwner,
                    current!.Snapshot.Allocation.ObjectKind,
                    current.Snapshot.Allocation.StableType,
                    cancellationToken,
                    requireNewPlacementEligibility: false
                )
                .ConfigureAwait(false);
            if (target is null)
                return new ZLinkObjectCreationCompleteResult.Stale();
            await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
            var terminal = new ZLinkCreationTerminalRecord(
                publication.Operation,
                publication.TerminalEnvelope.ToArray(),
                publication.ExpiresAt,
                current.Snapshot.StoreNow
            );
            var retainTerminal = publication.ExpiresAt > current.Snapshot.StoreNow;
            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Version(AuthorityMetaKey(reservation.Key), current.Version),
                new ZLinkStoreCondition.Missing(terminalKey),
                target.DescriptorCondition,
                target.OwnerCondition,
            };
            var mutations = new List<ZLinkStoreMutation>();
            if (retainTerminal)
                mutations.Add(
                    new ZLinkStoreMutation.Put(
                        terminalKey,
                        publication.TerminalEnvelope.ToArray(),
                        publication.ExpiresAt - current.Snapshot.StoreNow
                    )
                );
            AddCapacityMutations(
                mutations,
                current.Snapshot.Allocation,
                pending: -1,
                active: completion is ZLinkObjectCreationCompletion.Created ? 1 : 0
            );
            AuthorityMeta? readyMeta = null;
            if (completion is ZLinkObjectCreationCompletion.Created created)
            {
                if (
                    (
                        await AddMembershipCommitConditionsAsync(
                                created.ReadyPayload,
                                current.Snapshot,
                                conditions,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                    is not null
                )
                    return new ZLinkObjectCreationCompleteResult.Stale();
                readyMeta = current.Meta with
                {
                    Payload = created.ReadyPayload.ToArray(),
                    Allocation = current.Snapshot.Allocation with
                    {
                        State = ZLinkPlacementAllocationState.Active,
                    },
                    ReservedCreation = null,
                };
                mutations.Add(
                    new ZLinkStoreMutation.Put(
                        AuthorityMetaKey(reservation.Key),
                        Encode(readyMeta),
                        null
                    )
                );
            }
            else
            {
                mutations.Add(new ZLinkStoreMutation.Delete(AuthorityMetaKey(reservation.Key)));
            }
            var result = await _provider
                .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), cancellationToken)
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Conflict)
                continue;
            var applied = (ZLinkStoreWriteResult.Applied)result;
            terminal = terminal with { StoreNow = applied.StoreNow };
            return completion switch
            {
                ZLinkObjectCreationCompletion.Created =>
                    new ZLinkObjectCreationCompleteResult.Created(
                        Snapshot(
                            readyMeta!,
                            applied.PutVersions[AuthorityMetaKey(reservation.Key)],
                            applied.StoreNow,
                            ((ZLinkObjectCreationCompletion.Created)completion).ReadyPayload
                        ),
                        terminal
                    ),
                ZLinkObjectCreationCompletion.Rejected =>
                    new ZLinkObjectCreationCompleteResult.Rejected(terminal),
                _ => new ZLinkObjectCreationCompleteResult.Failed(terminal),
            };
        }
    }

    public async ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
        ZLinkCreationOperationId operation,
        CancellationToken cancellationToken = default
    )
    {
        ValidateCreationOperation(operation);
        var terminal = await ReadTerminalAsync(operation, cancellationToken).ConfigureAwait(false);
        return terminal is null
            ? new ZLinkCreationTerminalReadResult.Missing(
                await ReadStoreNowAsync(cancellationToken).ConfigureAwait(false)
            )
            : new ZLinkCreationTerminalReadResult.Found(terminal.Record);
    }

    public async ValueTask<ZLinkObjectAbortResult> AbortAsync(
        ZLinkObjectReservation reservation,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(reservation);
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = await ReadAuthorityRecordAsync(reservation.Key, cancellationToken)
                .ConfigureAwait(false);
            if (!MatchesReservation(current, reservation))
                return new ZLinkObjectAbortResult.Stale();
            var target = await ReadEligibleTargetAsync(
                    reservation.TargetDescriptor,
                    reservation.TargetNodeLifecycleGeneration,
                    reservation.TargetOwner,
                    current!.Snapshot.Allocation.ObjectKind,
                    current.Snapshot.Allocation.StableType,
                    cancellationToken,
                    requireNewPlacementEligibility: false
                )
                .ConfigureAwait(false);
            if (target is null)
                return new ZLinkObjectAbortResult.Stale();
            await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
            var mutations = new List<ZLinkStoreMutation>
            {
                new ZLinkStoreMutation.Delete(AuthorityMetaKey(reservation.Key)),
            };
            AddCapacityMutations(mutations, current.Snapshot.Allocation, pending: -1);
            var result = await _provider
                .WriteAsync(
                    new ZLinkStoreWriteRequest(
                        [
                            new ZLinkStoreCondition.Version(
                                AuthorityMetaKey(reservation.Key),
                                current.Version
                            ),
                            target.DescriptorCondition,
                            target.OwnerCondition,
                        ],
                        mutations
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Conflict)
                continue;
            return new ZLinkObjectAbortResult.Aborted();
        }
    }

    public ValueTask<string> SealAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        CancellationToken cancellationToken
    ) =>
        ZLinkAggregateInventory.SealAsync(
            _provider,
            Prefix,
            fence,
            WriterLeaseCondition(),
            participants,
            cancellationToken
        );

    public ValueTask<
        IReadOnlyList<ZLinkAggregateInventory.Participant>
    > ReadAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        string digest,
        CancellationToken cancellationToken
    ) => ZLinkAggregateInventory.ReadAsync(_provider, Prefix, fence, digest, cancellationToken);

    public async ValueTask DiscardUnclaimedAggregateInventoryAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    )
    {
        var key = AggregateKey(Prefix, fence);
        if (
            await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false)
            is ZLinkStoreReadResult.Found
        )
            return;
        var verifiedRecords = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
        if (
            await ReadInventoryForCleanupAsync(fence, null, cancellationToken, verifiedRecords)
                .ConfigureAwait(false)
            is null
        )
            return;
        await CleanupAggregateChildrenAsync(
                fence,
                new ZLinkStoreCondition.Missing(key),
                cancellationToken,
                verifiedRecords,
                aggregate: null,
                markerCandidates: null
            )
            .ConfigureAwait(false);
    }

    public async ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
        ZLinkAggregatePrepareRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ValidateAggregate(request);
        await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
        var retryDeadline = Stopwatch.GetElapsedTime(0) + WriteConflictRetryWindow;
        var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
        var key = AggregateKey(Prefix, fence);
        var participants = ZLinkAggregateInventory.PreparePublication(request.Participants);
        request = request with { Participants = participants.Select(ToParticipant).ToArray() };
        var inventory = ZLinkAggregateInventory.PlanPrepared(participants);
        var expected = ZLinkAggregateInventory.Describe(request, inventory.Digest);
        var existing = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
        if (existing is not null)
        {
            if (!SameAggregateRequest(existing.Record, expected))
                return new ZLinkAggregatePrepareResult.Conflict();
            if (existing.Record.State != "preparing")
                return await ReconcileExistingAggregateAsync(
                        fence,
                        existing,
                        request,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
        }
        if (
            request.Relocation is not null && request.Participants.Count == 0
            || !ZLinkAuthorityRelocation.IsInitialAggregateAttempt(request.Relocation)
        )
            return new ZLinkAggregatePrepareResult.Conflict();
        await EnsureAggregateStagingRecoveryAsync(cancellationToken).ConfigureAwait(false);
        var staging = existing;

        var requiresPlacement = request.Participants.Any(static participant =>
            participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
        );
        ValueTask<StoredTarget?> ReadTargetAsync() =>
            ReadEligibleTargetAsync(
                request.TargetDescriptor,
                request.TargetDescriptorLifecycleGeneration,
                request.TargetOwner,
                null,
                null,
                cancellationToken,
                requireNewPlacementEligibility: requiresPlacement,
                allowPreparingTarget: request.AllowPreparingTarget
            );

        var target = await ReadTargetAsync().ConfigureAwait(false);
        if (target is null)
            return new ZLinkAggregatePrepareResult.Conflict();
        var authorities = new StoredAuthority?[request.Participants.Count];
        var ownerCounters = new GenerationCounter?[request.Participants.Count];
        await Parallel
            .ForEachAsync(
                Enumerable.Range(0, request.Participants.Count),
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = MaximumStoreConcurrency,
                    CancellationToken = cancellationToken,
                },
                async (index, token) =>
                {
                    var participant = request.Participants[index];
                    var authority = await ReadAuthorityRecordAsync(participant.Key, token)
                        .ConfigureAwait(false);
                    authorities[index] = authority;
                    if (
                        authority is not null
                        && authority.Meta.AggregateFence is null
                        && participant.OwnerTransition
                            == ZLinkAuthorityGenerationTransition.NewOwner
                    )
                        ownerCounters[index] = await ReadGenerationCounterAsync(
                                AuthorityOwnerGenerationCounterKey(participant.Key),
                                token
                            )
                            .ConfigureAwait(false);
                }
            )
            .ConfigureAwait(false);
        for (var index = 0; index < request.Participants.Count; index++)
        {
            var participant = request.Participants[index];
            var authority = authorities[index];
            var ownsExistingFence = MarkerMatches(
                authority?.Meta.Participant,
                fence,
                participants[index].Entry
            );
            if (
                authority is null
                || !ownsExistingFence
                    && !CanInstallAggregateParticipantFence(
                        authority,
                        participant,
                        request.Relocation
                    )
                || participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                    && !IsEligible(target.Descriptor, authority.Snapshot.Allocation)
            )
                return new ZLinkAggregatePrepareResult.Conflict();
        }
        if (ownerCounters.Any(static counter => counter?.Value == MaximumGeneration))
            return new ZLinkAggregatePrepareResult.GenerationExhausted();
        var capacityConditions = CapacityReservationConditions(target.Descriptor, request.Capacity);
        if (capacityConditions is null)
            return new ZLinkAggregatePrepareResult.Conflict();
        using var reconciliationDeadline = new AmbiguousStoreDeadline(_time);
        try
        {
            staging ??= await ClaimAggregateStagingAsync(
                    fence,
                    expected,
                    inventory,
                    request.Participants.Select(static participant => participant.Key),
                    reconciliationDeadline,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (staging is null)
            {
                var raced = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
                if (raced is null)
                {
                    await RequireLiveWriterLeaseAsync(
                            _provider,
                            WriterLeaseCondition(),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    return new ZLinkAggregatePrepareResult.Conflict();
                }
                if (!SameAggregateRequest(raced.Record, expected))
                    return new ZLinkAggregatePrepareResult.Conflict();
                if (raced.Record.State != "preparing")
                    return await ReconcileExistingAggregateAsync(
                            fence,
                            raced,
                            request,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                staging = raced;
            }
            var generations = await InstallAggregateParticipantFencesAsync(
                    fence,
                    request,
                    authorities,
                    ownerCounters,
                    participants,
                    staging.Version,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (generations.Contains(0UL))
            {
                await AbortAggregateStagingAsync(fence, staging, cancellationToken)
                    .ConfigureAwait(false);
                return new ZLinkAggregatePrepareResult.Conflict();
            }
            var mutations = new List<ZLinkStoreMutation>
            {
                new ZLinkStoreMutation.Put(
                    key,
                    ZLinkAggregateInventory.Encode(staging.Record with { State = "prepared" }),
                    null
                ),
            };
            AddCapacityMutations(mutations, request.TargetDescriptor, request.Capacity, pending: 1);
            ZLinkStoreWriteResult result;
            for (var retry = 0; ; retry++)
            {
                var conditions = new List<ZLinkStoreCondition>
                {
                    new ZLinkStoreCondition.Version(key, staging.Version),
                    await AggregateIsolationConditionAsync(
                            request.Participants.Select(static participant => participant.Key),
                            cancellationToken
                        )
                        .ConfigureAwait(false),
                    target.DescriptorCondition,
                    target.OwnerCondition,
                };
                conditions.AddRange(capacityConditions);
                result = await _provider
                    .WriteAsync(
                        new ZLinkStoreWriteRequest(conditions, mutations),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (
                    result is not ZLinkStoreWriteResult.Conflict
                    || retry >= WriteConflictRetryLimit
                    || Stopwatch.GetElapsedTime(0) >= retryDeadline
                )
                    break;

                var sameAuthority = await ReservationAuthorityMatchesAsync(
                        new ZLinkStoreCondition.Version(key, staging.Version),
                        target,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (sameAuthority)
                {
                    if (
                        capacityConditions.Count == 0
                        || await IsReservationCapacityExceededAsync(
                                target.Descriptor,
                                capacityConditions,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                        break;
                }
                else
                {
                    // A renewed descriptor can still admit the staged aggregate.
                    var refreshed = await ReadTargetAsync().ConfigureAwait(false);
                    if (
                        refreshed is null
                        || refreshed.DescriptorCondition == target.DescriptorCondition
                    )
                        break;
                    var refreshedCapacity = CapacityReservationConditions(
                        refreshed.Descriptor,
                        request.Capacity
                    );
                    if (refreshedCapacity is null)
                        break;
                    target = refreshed;
                    capacityConditions = refreshedCapacity;
                }
                await DelayWriteConflictRetryAsync(retry, retryDeadline, cancellationToken)
                    .ConfigureAwait(false);
            }
            if (result is ZLinkStoreWriteResult.Applied)
                return new ZLinkAggregatePrepareResult.Prepared(fence)
                {
                    TargetAuthorityOwnerGenerations = request
                        .Participants.Select(
                            (participant, index) =>
                                (participant.Key, Generation: generations[index])
                        )
                        .ToDictionary(static entry => entry.Key, static entry => entry.Generation),
                };
            var reconciliation = await ReconcileAggregatePrepareAsync(
                    key,
                    fence,
                    request,
                    expected,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (reconciliation is ZLinkAggregatePrepareResult.Conflict)
            {
                var stillStaging = await ReadAggregateAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (
                    stillStaging?.Record.State == "preparing"
                    && SameAggregateRequest(stillStaging.Record, expected)
                )
                    await AbortAggregateStagingAsync(fence, stillStaging, cancellationToken)
                        .ConfigureAwait(false);
            }
            return reconciliation;
        }
        catch when (!reconciliationDeadline.IsExpired)
        {
            var recovered = await reconciliationDeadline
                .RunAsync(
                    token =>
                        ReconcileOrAbortClaimedAggregatePrepareAsync(
                            fence,
                            expected,
                            request,
                            token
                        ),
                    $"Reconciliation of aggregate prepare '{fence.AggregateId:N}' exceeded its internal deadline."
                )
                .ConfigureAwait(false);
            if (recovered is not null)
                return recovered;
            throw;
        }
    }

    public async ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    )
    {
        return await CommitAggregateCoreAsync(fence, [], cancellationToken).ConfigureAwait(false);
    }

    public ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkRelocationCompletionEntry> acceptedReplies,
        CancellationToken cancellationToken,
        ZLinkAggregateCommitAttempt? attempt = null
    ) => CommitAggregateCoreAsync(fence, acceptedReplies, cancellationToken, attempt);

    private async ValueTask<ZLinkAggregateCommitResult> CommitAggregateCoreAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkRelocationCompletionEntry> acceptedReplies,
        CancellationToken cancellationToken,
        ZLinkAggregateCommitAttempt? attempt = null
    )
    {
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            var key = AggregateKey(Prefix, fence);
            var aggregate = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
            if (aggregate is null || aggregate.Record.State == "aborted")
                return ZLinkAggregateCommitResult.Stale;
            if (aggregate.Record.State == "preparing")
            {
                try
                {
                    await ReadInventoryEntriesAsync(fence, aggregate.Record, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch (ZLinkRelocationDataLostException)
                {
                    var latest = await ReadAggregateAsync(key, cancellationToken)
                        .ConfigureAwait(false);
                    if (
                        latest is not null
                        && latest.Version == aggregate.Version
                        && latest.Record.State == aggregate.Record.State
                    )
                        throw;
                }
                return ZLinkAggregateCommitResult.Stale;
            }
            if (aggregate.Record.State == "committed")
            {
                return await ConfirmCommittedAggregateAsync(
                        fence,
                        aggregate.Record,
                        attempt,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            IReadOnlyList<AggregateParticipant> participants;
            try
            {
                participants = await ReadAggregateParticipantsAsync(
                        fence,
                        aggregate.Record,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (ZLinkRelocationDataLostException)
            {
                var latest = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
                if (
                    latest is null
                    || latest.Version != aggregate.Version
                    || latest.Record.State != aggregate.Record.State
                )
                    return ZLinkAggregateCommitResult.Stale;
                throw;
            }
            var request = ZLinkAggregateInventory.ToRequest(
                aggregate.Record,
                participants.Select(ToParticipant).ToArray()
            );
            var targetOwner = await ReadLiveOwnerAsync(request.TargetOwner, cancellationToken)
                .ConfigureAwait(false);
            if (targetOwner is null)
                return ZLinkAggregateCommitResult.Stale;
            var authorities = new StoredAuthority?[request.Participants.Count];
            await Parallel
                .ForEachAsync(
                    Enumerable.Range(0, request.Participants.Count),
                    new ParallelOptions
                    {
                        MaxDegreeOfParallelism = MaximumStoreConcurrency,
                        CancellationToken = cancellationToken,
                    },
                    async (index, token) =>
                    {
                        authorities[index] = await ReadAuthorityRecordAsync(
                                request.Participants[index].Key,
                                knownMeta: null,
                                projectCommittedAggregate: false,
                                token
                            )
                            .ConfigureAwait(false);
                    }
                )
                .ConfigureAwait(false);
            if (
                authorities.Any(authority =>
                    authority is null || authority.Meta.AggregateFence != fence
                )
            )
                return ZLinkAggregateCommitResult.Stale;
            await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
            var deltas = new Dictionary<ZLinkStoreKey, long>();
            AccumulateCapacity(deltas, request.TargetDescriptor, request.Capacity, pending: -1);

            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Version(key, aggregate.Version),
                await AggregateIsolationConditionAsync(
                        request.Participants.Select(static participant => participant.Key),
                        cancellationToken
                    )
                    .ConfigureAwait(false),
                new ZLinkStoreCondition.Value(
                    OwnerKey(request.TargetOwner.OwnerId),
                    targetOwner.Value
                ),
            };
            if (request.Participants.Count == 0)
            {
                if (attempt.HasValue)
                    return ZLinkAggregateCommitResult.Stale;
            }
            else
            {
                var representativeIndex = ZLinkAuthorityKeyCodec.RelocationRepresentativeIndex(
                    request.Participants,
                    static participant => participant.Key
                );
                var representativeKey = request.Participants[representativeIndex].Key;
                var representative = authorities[representativeIndex]!;
                if (
                    attempt.HasValue && attempt.Value.RepresentativeKey != representativeKey
                    || !ZLinkAuthorityRelocation.MatchesAggregateCommitAttempt(
                        representative.Snapshot.Relocation,
                        fence.AggregateId,
                        attempt?.Generation,
                        committed: false
                    )
                )
                    return ZLinkAggregateCommitResult.Stale;
                if (attempt.HasValue)
                    conditions.Add(
                        new ZLinkStoreCondition.Version(
                            AuthorityMetaKey(representativeKey),
                            representative.Version
                        )
                    );
            }
            for (var index = 0; index < request.Participants.Count; index++)
            {
                var participant = request.Participants[index];
                var authority = authorities[index]!.Snapshot;
                var payload = ZLinkAggregateParticipantPayload.Commit(
                    authority.Allocation.ObjectKind,
                    participant.OwnerTransition,
                    participant.AuthorityPayload.Span,
                    request.TargetOwner,
                    request.TargetDescriptor,
                    request.TargetDescriptorLifecycleGeneration
                );
                if (
                    await AddMembershipCommitConditionsAsync(
                            payload,
                            authority,
                            conditions,
                            cancellationToken,
                            request
                        )
                        .ConfigureAwait(false)
                    is not null
                )
                    return ZLinkAggregateCommitResult.Stale;
            }
            var mutations = new List<ZLinkStoreMutation>();
            // authorities[index].Meta already carries both generation values
            // for this exact read (checklist C-2b: no separate GenerationKey
            // to reconcile), so the per-participant next-generation check below
            // compares directly against it.
            for (var index = 0; index < request.Participants.Count; index++)
            {
                var participant = request.Participants[index];
                var authority = authorities[index]!;
                var authorityMarker = authority.Meta.Participant;
                if (!MarkerMatches(authorityMarker, fence, participants[index].Entry))
                    return ZLinkAggregateCommitResult.Stale;
                var changesOwner =
                    participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner;
                if (changesOwner)
                {
                    ulong nextAuthorityOwnerGeneration =
                        authorityMarker!.TargetAuthorityOwnerGeneration;
                    if (
                        nextAuthorityOwnerGeneration == 0
                        || nextAuthorityOwnerGeneration <= authority.Meta.AuthorityOwnerGeneration
                        || nextAuthorityOwnerGeneration > long.MaxValue
                    )
                        return ZLinkAggregateCommitResult.Stale;
                    var source = authority.Snapshot.Allocation;
                    AccumulateCapacity(deltas, source.Descriptor, source.Capacity, active: -1);
                    AccumulateCapacity(
                        deltas,
                        request.TargetDescriptor,
                        source.Capacity,
                        active: 1
                    );
                }
            }
            AppendCapacityMutations(mutations, deltas);
            mutations.Add(
                new ZLinkStoreMutation.Put(
                    key,
                    ZLinkAggregateInventory.Encode(aggregate.Record with { State = "committed" }),
                    null
                )
            );
            AddAcceptedReplyRows(
                fence.AggregateId,
                request.TargetOwner,
                acceptedReplies,
                conditions,
                mutations
            );
            ZLinkStoreWriteResult result;
            try
            {
                result = await WriteRelocationCommitAsync(
                        conditions,
                        mutations,
                        acceptedReplies.Count != 0,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch
            {
                StoredRecord<Aggregate>? reconciled;
                using (var confirmation = new AmbiguousStoreDeadline(_time))
                    reconciled = await confirmation
                        .RunAsync(
                            token => ReadAggregateAsync(key, token),
                            $"Confirmation of aggregate commit '{fence.AggregateId:N}' exceeded its internal deadline."
                        )
                        .ConfigureAwait(false);
                if (reconciled?.Record.State != "committed")
                    throw;
                using var normalization = new AmbiguousStoreDeadline(_time);
                return await normalization
                    .RunAsync(
                        token =>
                            ConfirmCommittedAggregateAsync(
                                fence,
                                reconciled.Record,
                                attempt,
                                token
                            ),
                        $"Normalization of committed aggregate '{fence.AggregateId:N}' exceeded its internal deadline."
                    )
                    .ConfigureAwait(false);
            }
            if (result is not ZLinkStoreWriteResult.Applied)
            {
                var reconciled = await ReadAggregateAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (reconciled?.Record.State == "committed")
                {
                    return await ConfirmCommittedAggregateAsync(
                            fence,
                            reconciled.Record,
                            attempt,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }
                if (reconciled?.Record.State == "prepared")
                {
                    continue;
                }
                return ZLinkAggregateCommitResult.Stale;
            }
            // The target owns participant cleanup after a fenced host commit.
            if (attempt.HasValue)
                return ZLinkAggregateCommitResult.Committed;
            await NormalizeCommittedAggregateAsync(
                    fence,
                    aggregate.Record with
                    {
                        State = "committed",
                    },
                    cancellationToken
                )
                .ConfigureAwait(false);
            return ZLinkAggregateCommitResult.Committed;
        }
    }

    private async ValueTask<ZLinkAggregateCommitResult> ConfirmCommittedAggregateAsync(
        ZLinkAggregateFence fence,
        Aggregate aggregate,
        ZLinkAggregateCommitAttempt? attempt,
        CancellationToken cancellationToken
    )
    {
        if (attempt is { } expected)
        {
            var row = await ReadAuthorityRecordAsync(
                    expected.RepresentativeKey,
                    null,
                    false,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                !ZLinkAuthorityRelocation.MatchesAggregateCommitAttempt(
                    row?.Snapshot.Relocation,
                    fence.AggregateId,
                    expected.Generation,
                    committed: true
                )
            )
                return ZLinkAggregateCommitResult.Stale;
            return ZLinkAggregateCommitResult.AlreadyCommitted;
        }
        await NormalizeCommittedAggregateAsync(fence, aggregate, cancellationToken)
            .ConfigureAwait(false);
        return ZLinkAggregateCommitResult.AlreadyCommitted;
    }

    public async ValueTask<(bool Ready, ZLinkAuthoritySnapshot? Row)> NormalizeParticipantAsync(
        ZLinkAuthorityKey key,
        ZLinkAggregateFence fence,
        ZLinkAuthoritySnapshot published,
        Func<bool> active,
        CancellationToken cancellationToken,
        bool markersOnly = false
    )
    {
        if (!active())
            return (false, null);
        var current = await ReadAuthorityRecordAsync(key, null, true, cancellationToken)
            .ConfigureAwait(false);
        if (current is null || current.Meta.Participant is null)
            return (true, current?.Snapshot);
        if (!MatchesMarker(current))
            return (true, null);

        if (!active())
            return (false, null);
        var applied = await RemoveParticipantFenceAsync(
                key,
                current,
                current.Meta,
                cancellationToken
            )
            .ConfigureAwait(false);
        if (applied is not null)
        {
            var version = applied.PutVersions[AuthorityMetaKey(key)];
            return (true, current.Snapshot with { StoreVersion = version.Value });
        }
        if (!active())
            return (false, null);
        // A version conflict carries no row. Resolve it once and reuse the visible
        // version for progress removal, including when another writer unfenced it.
        current = await ReadAuthorityRecordAsync(key, null, true, cancellationToken)
            .ConfigureAwait(false);
        if (current is null || current.Meta.Participant is null)
            return (true, current?.Snapshot);
        return (!MatchesMarker(current), null);

        bool MatchesMarker(StoredAuthority row) =>
            row.Meta.Participant is { } marker
            && marker.Fence == fence
            && (
                row.Snapshot.Relocation is not { } progress
                || progress.RelocationId == fence.AggregateId
            )
            && marker.TargetAuthorityOwnerGeneration == published.AuthorityOwnerGeneration
            && published.HasSameOwnership(row.Snapshot)
            && published.OwnerLeaseGeneration == row.Snapshot.OwnerLeaseGeneration;
    }

    private async ValueTask<ZLinkStoreWriteResult.Applied?> RemoveParticipantFenceAsync(
        ZLinkAuthorityKey key,
        StoredAuthority current,
        AuthorityMeta projected,
        CancellationToken cancellationToken
    )
    {
        var metaKey = AuthorityMetaKey(key);
        var write = await _provider
            .WriteAsync(
                new(
                    [new ZLinkStoreCondition.Version(metaKey, current.Version)],
                    [
                        new ZLinkStoreMutation.Put(
                            metaKey,
                            Encode(projected.WithoutParticipantFence()),
                            null
                        ),
                    ]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        return write as ZLinkStoreWriteResult.Applied;
    }

    public async ValueTask CleanupCommittedInventoryAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken
    )
    {
        var row = await ReadAggregateAsync(AggregateKey(Prefix, fence), cancellationToken)
            .ConfigureAwait(false);
        if (row?.Record.State != "committed")
            return;
        var verifiedRecords = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
        if (
            await ReadInventoryForCleanupAsync(
                    fence,
                    row.Record,
                    cancellationToken,
                    verifiedRecords
                )
                .ConfigureAwait(false)
            is not null
        )
            await CleanupAggregateChildrenAsync(
                    fence,
                    cancellationToken,
                    verifiedRecords,
                    row.Record
                )
                .ConfigureAwait(false);

        var key = AggregateKey(Prefix, fence);
        var root = ZLinkAggregateInventory.RootKey(Prefix, fence);
        await _provider
            .WriteAsync(
                new(
                    [
                        new ZLinkStoreCondition.Version(key, row.Version),
                        new ZLinkStoreCondition.Missing(root),
                    ],
                    [new ZLinkStoreMutation.Delete(key)]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    private async ValueTask NormalizeCommittedAggregateAsync(
        ZLinkAggregateFence fence,
        Aggregate aggregate,
        CancellationToken cancellationToken,
        AggregateMarkerCandidates? markerCandidates = null
    )
    {
        var verifiedRecords = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
        if (
            await ReadInventoryForCleanupAsync(
                    fence,
                    aggregate,
                    cancellationToken,
                    verifiedRecords,
                    markerCandidates,
                    retainPayloads: true
                )
                .ConfigureAwait(false)
            is not { } inventory
        )
            return;
        var (entries, payloads) = inventory;
        var target = ZLinkAggregateInventory.ToRequest(aggregate, []);
        await Parallel
            .ForEachAsync(
                entries,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = MaximumStoreConcurrency,
                    CancellationToken = cancellationToken,
                },
                async (entry, token) =>
                {
                    var key = new ZLinkAuthorityKey(entry.AuthorityKey);
                    for (var attempt = 0; attempt < 8; attempt++)
                    {
                        var authority = await ReadAuthorityRecordAsync(key, null, false, token)
                            .ConfigureAwait(false);
                        if (authority is null)
                            throw new ZLinkRelocationDataLostException(
                                $"Committed aggregate authority '{key.Value}' is missing during normalization."
                            );
                        if (authority.Meta.Participant is not { } marker || marker.Fence != fence)
                            return;
                        if (!MarkerMatches(marker, fence, entry))
                            throw new ZLinkRelocationDataLostException(
                                $"Committed aggregate participant '{key.Value}' has an invalid marker."
                            );
                        if (payloads[entry.Index] is not { } payload)
                        {
                            var current = await _provider
                                .ReadAsync(AuthorityMetaKey(key), token)
                                .ConfigureAwait(false);
                            if (
                                current is not ZLinkStoreReadResult.Found row
                                || row.Value.Version != authority.Version
                            )
                                continue;
                            throw ZLinkAggregateInventory.MissingRecord(
                                ZLinkAggregateInventory.ParticipantKey(
                                    Prefix,
                                    fence,
                                    entry.Index,
                                    membership: false
                                )
                            );
                        }
                        var projected = ProjectCommittedParticipant(
                            authority.Meta,
                            marker,
                            payload,
                            target
                        );
                        var applied = await RemoveParticipantFenceAsync(
                                key,
                                authority,
                                projected,
                                token
                            )
                            .ConfigureAwait(false);
                        if (applied is not null)
                            return;
                    }
                    throw new IOException(
                        $"Committed aggregate authority '{key.Value}' could not be normalized."
                    );
                }
            )
            .ConfigureAwait(false);
        await CleanupAggregateChildrenAsync(
                fence,
                cancellationToken,
                verifiedRecords,
                aggregate,
                markerCandidates
            )
            .ConfigureAwait(false);
    }

    private static AuthorityMeta ProjectCommittedParticipant(
        AuthorityMeta meta,
        ParticipantMarker marker,
        ReadOnlyMemory<byte> payload,
        ZLinkAggregatePrepareRequest target
    )
    {
        var relocation = meta.Aggregate is { } aggregate
            ? ZLinkAuthorityAggregateCodec.Read(aggregate)
            : null;
        var committedRelocation = relocation?.ProjectCommitted();
        return ApplyCommittedParticipant(
            meta,
            marker.OwnerTransition,
            ZLinkAggregateParticipantPayload.Commit(
                meta.Allocation.ObjectKind,
                marker.OwnerTransition,
                payload.Span,
                target.TargetOwner,
                target.TargetDescriptor,
                target.TargetDescriptorLifecycleGeneration
            ),
            marker.TargetAuthorityOwnerGeneration,
            target.TargetOwner,
            target.TargetDescriptor,
            target.TargetDescriptorLifecycleGeneration
        ) with
        {
            Aggregate =
                committedRelocation is not null && !ReferenceEquals(committedRelocation, relocation)
                    ? ZLinkAuthorityAggregateCodec.Replace(meta.Aggregate, committedRelocation)
                    : meta.Aggregate,
        };
    }

    private static AuthorityMeta ApplyCommittedParticipant(
        AuthorityMeta meta,
        ZLinkAuthorityGenerationTransition transition,
        byte[] committedPayload,
        ulong targetGeneration,
        ZLinkLocationOwnerToken targetOwner,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        ulong targetDescriptorLifecycleGeneration
    )
    {
        if (transition == ZLinkAuthorityGenerationTransition.Preserve)
            return meta with { Payload = committedPayload };
        if (targetGeneration <= meta.AuthorityOwnerGeneration)
            throw new ZLinkRelocationDataLostException(
                "Committed aggregate owner generation is invalid."
            );

        return meta with
        {
            Payload = committedPayload,
            AuthorityOwnerGeneration = targetGeneration,
            OwnerId = targetOwner.OwnerId,
            OwnerLeaseGeneration = targetOwner.LeaseGeneration,
            Allocation = meta.Allocation with
            {
                Descriptor = targetDescriptor,
                DescriptorLifecycleGeneration = targetDescriptorLifecycleGeneration,
            },
        };
    }

    private static bool MarkerMatches(
        ParticipantMarker? marker,
        ZLinkAggregateFence fence,
        ZLinkAggregateInventory.Entry entry
    ) =>
        marker is not null
        && marker.Fence == fence
        && marker.Index == entry.Index
        && marker.ExpectedStoreVersion == entry.ExpectedStoreVersion
        && marker.OwnerTransition == entry.Transition
        && marker.AuthorityPayloadSha256 == entry.AuthorityPayloadSha256
        && marker.MembershipMutationSha256 == entry.MembershipMutationSha256;

    private delegate IAsyncEnumerable<(
        ZLinkStoreKey Key,
        ZLinkAggregateFence Fence
    )> AggregateMarkerCandidates(ZLinkAggregateFence fence, CancellationToken cancellationToken);

    private async ValueTask<(
        IReadOnlyList<ZLinkAggregateInventory.Entry> Entries,
        ReadOnlyMemory<byte>?[] Payloads
    )?> ReadInventoryForCleanupAsync(
        ZLinkAggregateFence fence,
        Aggregate? aggregate,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion> verifiedRecords,
        AggregateMarkerCandidates? markerCandidates = null,
        bool retainPayloads = false
    )
    {
        try
        {
            var entries = await ReadInventoryEntriesAsync(
                    fence,
                    aggregate,
                    cancellationToken,
                    verifiedRecords
                )
                .ConfigureAwait(false);
            var payloads = await ZLinkAggregateInventory
                .VerifyParticipantRecordsAsync(
                    _provider,
                    Prefix,
                    fence,
                    entries,
                    MaximumStoreConcurrency,
                    cancellationToken,
                    verifiedRecords,
                    retainPayloads
                )
                .ConfigureAwait(false);
            return (entries, payloads);
        }
        catch (ZLinkRelocationDataLostException error) when (error.IsMissingInventoryRecord)
        {
            // A lone, verified root can remain after all children were deleted.
            var root = ZLinkAggregateInventory.RootKey(Prefix, fence);
            var prefix = ZLinkAggregateInventory.KeyPrefix(Prefix, fence);
            var scan = await _provider
                .ScanAsync(new(prefix, null, 2), cancellationToken)
                .ConfigureAwait(false);
            if (
                scan is not ZLinkStoreScanResult.Page { Value.NextCursor: null } page
                || page.Value.Items.Any(item => item.Key != root)
                || (
                    aggregate is not null
                    && await HasAggregateMarkersAsync(fence, cancellationToken, markerCandidates)
                        .ConfigureAwait(false)
                )
            )
                throw;

            if (page.Value.Items.Count == 0)
                return null;

            var key = AggregateKey(Prefix, fence);
            ZLinkStoreCondition condition = new ZLinkStoreCondition.Missing(key);
            if (aggregate is not null)
            {
                var terminal = await ReadAggregateAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (terminal?.Record.State is not ("aborted" or "committed"))
                    return null;
                condition = new ZLinkStoreCondition.Version(key, terminal.Version);
            }
            await DeleteInventoryRowsAsync(
                    page.Value.Items,
                    condition,
                    verifiedRecords,
                    cancellationToken
                )
                .ConfigureAwait(false);
            return null;
        }
    }

    private async ValueTask<bool> HasAggregateMarkersAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken,
        AggregateMarkerCandidates? markerCandidates
    )
    {
        var markers = markerCandidates is null
            ? ScanAggregateMarkersAsync(cancellationToken)
            : markerCandidates(fence, cancellationToken);
        await foreach (var marker in markers.ConfigureAwait(false))
            if (marker.Fence == fence)
                return true;
        return false;
    }

    private async IAsyncEnumerable<(
        ZLinkStoreKey Key,
        ZLinkAggregateFence Fence
    )> ScanAggregateMarkersAsync([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        ZLinkStoreScanCursor? cursor = null;
        for (var expired = 0; ; )
        {
            var scan = await _provider
                .ScanAsync(new(AuthorityCanonicalPreimagePrefix, cursor, 256), cancellationToken)
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                if (++expired > 8)
                    throw new IOException("Aggregate authority scan expired repeatedly.");
                cursor = null;
                continue;
            }
            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            foreach (var row in page.Items)
                if (
                    await ReadScannedAggregateMarkerAsync(row.Key, row.Value, cancellationToken)
                        .ConfigureAwait(false) is
                    { } fence
                )
                    yield return (row.Key, fence);
            cursor = page.NextCursor;
            if (cursor is null)
                yield break;
        }
    }

    private async ValueTask<ZLinkAggregateFence?> ReadScannedAggregateMarkerAsync(
        ZLinkStoreKey key,
        ZLinkStoreValue value,
        CancellationToken cancellationToken
    )
    {
        if (!TryDecodeScannedAuthorityKey(key, out _))
            return null;
        try
        {
            var meta = await ReadAuthorityMetaAsync(key, value, cancellationToken)
                .ConfigureAwait(false);
            return meta?.AggregateFence;
        }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
        {
            // ReadAuthorityMeta already observed the unreadable row.
            return null;
        }
    }

    private async ValueTask CleanupAggregateChildrenAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion> verifiedRecords,
        Aggregate aggregate,
        AggregateMarkerCandidates? markerCandidates = null
    )
    {
        var aggregateKey = AggregateKey(Prefix, fence);
        var terminal = await ReadAggregateAsync(aggregateKey, cancellationToken)
            .ConfigureAwait(false);
        if (terminal?.Record.State is not ("aborted" or "committed"))
            return;
        await CleanupAggregateChildrenAsync(
                fence,
                new ZLinkStoreCondition.Version(aggregateKey, terminal.Version),
                cancellationToken,
                verifiedRecords,
                aggregate,
                markerCandidates
            )
            .ConfigureAwait(false);
    }

    private async ValueTask CleanupAggregateChildrenAsync(
        ZLinkAggregateFence fence,
        ZLinkStoreCondition fenceCondition,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion> verifiedRecords,
        Aggregate? aggregate,
        AggregateMarkerCandidates? markerCandidates
    )
    {
        var prefix = ZLinkAggregateInventory.KeyPrefix(Prefix, fence);
        var root = ZLinkAggregateInventory.RootKey(Prefix, fence);
        ZLinkStoreScanCursor? cursor = null;
        var restart = 0;
        while (true)
        {
            var scan = await _provider
                .ScanAsync(new(prefix, cursor, InventoryScanPageItems), cancellationToken)
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Page result)
            {
                if (
                    await DeleteInventoryRowsAsync(
                            result.Value.Items,
                            fenceCondition,
                            verifiedRecords,
                            cancellationToken,
                            keep: root
                        )
                        .ConfigureAwait(false)
                )
                {
                    cursor = result.Value.NextCursor;
                    if (cursor is not null)
                        continue;
                    if (
                        await _provider.ReadAsync(root, cancellationToken).ConfigureAwait(false)
                        is not ZLinkStoreReadResult.Found rootRow
                    )
                        return;
                    if (
                        await DeleteInventoryRowsAsync(
                                [new(root, rootRow.Value)],
                                fenceCondition,
                                verifiedRecords,
                                cancellationToken
                            )
                            .ConfigureAwait(false)
                    )
                        return;
                    if (!await RestartAndRevalidateAsync().ConfigureAwait(false))
                        return;
                    continue;
                }
                else
                {
                    if (!await RestartAndRevalidateAsync().ConfigureAwait(false))
                        return;
                    continue;
                }
            }
            if (++restart > InventoryCleanupRestartLimit)
                throw new IOException(
                    "Aggregate inventory cleanup repeatedly expired or conflicted."
                );
            cursor = null;
        }

        async ValueTask<bool> RestartAndRevalidateAsync()
        {
            if (++restart > InventoryCleanupRestartLimit)
                throw new IOException(
                    "Aggregate inventory cleanup repeatedly expired or conflicted."
                );
            verifiedRecords.Clear();
            if (
                await ReadInventoryForCleanupAsync(
                        fence,
                        aggregate,
                        cancellationToken,
                        verifiedRecords,
                        markerCandidates
                    )
                    .ConfigureAwait(false)
                is null
            )
                return false;
            if (!await MatchesAsync(fenceCondition, cancellationToken).ConfigureAwait(false))
                return false;
            cursor = null;
            return true;
        }
    }

    private async ValueTask<bool> DeleteInventoryRowsAsync(
        IReadOnlyList<KeyValuePair<ZLinkStoreKey, ZLinkStoreValue>> rows,
        ZLinkStoreCondition fenceCondition,
        IReadOnlyDictionary<ZLinkStoreKey, ZLinkStoreVersion> verifiedRecords,
        CancellationToken cancellationToken,
        ZLinkStoreKey? keep = null
    )
    {
        if (rows.Count == 0)
            return true;
        var conditions = new List<ZLinkStoreCondition>(rows.Count + 1) { fenceCondition };
        var mutations = new List<ZLinkStoreMutation>(rows.Count);
        foreach (var row in rows)
        {
            if (
                !verifiedRecords.TryGetValue(row.Key, out var version)
                || version != row.Value.Version
            )
                return false;
            conditions.Add(new ZLinkStoreCondition.Version(row.Key, version));
            if (row.Key == keep)
                continue;
            mutations.Add(new ZLinkStoreMutation.Delete(row.Key));
        }
        return mutations.Count == 0
            || await _provider
                .WriteAsync(new(conditions, mutations), cancellationToken)
                .ConfigureAwait(false) is ZLinkStoreWriteResult.Applied;
    }

    private async ValueTask<StoredRecord<Aggregate>?> ClaimAggregateStagingAsync(
        ZLinkAggregateFence fence,
        Aggregate expected,
        ZLinkAggregateInventory.PlanData inventory,
        IEnumerable<ZLinkAuthorityKey> participants,
        AmbiguousStoreDeadline reconciliationDeadline,
        CancellationToken cancellationToken
    )
    {
        var key = AggregateKey(Prefix, fence);
        var writerLease = WriterLeaseCondition();
        try
        {
            await inventory
                .SealAsync(_provider, Prefix, fence, writerLease, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ZLinkAggregateInventory.SealConflictException)
        {
            return null;
        }

        try
        {
            var claimed = await _provider
                .WriteAsync(
                    new(
                        [
                            new ZLinkStoreCondition.Missing(key),
                            writerLease,
                            await AggregateIsolationConditionAsync(participants, cancellationToken)
                                .ConfigureAwait(false),
                        ],
                        [
                            new ZLinkStoreMutation.Put(
                                key,
                                ZLinkAggregateInventory.Encode(expected),
                                null
                            ),
                        ]
                    ),
                    cancellationToken
                )
                .ConfigureAwait(false);
            return claimed is ZLinkStoreWriteResult.Applied applied
                ? new(expected, applied.PutVersions[key], applied.StoreNow)
                : null;
        }
        catch
        {
            var reconciled = await reconciliationDeadline
                .RunAsync(
                    token => ReadAggregateAsync(key, token),
                    $"Confirmation of aggregate prepare claim '{key.Value}' exceeded its internal deadline."
                )
                .ConfigureAwait(false);
            if (
                reconciled?.Record.State == "preparing"
                && SameAggregateRequest(reconciled.Record, expected)
            )
                return reconciled;
            throw;
        }
    }

    private async ValueTask<bool> AbortAggregateStagingAsync(
        ZLinkAggregateFence fence,
        StoredRecord<Aggregate> staging,
        CancellationToken cancellationToken
    )
    {
        if (staging.Record.State != "preparing")
            return false;
        var key = AggregateKey(Prefix, fence);
        var conditions = new List<ZLinkStoreCondition>();
        var mutations = new List<ZLinkStoreMutation>();
        await AppendAggregateAbortWriteAsync(
                fence,
                staging,
                conditions,
                mutations,
                cancellationToken
            )
            .ConfigureAwait(false);
        var result = await _provider
            .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), cancellationToken)
            .ConfigureAwait(false);
        var aborted =
            result is ZLinkStoreWriteResult.Applied
                ? staging.Record with
                {
                    State = "aborted",
                }
                : (await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false))?.Record;
        if (aborted?.State != "aborted")
            return false;
        await CleanupAbortedAggregateAsync(fence, aborted, cancellationToken).ConfigureAwait(false);
        return result is ZLinkStoreWriteResult.Applied;
    }

    private async ValueTask<ZLinkAggregatePrepareResult?> ReconcileOrAbortClaimedAggregatePrepareAsync(
        ZLinkAggregateFence fence,
        Aggregate expected,
        ZLinkAggregatePrepareRequest request,
        CancellationToken cancellationToken
    )
    {
        try
        {
            for (var attempt = 0; attempt < 8; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var aggregate = await ReadAggregateAsync(
                        AggregateKey(Prefix, fence),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                cancellationToken.ThrowIfCancellationRequested();
                if (aggregate is null)
                    return null;
                if (!SameAggregateRequest(aggregate.Record, expected))
                    return new ZLinkAggregatePrepareResult.Conflict();

                if (aggregate.Record.State is "prepared" or "committed")
                {
                    return await ReconcileExistingAggregateAsync(
                            fence,
                            aggregate,
                            request,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                }

                if (aggregate.Record.State == "aborted")
                {
                    await CleanupAbortedAggregateAsync(fence, aggregate.Record, cancellationToken)
                        .ConfigureAwait(false);
                    return new ZLinkAggregatePrepareResult.Conflict();
                }

                if (
                    await AbortAggregateStagingAsync(fence, aggregate, cancellationToken)
                        .ConfigureAwait(false)
                )
                    return new ZLinkAggregatePrepareResult.Conflict();
            }
        }
        catch (ZLinkFrameworkException error)
            when (error.Kind == ZLinkFrameworkErrorKind.Unavailable)
        {
            // A provider failure makes the durable result unknown. The
            // caller must preserve the immutable relocation root.
            return null;
        }
        return null;
    }

    private async ValueTask CleanupAbortedAggregateAsync(
        ZLinkAggregateFence fence,
        Aggregate aggregate,
        CancellationToken cancellationToken,
        AggregateMarkerCandidates? markerCandidates = null
    )
    {
        var verifiedRecords = new Dictionary<ZLinkStoreKey, ZLinkStoreVersion>();
        if (
            await ReadInventoryForCleanupAsync(
                    fence,
                    aggregate,
                    cancellationToken,
                    verifiedRecords,
                    markerCandidates
                )
                .ConfigureAwait(false)
            is not { } inventory
        )
            return;
        await Parallel
            .ForEachAsync(
                inventory.Entries,
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = MaximumStoreConcurrency,
                    CancellationToken = cancellationToken,
                },
                async (entry, token) =>
                {
                    var key = new ZLinkAuthorityKey(entry.AuthorityKey);
                    for (var attempt = 0; attempt < 8; attempt++)
                    {
                        var authority = await ReadAuthorityRecordAsync(
                                key,
                                knownMeta: null,
                                projectCommittedAggregate: false,
                                token
                            )
                            .ConfigureAwait(false);
                        if (authority?.Meta.Participant is not { } marker || marker.Fence != fence)
                            return;
                        if (!MarkerMatches(marker, fence, entry))
                            throw new ZLinkRelocationDataLostException(
                                $"Aggregate '{fence.AggregateId:N}' authority '{key.Value}' has a different fence."
                            );
                        var result = await _provider
                            .WriteAsync(
                                new ZLinkStoreWriteRequest(
                                    [
                                        new ZLinkStoreCondition.Version(
                                            AuthorityMetaKey(key),
                                            authority.Version
                                        ),
                                    ],
                                    [
                                        new ZLinkStoreMutation.Put(
                                            AuthorityMetaKey(key),
                                            Encode(
                                                authority.Meta.WithoutAbortedAggregate(
                                                    fence.AggregateId
                                                )
                                            ),
                                            null
                                        ),
                                    ]
                                ),
                                token
                            )
                            .ConfigureAwait(false);
                        if (result is ZLinkStoreWriteResult.Applied)
                            return;
                    }
                    throw new IOException(
                        $"Aggregate '{fence.AggregateId:N}' authority '{key.Value}' fence could not be released."
                    );
                }
            )
            .ConfigureAwait(false);
        await CleanupAggregateChildrenAsync(
                fence,
                cancellationToken,
                verifiedRecords,
                aggregate,
                markerCandidates
            )
            .ConfigureAwait(false);
    }

    private async ValueTask EnsureAggregateStagingRecoveryAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref aggregateStagingRecoveryCompleted) != 0)
            return;
        await aggregateRecoveryGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (aggregateStagingRecoveryCompleted != 0)
                return;
            await RecoverAggregatesAsync(cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref aggregateStagingRecoveryCompleted, 1);
        }
        finally
        {
            aggregateRecoveryGate.Release();
        }
    }

    private async ValueTask RecoverAggregatesAsync(CancellationToken cancellationToken)
    {
        var recovery = new List<(ZLinkStoreKey Key, StoredRecord<Aggregate> Stored)>();
        ZLinkStoreScanCursor? cursor = null;
        for (var expired = 0; ; )
        {
            var scan = await _provider
                .ScanAsync(
                    new(ZLinkAggregateInventory.AggregatePrefix(Prefix), cursor, 256),
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (scan is ZLinkStoreScanResult.Expired)
            {
                if (++expired > 8)
                    throw new IOException(
                        "The Location Store aggregate recovery scan expired repeatedly."
                    );
                recovery.Clear();
                cursor = null;
                continue;
            }
            var page = ((ZLinkStoreScanResult.Page)scan).Value;
            foreach (var row in page.Items)
            {
                Aggregate aggregate;
                try
                {
                    aggregate = ZLinkAggregateInventory.DecodeAggregate(
                        Prefix,
                        row.Key,
                        row.Value.Bytes
                    );
                }
                catch (ZLinkRelocationDataLostException error)
                {
                    ZLinkLocationStoreFailure.ObserveDataLost(row.Key.Value, error);
                    continue;
                }
                var terminal = aggregate.State is "committed" or "aborted";
                if (
                    !terminal
                    && await ReadLiveOwnerAsync(
                            ZLinkAggregateInventory.ToRequest(aggregate, []).TargetOwner,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                        is not null
                )
                    continue;
                recovery.Add((row.Key, new(aggregate, row.Value.Version, row.Value.StoreNow)));
            }
            cursor = page.NextCursor;
            if (cursor is null)
                break;
        }

        var markerKeys = new Dictionary<ZLinkAggregateFence, HashSet<ZLinkStoreKey>>();
        await using var markers = ScanAggregateMarkersAsync(cancellationToken).GetAsyncEnumerator();
        foreach (var (key, stored) in recovery)
        {
            try
            {
                var fence = ZLinkAggregateInventory.Fence(stored.Record);
                if (
                    await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false)
                    is ZLinkStoreReadResult.Missing
                )
                    continue;
                switch (stored.Record.State)
                {
                    case "preparing":
                        await AbortAggregateStagingAsync(fence, stored, cancellationToken)
                            .ConfigureAwait(false);
                        break;
                    case "prepared":
                    case "aborted":
                        await AbortAggregateAsync(
                                fence,
                                cancellationToken,
                                stored.Record.State == "aborted"
                                    ? ReadRecoveryMarkerCandidatesAsync
                                    : null
                            )
                            .ConfigureAwait(false);
                        break;
                    case "committed":
                        await NormalizeCommittedAggregateAsync(
                                fence,
                                stored.Record,
                                cancellationToken,
                                ReadRecoveryMarkerCandidatesAsync
                            )
                            .ConfigureAwait(false);
                        break;
                }
                if (stored.Record.State is "preparing" or "prepared")
                    continue;
                var settled = await ReadAggregateAsync(key, cancellationToken)
                    .ConfigureAwait(false);
                if (settled is null)
                    continue;
                if (
                    settled.Record.State is not ("committed" or "aborted")
                    || await _provider
                        .ReadAsync(
                            ZLinkAggregateInventory.RootKey(Prefix, fence),
                            cancellationToken
                        )
                        .ConfigureAwait(false) is ZLinkStoreReadResult.Found
                )
                    continue;
                await _provider
                    .WriteAsync(
                        new(
                            [new ZLinkStoreCondition.Version(key, settled.Version)],
                            [new ZLinkStoreMutation.Delete(key)]
                        ),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
                when (error
                        is ZLinkRelocationDataLostException
                            or ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.DataLost }
                )
            {
                ZLinkLocationStoreFailure.ObserveDataLost(key.Value, error);
            }
        }

        async IAsyncEnumerable<(
            ZLinkStoreKey Key,
            ZLinkAggregateFence Fence
        )> ReadRecoveryMarkerCandidatesAsync(
            ZLinkAggregateFence fence,
            [EnumeratorCancellation] CancellationToken token
        )
        {
            // Installing a marker requires the preparing version. An already
            // terminal aggregate can only lose markers observed by this scan.
            if (markerKeys.TryGetValue(fence, out var candidates))
                foreach (var key in candidates)
                    if (
                        await _provider.ReadAsync(key, token).ConfigureAwait(false)
                            is ZLinkStoreReadResult.Found found
                        && await ReadScannedAggregateMarkerAsync(key, found.Value, token)
                            .ConfigureAwait(false)
                            is { } currentFence
                    )
                        yield return (key, currentFence);

            while (await markers.MoveNextAsync().ConfigureAwait(false))
            {
                var marker = markers.Current;
                if (!markerKeys.TryGetValue(marker.Fence, out var keys))
                    markerKeys.Add(marker.Fence, keys = []);
                keys.Add(marker.Key);
                if (marker.Fence == fence)
                    yield return marker;
            }
        }
    }

    private async ValueTask<StoredRecord<Aggregate>?> ReadAggregateAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken
    )
    {
        var value = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        return value is ZLinkStoreReadResult.Found found
            ? new(
                ZLinkAggregateInventory.DecodeAggregate(Prefix, key, found.Value.Bytes),
                found.Value.Version,
                found.Value.StoreNow
            )
            : null;
    }

    private async ValueTask<IReadOnlyList<ZLinkAggregateInventory.Entry>> ReadInventoryEntriesAsync(
        ZLinkAggregateFence fence,
        Aggregate? aggregate,
        CancellationToken cancellationToken,
        Dictionary<ZLinkStoreKey, ZLinkStoreVersion>? verifiedRecords = null
    )
    {
        var entries = await ZLinkAggregateInventory
            .ReadEntriesAsync(
                _provider,
                Prefix,
                fence,
                aggregate?.InventoryDigestSha256,
                cancellationToken,
                verifiedRecords
            )
            .ConfigureAwait(false);
        if (aggregate is not null && entries.Count != aggregate.ParticipantCount)
            throw new ZLinkRelocationDataLostException(
                "Aggregate inventory participant count differs from the aggregate record."
            );
        return entries;
    }

    private async ValueTask<IReadOnlyList<AggregateParticipant>> ReadAggregateParticipantsAsync(
        ZLinkAggregateFence fence,
        Aggregate aggregate,
        CancellationToken cancellationToken
    )
    {
        var participants = await ZLinkAggregateInventory
            .ReadAsync(_provider, Prefix, fence, aggregate.InventoryDigestSha256, cancellationToken)
            .ConfigureAwait(false);
        if (participants.Count != aggregate.ParticipantCount)
            throw new ZLinkRelocationDataLostException(
                "Aggregate inventory participant count differs from the aggregate record."
            );
        return participants;
    }

    private static ZLinkAggregateParticipant ToParticipant(AggregateParticipant participant) =>
        new(
            new(participant.Entry.AuthorityKey),
            participant.Entry.ExpectedStoreVersion,
            participant.Entry.Transition,
            participant.Payload,
            participant.Mutation
        );

    // Capture changes the representative's physical version. Its relocation
    // record retains the sealed version, while the write still conditions on
    // the current physical version.
    private static bool CanInstallAggregateParticipantFence(
        StoredAuthority authority,
        ZLinkAggregateParticipant participant,
        ZLinkAuthorityRelocation? requested
    )
    {
        if (authority.Meta.AggregateFence is not null)
            return false;
        if (
            requested is null
            || authority.Snapshot.Relocation is not { } recorded
            || recorded == requested
        )
            return authority.Version.Value == participant.ExpectedStoreVersion;

        return recorded.Phase == Pb.RelocationPhase.Captured
            && recorded with { Phase = requested.Phase, Target = requested.Target } == requested
            && recorded.HoldsRestoreSource(
                requested.RelocationId,
                authority.Snapshot,
                requested.Coordinator,
                participant.ExpectedStoreVersion
            );
    }

    private async ValueTask<ulong[]> InstallAggregateParticipantFencesAsync(
        ZLinkAggregateFence fence,
        ZLinkAggregatePrepareRequest request,
        IReadOnlyList<StoredAuthority?> observedAuthorities,
        IReadOnlyList<GenerationCounter?> observedOwnerCounters,
        IReadOnlyList<AggregateParticipant> inventory,
        ZLinkStoreVersion claimVersion,
        CancellationToken cancellationToken
    )
    {
        var generations = new ulong[request.Participants.Count];
        await Parallel
            .ForEachAsync(
                Enumerable.Range(0, request.Participants.Count),
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = MaximumStoreConcurrency,
                    CancellationToken = cancellationToken,
                },
                async (index, token) =>
                {
                    var participant = request.Participants[index];
                    var entry = inventory[index].Entry;
                    var authorityKey = AuthorityMetaKey(participant.Key);
                    for (var attempt = 0; attempt < 8; attempt++)
                    {
                        var authority =
                            attempt == 0
                                ? observedAuthorities[index]
                                : await ReadAuthorityRecordAsync(
                                        participant.Key,
                                        knownMeta: null,
                                        projectCommittedAggregate: false,
                                        token
                                    )
                                    .ConfigureAwait(false);
                        if (authority is null)
                            return;
                        if (MarkerMatches(authority.Meta.Participant, fence, entry))
                        {
                            generations[index] = authority
                                .Meta
                                .Participant!
                                .TargetAuthorityOwnerGeneration;
                            return;
                        }
                        if (
                            !CanInstallAggregateParticipantFence(
                                authority,
                                participant,
                                request.Relocation
                            )
                        )
                            return;

                        var conditions = new List<ZLinkStoreCondition>
                        {
                            new ZLinkStoreCondition.Version(authorityKey, authority.Version),
                            new ZLinkStoreCondition.Version(
                                AggregateKey(Prefix, fence),
                                claimVersion
                            ),
                        };
                        var mutations = new List<ZLinkStoreMutation>();
                        var generation = authority.Meta.AuthorityOwnerGeneration;
                        if (
                            participant.OwnerTransition
                            == ZLinkAuthorityGenerationTransition.NewOwner
                        )
                        {
                            if (observedOwnerCounters[index] is not { } counter)
                                return;
                            if (counter.Value <= generation)
                                throw new InvalidDataException(
                                    "The Location Store authority owner counter precedes its authority."
                                );
                            generation = counter.Issue(conditions, mutations);
                        }
                        var marker = new ParticipantMarker(
                            fence,
                            entry.Index,
                            entry.ExpectedStoreVersion,
                            entry.Transition,
                            generation,
                            entry.AuthorityPayloadSha256,
                            entry.MembershipMutationSha256
                        );
                        var aggregate = request.Relocation is { } relocation
                            ? ZLinkAuthorityAggregateCodec.Replace(
                                authority.Meta.Aggregate,
                                relocation
                            )
                            : authority.Meta.Aggregate;
                        var meta = authority.Meta with
                        {
                            Aggregate = ZLinkAuthorityAggregateCodec.WithParticipant(
                                aggregate,
                                marker
                            ),
                            VisibleStoreVersion = authority.Snapshot.StoreVersion,
                        };
                        mutations.Add(new ZLinkStoreMutation.Put(authorityKey, Encode(meta), null));

                        var result = await _provider
                            .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), token)
                            .ConfigureAwait(false);
                        if (result is ZLinkStoreWriteResult.Applied)
                        {
                            generations[index] = generation;
                            return;
                        }
                    }
                }
            )
            .ConfigureAwait(false);
        return generations;
    }

    private async ValueTask<
        IReadOnlyDictionary<ZLinkAuthorityKey, ulong>
    > ReadCurrentAuthorityGenerationsAsync(
        IReadOnlyList<ZLinkAggregateParticipant> participants,
        CancellationToken cancellationToken
    )
    {
        var generations = new ulong[participants.Count];
        await Parallel
            .ForEachAsync(
                Enumerable.Range(0, participants.Count),
                new ParallelOptions
                {
                    MaxDegreeOfParallelism = MaximumStoreConcurrency,
                    CancellationToken = cancellationToken,
                },
                async (index, token) =>
                {
                    var authority =
                        await ReadAuthorityRecordAsync(participants[index].Key, token)
                            .ConfigureAwait(false)
                        ?? throw new InvalidDataException(
                            $"Aggregate participant authority '{participants[index].Key.Value}' is missing."
                        );
                    var generation =
                        authority.Meta.Participant?.TargetAuthorityOwnerGeneration
                        ?? authority.Meta.AuthorityOwnerGeneration;
                    if (generation == 0)
                        throw new InvalidDataException(
                            $"Aggregate participant authority '{participants[index].Key.Value}' has an invalid generation."
                        );
                    generations[index] = generation;
                }
            )
            .ConfigureAwait(false);
        return participants
            .Select(
                (participant, index) => new { participant.Key, Generation = generations[index] }
            )
            .ToDictionary(static pair => pair.Key, static pair => pair.Generation);
    }

    private async ValueTask<ZLinkAggregatePrepareResult> ReconcileExistingAggregateAsync(
        ZLinkAggregateFence fence,
        StoredRecord<Aggregate> stored,
        ZLinkAggregatePrepareRequest request,
        CancellationToken cancellationToken
    )
    {
        var aggregate = stored.Record;
        if (aggregate.State is not ("prepared" or "committed"))
            return new ZLinkAggregatePrepareResult.Conflict();
        if (aggregate.State == "prepared")
        {
            try
            {
                await ReadAggregateParticipantsAsync(fence, aggregate, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ZLinkRelocationDataLostException)
            {
                var latest = await ReadAggregateAsync(
                        AggregateKey(Prefix, fence),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                if (
                    latest is null
                    || latest.Version != stored.Version
                    || latest.Record.State != aggregate.State
                )
                    return new ZLinkAggregatePrepareResult.Conflict();
                throw;
            }
        }
        if (request.Participants.Count > 0)
        {
            var participant = request.Participants[
                ZLinkAuthorityKeyCodec.RelocationRepresentativeIndex(
                    request.Participants,
                    static p => p.Key
                )
            ];
            var current = await ReadAuthorityRecordAsync(
                    participant.Key,
                    null,
                    false,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                (
                    request.Relocation is not null
                    || current?.Snapshot.Relocation?.RelocationId == fence.AggregateId
                )
                && (
                    current is null
                    || !await ReconcileAggregateAttemptAsync(
                            participant.Key,
                            current,
                            fence,
                            stored,
                            participant.ExpectedStoreVersion,
                            request.Relocation,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
            )
                return new ZLinkAggregatePrepareResult.Conflict();
        }
        var generations = await ReadCurrentAuthorityGenerationsAsync(
                request.Participants,
                cancellationToken
            )
            .ConfigureAwait(false);
        return new ZLinkAggregatePrepareResult.AlreadyPrepared(fence)
        {
            TargetAuthorityOwnerGenerations = generations,
        };
    }

    public async ValueTask<bool> ReplacePreparedAggregateAttemptAsync(
        ZLinkAggregateFence fence,
        ZLinkAuthorityKey representative,
        string expectedStoreVersion,
        ZLinkAuthorityRelocation relocation,
        CancellationToken cancellationToken
    )
    {
        var current = await ReadAuthorityRecordAsync(representative, null, false, cancellationToken)
            .ConfigureAwait(false);
        if (
            current?.Meta.AggregateFence != fence
            || current.Meta.VisibleStoreVersion != expectedStoreVersion
        )
            return false;
        var aggregate = await ReadAggregateAsync(AggregateKey(Prefix, fence), cancellationToken)
            .ConfigureAwait(false);
        if (aggregate?.Record.State != "prepared")
            return false;
        IReadOnlyList<ZLinkAggregateInventory.Entry> entries;
        try
        {
            entries = await ReadInventoryEntriesAsync(fence, aggregate.Record, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (ZLinkRelocationDataLostException)
        {
            var latestAggregate = await ReadAggregateAsync(
                    AggregateKey(Prefix, fence),
                    cancellationToken
                )
                .ConfigureAwait(false);
            var latestRow = await ReadAuthorityRecordAsync(
                    representative,
                    null,
                    false,
                    cancellationToken
                )
                .ConfigureAwait(false);
            if (
                latestAggregate is null
                || latestAggregate.Version != aggregate.Version
                || latestAggregate.Record.State != "prepared"
                || latestRow is null
                || latestRow.Version != current.Version
            )
                return false;
            throw;
        }
        var index = ZLinkAuthorityKeyCodec.RelocationRepresentativeIndex(
            entries,
            static entry => new ZLinkAuthorityKey(entry.AuthorityKey)
        );
        return entries[index].AuthorityKey == representative.Value
            && await ReconcileAggregateAttemptAsync(
                    representative,
                    current,
                    fence,
                    aggregate,
                    entries[index].ExpectedStoreVersion,
                    relocation,
                    cancellationToken
                )
                .ConfigureAwait(false);
    }

    private async ValueTask<bool> ReconcileAggregateAttemptAsync(
        ZLinkAuthorityKey representative,
        StoredAuthority current,
        ZLinkAggregateFence fence,
        StoredRecord<Aggregate> aggregate,
        string expectedVersion,
        ZLinkAuthorityRelocation? requested,
        CancellationToken cancellationToken
    )
    {
        if (
            !ZLinkAuthorityRelocation.TryReconcilePreparedAttempt(
                current.Snapshot.Relocation,
                requested,
                out var replacement
            )
        )
            return false;
        if (replacement is null)
            return true;
        if (
            aggregate.Record.State != "prepared"
            || current.Meta.Participant is not { } marker
            || marker.Fence != fence
            || marker.ExpectedStoreVersion != expectedVersion
        )
            return false;

        var key = AuthorityMetaKey(representative);
        var meta = current.Meta with
        {
            Aggregate = ZLinkAuthorityAggregateCodec.Replace(current.Meta.Aggregate, replacement),
        };
        var write = await _provider
            .WriteAsync(
                new ZLinkStoreWriteRequest(
                    [
                        new ZLinkStoreCondition.Version(key, current.Version),
                        new ZLinkStoreCondition.Version(
                            AggregateKey(Prefix, fence),
                            aggregate.Version
                        ),
                    ],
                    [new ZLinkStoreMutation.Put(key, Encode(meta), null)]
                ),
                cancellationToken
            )
            .ConfigureAwait(false);
        return write is ZLinkStoreWriteResult.Applied;
    }

    private sealed class AmbiguousStoreDeadline(TimeProvider time) : IDisposable
    {
        private readonly Lazy<CancellationTokenSource> _deadline = new(() =>
            new CancellationTokenSource(AmbiguousReconciliationTimeout, time)
        );

        public bool IsExpired =>
            _deadline.IsValueCreated && _deadline.Value.IsCancellationRequested;

        public async ValueTask<TResult> RunAsync<TResult>(
            Func<CancellationToken, ValueTask<TResult>> operation,
            string timeoutMessage
        )
        {
            var deadline = _deadline.Value;
            var token = deadline.Token;
            try
            {
                token.ThrowIfCancellationRequested();
                return await operation(token).AsTask().WaitAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException error) when (deadline.IsCancellationRequested)
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    timeoutMessage,
                    innerException: error
                );
            }
        }

        public void Dispose()
        {
            if (_deadline.IsValueCreated)
                _deadline.Value.Dispose();
        }
    }

    private async ValueTask<ZLinkAggregatePrepareResult> ReconcileAggregatePrepareAsync(
        ZLinkStoreKey key,
        ZLinkAggregateFence fence,
        ZLinkAggregatePrepareRequest request,
        Aggregate expected,
        CancellationToken cancellationToken
    )
    {
        var stored = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
        return stored is null || !SameAggregateRequest(stored.Record, expected)
            ? new ZLinkAggregatePrepareResult.Conflict()
            : await ReconcileExistingAggregateAsync(fence, stored, request, cancellationToken)
                .ConfigureAwait(false);
    }

    public ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    ) => AbortAggregateAsync(fence, cancellationToken, markerCandidates: null);

    private async ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken,
        AggregateMarkerCandidates? markerCandidates
    )
    {
        var key = AggregateKey(Prefix, fence);
        var aggregate = await ReadAggregateAsync(key, cancellationToken).ConfigureAwait(false);
        if (aggregate is null)
            return ZLinkAggregateAbortResult.Stale;
        if (aggregate.Record.State == "aborted")
        {
            await CleanupAbortedAggregateAsync(
                    fence,
                    aggregate.Record,
                    cancellationToken,
                    markerCandidates
                )
                .ConfigureAwait(false);
            return ZLinkAggregateAbortResult.AlreadyAborted;
        }
        if (aggregate.Record.State == "preparing")
        {
            return await AbortAggregateStagingAsync(fence, aggregate, cancellationToken)
                .ConfigureAwait(false)
                ? ZLinkAggregateAbortResult.Aborted
                : ZLinkAggregateAbortResult.Stale;
        }
        if (aggregate.Record.State == "committed")
            return ZLinkAggregateAbortResult.Stale;
        var conditions = new List<ZLinkStoreCondition>();
        var mutations = new List<ZLinkStoreMutation>();
        await AppendAggregateAbortWriteAsync(
                fence,
                aggregate,
                conditions,
                mutations,
                cancellationToken
            )
            .ConfigureAwait(false);
        await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
        var result = await _provider
            .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), cancellationToken)
            .ConfigureAwait(false);
        if (result is not ZLinkStoreWriteResult.Applied)
            return ZLinkAggregateAbortResult.Stale;
        await CleanupAbortedAggregateAsync(fence, aggregate.Record, cancellationToken)
            .ConfigureAwait(false);
        return ZLinkAggregateAbortResult.Aborted;
    }

    private async ValueTask AppendAggregateAbortWriteAsync(
        ZLinkAggregateFence fence,
        StoredRecord<Aggregate> aggregate,
        List<ZLinkStoreCondition> conditions,
        List<ZLinkStoreMutation> mutations,
        CancellationToken cancellationToken
    )
    {
        var key = AggregateKey(Prefix, fence);
        var entries = await ReadInventoryEntriesAsync(fence, aggregate.Record, cancellationToken)
            .ConfigureAwait(false);
        conditions.Add(
            await AggregateIsolationConditionAsync(
                    entries.Select(static entry => new ZLinkAuthorityKey(entry.AuthorityKey)),
                    cancellationToken
                )
                .ConfigureAwait(false)
        );
        conditions.Add(new ZLinkStoreCondition.Version(key, aggregate.Version));
        mutations.Add(
            new ZLinkStoreMutation.Put(
                key,
                ZLinkAggregateInventory.Encode(aggregate.Record with { State = "aborted" }),
                null
            )
        );
        if (aggregate.Record.State == "prepared")
        {
            var header = ZLinkAggregateInventory.ToRequest(aggregate.Record, []);
            AddCapacityMutations(mutations, header.TargetDescriptor, header.Capacity, pending: -1);
        }
    }

    private async ValueTask<ZLinkObjectCommitResult> CompleteCommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        DateTimeOffset? operationDeadline,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(reservation);
        var counterRetry = 0;
        var retryDeadline = operationDeadline is null
            ? Stopwatch.GetElapsedTime(0) + WriteConflictRetryWindow
            : default;
        for (; ; )
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (operationDeadline is { } deadline && _time.GetUtcNow() >= deadline)
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    "Authority Ready commit exceeded the operation deadline."
                );
            var current = await ReadAuthorityRecordAsync(reservation.Key, cancellationToken)
                .ConfigureAwait(false);
            if (current is null)
                return new ZLinkObjectCommitResult.Stale();
            if (!MatchesReservation(current, reservation))
            {
                if (current.Meta.ReservedCreation is null && AuthorityObservedAsync is { } observed)
                    await observed(reservation.Key, current.Snapshot.StoreVersion)
                        .ConfigureAwait(false);
                return current.Meta.ReservedCreation is null
                    ? new ZLinkObjectCommitResult.AlreadyCommitted(current.Snapshot)
                    : new ZLinkObjectCommitResult.Stale();
            }
            var target = await ReadEligibleTargetAsync(
                    reservation.TargetDescriptor,
                    reservation.TargetNodeLifecycleGeneration,
                    reservation.TargetOwner,
                    current!.Snapshot.Allocation.ObjectKind,
                    current.Snapshot.Allocation.StableType,
                    cancellationToken,
                    requireNewPlacementEligibility: false
                )
                .ConfigureAwait(false);
            if (target is null)
                return new ZLinkObjectCommitResult.Stale();
            await EnsureStoreFormatAsync(cancellationToken).ConfigureAwait(false);
            var meta = current.Meta with
            {
                Payload = readyPayload.ToArray(),
                Allocation = current.Snapshot.Allocation with
                {
                    State = ZLinkPlacementAllocationState.Active,
                },
                ReservedCreation = null,
            };
            var conditions = new List<ZLinkStoreCondition>
            {
                new ZLinkStoreCondition.Version(AuthorityMetaKey(reservation.Key), current.Version),
                target.DescriptorCondition,
                target.OwnerCondition,
            };
            if (
                (
                    await AddMembershipCommitConditionsAsync(
                            readyPayload,
                            current.Snapshot,
                            conditions,
                            cancellationToken
                        )
                        .ConfigureAwait(false)
                )
                is not null
            )
                return new ZLinkObjectCommitResult.Stale();
            var mutations = new List<ZLinkStoreMutation>
            {
                new ZLinkStoreMutation.Put(AuthorityMetaKey(reservation.Key), Encode(meta), null),
            };
            AddCapacityMutations(mutations, current.Snapshot.Allocation, pending: -1, active: 1);
            var result = await _provider
                .WriteAsync(new ZLinkStoreWriteRequest(conditions, mutations), cancellationToken)
                .ConfigureAwait(false);
            if (result is ZLinkStoreWriteResult.Conflict)
            {
                if (operationDeadline is null)
                {
                    if (
                        counterRetry >= WriteConflictRetryLimit
                        || Stopwatch.GetElapsedTime(0) >= retryDeadline
                    )
                        return new ZLinkObjectCommitResult.Stale();
                    await DelayWriteConflictRetryAsync(
                            counterRetry,
                            retryDeadline,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                    counterRetry++;
                }
                continue;
            }
            var applied = (ZLinkStoreWriteResult.Applied)result;
            if (AuthorityObservedAsync is { } committedObserver)
                await committedObserver(
                        reservation.Key,
                        applied.PutVersions[AuthorityMetaKey(reservation.Key)].Value
                    )
                    .ConfigureAwait(false);
            return new ZLinkObjectCommitResult.Committed(
                Snapshot(
                    meta,
                    applied.PutVersions[AuthorityMetaKey(reservation.Key)],
                    applied.StoreNow,
                    readyPayload
                )
            );
        }
    }

    private async ValueTask<StoredAuthority?> ReadScannedAuthorityAsync(
        ZLinkStoreKey storeKey,
        ZLinkStoreValue value,
        CancellationToken cancellationToken,
        bool requireTypedPayload = false
    )
    {
        if (!TryDecodeScannedAuthorityKey(storeKey, out var key))
            return null;
        try
        {
            return await ReadAuthorityRecordAsync(
                    key,
                    value,
                    projectCommittedAggregate: true,
                    cancellationToken,
                    requireTypedPayload
                )
                .ConfigureAwait(false);
        }
        catch (ZLinkFrameworkException error) when (error.Kind == ZLinkFrameworkErrorKind.DataLost)
        {
            // ReadAuthorityMeta already observed the unreadable row.
            return null;
        }
        catch (ZLinkRelocationDataLostException error)
        {
            ZLinkLocationStoreFailure.ObserveDataLost(key, error, storeKey.Value);
            return null;
        }
    }

    private async ValueTask<StoredAuthority?> ReadAuthorityRecordAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken
    ) =>
        await ReadAuthorityRecordAsync(
                key,
                null,
                projectCommittedAggregate: true,
                cancellationToken
            )
            .ConfigureAwait(false);

    private async ValueTask<StoredAuthority?> ReadAuthorityRecordAsync(
        ZLinkAuthorityKey key,
        ZLinkStoreValue? knownMeta,
        bool projectCommittedAggregate,
        CancellationToken cancellationToken,
        bool requireTypedPayload = false
    )
    {
        const int MaximumProjectionReadAttempts = 8;
        var metaKey = AuthorityMetaKey(key);

        // The authority record is one opaque row (checklist C-2b): a single
        // read is already byte-atomic, so the old read-verify-retry loop
        // that reconciled a separately read payload key against this meta
        // key's version is gone. Retry here exists only for the aggregate
        // participant-projection race noted below, not for payload/meta
        // consistency.
        for (var attempt = 0; attempt < MaximumProjectionReadAttempts; attempt++)
        {
            var first = knownMeta is null
                ? await _provider.ReadAsync(metaKey, cancellationToken).ConfigureAwait(false)
                : new ZLinkStoreReadResult.Found(knownMeta);
            knownMeta = null;
            var found = (first as ZLinkStoreReadResult.Found)?.Value;
            var meta = await ReadAuthorityMetaAsync(
                    metaKey,
                    found,
                    cancellationToken,
                    requireTypedPayload
                )
                .ConfigureAwait(false);
            if (found is null)
                return null;
            if (meta is null)
                continue;
            var visibleVersion = found.Version;
            if (projectCommittedAggregate && meta.Participant is { } marker)
            {
                var aggregate = await ReadAggregateAsync(
                        AggregateKey(Prefix, marker.Fence),
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                try
                {
                    if (aggregate is null)
                        throw new ZLinkRelocationDataLostException(
                            $"Authority '{key.Value}' references an invalid aggregate."
                        );
                    switch (aggregate.Record.State)
                    {
                        case "preparing":
                        case "prepared":
                            visibleVersion = new(
                                meta.VisibleStoreVersion
                                    ?? throw new ZLinkRelocationDataLostException(
                                        $"Authority '{key.Value}' has no visible aggregate version."
                                    )
                            );
                            break;
                        case "aborted":
                            meta = meta.WithoutAbortedAggregate(marker.Fence.AggregateId);
                            break;
                        case "committed":
                            if (marker.Index >= aggregate.Record.ParticipantCount)
                                throw new ZLinkRelocationDataLostException(
                                    $"Authority '{key.Value}' references an invalid aggregate."
                                );
                            var payload = await ZLinkAggregateInventory
                                .ReadPayloadAsync(
                                    _provider,
                                    Prefix,
                                    marker.Fence,
                                    marker.Index,
                                    marker.AuthorityPayloadSha256,
                                    cancellationToken
                                )
                                .ConfigureAwait(false);
                            meta = ProjectCommittedParticipant(
                                meta,
                                marker,
                                payload,
                                ZLinkAggregateInventory.ToRequest(aggregate.Record, [])
                            );
                            break;
                    }
                }
                catch (ZLinkRelocationDataLostException error)
                {
                    var current = await _provider
                        .ReadAsync(metaKey, cancellationToken)
                        .ConfigureAwait(false);
                    if (
                        current is not ZLinkStoreReadResult.Found row
                        || row.Value.Version != found.Version
                    )
                        continue;
                    if (requireTypedPayload)
                        throw ZLinkLocationStoreFailure.UnreadableAuthority(key, metaKey, error);
                    throw;
                }
            }
            return new StoredAuthority(
                key,
                meta,
                found.Version,
                Snapshot(meta, visibleVersion, found.StoreNow, meta.Payload)
            );
        }
        throw new IOException($"Authority '{key.Value}' changed continuously while it was read.");
    }

    private async ValueTask<StoredTarget?> ReadEligibleTargetAsync(
        ZLinkMeshNodeDescriptorKey key,
        ulong lifecycleGeneration,
        ZLinkLocationOwnerToken owner,
        ZLinkPlacementObjectKind? objectKind,
        string? stableType,
        CancellationToken cancellationToken,
        bool requireNewPlacementEligibility = true,
        bool allowPreparingTarget = false
    )
    {
        var descriptorKey = MeshKey(key.MeshName, key.Rid);
        var descriptorRead = await _provider
            .ReadAsync(descriptorKey, cancellationToken)
            .ConfigureAwait(false);
        if (descriptorRead is not ZLinkStoreReadResult.Found descriptorFound)
        {
            Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
                $"eligible_target_rejected reason=no_descriptor mesh={key.MeshName}"
            );
            return null;
        }
        var descriptor = DecodeDescriptor<ZLinkMeshNodeDescriptor>(
            descriptorFound.Value.Bytes
        ).Descriptor;
        var ownerRead = await ReadLiveOwnerAsync(owner, cancellationToken).ConfigureAwait(false);
        //  Nine guards below share one bare null. Name the values they compare
        //  so a rejection says which one disagreed.
        Diagnostics.ZLinkFrameworkDebugLog.SpotDiscovery(
            $"eligible_target_check rid={key.Rid} owner_live={ownerRead is not null} lifecycle={descriptor.LifecycleGeneration}/{lifecycleGeneration} owner={descriptor.OwnerId}/{owner.OwnerId} lease={descriptor.LeaseGeneration}/{owner.LeaseGeneration} role={descriptor.ObjectRole} state={descriptor.State} weight={descriptor.PlacementWeight} kind={objectKind} stable_type={stableType}"
        );
        if (
            ownerRead is null
            || descriptor.MeshName != key.MeshName
            || descriptor.Rid != key.Rid
            || descriptor.LifecycleGeneration != lifecycleGeneration
            || descriptor.OwnerId != owner.OwnerId
            || descriptor.LeaseGeneration != owner.LeaseGeneration
            || descriptor.ObjectRole != ZLinkMeshNodeObjectRole.Server
            || (
                requireNewPlacementEligibility
                && (
                    descriptor.State != ZLinkFrameworkRuntimeState.Serving
                        && !(
                            allowPreparingTarget
                            && descriptor.State == ZLinkFrameworkRuntimeState.Preparing
                        )
                    || descriptor.PlacementWeight <= 0
                )
            )
        )
            return null;
        if (
            objectKind is { } kind
            && !descriptor.ObjectCapabilities.Any(capability =>
                capability.ObjectKind == kind
                && string.Equals(capability.StableType, stableType, StringComparison.Ordinal)
            )
        )
            return null;
        return new StoredTarget(
            descriptor,
            new ZLinkStoreCondition.Version(descriptorKey, descriptorFound.Value.Version),
            new ZLinkStoreCondition.Value(OwnerKey(owner.OwnerId), ownerRead.Value)
        );
    }

    private async ValueTask<StoredOwner?> ReadLiveOwnerAsync(
        ZLinkLocationOwnerToken token,
        CancellationToken cancellationToken
    )
    {
        var read = await _provider
            .ReadAsync(OwnerKey(token.OwnerId), cancellationToken)
            .ConfigureAwait(false);
        if (read is not ZLinkStoreReadResult.Found found)
            return null;
        var record = DecodeOwner(found.Value.Bytes);
        return record.OwnerId == token.OwnerId && record.LeaseGeneration == token.LeaseGeneration
            ? new StoredOwner(token, Encode(new OwnerRecord(token.OwnerId, token.LeaseGeneration)))
            : null;
    }

    private async ValueTask<StoredTerminal?> ReadTerminalAsync(
        ZLinkCreationOperationId operation,
        CancellationToken cancellationToken
    )
    {
        var key = TerminalKey(operation);
        var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        if (read is not ZLinkStoreReadResult.Found found)
            return null;
        if (found.Value.ExpiresAt is not { } expiresAt)
            throw new InvalidDataException("The creation terminal store value has no expiration.");
        var envelope = found.Value.Bytes.ToArray();
        return new StoredTerminal(
            new ZLinkCreationTerminalRecord(operation, envelope, expiresAt, found.Value.StoreNow),
            found.Value.Version
        );
    }

    private static async ValueTask DelayWriteConflictRetryAsync(
        int retry,
        TimeSpan deadline,
        CancellationToken cancellationToken
    )
    {
        var remaining = deadline - Stopwatch.GetElapsedTime(0);
        if (remaining <= TimeSpan.Zero)
            return;
        var exponentialMilliseconds = Math.Min(100, 2 << Math.Min(retry, 5));
        var delay = TimeSpan.FromMilliseconds(
            Math.Min(
                remaining.TotalMilliseconds,
                exponentialMilliseconds + Random.Shared.Next(0, exponentialMilliseconds + 1)
            )
        );
        if (delay > TimeSpan.Zero)
            await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<StoredRecord<T>?> ReadRecordAsync<T>(
        ZLinkStoreKey key,
        CancellationToken cancellationToken
    )
    {
        var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        if (read is not ZLinkStoreReadResult.Found found)
            return null;
        return new StoredRecord<T>(
            Decode<T>(found.Value.Bytes),
            found.Value.Version,
            found.Value.StoreNow
        );
    }

    private async ValueTask<GenerationCounter> ReadGenerationCounterAsync(
        ZLinkStoreKey key,
        CancellationToken cancellationToken
    )
    {
        var store = await RequirePreparedStoreAsync(cancellationToken).ConfigureAwait(false);
        var read = await _provider.ReadAsync(key, cancellationToken).ConfigureAwait(false);
        return read switch
        {
            ZLinkStoreReadResult.Missing => new GenerationCounter(
                key,
                store.GenerationFloor,
                new ZLinkStoreCondition.Missing(key)
            ),
            ZLinkStoreReadResult.Found found => new GenerationCounter(
                key,
                DecodeGenerationCounter(found.Value.Bytes),
                new ZLinkStoreCondition.Version(key, found.Value.Version)
            ),
            _ => throw new InvalidOperationException(),
        };
    }

    private async ValueTask<DateTimeOffset> ReadStoreNowAsync(CancellationToken cancellationToken)
    {
        var read = await _provider
            .ReadAsync(Key(Prefix + "clock"), cancellationToken)
            .ConfigureAwait(false);
        return StoreNowOf(read);
    }

    private static DateTimeOffset StoreNowOf(ZLinkStoreReadResult read) =>
        read switch
        {
            ZLinkStoreReadResult.Missing missing => missing.StoreNow,
            ZLinkStoreReadResult.Found found => found.Value.StoreNow,
            _ => throw new InvalidOperationException(),
        };

    private static bool MatchesReservation(
        StoredAuthority? current,
        ZLinkObjectReservation reservation
    ) =>
        current is not null
        && current.Version.Value == reservation.StoreVersion
        && current.Meta.ReservedCreation is { } pendingCreation
        && pendingCreation.ReservationId == reservation.ReservationVersion
        && current.Snapshot.ObjectGeneration == reservation.ObjectGeneration
        && current.Snapshot.AuthorityOwnerGeneration == reservation.AuthorityOwnerGeneration
        && current.Snapshot.Allocation.Descriptor == reservation.TargetDescriptor
        && current.Snapshot.Allocation.DescriptorLifecycleGeneration
            == reservation.TargetNodeLifecycleGeneration
        && current.Snapshot.OwnerId == reservation.TargetOwner.OwnerId
        && current.Snapshot.OwnerLeaseGeneration == reservation.TargetOwner.LeaseGeneration
        && current.Snapshot.Allocation.State == ZLinkPlacementAllocationState.Reserved;

    private static ZLinkAuthorityCompareExchangeResult.Conflict Conflict(
        StoredAuthority? current
    ) =>
        new ZLinkAuthorityCompareExchangeResult.Conflict(
            current is null
                ? new ZLinkAuthorityReadResult.Missing(DateTimeOffset.UtcNow)
                : new ZLinkAuthorityReadResult.Found(current.Snapshot)
        );

    private static JsonElement? ApplyAuthorityRelocation(
        StoredAuthority current,
        ZLinkAuthorityMutation mutation
    ) =>
        mutation.Relocation is not null || mutation.ClearRelocation
            ? ZLinkAuthorityAggregateCodec.Replace(
                current.Meta.Aggregate,
                mutation.ApplyRelocation(current.Snapshot)
            )
            : current.Meta.Aggregate;

    private static ZLinkAuthorityCompareExchangeResult.Conflict AggregatePreserveConflict(
        StoredAuthority? current
    ) => Conflict(current) with { MembershipFailure = ZLinkFrameworkErrorKind.Unavailable };

    private static ZLinkAuthoritySnapshot Snapshot(
        AuthorityMeta meta,
        ZLinkStoreVersion version,
        DateTimeOffset now,
        ReadOnlyMemory<byte> payload
    ) =>
        new(
            version.Value,
            payload.ToArray(),
            meta.ObjectGeneration,
            meta.AuthorityOwnerGeneration,
            meta.OwnerId,
            meta.OwnerLeaseGeneration,
            meta.Allocation,
            meta.ReservedCreation,
            now
        )
        {
            Relocation = meta.Aggregate is { } aggregate
                ? ZLinkAuthorityAggregateCodec.Read(aggregate)
                : null,
        };

    private static bool IsEligible(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkPlacementAllocation allocation
    ) =>
        descriptor.ObjectCapabilities.Any(capability =>
            capability.ObjectKind == allocation.ObjectKind
            && capability.StableType == allocation.StableType
        );

    private static void AddCondition(
        ICollection<ZLinkStoreCondition> conditions,
        ZLinkStoreCondition condition
    )
    {
        var key = condition switch
        {
            ZLinkStoreCondition.Missing value => value.Key,
            ZLinkStoreCondition.Version value => value.Key,
            ZLinkStoreCondition.Value value => value.Key,
            _ => throw new ArgumentOutOfRangeException(nameof(condition)),
        };
        if (
            conditions.Any(existing =>
                existing switch
                {
                    ZLinkStoreCondition.Missing value => value.Key == key,
                    ZLinkStoreCondition.Version value => value.Key == key,
                    ZLinkStoreCondition.Value value => value.Key == key,
                    _ => false,
                }
            )
        )
            return;
        conditions.Add(condition);
    }

    private static void ValidateAuthorityKey(ZLinkAuthorityKey key) =>
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Value);

    private static void ValidateReservation(ZLinkObjectReservationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateAuthorityKey(request.Key);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.StableType);
        request.ValidateCreationContent();
        if (request.OperationId is { } operationId)
            ValidateCreationOperation(operationId);
        if (request.TargetNodeLifecycleGeneration == 0 || request.TargetOwner.LeaseGeneration <= 0)
            throw new ArgumentOutOfRangeException(nameof(request));
    }

    private static void ValidateAggregate(ZLinkAggregatePrepareRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (
            request.AggregateId == Guid.Empty
            || request.AggregateGeneration is 0 or > long.MaxValue
            || request.InventoryDigest.Length != 32
            || request.TargetDescriptorLifecycleGeneration == 0
            || request.TargetOwner.LeaseGeneration <= 0
            || request
                .Participants.Select(value => value.Key.Value)
                .Distinct(StringComparer.Ordinal)
                .Count() != request.Participants.Count
        )
            throw new ArgumentOutOfRangeException(nameof(request));
        if (
            request.Participants.Any(participant =>
                string.IsNullOrWhiteSpace(participant.Key.Value)
                || string.IsNullOrWhiteSpace(participant.ExpectedStoreVersion)
                || participant.AuthorityPayload.Length > ZLinkLocationStoreLimits.MaximumValueBytes
                || participant.OwnerTransition
                    is not (
                        ZLinkAuthorityGenerationTransition.Preserve
                        or ZLinkAuthorityGenerationTransition.NewOwner
                    )
            )
        )
            throw new ArgumentOutOfRangeException(nameof(request));
    }

    private static void ValidateTerminal(ZLinkCreationTerminalPublication publication)
    {
        ValidateCreationOperation(publication.Operation);
        if (publication.TerminalEnvelope.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
            throw new ArgumentException(
                "The creation terminal publication is invalid.",
                nameof(publication)
            );
    }

    private static void ValidateCreationOperation(ZLinkCreationOperationId operation)
    {
        if (
            operation.SourceNodeRid.IsEmpty
            || operation.SourceNodeGeneration == 0
            || operation.OperationIdHigh == 0 && operation.OperationIdLow == 0
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
    }

    private static byte[] Encode<T>(T value) =>
        JsonSerializer.SerializeToUtf8Bytes(value, ZLinkJsonSerializerOptions.Default);

    // The only place that decides whether an authority record fits the Location Store value
    // limit (Location runtime section 4; Store spec section 3). It runs on the full encoded
    // record (canonical JSON including the base64 payload), before anything is written, and
    // rejects the create or save request as a caller error. There is no separate payload limit.
    // This overload wins over Encode<T> for every authority record write in this file.
    private static byte[] Encode(AuthorityMeta meta)
    {
        var encoded = Encode<AuthorityMeta>(meta);
        if (encoded.Length > ZLinkLocationStoreLimits.MaximumValueBytes)
            throw new ArgumentException(
                "The encoded authority record exceeds the Location Store value limit.",
                "request"
            );
        return encoded;
    }

    internal static void RequireAuthorityRecordWithinStoreLimit(
        ZLinkAuthoritySnapshot snapshot,
        ParticipantMarker? participant = null
    )
    {
        var aggregate = ZLinkAuthorityAggregateCodec.Replace(null, snapshot.Relocation);
        if (participant is not null)
            aggregate = ZLinkAuthorityAggregateCodec.WithParticipant(aggregate, participant);
        _ = Encode(
            new AuthorityMeta(
                snapshot.Payload.ToArray(),
                snapshot.ObjectGeneration,
                snapshot.AuthorityOwnerGeneration,
                snapshot.OwnerId,
                snapshot.OwnerLeaseGeneration,
                snapshot.Allocation,
                snapshot.ReservedCreation
            )
            {
                Aggregate = aggregate,
                VisibleStoreVersion = participant is null ? null : snapshot.StoreVersion,
            }
        );
    }

    private static byte[] EncodeGenerationCounter(ulong value) =>
        Encoding.UTF8.GetBytes(value.ToString(CultureInfo.InvariantCulture));

    private static ulong DecodeGenerationCounter(ReadOnlyMemory<byte> bytes)
    {
        var text = Encoding.UTF8.GetString(bytes.Span);
        if (
            !ulong.TryParse(text, NumberStyles.None, CultureInfo.InvariantCulture, out var value)
            || value is 0 or > MaximumGeneration
            || !string.Equals(
                text,
                value.ToString(CultureInfo.InvariantCulture),
                StringComparison.Ordinal
            )
        )
        {
            throw new InvalidDataException(
                "The Location Store generation counter is not canonical decimal."
            );
        }

        return value;
    }

    private static AuthorityMeta ReadAuthorityMeta(
        ZLinkStoreKey key,
        ReadOnlyMemory<byte> bytes,
        bool requireTypedPayload
    )
    {
        try
        {
            var meta = DecodeAuthorityMeta(bytes);
            var allocation = meta.Allocation;
            var payload = meta.Payload.AsSpan();
            var checkPayload =
                requireTypedPayload && allocation.State == ZLinkPlacementAllocationState.Active
                || payload.StartsWith(ZLinkCanonicalRelocationAuthorityStateCodec.AuthorityMagic);
            if (
                checkPayload
                && !ZLinkLocationStoreFailure.CanReadTypedAuthorityPayload(
                    payload,
                    allocation.ObjectKind
                )
            )
                throw new InvalidDataException("The authority payload is invalid.");
            return meta;
        }
        catch (Exception error)
            when (error
                    is JsonException
                        or InvalidDataException
                        or EndOfStreamException
                        or OverflowException
            )
        {
            throw ZLinkLocationStoreFailure.UnreadableAuthority(
                DecodeAuthorityKey(key),
                key,
                error
            );
        }
    }

    // Authority-record reader (spec 21 §420-425: every opaque record reader
    // MUST fail on an unrecognized recordVersion instead of guessing how to
    // read it). Same fail-closed shape as DecodeDescriptor/DecodeOwner.
    private static AuthorityMeta DecodeAuthorityMeta(ReadOnlyMemory<byte> bytes)
    {
        var meta = Decode<AuthorityMeta>(bytes);
        if (meta.RecordVersion != 1)
            throw new InvalidDataException(
                "The Location Store authority record has an unrecognized" + " recordVersion."
            );
        if (
            meta.Payload is null
            || meta.ObjectGeneration is 0 or > long.MaxValue
            || meta.AuthorityOwnerGeneration is 0 or > long.MaxValue
            || string.IsNullOrEmpty(meta.OwnerId)
            || meta.OwnerLeaseGeneration <= 0
            || meta.Allocation is not { } allocation
            || !Enum.IsDefined(allocation.State)
            || !Enum.IsDefined(allocation.ObjectKind)
            || string.IsNullOrEmpty(allocation.StableType)
            || string.IsNullOrEmpty(allocation.Descriptor.MeshName)
            || allocation.Descriptor.Rid.IsEmpty
            || allocation.DescriptorLifecycleGeneration == 0
            || meta.ReservedCreation is { ReservationId.Length: 0 }
        )
            throw new InvalidDataException("The authority record has invalid required fields.");
        return meta;
    }

    // Checklist C-2b / 21-location-runtime.md#2.4: the authority record is
    // one logical opaque row addressed by one key. cpp/java/node already
    // store the whole authority this way; the separate payload and
    // generation-counter keys this file used to write alongside
    // AuthorityMetaKey are gone -- AuthorityMeta now carries the payload
    // bytes and both generation values directly, so a single Put/Delete on
    // this key is already byte-atomic and needs no split-read integrity
    // check.
    //
    // The shared authority key uses NUL-delimited UTF-8: "authority\0{actor|spot}\0{Id}".
    // ZLinkAuthorityKey.Value itself stays the "zla1:..." percent-encoded
    // contract value used everywhere else in this codebase as the
    // in-process identity handle (equality, dictionary keys, wire framing);
    // this method and DecodeAuthorityKey below are the only place that
    // handle is translated to/from the canonical preimage. Visibility is
    // `internal` for the same reason as the other key builders above --
    // StoreRecordGoldenTests drives this production preimage directly.
    internal static ZLinkStoreKey AuthorityMetaKey(ZLinkAuthorityKey key)
    {
        if (ZLinkAuthorityKeyCodec.TryDecodeActor(key, out var actorId))
            return OpaqueRecordKey("authority", "actor", actorId);
        if (ZLinkAuthorityKeyCodec.TryDecodeSpot(key, out var spotId))
            return OpaqueRecordKey("authority", "spot", spotId);
        throw new InvalidDataException(
            $"Authority key '{key.Value}' is not canonical authority-key-v1."
        );
    }

    private static ZLinkStoreKey AuthorityOwnerGenerationCounterKey(ZLinkAuthorityKey key) =>
        GenerationCounterKey("authority-owner-counter", key);

    private static ZLinkStoreKey ObjectGenerationCounterKey(ZLinkAuthorityKey key) =>
        GenerationCounterKey("object-counter", key);

    private static ZLinkStoreKey GenerationCounterKey(string counter, ZLinkAuthorityKey key) =>
        Key($"zlink:v12:{counter}{AuthorityMetaKey(key).Value["authority".Length..]}");

    private const string AuthorityCanonicalPreimagePrefix = "authority\0";

    // ListAuthoritiesAsync's `prefix` parameter (IZLinkLocationRepository)
    // is the pre-existing "zla1:a:"/"zla1:s:" kind marker every caller
    // passes (ZLinkLocationObjectQuery, ZLinkInstanceSpotActivationTarget) -- translated here to the
    // canonical preimage's kind segment for the real opaque-record scan.
    // An empty prefix (scan everything) passes through unchanged.
    private static string AuthorityMetaPrefix(string prefix) =>
        prefix switch
        {
            "" => AuthorityCanonicalPreimagePrefix,
            "zla1:a:" => $"{AuthorityCanonicalPreimagePrefix}actor\0",
            "zla1:s:" => $"{AuthorityCanonicalPreimagePrefix}spot\0",
            _ => throw new ArgumentException(
                $"unsupported authority scan prefix '{prefix}'",
                nameof(prefix)
            ),
        };

    private static bool TryDecodeScannedAuthorityKey(
        ZLinkStoreKey storeKey,
        out ZLinkAuthorityKey key
    )
    {
        try
        {
            key = DecodeAuthorityKey(storeKey);
            return true;
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException)
        {
            ZLinkLocationStoreFailure.ObserveDataLost(storeKey.Value, error);
            key = default;
            return false;
        }
    }

    private static ZLinkAuthorityKey DecodeAuthorityKey(ZLinkStoreKey key)
    {
        var preimage = key.Value;
        if (!preimage.StartsWith(AuthorityCanonicalPreimagePrefix, StringComparison.Ordinal))
        {
            throw new InvalidDataException(
                $"Authority scan returned a non-authority logical key " + $"'{preimage}'."
            );
        }

        var rest = preimage[AuthorityCanonicalPreimagePrefix.Length..];
        var separator = rest.IndexOf('\0');
        if (separator < 0)
        {
            throw new InvalidDataException("Authority logical key preimage is malformed.");
        }

        var kind = rest[..separator];
        var id = rest[(separator + 1)..];
        return kind switch
        {
            "actor" => ZLinkAuthorityKeyCodec.EncodeActor(id),
            "spot" => ZLinkAuthorityKeyCodec.EncodeSpot(id),
            _ => throw new InvalidDataException($"Unrecognized authority key kind '{kind}'."),
        };
    }

    internal static ZLinkStoreKey TerminalKey(ZLinkCreationOperationId operation) =>
        OpaqueRecordKey(
            "creation-terminal",
            operation.SourceNodeRid.ToHex().ToLowerInvariant(),
            operation.SourceNodeGeneration.ToString(CultureInfo.InvariantCulture),
            CreationOperationIdHex(operation)
        );

    private static string CreationOperationIdHex(ZLinkCreationOperationId operation) =>
        operation.OperationIdHigh.ToString("x16", CultureInfo.InvariantCulture)
        + $"{operation.OperationIdLow.ToString("x16", CultureInfo.InvariantCulture)}";

    // Canonical single-row authority envelope (21-location-runtime.md#2.4):
    // Payload is the application-opaque bytes directly -- there is no
    // separate payload key or checksum to reconcile a split read against
    // (checklist C-2b).
    // Canonical field names/types per 21-location-runtime.md#2.4's
    // authority table: generation and lease fields are decimal-string
    // JSON (64-bit values can exceed JSON number precision), payload
    // is base64 (System.Text.Json's byte[] default), and the pending
    // -creation field is named pendingCreation on the wire (kept as
    // ReservedCreation in C# so existing `with` expressions and property
    // access across this file don't need to change).
    private sealed record AuthorityMeta(
        [property: JsonPropertyName("payload")] byte[] Payload,
        [property: JsonPropertyName("objectGeneration")]
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong ObjectGeneration,
        [property: JsonPropertyName("authorityOwnerGeneration")]
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkUnsigned64JsonConverter)
        )]
            ulong AuthorityOwnerGeneration,
        [property: JsonPropertyName("ownerId")] string OwnerId,
        [property: JsonPropertyName("ownerLeaseGeneration")]
        [property: JsonConverter(
            typeof(Messaging.ZLinkJsonSerializerOptions.FrameworkSigned64JsonConverter)
        )]
            long OwnerLeaseGeneration,
        [property: JsonPropertyName("allocation")] ZLinkPlacementAllocation Allocation,
        [property: JsonPropertyName("pendingCreation")]
            ZLinkReservedObjectCreation? ReservedCreation
    )
    {
        [JsonPropertyName("recordVersion")]
        [JsonPropertyOrder(-1)]
        public int RecordVersion { get; init; } = 1;

        [JsonPropertyName("aggregate")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public JsonElement? Aggregate { get; init; }

        [JsonPropertyName("visibleStoreVersion")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? VisibleStoreVersion { get; init; }

        [JsonIgnore]
        public ParticipantMarker? Participant =>
            Aggregate is { } aggregate
                ? ZLinkAuthorityAggregateCodec.ReadParticipant(aggregate)
                : null;

        [JsonIgnore]
        public ZLinkAggregateFence? AggregateFence => Participant?.Fence;

        internal AuthorityMeta WithoutParticipantFence() =>
            this with
            {
                Aggregate = ZLinkAuthorityAggregateCodec.WithParticipant(Aggregate, null),
                VisibleStoreVersion = null,
            };

        internal AuthorityMeta WithoutAbortedAggregate(Guid aggregateId) =>
            this with
            {
                Aggregate = ZLinkAuthorityAggregateCodec.WithoutAbortedAggregate(
                    Aggregate,
                    aggregateId
                ),
                VisibleStoreVersion = null,
            };
    }

    private sealed record StoredAuthority(
        ZLinkAuthorityKey Key,
        AuthorityMeta Meta,
        ZLinkStoreVersion Version,
        ZLinkAuthoritySnapshot Snapshot
    );

    private sealed record StoredTerminal(
        ZLinkCreationTerminalRecord Record,
        ZLinkStoreVersion Version
    );

    private sealed record StoredRecord<T>(
        T Record,
        ZLinkStoreVersion Version,
        DateTimeOffset StoreNow
    );

    private sealed record StoredOwner(ZLinkLocationOwnerToken Token, ReadOnlyMemory<byte> Value);

    private sealed record StoredTarget(
        ZLinkMeshNodeDescriptor Descriptor,
        ZLinkStoreCondition DescriptorCondition,
        ZLinkStoreCondition OwnerCondition
    );

    private readonly record struct GenerationCounter(
        ZLinkStoreKey Key,
        ulong Value,
        ZLinkStoreCondition Condition
    )
    {
        internal ulong Issue(
            ICollection<ZLinkStoreCondition> conditions,
            ICollection<ZLinkStoreMutation> mutations
        )
        {
            conditions.Add(Condition);
            mutations.Add(
                new ZLinkStoreMutation.Put(Key, EncodeGenerationCounter(Value + 1), null)
            );
            return Value;
        }
    }

    private enum StaleAuthorityReclaimResult
    {
        OwnerLive = 1,
        Reclaimed = 2,
        Conflict = 3,
        RecoveryRequired = 4,
        NotReclaimable = 5,
    }
}
