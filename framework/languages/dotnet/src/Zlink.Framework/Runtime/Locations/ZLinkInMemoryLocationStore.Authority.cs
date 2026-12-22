using System.Text;
using Zlink.Framework.Internal;
using Zlink.Framework.Runtime.Actors;
using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Protocol.ServiceWire;
using Zlink.Framework.Runtime.Spots;

namespace Zlink.Framework.Runtime.Locations;

internal sealed partial class ZLinkInMemoryLocationStore
{
    private readonly Dictionary<string, ZLinkAuthoritySnapshot> _authorities = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<string, AuthorityScan> _authorityScans = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<string, ReservationState> _authorityReservations = new(
        StringComparer.Ordinal
    );
    private readonly Dictionary<
        ZLinkCreationOperationId,
        ZLinkCreationTerminalRecord
    > _creationTerminals = [];
    private readonly Dictionary<ZLinkAggregateFence, AggregateState> _authorityAggregates = [];
    private readonly Dictionary<PlacementCapacityKey, long> _activePlacementCapacity = [];
    private readonly Dictionary<PlacementCapacityKey, long> _pendingPlacementCapacity = [];
    private long _authorityRevision;
    private long _authorityObjectGeneration;
    private long _authorityOwnerGeneration;

    private ZLinkFrameworkErrorKind? MembershipCommitFailure(
        ReadOnlyMemory<byte> payload,
        ZLinkAuthoritySnapshot current,
        DateTimeOffset now,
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
        if (!_authorities.TryGetValue(key.Value, out var spot))
            return ZLinkFrameworkErrorKind.NotFound;
        if (
            spot.ObjectGeneration != actor.CurrentSpotGeneration
            || spot.Allocation.ObjectKind != ZLinkPlacementObjectKind.UserSpot
            || spot.Allocation.State != ZLinkPlacementAllocationState.Active
            || !ZLinkUserSpotAuthorityPayloadCodec.TryDecode(spot.Payload.Span, out var target)
            || target.State != ZLinkUserSpotAuthorityState.Ready
        )
            return ZLinkFrameworkErrorKind.Unavailable;
        var participant = aggregate?.Participants.SingleOrDefault(p => p.Key == key);
        if (participant is null && IsAuthorityInPreparedAggregate(key))
            return ZLinkFrameworkErrorKind.Unavailable;
        var token =
            participant?.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                ? aggregate!.TargetOwner
                : new ZLinkLocationOwnerToken(spot.OwnerId, spot.OwnerLeaseGeneration);
        return MatchesLiveOwnerLease(token, now) ? null : ZLinkFrameworkErrorKind.Unavailable;
    }

    public async ValueTask<ZLinkAuthorityReadResult> ReadAuthorityAsync(
        ZLinkAuthorityKey key,
        CancellationToken cancellationToken = default
    )
    {
        ValidateAuthorityKey(key);
        cancellationToken.ThrowIfCancellationRequested();

        var result = await _lane
            .RunAsync<ZLinkAuthorityReadResult>(() =>
            {
                if (!_authorities.TryGetValue(key.Value, out var snapshot))
                    return new ZLinkAuthorityReadResult.Missing(_time.GetUtcNow());
                return new ZLinkAuthorityReadResult.Found(
                    snapshot with
                    {
                        StoreNow = _time.GetUtcNow(),
                        HasOpenAggregate =
                            snapshot.Relocation is not null && IsAuthorityInPreparedAggregate(key),
                    }
                );
            })
            .ConfigureAwait(false);
        if (AuthorityObservedAsync is { } observed)
            await observed(key, (result as ZLinkAuthorityReadResult.Found)?.Snapshot.StoreVersion)
                .ConfigureAwait(false);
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
        cancellationToken.ThrowIfCancellationRequested();
        var result = await _lane
            .RunAsync<ZLinkAuthorityCompareExchangeResult>(() =>
            {
                var now = _time.GetUtcNow();
                _authorities.TryGetValue(key.Value, out var current);
                if (
                    current is null
                    || current.Allocation.State != ZLinkPlacementAllocationState.Active
                    || !string.Equals(
                        current.StoreVersion,
                        expectedStoreVersion,
                        StringComparison.Ordinal
                    )
                    || !mutation.MatchesRelocationToRemove(current)
                    || IsAuthorityInPreparedAggregate(key)
                )
                {
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        current is null
                            ? new ZLinkAuthorityReadResult.Missing(now)
                            : new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                    );
                }

                if (mutation is ZLinkAuthorityMutation.Restore restore)
                {
                    if (
                        string.IsNullOrWhiteSpace(restore.ExpectedOwner.OwnerId)
                        || restore.ExpectedOwner.LeaseGeneration <= 0
                    )
                        throw new ArgumentOutOfRangeException(nameof(mutation));
                    if (
                        current.OwnerId != restore.ExpectedOwner.OwnerId
                        || current.OwnerLeaseGeneration != restore.ExpectedOwner.LeaseGeneration
                    )
                        return new ZLinkAuthorityCompareExchangeResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                        );
                    if (
                        MembershipCommitFailure(restore.Payload, current, now) is
                        { } restoreMembershipFailure
                    )
                        return new ZLinkAuthorityCompareExchangeResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                        )
                        {
                            MembershipFailure = restoreMembershipFailure,
                        };
                    if (!CanIncrement(_authorityRevision))
                        return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                    var restored = current with
                    {
                        StoreVersion = checked(_authorityRevision + 1).ToString(),
                        Payload = restore.Payload.ToArray(),
                        Relocation = restore.ApplyRelocation(current),
                        StoreNow = now,
                    };
                    ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(
                        restored
                    );
                    _authorityRevision++;
                    _authorities[key.Value] = restored;
                    return new ZLinkAuthorityCompareExchangeResult.Stored(restored);
                }

                if (mutation is ZLinkAuthorityMutation.Delete)
                {
                    if (
                        !MatchesLiveOwnerLease(
                            new ZLinkLocationOwnerToken(
                                current.OwnerId,
                                current.OwnerLeaseGeneration
                            ),
                            now
                        )
                    )
                        return new ZLinkAuthorityCompareExchangeResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                        );
                    if (!CanIncrement(_authorityRevision))
                        return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                    var version = Next(ref _authorityRevision).ToString();
                    AdjustAllocationCapacity(_activePlacementCapacity, current.Allocation, -1);
                    _authorities.Remove(key.Value);
                    return new ZLinkAuthorityCompareExchangeResult.Deleted(version, now);
                }

                var put = (ZLinkAuthorityMutation.Put)mutation;
                ZLinkAuthorityMutation.Validate(put);
                if (
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.NewOwner
                    && !IsAllocationCapacityValid(
                        put.TargetAllocation!.ObjectKind,
                        put.TargetAllocation.StableType,
                        put.TargetAllocation.Capacity
                    )
                )
                    throw new ArgumentException(
                        "The authority allocation is inconsistent.",
                        nameof(mutation)
                    );
                if (!ZLinkAuthorityMutation.MatchesPreservedOwner(current, put))
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                    );
                var needsOwner =
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.NewOwner;
                var requiredOwner =
                    put.TargetOwner
                    ?? new ZLinkLocationOwnerToken(current.OwnerId, current.OwnerLeaseGeneration);
                if (
                    put.GenerationTransition == ZLinkAuthorityGenerationTransition.Preserve
                    && put.TargetOwner is not null
                    && (
                        !_meshNodes.Rows.TryGetValue(
                            ZLinkLocationKeyCodec.EncodeMeshNodeKey(current.Allocation.Descriptor),
                            out var descriptor
                        ) || !ZLinkAuthorityMutation.MatchesPreservedDescriptor(current, descriptor)
                    )
                )
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                    );
                if (!MatchesLiveOwnerLease(requiredOwner, now))
                {
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        current is null
                            ? new ZLinkAuthorityReadResult.Missing(now)
                            : new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                    )
                    {
                        MembershipFailure = ZLinkFrameworkErrorKind.Unavailable,
                    };
                }
                if (MembershipCommitFailure(put.Payload, current, now) is { } membershipFailure)
                    return new ZLinkAuthorityCompareExchangeResult.Conflict(
                        new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                    )
                    {
                        MembershipFailure = membershipFailure,
                    };
                var nextAllocation = current.Allocation;
                var nextObjectGeneration = current.ObjectGeneration;
                var nextAuthorityOwnerGeneration = current.AuthorityOwnerGeneration;
                if (needsOwner)
                {
                    var targetAllocation = put.TargetAllocation!;
                    var targetDescriptorExists = _meshNodes.Rows.TryGetValue(
                        ZLinkLocationKeyCodec.EncodeMeshNodeKey(targetAllocation.Descriptor),
                        out var targetDescriptor
                    );
                    if (
                        targetAllocation.ObjectKind != current.Allocation.ObjectKind
                        || !StringComparer.Ordinal.Equals(
                            targetAllocation.StableType,
                            current.Allocation.StableType
                        )
                        || targetAllocation.Capacity != current.Allocation.Capacity
                        || !targetDescriptorExists
                    )
                    {
                        return new ZLinkAuthorityCompareExchangeResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                        );
                    }

                    if (
                        targetAllocation.Descriptor != current.Allocation.Descriptor
                        && !HasPlacementCapacity(targetDescriptor, targetAllocation.Capacity)
                    )
                    {
                        return new ZLinkAuthorityCompareExchangeResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                        );
                    }

                    if (put.TargetAuthorityOwnerGeneration == 0)
                    {
                        var highWater = Math.Max(
                            _authorityOwnerGeneration,
                            checked((long)current.AuthorityOwnerGeneration)
                        );
                        if (!CanIncrement(highWater))
                            return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                        nextAuthorityOwnerGeneration = checked((ulong)(highWater + 1));
                    }
                    else
                    {
                        if (
                            put.TargetAuthorityOwnerGeneration <= current.AuthorityOwnerGeneration
                            || put.TargetAuthorityOwnerGeneration > long.MaxValue
                        )
                        {
                            return new ZLinkAuthorityCompareExchangeResult.Conflict(
                                new ZLinkAuthorityReadResult.Found(current with { StoreNow = now })
                            );
                        }
                        nextAuthorityOwnerGeneration = put.TargetAuthorityOwnerGeneration;
                    }
                    nextAllocation = targetAllocation;
                }
                if (put.GenerationTransition == ZLinkAuthorityGenerationTransition.Reincarnate)
                {
                    if (
                        !CanIncrement(_authorityObjectGeneration)
                        || !CanIncrement(_authorityOwnerGeneration)
                    )
                        return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();
                    nextObjectGeneration = checked((ulong)(_authorityObjectGeneration + 1));
                    nextAuthorityOwnerGeneration = checked((ulong)(_authorityOwnerGeneration + 1));
                }
                if (!CanIncrement(_authorityRevision))
                    return new ZLinkAuthorityCompareExchangeResult.GenerationExhausted();

                var owner =
                    put.TargetOwner
                    ?? new ZLinkLocationOwnerToken(current!.OwnerId, current.OwnerLeaseGeneration);
                var stored = new ZLinkAuthoritySnapshot(
                    checked(_authorityRevision + 1).ToString(),
                    put.Payload.ToArray(),
                    nextObjectGeneration,
                    nextAuthorityOwnerGeneration,
                    owner.OwnerId,
                    owner.LeaseGeneration,
                    nextAllocation,
                    current.ReservedCreation,
                    now
                )
                {
                    Relocation = put.ApplyRelocation(current),
                };
                ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(stored);
                _authorityRevision++;
                _authorityObjectGeneration = Math.Max(
                    _authorityObjectGeneration,
                    checked((long)nextObjectGeneration)
                );
                _authorityOwnerGeneration = Math.Max(
                    _authorityOwnerGeneration,
                    checked((long)nextAuthorityOwnerGeneration)
                );
                if (needsOwner)
                {
                    MoveAuthorityAllocationCapacity(current.Allocation, nextAllocation);
                }
                _authorities[key.Value] = stored;
                return new ZLinkAuthorityCompareExchangeResult.Stored(stored);
            })
            .ConfigureAwait(false);
        if (AuthorityObservedAsync is { } observed)
        {
            if (result is ZLinkAuthorityCompareExchangeResult.Stored stored)
                await observed(key, stored.Snapshot.StoreVersion).ConfigureAwait(false);
            else if (result is ZLinkAuthorityCompareExchangeResult.Deleted)
                await observed(key, null).ConfigureAwait(false);
        }
        return result;
    }

    public ValueTask<ZLinkAuthorityScanResult> ListAuthoritiesAsync(
        string prefix,
        ZLinkAuthorityScanCursor? cursor,
        int limit,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(prefix);
        if (limit is < 1 or > ZLinkPageRequestPolicy.MaximumPageSize)
            throw new ArgumentOutOfRangeException(nameof(limit));
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkAuthorityScanResult>(() =>
        {
            AuthorityScan scan;
            var position = 0;
            if (cursor is null)
            {
                var id = Guid.NewGuid().ToString("N");
                scan = new AuthorityScan(
                    _authorities
                        .Where(pair => pair.Key.StartsWith(prefix, StringComparison.Ordinal))
                        .OrderBy(static pair => pair.Key, StringComparer.Ordinal)
                        .Select(pair => new ZLinkAuthorityEntry(
                            new ZLinkAuthorityKey(pair.Key),
                            pair.Value
                        ))
                        .ToArray(),
                    _time.GetUtcNow() + TimeSpan.FromMinutes(1)
                );
                _authorityScans[id] = scan;
                cursor = new ZLinkAuthorityScanCursor($"{id}:0");
            }
            else
            {
                var separator = cursor.Value.Encoded.LastIndexOf(':');
                if (
                    separator <= 0
                    || !int.TryParse(cursor.Value.Encoded[(separator + 1)..], out position)
                    || !_authorityScans.TryGetValue(cursor.Value.Encoded[..separator], out scan!)
                    || scan.ExpiresAt <= _time.GetUtcNow()
                )
                {
                    return new ZLinkAuthorityScanResult.ScanExpired();
                }
            }

            var scanId = cursor.Value.Encoded[..cursor.Value.Encoded.LastIndexOf(':')];
            var items = scan.Items.Skip(position).Take(limit).ToArray();
            var nextPosition = position + items.Length;
            ZLinkAuthorityScanCursor? next =
                nextPosition < scan.Items.Count
                    ? new ZLinkAuthorityScanCursor($"{scanId}:{nextPosition}")
                    : null;
            if (next is null)
                _authorityScans.Remove(scanId);
            return new ZLinkAuthorityScanResult.Page(new ZLinkAuthorityPage(items, next));
        });
    }

    private readonly Dictionary<string, byte[]> _creationRequests = new(StringComparer.Ordinal);

    public ValueTask<ReadOnlyMemory<byte>?> ReadCreationRequestAsync(
        string reservationId,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ReadOnlyMemory<byte>?>(() =>
            _creationRequests.TryGetValue(reservationId, out var bytes)
                ? new ReadOnlyMemory<byte>(bytes.ToArray())
                : (ReadOnlyMemory<byte>?)null
        );
    }

    private void RemoveCreationRequest(ZLinkAuthoritySnapshot snapshot)
    {
        if (
            ZLinkReservedObjectCreation.KindKeepsRecord(snapshot.Allocation.ObjectKind)
            && snapshot.ReservedCreation is { } pending
        )
            _creationRequests.Remove(pending.ReservationId);
    }

    public ValueTask<ZLinkObjectReserveResult> ReserveAsync(
        ZLinkObjectReservationRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ValidateReservationRequest(request);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkObjectReserveResult>(() =>
        {
            var now = _time.GetUtcNow();
            RemoveExpiredCreationTerminals(now);
            if (_authorities.TryGetValue(request.Key.Value, out var existing))
            {
                if (
                    existing.Allocation.ObjectKind != request.ObjectKind
                    || existing.Allocation.StableType != request.StableType
                )
                    return new ZLinkObjectReserveResult.TypeMismatch(existing);
                if (
                    !TryReleaseEndedReservation(
                        request.Key,
                        existing,
                        now,
                        new ZLinkCreationAuthorityRecovery(
                            request.TargetDescriptor,
                            request.TargetNodeLifecycleGeneration
                        )
                    )
                )
                    return existing.Allocation.State == ZLinkPlacementAllocationState.Active
                        ? new ZLinkObjectReserveResult.AlreadyExists(existing)
                        : new ZLinkObjectReserveResult.Conflict(
                            new ZLinkAuthorityReadResult.Found(existing)
                        );
            }
            if (
                !MatchesLiveTarget(
                    request.TargetDescriptor,
                    request.TargetNodeLifecycleGeneration,
                    request.TargetOwner,
                    now
                )
            )
                return new ZLinkObjectReserveResult.Conflict(
                    new ZLinkAuthorityReadResult.Missing(now)
                );
            if (
                !TryGetEligibleTarget(
                    request.TargetDescriptor,
                    request.TargetNodeLifecycleGeneration,
                    request.TargetOwner,
                    request.ObjectKind,
                    request.StableType,
                    now,
                    out var targetDescriptor
                )
            )
                return new ZLinkObjectReserveResult.Conflict(
                    new ZLinkAuthorityReadResult.Missing(now)
                );
            if (!HasPlacementCapacity(targetDescriptor, request.Capacity))
                return new ZLinkObjectReserveResult.PlacementCapacityExhausted();
            if (
                !CanIncrement(_authorityRevision)
                || !CanIncrement(_authorityObjectGeneration)
                || !CanIncrement(_authorityOwnerGeneration)
            )
                return new ZLinkObjectReserveResult.GenerationExhausted();

            var reservationVersion = Guid.NewGuid().ToString("N");
            var creationRequest = request.CreationRequest.ToArray();
            var pending = (request with { CreationRequest = creationRequest }).DescribeCreation(
                reservationVersion
            );
            var snapshot = new ZLinkAuthoritySnapshot(
                checked(_authorityRevision + 1).ToString(),
                request.CreatingPayload.ToArray(),
                checked((ulong)(_authorityObjectGeneration + 1)),
                checked((ulong)(_authorityOwnerGeneration + 1)),
                request.TargetOwner.OwnerId,
                request.TargetOwner.LeaseGeneration,
                new ZLinkPlacementAllocation(
                    ZLinkPlacementAllocationState.Reserved,
                    request.ObjectKind,
                    request.StableType,
                    request.TargetDescriptor,
                    request.TargetNodeLifecycleGeneration,
                    request.Capacity
                ),
                pending,
                now
            );
            // Same decision and encoded form as the provider; nothing is written when it fails.
            ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(snapshot);
            Next(ref _authorityRevision);
            Next(ref _authorityObjectGeneration);
            Next(ref _authorityOwnerGeneration);
            if (ZLinkReservedObjectCreation.KindKeepsRecord(request.ObjectKind))
                _creationRequests.Add(reservationVersion, creationRequest);
            _authorities[request.Key.Value] = snapshot;
            AdjustAllocationCapacity(_pendingPlacementCapacity, snapshot.Allocation, 1);
            var reservation = new ZLinkObjectReservation(
                request.Key,
                snapshot.StoreVersion,
                snapshot.ObjectGeneration,
                snapshot.AuthorityOwnerGeneration,
                reservationVersion,
                request.TargetDescriptor,
                request.TargetNodeLifecycleGeneration,
                request.TargetOwner
            );
            _authorityReservations[reservationVersion] = new ReservationState(
                reservation,
                ReservationStatus.Reserved
            );
            return new ZLinkObjectReserveResult.Reserved(reservation);
        });
    }

    public async ValueTask<ZLinkObjectCommitResult> CommitAsync(
        ZLinkObjectReservation reservation,
        ReadOnlyMemory<byte> readyPayload,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(reservation);
        cancellationToken.ThrowIfCancellationRequested();
        var result = await _lane
            .RunAsync<ZLinkObjectCommitResult>(() =>
            {
                if (
                    !_authorityReservations.TryGetValue(
                        reservation.ReservationVersion,
                        out var state
                    )
                    || state.Reservation != reservation
                )
                    return new ZLinkObjectCommitResult.Stale();
                if (state.Status == ReservationStatus.Created)
                    return new ZLinkObjectCommitResult.AlreadyCommitted(state.Snapshot!);
                if (
                    state.Status
                        is ReservationStatus.Aborted
                            or ReservationStatus.Rejected
                            or ReservationStatus.Failed
                    || !_authorities.TryGetValue(reservation.Key.Value, out var current)
                    || current.StoreVersion != reservation.StoreVersion
                    || current.Allocation.State != ZLinkPlacementAllocationState.Reserved
                )
                    return new ZLinkObjectCommitResult.Stale();
                var now = _time.GetUtcNow();
                if (
                    !MatchesLiveTarget(
                        reservation.TargetDescriptor,
                        reservation.TargetNodeLifecycleGeneration,
                        reservation.TargetOwner,
                        now
                    )
                )
                    return new ZLinkObjectCommitResult.Stale();
                if (!CanIncrement(_authorityRevision))
                    return new ZLinkObjectCommitResult.GenerationExhausted();

                if (MembershipCommitFailure(readyPayload, current, now) is not null)
                    return new ZLinkObjectCommitResult.Stale();
                var stored = current with
                {
                    StoreVersion = checked(_authorityRevision + 1).ToString(),
                    Payload = readyPayload.ToArray(),
                    Allocation = current.Allocation with
                    {
                        State = ZLinkPlacementAllocationState.Active,
                    },
                    ReservedCreation = null,
                    StoreNow = now,
                };
                ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(stored);
                _authorityRevision++;
                AdjustAllocationCapacity(_pendingPlacementCapacity, current.Allocation, -1);
                AdjustAllocationCapacity(_activePlacementCapacity, stored.Allocation, 1);
                _authorities[reservation.Key.Value] = stored;
                RemoveCreationRequest(current);
                state.Status = ReservationStatus.Created;
                state.Snapshot = stored;
                return new ZLinkObjectCommitResult.Committed(stored);
            })
            .ConfigureAwait(false);
        if (AuthorityObservedAsync is { } observed)
        {
            if (result is ZLinkObjectCommitResult.Committed committed)
                await observed(reservation.Key, committed.Snapshot.StoreVersion)
                    .ConfigureAwait(false);
            else if (result is ZLinkObjectCommitResult.AlreadyCommitted committedBefore)
                await observed(reservation.Key, committedBefore.Snapshot.StoreVersion)
                    .ConfigureAwait(false);
        }
        return result;
    }

    public ValueTask<ZLinkObjectCreationCompleteResult> CompleteCreationAsync(
        ZLinkObjectReservation reservation,
        ZLinkObjectCreationCompletion completion,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(reservation);
        ArgumentNullException.ThrowIfNull(completion);
        var publication = GetTerminalPublication(completion);
        ValidateTerminalPublication(reservation, publication);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkObjectCreationCompleteResult>(() =>
        {
            var now = _time.GetUtcNow();
            RemoveExpiredCreationTerminals(now);
            if (publication.ExpiresAt <= now)
                throw new ArgumentOutOfRangeException(
                    nameof(completion),
                    "The creation terminal must expire after StoreNow."
                );
            if (_creationTerminals.TryGetValue(publication.Operation, out var completed))
                return new ZLinkObjectCreationCompleteResult.AlreadyCompleted(
                    completed with
                    {
                        StoreNow = now,
                    }
                );
            if (
                !_authorityReservations.TryGetValue(reservation.ReservationVersion, out var state)
                || state.Reservation != reservation
            )
                return new ZLinkObjectCreationCompleteResult.Stale();
            if (state.Terminal is not null)
                return new ZLinkObjectCreationCompleteResult.AlreadyCompleted(
                    state.Terminal with
                    {
                        StoreNow = now,
                    }
                );
            if (
                state.Status == ReservationStatus.Aborted
                || !_authorities.TryGetValue(reservation.Key.Value, out var current)
                || current.StoreVersion != reservation.StoreVersion
                || current.Allocation.State != ZLinkPlacementAllocationState.Reserved
            )
                return new ZLinkObjectCreationCompleteResult.Stale();
            if (
                !MatchesLiveTarget(
                    reservation.TargetDescriptor,
                    reservation.TargetNodeLifecycleGeneration,
                    reservation.TargetOwner,
                    now
                )
            )
                return new ZLinkObjectCreationCompleteResult.Stale();
            if (
                completion is ZLinkObjectCreationCompletion.Created membership
                && MembershipCommitFailure(membership.ReadyPayload, current, now) is not null
            )
                return new ZLinkObjectCreationCompleteResult.Stale();
            if (!CanIncrement(_authorityRevision))
                return new ZLinkObjectCreationCompleteResult.GenerationExhausted();

            var terminal = new ZLinkCreationTerminalRecord(
                publication.Operation,
                publication.TerminalEnvelope.ToArray(),
                publication.ExpiresAt,
                now
            );

            ZLinkAuthoritySnapshot? stored = null;
            if (completion is ZLinkObjectCreationCompletion.Created accepted)
            {
                stored = current with
                {
                    StoreVersion = checked(_authorityRevision + 1).ToString(),
                    Payload = accepted.ReadyPayload.ToArray(),
                    Allocation = current.Allocation with
                    {
                        State = ZLinkPlacementAllocationState.Active,
                    },
                    ReservedCreation = null,
                    StoreNow = now,
                };
                ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(stored);
                _authorityRevision++;
                AdjustAllocationCapacity(_activePlacementCapacity, stored.Allocation, 1);
                _authorities[reservation.Key.Value] = stored;
                RemoveCreationRequest(current);
                state.Status = ReservationStatus.Created;
                state.Snapshot = stored;
            }
            else
            {
                RemoveCreationRequest(current);
                _authorities.Remove(reservation.Key.Value);
                state.Status =
                    completion is ZLinkObjectCreationCompletion.Rejected
                        ? ReservationStatus.Rejected
                        : ReservationStatus.Failed;
            }
            AdjustAllocationCapacity(_pendingPlacementCapacity, current.Allocation, -1);
            state.Terminal = terminal;
            _creationTerminals[publication.Operation] = terminal;

            return completion switch
            {
                ZLinkObjectCreationCompletion.Created =>
                    new ZLinkObjectCreationCompleteResult.Created(stored!, terminal),
                ZLinkObjectCreationCompletion.Rejected =>
                    new ZLinkObjectCreationCompleteResult.Rejected(terminal),
                ZLinkObjectCreationCompletion.Failed =>
                    new ZLinkObjectCreationCompleteResult.Failed(terminal),
                _ => throw new ArgumentOutOfRangeException(nameof(completion)),
            };
        });
    }

    public ValueTask<ZLinkCreationTerminalReadResult> ReadCreationTerminalAsync(
        ZLinkCreationOperationId operation,
        CancellationToken cancellationToken = default
    )
    {
        ValidateCreationOperation(operation);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkCreationTerminalReadResult>(() =>
        {
            var now = _time.GetUtcNow();
            RemoveExpiredCreationTerminals(now);
            return _creationTerminals.TryGetValue(operation, out var terminal)
                ? new ZLinkCreationTerminalReadResult.Found(terminal with { StoreNow = now })
                : new ZLinkCreationTerminalReadResult.Missing(now);
        });
    }

    public ValueTask<bool> ReleaseEndedReservationAsync(
        ZLinkAuthorityKey key,
        string expectedStoreVersion,
        ZLinkCreationAuthorityRecovery? creationTarget = null,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync(() =>
            _authorities.TryGetValue(key.Value, out var current)
            && current.StoreVersion == expectedStoreVersion
            && TryReleaseEndedReservation(key, current, _time.GetUtcNow(), creationTarget)
        );
    }

    public ValueTask<bool> CleanupDiscardedAuthorityAsync(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot discarded,
        ZLinkLocationOwnerToken owner,
        CancellationToken cancellationToken = default
    ) =>
        ZLinkAuthorityCleanup.CleanupDiscardedAsync(
            this,
            (snapshot, ct) =>
                _lane.RunAsync(() =>
                    _authorities.TryGetValue(key.Value, out var current)
                    && current.StoreVersion == snapshot.StoreVersion
                    && TryReleaseEndedReservation(key, current, _time.GetUtcNow(), discarded: true)
                ),
            key,
            discarded,
            owner,
            cancellationToken
        );

    private bool TryReleaseEndedReservation(
        ZLinkAuthorityKey key,
        ZLinkAuthoritySnapshot current,
        DateTimeOffset now,
        ZLinkCreationAuthorityRecovery? creationTarget = null,
        bool discarded = false
    )
    {
        var actorClosing = ZLinkActorAuthorityPayloadCodec.IsClosing(current);
        if (
            (
                current.Allocation.State == ZLinkPlacementAllocationState.Active
                    ? creationTarget is null && !discarded && !actorClosing
                    : current.ReservedCreation is null
            ) || IsAuthorityInPreparedAggregate(key)
        )
            return false;
        var active = current.Allocation.State == ZLinkPlacementAllocationState.Active;
        if (
            active
            && (
                current.Relocation is not null
                || ZLinkRelocationAuthorityPayloadCodec.TryDecode(current.Payload.Span, out _)
            )
        )
            return false;
        var descriptorKey = ZLinkLocationKeyCodec.EncodeMeshNodeKey(current.Allocation.Descriptor);
        var owner = new ZLinkLocationOwnerToken(current.OwnerId, current.OwnerLeaseGeneration);
        var ownerLive = MatchesLiveOwnerLease(owner, now);
        var releaseWaitElapsed = true;
        if (active)
        {
            if (ownerLive)
                return false;
            if (!discarded && !actorClosing && creationTarget is { } target)
                ZLinkAuthorityCleanup.RequireDisabledCreationPolicy(
                    key,
                    current.Allocation,
                    target.TargetNodeLifecycleGeneration,
                    _meshNodes.Rows.GetValueOrDefault(
                        ZLinkLocationKeyCodec.EncodeMeshNodeKey(target.TargetDescriptor)
                    )
                );
        }
        else if (
            ownerLive
            && _meshNodes.Rows.TryGetValue(descriptorKey, out var descriptor)
            && descriptor.LifecycleGeneration == current.Allocation.DescriptorLifecycleGeneration
        )
            return false;
        List<KeyValuePair<string, ZLinkAuthoritySnapshot>> members = [];
        var endedUserSpotId = active
            ? ZLinkAuthorityCleanup.RequireReclaimableAuthority(current)
            : null;
        var requiresReleaseWait = active && !actorClosing;
        if (requiresReleaseWait && !ownerLive)
            _ownerLeaseReleaseWait.Observe(owner);
        if (endedUserSpotId is not null && !discarded && creationTarget is { } spotTarget)
            members = EndedUserSpotMembers(
                key,
                current,
                endedUserSpotId,
                spotTarget.TargetDescriptor,
                now
            );
        if (requiresReleaseWait)
        {
            releaseWaitElapsed = _ownerLeaseReleaseWait.HasElapsed(owner, _ownerLeaseFencingMargin);
            foreach (var (_, member) in members)
                releaseWaitElapsed &= _ownerLeaseReleaseWait.HasElapsed(
                    new ZLinkLocationOwnerToken(member.OwnerId, member.OwnerLeaseGeneration),
                    _ownerLeaseFencingMargin
                );
        }
        if (!releaseWaitElapsed)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "The Location owner lease release wait has not elapsed.",
                ZLinkRetryAdvice.RetryAfterStateChange
            );
        AdjustAllocationCapacity(
            active ? _activePlacementCapacity : _pendingPlacementCapacity,
            current.Allocation,
            -1
        );
        RemoveCreationRequest(current);
        _authorities.Remove(key.Value);
        foreach (var (memberKey, member) in members)
        {
            AdjustAllocationCapacity(_activePlacementCapacity, member.Allocation, -1);
            _authorities.Remove(memberKey);
        }
        if (
            !active
            && _authorityReservations.TryGetValue(
                current.ReservedCreation.ReservationId,
                out var state
            )
        )
            state.Status = ReservationStatus.Aborted;
        return true;
    }

    // §6.1: every Actor membership of the old User Spot incarnation must be an
    // ended-owner member: steady Ready, not in an aggregate, activated, and
    // its owner lease invalid. The release must fit one provider batch; the
    // key set mirrors the provider repository batch (authority, owner,
    // source and factory target descriptors, and capacity records).
    private List<KeyValuePair<string, ZLinkAuthoritySnapshot>> EndedUserSpotMembers(
        ZLinkAuthorityKey spotKey,
        ZLinkAuthoritySnapshot spot,
        string spotId,
        ZLinkMeshNodeDescriptorKey targetDescriptor,
        DateTimeOffset now
    )
    {
        var members = new List<KeyValuePair<string, ZLinkAuthoritySnapshot>>();
        var batchKeys = new HashSet<string>(StringComparer.Ordinal)
        {
            "authority:" + spotKey.Value,
            "owner:" + spot.OwnerId,
            "descriptor:" + ZLinkLocationKeyCodec.EncodeMeshNodeKey(spot.Allocation.Descriptor),
            "descriptor:" + ZLinkLocationKeyCodec.EncodeMeshNodeKey(targetDescriptor),
            "capacity:" + ZLinkLocationKeyCodec.EncodeMeshNodeKey(spot.Allocation.Descriptor),
        };
        foreach (var entry in _authorities)
        {
            var authority = entry.Value;
            if (
                !ZLinkActorAuthorityPayloadCodec.TryDecodeRelocating(
                    authority.Payload.Span,
                    out var member
                )
                || member.CurrentSpotKind != ZLinkSpotKind.User
                || member.CurrentSpotId != spotId
                || member.CurrentSpotGeneration != spot.ObjectGeneration
            )
                continue;
            if (
                authority.Allocation.State != ZLinkPlacementAllocationState.Active
                || IsAuthorityInPreparedAggregate(new ZLinkAuthorityKey(entry.Key))
                || authority.Relocation is not null
                || !ZLinkActorAuthorityPayloadCodec.IsSteadyReady(authority.Payload.Span)
            )
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "User Spot still has a relocating or unactivated member.",
                    ZLinkRetryAdvice.RetryAfterStateChange
                );
            var owner = new ZLinkLocationOwnerToken(
                authority.OwnerId,
                authority.OwnerLeaseGeneration
            );
            if (MatchesLiveOwnerLease(owner, now))
            {
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Unavailable,
                    "User Spot still has a member with a live owner lease.",
                    ZLinkRetryAdvice.RetryAfterStateChange
                );
            }
            _ownerLeaseReleaseWait.Observe(owner);
            members.Add(entry);
            batchKeys.Add("authority:" + entry.Key);
            batchKeys.Add("owner:" + authority.OwnerId);
            batchKeys.Add(
                "capacity:"
                    + ZLinkLocationKeyCodec.EncodeMeshNodeKey(authority.Allocation.Descriptor)
            );
        }
        if (batchKeys.Count > ZLinkLocationStoreLimits.MaximumUniqueKeys)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                "User Spot member release exceeds one Location Store batch.",
                ZLinkRetryAdvice.RetryAfterStateChange
            );
        return members;
    }

    public ValueTask<ZLinkObjectAbortResult> AbortAsync(
        ZLinkObjectReservation reservation,
        CancellationToken cancellationToken = default
    )
    {
        ArgumentNullException.ThrowIfNull(reservation);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkObjectAbortResult>(() =>
        {
            if (
                !_authorityReservations.TryGetValue(reservation.ReservationVersion, out var state)
                || state.Reservation != reservation
            )
                return new ZLinkObjectAbortResult.Stale();
            if (state.Status == ReservationStatus.Aborted)
                return new ZLinkObjectAbortResult.AlreadyAborted();
            if (
                state.Status
                    is ReservationStatus.Created
                        or ReservationStatus.Rejected
                        or ReservationStatus.Failed
                || !_authorities.TryGetValue(reservation.Key.Value, out var current)
                || current.StoreVersion != reservation.StoreVersion
                || current.Allocation.State != ZLinkPlacementAllocationState.Reserved
            )
                return new ZLinkObjectAbortResult.Stale();
            if (!CanIncrement(_authorityRevision))
                return new ZLinkObjectAbortResult.GenerationExhausted();

            Next(ref _authorityRevision);
            AdjustAllocationCapacity(_pendingPlacementCapacity, current.Allocation, -1);
            RemoveCreationRequest(current);
            _authorities.Remove(reservation.Key.Value);
            state.Status = ReservationStatus.Aborted;
            return new ZLinkObjectAbortResult.Aborted();
        });
    }

    public ValueTask<ZLinkAggregatePrepareResult> PrepareAggregateAsync(
        ZLinkAggregatePrepareRequest request,
        CancellationToken cancellationToken = default
    )
    {
        ValidateAggregateRequest(request);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkAggregatePrepareResult>(() =>
        {
            var fence = new ZLinkAggregateFence(request.AggregateId, request.AggregateGeneration);
            var representative = Representative(request.Participants);
            if (_authorityAggregates.TryGetValue(fence, out var existing))
            {
                var current = _authorities.GetValueOrDefault(representative.Key.Value);
                if (
                    existing.Status is AggregateStatus.Aborted
                    || !AggregateRequestsEqual(existing.Request, request)
                    || (
                        request.Relocation is not null
                        || current?.Relocation?.RelocationId == fence.AggregateId
                    )
                        && !ReconcileAggregateAttempt(
                            existing,
                            representative,
                            current,
                            request.Relocation
                        )
                )
                    return new ZLinkAggregatePrepareResult.Conflict();
                return new ZLinkAggregatePrepareResult.AlreadyPrepared(fence)
                {
                    TargetAuthorityOwnerGenerations = existing.TargetAuthorityOwnerGenerations,
                };
            }
            if (
                !ZLinkAuthorityRelocation.IsInitialAggregateAttempt(request.Relocation)
                || request.Participants.Any(participant =>
                    !_authorities.TryGetValue(participant.Key.Value, out var current)
                    || current.StoreVersion != participant.ExpectedStoreVersion
                )
            )
                return new ZLinkAggregatePrepareResult.Conflict();
            var now = _time.GetUtcNow();
            var relocating = request
                .Participants.Where(static participant =>
                    participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                )
                .ToArray();
            if (
                !MatchesLiveTarget(
                    request.TargetDescriptor,
                    request.TargetDescriptorLifecycleGeneration,
                    request.TargetOwner,
                    now
                )
                || !AggregateCapacityMatchesParticipants(request, relocating)
                || relocating.Any(participant =>
                    !_authorities.TryGetValue(participant.Key.Value, out var source)
                    || !TryGetEligibleTarget(
                        request.TargetDescriptor,
                        request.TargetDescriptorLifecycleGeneration,
                        request.TargetOwner,
                        source.Allocation.ObjectKind,
                        source.Allocation.StableType,
                        now,
                        out _,
                        request.AllowPreparingTarget
                    )
                )
                || IsParticipantInPreparedAggregate(request.Participants)
                || !TryGetTargetDescriptor(
                    request.TargetDescriptor,
                    request.TargetDescriptorLifecycleGeneration,
                    out var targetDescriptor
                )
                || !HasPlacementCapacity(targetDescriptor, request.Capacity)
            )
                return new ZLinkAggregatePrepareResult.Conflict();

            if (_authorityOwnerGeneration > long.MaxValue - relocating.Length)
                return new ZLinkAggregatePrepareResult.GenerationExhausted();
            var targetAuthorityOwnerGenerations = new Dictionary<ZLinkAuthorityKey, ulong>(
                request.Participants.Count
            );
            var nextOwnerGeneration = _authorityOwnerGeneration;
            var participants = request
                .Participants.OrderBy(static p => p.Key.Value, StringComparer.Ordinal)
                .ToArray();
            for (var index = 0; index < participants.Length; index++)
            {
                var participant = participants[index];
                var current = _authorities[participant.Key.Value];
                var targetGeneration =
                    participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                        ? checked((ulong)++nextOwnerGeneration)
                        : current.AuthorityOwnerGeneration;
                targetAuthorityOwnerGenerations[participant.Key] = targetGeneration;
                RequirePreparedAuthorityWithinStoreLimit(
                    current with
                    {
                        Relocation = request.Relocation ?? current.Relocation,
                    },
                    fence,
                    participant,
                    index,
                    targetGeneration
                );
            }
            _authorityOwnerGeneration = nextOwnerGeneration;
            if (request.Relocation is { } relocation)
            {
                foreach (var participant in request.Participants)
                {
                    var current = _authorities[participant.Key.Value];
                    _authorities[participant.Key.Value] = current with { Relocation = relocation };
                }
            }
            _authorityAggregates[fence] = new AggregateState(
                CloneAggregateRequest(request with { Relocation = null }),
                AggregateStatus.Prepared,
                targetAuthorityOwnerGenerations
            );
            foreach (var participant in relocating)
            {
                var source = _authorities[participant.Key.Value].Allocation;
                AdjustAllocationCapacity(
                    _pendingPlacementCapacity,
                    source with
                    {
                        Descriptor = request.TargetDescriptor,
                        DescriptorLifecycleGeneration = request.TargetDescriptorLifecycleGeneration,
                    },
                    1
                );
            }
            return new ZLinkAggregatePrepareResult.Prepared(fence)
            {
                TargetAuthorityOwnerGenerations = targetAuthorityOwnerGenerations,
            };
        });
    }

    public ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    ) => CommitAggregateAsync(fence, [], cancellationToken);

    public ValueTask<ZLinkAggregateCommitResult> CommitAggregateAsync(
        ZLinkAggregateFence fence,
        IReadOnlyList<ZLinkRelocationCompletionEntry> acceptedReplies,
        CancellationToken cancellationToken,
        ZLinkAggregateCommitAttempt? attempt = null
    )
    {
        ArgumentNullException.ThrowIfNull(acceptedReplies);
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkAggregateCommitResult>(() =>
        {
            if (
                !_authorityAggregates.TryGetValue(fence, out var aggregate)
                || aggregate.Status == AggregateStatus.Aborted
            )
                return ZLinkAggregateCommitResult.Stale;
            var representative = Representative(aggregate.Request.Participants);
            var committed = aggregate.Status == AggregateStatus.Committed;
            if (
                attempt.HasValue && attempt.Value.RepresentativeKey != representative.Key
                || !ZLinkAuthorityRelocation.MatchesAggregateCommitAttempt(
                    _authorities.GetValueOrDefault(representative.Key.Value)?.Relocation,
                    fence.AggregateId,
                    attempt?.Generation,
                    committed
                )
            )
                return ZLinkAggregateCommitResult.Stale;
            if (committed)
                return ZLinkAggregateCommitResult.AlreadyCommitted;

            if (_authorityRevision > long.MaxValue - aggregate.Request.Participants.Count)
                return ZLinkAggregateCommitResult.GenerationExhausted;
            if (
                aggregate.Request.Participants.Any(participant =>
                    !_authorities.TryGetValue(participant.Key.Value, out var current)
                    || current.StoreVersion != participant.ExpectedStoreVersion
                )
            )
                return ZLinkAggregateCommitResult.Stale;

            var replyRows = new List<ZLinkRelocationReplyRow>(acceptedReplies.Count);
            var replyKeys = new HashSet<string>(StringComparer.Ordinal);
            foreach (var entry in acceptedReplies)
            {
                var row = new ZLinkRelocationReplyRow(
                    fence.AggregateId,
                    aggregate.Request.TargetOwner,
                    entry with
                    {
                        Delivery = ZLinkRelocationCompletionDelivery.Accepted,
                        Reply = "",
                    }
                );
                if (!replyKeys.Add(row.Key.Value))
                    throw new ZLinkRelocationDataLostException(
                        "Relocation contains a duplicate captured request."
                    );
                if (
                    row.Encode().Length > ZLinkRelocationReplyRow.MaximumBytes
                    || System.Text.Encoding.UTF8.GetByteCount(row.Key.Value)
                        > ZLinkLocationStoreLimits.MaximumKeyBytes
                )
                    throw new ZLinkRelocationReplyBatchLimitException();
                if (
                    _relocationReplies.TryGetValue(row.Key.Value, out var existing)
                    && existing.ExpiresAt > _time.GetUtcNow()
                )
                    return ZLinkAggregateCommitResult.Stale;
                replyRows.Add(row);
            }
            var now = _time.GetUtcNow();
            if (!MatchesLiveOwnerLease(aggregate.Request.TargetOwner, now))
                return ZLinkAggregateCommitResult.Stale;

            var participants = aggregate.Request.Participants;
            var committedAuthorities = new ZLinkAuthoritySnapshot[participants.Count];
            for (var index = 0; index < participants.Count; index++)
            {
                var participant = participants[index];
                var current = _authorities[participant.Key.Value];
                var payload = ZLinkAggregateParticipantPayload.Commit(
                    current.Allocation.ObjectKind,
                    participant.OwnerTransition,
                    participant.AuthorityPayload.Span,
                    aggregate.Request.TargetOwner,
                    aggregate.Request.TargetDescriptor,
                    aggregate.Request.TargetDescriptorLifecycleGeneration
                );
                if (MembershipCommitFailure(payload, current, now, aggregate.Request) is not null)
                    return ZLinkAggregateCommitResult.Stale;
                var changesOwner =
                    participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner;
                var stored = current with
                {
                    StoreVersion = checked(_authorityRevision + index + 1).ToString(),
                    Payload = payload,
                    Relocation =
                        current.Relocation is { } relocation
                        && relocation.RelocationId == fence.AggregateId
                            ? relocation.ProjectCommitted()
                            : current.Relocation,
                    AuthorityOwnerGeneration = changesOwner
                        ? aggregate.TargetAuthorityOwnerGenerations[participant.Key]
                        : current.AuthorityOwnerGeneration,
                    OwnerId = changesOwner
                        ? aggregate.Request.TargetOwner.OwnerId
                        : current.OwnerId,
                    OwnerLeaseGeneration = changesOwner
                        ? aggregate.Request.TargetOwner.LeaseGeneration
                        : current.OwnerLeaseGeneration,
                    Allocation = changesOwner
                        ? current.Allocation with
                        {
                            Descriptor = aggregate.Request.TargetDescriptor,
                            DescriptorLifecycleGeneration = aggregate
                                .Request
                                .TargetDescriptorLifecycleGeneration,
                        }
                        : current.Allocation,
                    StoreNow = now,
                };
                ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(stored);
                committedAuthorities[index] = stored;
            }

            _authorityRevision += participants.Count;
            for (var index = 0; index < participants.Count; index++)
            {
                var participant = participants[index];
                var stored = committedAuthorities[index];
                var current = _authorities[participant.Key.Value];
                if (participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner)
                {
                    AdjustAllocationCapacity(_pendingPlacementCapacity, stored.Allocation, -1);
                    AdjustAllocationCapacity(_activePlacementCapacity, current.Allocation, -1);
                    AdjustAllocationCapacity(_activePlacementCapacity, stored.Allocation, 1);
                }
                _authorities[participant.Key.Value] = stored;
            }
            foreach (var row in replyRows)
                _relocationReplies[row.Key.Value] = (
                    row,
                    now + ZLinkRelocationReplyRow.ActiveRetention
                );
            aggregate.Status = AggregateStatus.Committed;
            return ZLinkAggregateCommitResult.Committed;
        });
    }

    public ValueTask<ZLinkAggregateAbortResult> AbortAggregateAsync(
        ZLinkAggregateFence fence,
        CancellationToken cancellationToken = default
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync<ZLinkAggregateAbortResult>(() =>
        {
            if (!_authorityAggregates.TryGetValue(fence, out var aggregate))
                return ZLinkAggregateAbortResult.Stale;
            if (aggregate.Status == AggregateStatus.Aborted)
                return ZLinkAggregateAbortResult.AlreadyAborted;
            if (aggregate.Status == AggregateStatus.Committed)
                return ZLinkAggregateAbortResult.Stale;
            foreach (
                var participant in aggregate.Request.Participants.Where(static participant =>
                    participant.OwnerTransition == ZLinkAuthorityGenerationTransition.NewOwner
                )
            )
            {
                var source = _authorities[participant.Key.Value].Allocation;
                AdjustAllocationCapacity(
                    _pendingPlacementCapacity,
                    source with
                    {
                        Descriptor = aggregate.Request.TargetDescriptor,
                        DescriptorLifecycleGeneration = aggregate
                            .Request
                            .TargetDescriptorLifecycleGeneration,
                    },
                    -1
                );
            }
            aggregate.Status = AggregateStatus.Aborted;
            return ZLinkAggregateAbortResult.Aborted;
        });
    }

    private bool MatchesLiveTarget(
        ZLinkMeshNodeDescriptorKey descriptorKey,
        ulong lifecycleGeneration,
        ZLinkLocationOwnerToken owner,
        DateTimeOffset now
    )
    {
        if (!MatchesLiveOwnerLease(owner, now))
            return false;
        var encoded = ZLinkLocationKeyCodec.EncodeMeshNodeKey(descriptorKey);
        return _meshNodes.Rows.TryGetValue(encoded, out var descriptor)
            && descriptor.LifecycleGeneration == lifecycleGeneration
            && string.Equals(descriptor.OwnerId, owner.OwnerId, StringComparison.Ordinal)
            && descriptor.LeaseGeneration == owner.LeaseGeneration;
    }

    private bool TryGetTargetDescriptor(
        ZLinkMeshNodeDescriptorKey descriptorKey,
        ulong lifecycleGeneration,
        out ZLinkMeshNodeDescriptor descriptor
    )
    {
        var encoded = ZLinkLocationKeyCodec.EncodeMeshNodeKey(descriptorKey);
        return _meshNodes.Rows.TryGetValue(encoded, out descriptor!)
            && descriptor.LifecycleGeneration == lifecycleGeneration;
    }

    private bool TryGetEligibleTarget(
        ZLinkMeshNodeDescriptorKey descriptorKey,
        ulong lifecycleGeneration,
        ZLinkLocationOwnerToken owner,
        ZLinkPlacementObjectKind objectKind,
        string stableType,
        DateTimeOffset now,
        out ZLinkMeshNodeDescriptor descriptor,
        bool allowPreparingTarget = false,
        bool requireNewPlacementEligibility = true
    )
    {
        descriptor = null!;
        if (!MatchesLiveTarget(descriptorKey, lifecycleGeneration, owner, now))
            return false;
        var encoded = ZLinkLocationKeyCodec.EncodeMeshNodeKey(descriptorKey);
        descriptor = _meshNodes.Rows[encoded];
        if (
            descriptor.ObjectRole != ZLinkMeshNodeObjectRole.Server
            || descriptor.State != ZLinkFrameworkRuntimeState.Serving
                && !(
                    allowPreparingTarget && descriptor.State == ZLinkFrameworkRuntimeState.Preparing
                )
            || requireNewPlacementEligibility && descriptor.PlacementWeight <= 0
        )
            return false;
        var capability = descriptor.ObjectCapabilities.SingleOrDefault(value =>
            value.ObjectKind == objectKind
            && string.Equals(value.StableType, stableType, StringComparison.Ordinal)
        );
        return capability is not null;
    }

    private bool HasPlacementCapacity(
        ZLinkMeshNodeDescriptor descriptor,
        ZLinkCapacityVector capacity
    )
    {
        var descriptorKey = new ZLinkMeshNodeDescriptorKey(descriptor.MeshName, descriptor.Rid);
        var actorActive = PlacementCapacityUsage(
            _activePlacementCapacity,
            descriptorKey,
            ZLinkPlacementObjectKind.Actor
        );
        var actorReserved = PlacementCapacityUsage(
            _pendingPlacementCapacity,
            descriptorKey,
            ZLinkPlacementObjectKind.Actor
        );
        var spotKinds = new[]
        {
            ZLinkPlacementObjectKind.UserSpot,
            ZLinkPlacementObjectKind.InstanceSpot,
        };
        var spotActive = PlacementCapacityUsage(_activePlacementCapacity, descriptorKey, spotKinds);
        var spotReserved = PlacementCapacityUsage(
            _pendingPlacementCapacity,
            descriptorKey,
            spotKinds
        );
        if (
            !HasCapacity(
                actorActive,
                actorReserved,
                capacity.Actors,
                descriptor.Capacity.Actors.Limit
            )
            || !HasCapacity(
                spotActive,
                spotReserved,
                capacity.Spots,
                descriptor.Capacity.Spots.Limit
            )
        )
            return false;

        if (capacity.SpotType is not { } spotType)
            return capacity.Spots == 0;
        var capability = descriptor.ObjectCapabilities.SingleOrDefault(value =>
            value.ObjectKind == spotType.ObjectKind
            && string.Equals(value.StableType, spotType.StableType, StringComparison.Ordinal)
        );
        if (capability is null)
            return false;
        var typeKey = new PlacementCapacityKey(
            descriptorKey,
            spotType.ObjectKind,
            spotType.StableType
        );
        return capacity.Spots == spotType.Count
            && HasCapacity(
                _activePlacementCapacity.GetValueOrDefault(typeKey),
                _pendingPlacementCapacity.GetValueOrDefault(typeKey),
                spotType.Count,
                capability.Limit
            );
    }

    private static long PlacementCapacityUsage(
        IReadOnlyDictionary<PlacementCapacityKey, long> counters,
        ZLinkMeshNodeDescriptorKey descriptor,
        params ZLinkPlacementObjectKind[] objectKinds
    ) =>
        counters
            .Where(pair =>
                pair.Key.Descriptor == descriptor && objectKinds.Contains(pair.Key.ObjectKind)
            )
            .Sum(static pair => pair.Value);

    private static bool HasCapacity(long active, long reserved, int delta, int limit) =>
        limit == 0 || active + reserved <= limit - (long)delta;

    private bool IsParticipantInPreparedAggregate(
        IReadOnlyList<ZLinkAggregateParticipant> participants
    )
    {
        var keys = participants.Select(static participant => participant.Key).ToHashSet();
        return _authorityAggregates.Values.Any(aggregate =>
            aggregate.Status == AggregateStatus.Prepared
            && aggregate.Request.Participants.Any(participant => keys.Contains(participant.Key))
        );
    }

    private bool IsAuthorityInPreparedAggregate(ZLinkAuthorityKey key) =>
        _authorityAggregates.Values.Any(aggregate =>
            aggregate.Status == AggregateStatus.Prepared
            && aggregate.Request.Participants.Any(participant => participant.Key == key)
        );

    private static ZLinkAggregateParticipant Representative(
        IReadOnlyList<ZLinkAggregateParticipant> participants
    ) =>
        participants[
            ZLinkAuthorityKeyCodec.RelocationRepresentativeIndex(participants, static p => p.Key)
        ];

    public ValueTask<bool> ReplacePreparedAggregateAttemptAsync(
        ZLinkAggregateFence fence,
        ZLinkAuthorityKey representative,
        string expectedStoreVersion,
        ZLinkAuthorityRelocation relocation,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        return _lane.RunAsync(() =>
        {
            if (
                !_authorityAggregates.TryGetValue(fence, out var aggregate)
                || aggregate.Status != AggregateStatus.Prepared
                || !_authorities.TryGetValue(representative.Value, out var current)
                || current.StoreVersion != expectedStoreVersion
            )
                return false;
            var participant = Representative(aggregate.Request.Participants);
            return participant.Key == representative
                && ReconcileAggregateAttempt(aggregate, participant, current, relocation);
        });
    }

    private bool ReconcileAggregateAttempt(
        AggregateState aggregate,
        ZLinkAggregateParticipant representative,
        ZLinkAuthoritySnapshot? current,
        ZLinkAuthorityRelocation? requested
    )
    {
        if (
            !ZLinkAuthorityRelocation.TryReconcilePreparedAttempt(
                current?.Relocation,
                requested,
                out var replacement
            )
        )
            return false;
        if (replacement is null)
            return true;
        if (
            aggregate.Status != AggregateStatus.Prepared
            || current!.StoreVersion != representative.ExpectedStoreVersion
        )
            return false;
        var updated = current with { Relocation = replacement };
        var participants = aggregate.Request.Participants;
        RequirePreparedAuthorityWithinStoreLimit(
            updated,
            new(aggregate.Request.AggregateId, aggregate.Request.AggregateGeneration),
            representative,
            participants.Count(p =>
                StringComparer.Ordinal.Compare(p.Key.Value, representative.Key.Value) < 0
            ),
            aggregate.TargetAuthorityOwnerGenerations[representative.Key]
        );
        _authorities[representative.Key.Value] = updated;
        return true;
    }

    private static void RequirePreparedAuthorityWithinStoreLimit(
        ZLinkAuthoritySnapshot snapshot,
        ZLinkAggregateFence fence,
        ZLinkAggregateParticipant participant,
        int index,
        ulong targetGeneration
    ) =>
        ZLinkProviderLocationRepository.RequireAuthorityRecordWithinStoreLimit(
            snapshot,
            new ZLinkAuthorityAggregateCodec.ParticipantMarker(
                fence,
                index,
                participant.ExpectedStoreVersion,
                participant.OwnerTransition,
                targetGeneration,
                ZLinkRelocationInventoryHash.Compute(participant.AuthorityPayload.Span),
                ZLinkRelocationInventoryHash.Compute(
                    participant.MembershipMutation.IsEmpty
                        ? ZLinkAggregateInventory.NoMembershipMutation.Span
                        : participant.MembershipMutation.Span
                )
            )
        );

    private bool AggregateCapacityMatchesParticipants(
        ZLinkAggregatePrepareRequest request,
        IReadOnlyList<ZLinkAggregateParticipant> relocating
    )
    {
        long actors = 0;
        long spots = 0;
        ZLinkSpotTypeCapacityDelta? spotType = null;
        foreach (var participant in relocating)
        {
            var allocation = _authorities[participant.Key.Value].Allocation;
            actors = checked(actors + allocation.Capacity.Actors);
            spots = checked(spots + allocation.Capacity.Spots);
            if (allocation.Capacity.SpotType is not { } participantSpotType)
                continue;
            if (spotType is null)
                spotType = participantSpotType;
            else if (
                spotType.ObjectKind != participantSpotType.ObjectKind
                || !string.Equals(
                    spotType.StableType,
                    participantSpotType.StableType,
                    StringComparison.Ordinal
                )
            )
                return false;
            else
                spotType = spotType with
                {
                    Count = checked(spotType.Count + participantSpotType.Count),
                };
        }

        return actors == request.Capacity.Actors
            && spots == request.Capacity.Spots
            && spotType == request.Capacity.SpotType;
    }

    private static bool IsCapacityVectorValid(ZLinkCapacityVector capacity)
    {
        ArgumentNullException.ThrowIfNull(capacity);
        if (
            capacity.Actors < 0
            || capacity.Spots < 0
            || capacity.Actors == 0 && capacity.Spots == 0
        )
            return false;
        if (capacity.SpotType is not { } spotType)
            return capacity.Spots == 0;
        return capacity.Spots == spotType.Count
            && spotType.Count > 0
            && spotType.ObjectKind
                is ZLinkPlacementObjectKind.UserSpot
                    or ZLinkPlacementObjectKind.InstanceSpot
            && !string.IsNullOrWhiteSpace(spotType.StableType);
    }

    private static bool IsAllocationCapacityValid(
        ZLinkPlacementObjectKind objectKind,
        string stableType,
        ZLinkCapacityVector capacity
    )
    {
        if (!IsCapacityVectorValid(capacity))
            return false;
        return objectKind switch
        {
            ZLinkPlacementObjectKind.Actor => capacity.Actors == 1
                && capacity.Spots == 0
                && capacity.SpotType is null,
            ZLinkPlacementObjectKind.UserSpot or ZLinkPlacementObjectKind.InstanceSpot =>
                capacity.Actors == 0
                    && capacity.Spots == 1
                    && capacity.SpotType is { Count: 1 } spotType
                    && spotType.ObjectKind == objectKind
                    && string.Equals(spotType.StableType, stableType, StringComparison.Ordinal),
            _ => false,
        };
    }

    internal ValueTask<(long Pending, long Active)> GetPlacementCapacityUsageAsync(
        ZLinkMeshNodeDescriptorKey descriptor,
        ZLinkPlacementObjectKind objectKind,
        string stableType
    )
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stableType);
        var key = new PlacementCapacityKey(descriptor, objectKind, stableType);
        return _lane.RunAsync<(long Pending, long Active)>(() =>
        {
            return (
                _pendingPlacementCapacity.GetValueOrDefault(key),
                _activePlacementCapacity.GetValueOrDefault(key)
            );
        });
    }

    private void MoveAuthorityAllocationCapacity(
        ZLinkPlacementAllocation source,
        ZLinkPlacementAllocation target
    )
    {
        AdjustAllocationCapacity(_activePlacementCapacity, source, -1);
        AdjustAllocationCapacity(_activePlacementCapacity, target, 1);
    }

    private void AdjustAllocationCapacity(
        Dictionary<PlacementCapacityKey, long> counters,
        ZLinkPlacementAllocation allocation,
        int multiplier
    )
    {
        if (allocation.Capacity.Actors != 0)
            AdjustPlacementCapacity(
                counters,
                PlacementCapacityKey.From(allocation),
                checked((long)allocation.Capacity.Actors * multiplier)
            );
        if (allocation.Capacity.SpotType is { } spotType)
            AdjustPlacementCapacity(
                counters,
                new PlacementCapacityKey(
                    allocation.Descriptor,
                    spotType.ObjectKind,
                    spotType.StableType
                ),
                checked((long)spotType.Count * multiplier)
            );
    }

    private void AdjustPlacementCapacity(
        Dictionary<PlacementCapacityKey, long> counters,
        PlacementCapacityKey key,
        long delta
    )
    {
        var next = checked(counters.GetValueOrDefault(key) + delta);
        if (next < 0)
            throw new InvalidOperationException(
                "The in-memory placement capacity counter underflowed."
            );
        if (next == 0)
            counters.Remove(key);
        else
            counters[key] = next;

        var encoded = ZLinkLocationKeyCodec.EncodeMeshNodeKey(key.Descriptor);
        if (_meshNodes.Rows.TryGetValue(encoded, out var descriptor))
            _meshNodes.Rows[encoded] = WithCurrentPlacementCapacity(descriptor);
    }

    private static bool AggregateRequestsEqual(
        ZLinkAggregatePrepareRequest left,
        ZLinkAggregatePrepareRequest right
    )
    {
        if (
            left.AggregateId != right.AggregateId
            || left.AggregateGeneration != right.AggregateGeneration
            || left.TargetOwner != right.TargetOwner
            || left.TargetDescriptor != right.TargetDescriptor
            || left.TargetDescriptorLifecycleGeneration != right.TargetDescriptorLifecycleGeneration
            || left.Capacity != right.Capacity
            || left.AllowPreparingTarget != right.AllowPreparingTarget
            || !left.InventoryDigest.Span.SequenceEqual(right.InventoryDigest.Span)
            || left.Participants.Count != right.Participants.Count
        )
            return false;

        for (var index = 0; index < left.Participants.Count; index++)
        {
            var leftParticipant = left.Participants[index];
            var rightParticipant = right.Participants[index];
            if (
                leftParticipant.Key != rightParticipant.Key
                || !string.Equals(
                    leftParticipant.ExpectedStoreVersion,
                    rightParticipant.ExpectedStoreVersion,
                    StringComparison.Ordinal
                )
                || leftParticipant.OwnerTransition != rightParticipant.OwnerTransition
                || !leftParticipant.AuthorityPayload.Span.SequenceEqual(
                    rightParticipant.AuthorityPayload.Span
                )
                || !leftParticipant.MembershipMutation.Span.SequenceEqual(
                    rightParticipant.MembershipMutation.Span
                )
            )
                return false;
        }

        return true;
    }

    private static ZLinkAggregatePrepareRequest CloneAggregateRequest(
        ZLinkAggregatePrepareRequest request
    ) =>
        request with
        {
            Participants = request
                .Participants.Select(static participant =>
                    participant with
                    {
                        AuthorityPayload = participant.AuthorityPayload.ToArray(),
                        MembershipMutation = participant.MembershipMutation.ToArray(),
                    }
                )
                .ToArray(),
            InventoryDigest = request.InventoryDigest.ToArray(),
        };

    private static void ValidateAuthorityKey(ZLinkAuthorityKey key) =>
        ArgumentException.ThrowIfNullOrWhiteSpace(key.Value);

    private static void ValidateAuthorityPayload(ReadOnlyMemory<byte> payload)
    {
        if (payload.Length > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes)
            throw new ArgumentOutOfRangeException(nameof(payload));
    }

    private static void ValidateReservationRequest(ZLinkObjectReservationRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        ValidateAuthorityKey(request.Key);
        ArgumentException.ThrowIfNullOrWhiteSpace(request.StableType);
        request.ValidateCreationContent();
        if (
            request.CreatingPayload.Length
                > ZLinkCanonicalRelocationAuthorityStateCodec.MaximumPayloadBytes
            || !IsAllocationCapacityValid(request.ObjectKind, request.StableType, request.Capacity)
            || request.TargetNodeLifecycleGeneration == 0
            || request.TargetOwner.LeaseGeneration <= 0
        )
            throw new ArgumentOutOfRangeException(nameof(request));
    }

    private static ZLinkCreationTerminalPublication GetTerminalPublication(
        ZLinkObjectCreationCompletion completion
    ) =>
        completion switch
        {
            ZLinkObjectCreationCompletion.Created created => created.Terminal,
            ZLinkObjectCreationCompletion.Rejected rejected => rejected.Terminal,
            ZLinkObjectCreationCompletion.Failed failed => failed.Terminal,
            _ => throw new ArgumentOutOfRangeException(nameof(completion)),
        };

    private static void ValidateTerminalPublication(
        ZLinkObjectReservation reservation,
        ZLinkCreationTerminalPublication publication
    )
    {
        ArgumentNullException.ThrowIfNull(publication);
        ValidateCreationOperation(publication.Operation);
        if (
            publication.TerminalEnvelope.Length
            > (int)ServiceWireValidator.BOUNDS.creationTerminalEnvelopeBytes
        )
            throw new ArgumentException(
                "The creation terminal publication does not match its reservation.",
                nameof(publication)
            );
    }

    private static void ValidateCreationOperation(ZLinkCreationOperationId operation)
    {
        if (
            operation.SourceNodeRid.IsEmpty
            || operation.SourceNodeGeneration == 0
            || (operation.OperationIdHigh == 0 && operation.OperationIdLow == 0)
        )
            throw new ArgumentOutOfRangeException(nameof(operation));
    }

    private void RemoveExpiredCreationTerminals(DateTimeOffset now)
    {
        foreach (
            var operation in _creationTerminals
                .Where(pair => pair.Value.ExpiresAt <= now)
                .Select(static pair => pair.Key)
                .ToArray()
        )
            _creationTerminals.Remove(operation);
    }

    private static void ValidateAggregateRequest(ZLinkAggregatePrepareRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (
            request.AggregateId == Guid.Empty
            || request.AggregateGeneration is 0 or > long.MaxValue
            || request.Participants.Count < 1
            || request.InventoryDigest.Length != 32
            || request.TargetDescriptorLifecycleGeneration == 0
            || request.Participants.Any(static participant =>
                participant.OwnerTransition
                    is not (
                        ZLinkAuthorityGenerationTransition.Preserve
                        or ZLinkAuthorityGenerationTransition.NewOwner
                    )
            )
            || !IsAggregateCapacityValid(request)
            || request.TargetOwner.LeaseGeneration <= 0
        )
            throw new ArgumentOutOfRangeException(nameof(request));
        if (
            request
                .Participants.Select(static value => value.Key.Value)
                .Distinct(StringComparer.Ordinal)
                .Count() != request.Participants.Count
        )
            throw new ArgumentException(
                "Aggregate participant keys must be unique.",
                nameof(request)
            );
        if (
            !request
                .Participants.Select(static value => value.Key.Value)
                .SequenceEqual(
                    request
                        .Participants.Select(static value => value.Key.Value)
                        .OrderBy(static value => value, StringComparer.Ordinal),
                    StringComparer.Ordinal
                )
        )
            throw new ArgumentException(
                "Aggregate participant keys must be canonically sorted.",
                nameof(request)
            );
    }

    private static bool IsAggregateCapacityValid(ZLinkAggregatePrepareRequest request)
    {
        var preservesOwner = request.Participants.All(static participant =>
            participant.OwnerTransition == ZLinkAuthorityGenerationTransition.Preserve
        );
        var hasNoCapacityDelta =
            request.Capacity.Actors == 0
            && request.Capacity.Spots == 0
            && request.Capacity.SpotType is null;
        return preservesOwner
            ? hasNoCapacityDelta
                && request.Participants.All(static participant =>
                    participant.MembershipMutation.IsEmpty
                )
            : !hasNoCapacityDelta && IsCapacityVectorValid(request.Capacity);
    }

    private static bool CanIncrement(long value) => value < long.MaxValue;

    private static long Next(ref long value) => checked(++value);

    private sealed record AuthorityScan(
        IReadOnlyList<ZLinkAuthorityEntry> Items,
        DateTimeOffset ExpiresAt
    );

    private sealed class ReservationState(
        ZLinkObjectReservation reservation,
        ReservationStatus status
    )
    {
        internal ZLinkObjectReservation Reservation { get; } = reservation;
        internal ReservationStatus Status { get; set; } = status;
        internal ZLinkAuthoritySnapshot? Snapshot { get; set; }
        internal ZLinkCreationTerminalRecord? Terminal { get; set; }
    }

    private sealed class AggregateState(
        ZLinkAggregatePrepareRequest request,
        AggregateStatus status,
        IReadOnlyDictionary<ZLinkAuthorityKey, ulong> targetAuthorityOwnerGenerations
    )
    {
        internal ZLinkAggregatePrepareRequest Request { get; } = request;
        internal AggregateStatus Status { get; set; } = status;
        internal IReadOnlyDictionary<
            ZLinkAuthorityKey,
            ulong
        > TargetAuthorityOwnerGenerations { get; } = targetAuthorityOwnerGenerations;
    }

    private readonly record struct PlacementCapacityKey(
        ZLinkMeshNodeDescriptorKey Descriptor,
        ZLinkPlacementObjectKind ObjectKind,
        string StableType
    )
    {
        internal static PlacementCapacityKey From(ZLinkPlacementAllocation allocation) =>
            new(allocation.Descriptor, allocation.ObjectKind, allocation.StableType);
    }

    private enum ReservationStatus
    {
        Reserved,
        Created,
        Rejected,
        Failed,
        Aborted,
    }

    private enum AggregateStatus
    {
        Prepared,
        Committed,
        Aborted,
    }
}
