package systems.zlink.framework.runtime.locations;

import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.ZLinkStoreCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreMutation;
import systems.zlink.framework.locationprovider.ZLinkStoreVersion;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityRestore;
import systems.zlink.framework.runtime.internal.locations.ZLinkPendingObjectCreation;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Predicate;
import java.util.function.Supplier;

final class ZLinkInMemoryAuthorityStore {
    private final ZLinkStateLane stateLane;
    private final Clock clock;
    private final Predicate<ZLinkLocationOwnerToken> ownerLeaseIsLive;
    private final ZLinkOwnerLeaseWaitTracker ownerLeaseWait;
    private final DescriptorLookup descriptorLookup;
    private final Map<String, byte[]> creationRequests = new HashMap<>();
    private final Map<String, Row> rows = new HashMap<>();
    private final Map<String, ReservationState> reservations = new HashMap<>();
    private final Map<ZLinkCreationOperationIdentity, ZLinkCreationOperationTerminal>
            creationTerminals = new HashMap<>();
    private final Map<systems.zlink.framework.locationprovider.ZLinkStoreKey, Reply>
            relocationReplies = new HashMap<>();
    private final Map<UUID, AggregateState> aggregates = new HashMap<>();
    private final Map<String, byte[]> membershipMutations = new HashMap<>();
    private final Map<ZLinkCapacityCounters.Identity, CapacityCounter> capacityCounters =
            new HashMap<>();
    private long revision;
    private long objectGeneration;
    private long authorityOwnerGeneration;

    ZLinkInMemoryAuthorityStore(Clock clock, Predicate<ZLinkLocationOwnerToken> ownerLeaseIsLive) {
        this(
                new ZLinkStateLane(),
                clock,
                ownerLeaseIsLive,
                (key, generation, owner) -> null,
                new ZLinkOwnerLeaseWaitTracker(System::nanoTime, java.time.Duration.ZERO));
    }

    ZLinkInMemoryAuthorityStore(
            Clock clock,
            Predicate<ZLinkLocationOwnerToken> ownerLeaseIsLive,
            DescriptorLookup descriptorLookup) {
        this(
                new ZLinkStateLane(),
                clock,
                ownerLeaseIsLive,
                descriptorLookup,
                new ZLinkOwnerLeaseWaitTracker(System::nanoTime, java.time.Duration.ZERO));
    }

    ZLinkInMemoryAuthorityStore(
            ZLinkStateLane stateLane,
            Clock clock,
            Predicate<ZLinkLocationOwnerToken> ownerLeaseIsLive,
            DescriptorLookup descriptorLookup,
            ZLinkOwnerLeaseWaitTracker ownerLeaseWait) {
        this.stateLane = stateLane;
        this.clock = clock;
        this.ownerLeaseIsLive = ownerLeaseIsLive;
        this.descriptorLookup = descriptorLookup;
        this.ownerLeaseWait = ownerLeaseWait;
    }

    public CompletionStage<ZLinkAuthorityReadResult> read(
            String key, ZLinkStoreCancellation cancellation) {
        return stateLane.runNowOrQueue(
                () -> {
                    Instant now = clock.instant();
                    Row row = rows.get(key);
                    return row == null ? new ZLinkAuthorityMissing(now) : snapshot(key, row, now);
                });
    }

    CompletionStage<Long> removeAllByOwner(ZLinkLocationOwnerToken owner) {
        return inStateLane(
                () -> {
                    long removed = 0;
                    var iterator = rows.entrySet().iterator();
                    while (iterator.hasNext()) {
                        var entry = iterator.next();
                        var row = entry.getValue();
                        if (!row.owner.equals(owner)
                                || scanSnapshot(entry.getKey(), row, clock.instant()) == null)
                            continue;
                        if (row.allocation.state() == ZLinkPlacementAllocationState.ACTIVE)
                            adjustActive(row.allocation, row.allocation.capacityBundle(), -1);
                        else adjustPending(row.allocation, row.allocation.capacityBundle(), -1);
                        var reservation = reservations.get(entry.getKey());
                        if (reservation != null
                                && pendingReservationMatches(row, reservation.reservation)) {
                            removeCreationRequest(row.allocation, reservation);
                        }
                        iterator.remove();
                        removed++;
                    }
                    return completed(removed);
                });
    }

    public CompletionStage<ZLinkAuthorityWriteResult> compareExchange(
            String key,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            ZLinkStoreCancellation cancellation) {
        return stateLane.runNowOrQueue(
                () -> compareExchangeOnLane(key, expectation, mutation, cancellation));
    }

    private ZLinkAuthorityWriteResult compareExchangeOnLane(
            String key,
            ZLinkAuthorityExpectation expectation,
            ZLinkAuthorityMutation mutation,
            ZLinkStoreCancellation cancellation) {
        Instant now = clock.instant();
        Row current = rows.get(key);
        if (current == null) {
            return new ZLinkAuthorityConflict(new ZLinkAuthorityMissing(now));
        }
        var currentSnapshot = snapshot(key, current, now);
        if (!matches(current, expectation)) {
            return new ZLinkAuthorityConflict(currentSnapshot);
        }
        if (current.allocation.state() != ZLinkPlacementAllocationState.ACTIVE
                || (!(mutation instanceof ZLinkAuthorityRestore)
                        && !(mutation instanceof ZLinkAuthorityNewOwner)
                        && !(mutation instanceof ZLinkAuthorityPut preserve
                                && preserve.preserved() != null)
                        && !ownerLeaseIsLive.test(current.owner))) {
            return new ZLinkAuthorityConflict(currentSnapshot, ZLinkFrameworkErrorKind.UNAVAILABLE);
        }
        if (mutation instanceof ZLinkAuthorityPut put
                && put.relocation() != null
                && put.relocation().prepared()) {
            var aggregate = preparedAggregate(key);
            if (aggregate != null) {
                var request = aggregate.request;
                int representativeIndex = request.representativeIndex();
                var representative = request.participants().get(representativeIndex);
                var relocation = preparedRelocation(representative, current);
                if (!put.replaceRelocation()
                        || put.preserved() != null
                        || !representative.authorityKey().equals(key)
                        || relocation == null
                        || !relocation.relocationId().equals(request.aggregateId())
                        || !relocation.permitsAttemptReplacement(put.relocation())
                        || !Arrays.equals(current.payload, put.payload())) {
                    return new ZLinkAuthorityConflict(currentSnapshot);
                }
                var participants = new ArrayList<>(request.participants());
                participants.set(
                        representativeIndex, representative.withRelocation(put.relocation()));
                var updated =
                        new ZLinkAggregatePrepareRequest(
                                request.aggregateId(),
                                request.aggregateGeneration(),
                                participants,
                                request.inventoryDigest(),
                                request.targetDescriptor(),
                                request.targetDescriptorLifecycleGeneration(),
                                request.capacityBundle(),
                                request.targetOwner());
                long targetOwnerGeneration = authorityOwnerGeneration;
                for (int index = 0; index <= representativeIndex; index++) {
                    if (updated.participants().get(index).ownerTransition()
                            == ZLinkAuthorityGenerationTransition.NEW_OWNER) {
                        targetOwnerGeneration++;
                    }
                }
                validateMarkedAuthority(
                        current,
                        updated,
                        representativeIndex,
                        representative.ownerTransition()
                                        == ZLinkAuthorityGenerationTransition.NEW_OWNER
                                ? targetOwnerGeneration
                                : current.authorityOwnerGeneration);
                aggregate.request = updated;
                return stored(current, now);
            }
            if (current.relocation != null
                    && current.relocation.prepared()
                    && !current.relocation.permitsAttemptReplacement(put.relocation())) {
                return new ZLinkAuthorityConflict(currentSnapshot);
            }
        }
        if (mutation instanceof ZLinkAuthorityPut preserve && preserve.preserved() != null) {
            var descriptor =
                    descriptorLookup.find(
                            current.allocation.descriptor(),
                            current.allocation.descriptorLifecycleGeneration(),
                            preserve.replacementOwner());
            if (current.relocation != null
                    || participantIsPrepared(key)
                    || !preserve.matchesPreserved(currentSnapshot)
                    || !currentSnapshot.steadyReady()
                    || !preserve.replacementOwner().ownerId().equals(current.owner.ownerId())
                    || preserve.replacementOwner().leaseGeneration()
                            == current.owner.leaseGeneration()
                    || descriptor == null
                    || descriptor.lifecycleGeneration()
                            != current.allocation.descriptorLifecycleGeneration()
                    || !descriptor.ownerId().equals(current.owner.ownerId())
                    || !ownerLeaseIsLive.test(preserve.replacementOwner()))
                return new ZLinkAuthorityConflict(currentSnapshot);
            if (revision == Long.MAX_VALUE) return new ZLinkAuthorityGenerationExhausted();
            Row stored =
                    new Row(
                            Long.toString(revision + 1),
                            preserve.payload(),
                            current.objectGeneration,
                            current.authorityOwnerGeneration,
                            preserve.replacementOwner(),
                            current.allocation);
            stored.validate(null);
            revision++;
            rows.put(key, stored);
            return stored(stored, now);
        }
        if (mutation instanceof ZLinkAuthorityNewOwner move) {
            return moveStandaloneActor(key, current, currentSnapshot, move, now);
        }
        if (mutation instanceof ZLinkAuthorityDelete) {
            adjustActive(current.allocation, current.allocation.capacityBundle(), -1);
            rows.remove(key);
            return new ZLinkAuthorityDeleted(nextVersion(), now);
        }
        if (mutation instanceof ZLinkAuthorityRestore restore) {
            if (!current.owner.equals(restore.expectedOwner())) {
                return new ZLinkAuthorityConflict(currentSnapshot);
            }
            var membershipFailure = spotMembershipFailure(current.payload, restore.payload(), null);
            if (membershipFailure != null)
                return new ZLinkAuthorityConflict(currentSnapshot, membershipFailure);
            if (revision == Long.MAX_VALUE) {
                return new ZLinkAuthorityGenerationExhausted();
            }
            Row stored =
                    new Row(
                            Long.toString(revision + 1),
                            restore.payload(),
                            current.objectGeneration,
                            current.authorityOwnerGeneration,
                            current.owner,
                            current.allocation,
                            current.relocation);
            stored.validate(null);
            revision++;
            rows.put(key, stored);
            return stored(stored, now);
        }
        byte[] reincarnatePayload = ZLinkAuthorityMutation.reincarnatePayload(mutation);
        var membershipFailure =
                spotMembershipFailure(
                        current.payload,
                        reincarnatePayload != null
                                ? reincarnatePayload
                                : ((ZLinkAuthorityPut) mutation).payload(),
                        null);
        if (membershipFailure != null)
            return new ZLinkAuthorityConflict(currentSnapshot, membershipFailure);
        if (revision == Long.MAX_VALUE
                || (reincarnatePayload != null
                        && (objectGeneration == Long.MAX_VALUE
                                || authorityOwnerGeneration == Long.MAX_VALUE))) {
            return new ZLinkAuthorityGenerationExhausted();
        }
        Row stored =
                new Row(
                        Long.toString(revision + 1),
                        reincarnatePayload != null
                                ? reincarnatePayload
                                : ((ZLinkAuthorityPut) mutation).payload(),
                        reincarnatePayload != null
                                ? objectGeneration + 1
                                : current.objectGeneration,
                        reincarnatePayload != null
                                ? authorityOwnerGeneration + 1
                                : current.authorityOwnerGeneration,
                        current.owner,
                        current.allocation,
                        reincarnatePayload != null
                                ? null
                                : ((ZLinkAuthorityPut) mutation).replaceRelocation()
                                        ? ((ZLinkAuthorityPut) mutation).relocation()
                                        : current.relocation);
        stored.validate(null);
        revision++;
        if (reincarnatePayload != null) {
            objectGeneration++;
            authorityOwnerGeneration++;
        }
        rows.put(key, stored);
        return stored(stored, now);
    }

    public CompletionStage<ZLinkAuthorityScanResult> list(
            String prefix,
            Optional<ZLinkAuthorityScanCursor> cursor,
            int limit,
            ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    if (limit <= 0) {
                        throw new IllegalArgumentException("authority scan limit must be positive");
                    }
                    int offset = cursor.map(value -> Integer.parseInt(value.encoded())).orElse(0);
                    List<Map.Entry<String, Row>> ordered =
                            rows.entrySet().stream()
                                    .filter(entry -> entry.getKey().startsWith(prefix))
                                    .sorted(Map.Entry.comparingByKey())
                                    .toList();
                    List<ZLinkAuthorityEntry> items = new ArrayList<>();
                    Instant now = clock.instant();
                    int next = offset;
                    while (next < ordered.size() && items.size() < limit) {
                        var entry = ordered.get(next++);
                        var snapshot = scanSnapshot(entry.getKey(), entry.getValue(), now);
                        if (snapshot != null) {
                            items.add(new ZLinkAuthorityEntry(entry.getKey(), snapshot));
                        }
                    }
                    return completed(
                            new ZLinkAuthorityPage(
                                    items,
                                    next < ordered.size()
                                            ? Optional.of(
                                                    new ZLinkAuthorityScanCursor(
                                                            Integer.toString(next)))
                                            : Optional.empty()));
                });
    }

    private ZLinkFrameworkErrorKind spotMembershipFailure(
            byte[] previousPayload, byte[] payload, AggregateState owningAggregate) {
        return spotMembershipFailure(previousPayload, payload, owningAggregate, null, null);
    }

    private ZLinkFrameworkErrorKind spotMembershipFailure(
            byte[] previousPayload,
            byte[] payload,
            AggregateState owningAggregate,
            Set<String> authorities,
            Map<String, ZLinkLocationOwnerToken> owners) {
        var actor = new ZLinkActorAuthorityPayloadCodec().decode(payload);
        if (actor.isEmpty()) return null;
        var membership = actor.get();
        var previous = new ZLinkActorAuthorityPayloadCodec().decode(previousPayload);
        if (previous.isPresent()
                && previous.get().state() == ZLinkActorAuthorityPayloadCodec.State.READY
                && previous.get().currentSpotKind() == membership.currentSpotKind()
                && previous.get().currentSpotId().equals(membership.currentSpotId())
                && previous.get().currentSpotGeneration() == membership.currentSpotGeneration())
            return null;
        if (owningAggregate == null
                && participantIsPrepared(ZLinkAuthorityKeyCodec.actor(membership.actorId())))
            return ZLinkFrameworkErrorKind.UNAVAILABLE;
        if (membership.currentSpotKind()
                != systems.zlink.framework.spots.ZLinkSpotKind.USER.value()) return null;
        String targetKey = ZLinkAuthorityKeyCodec.spot(membership.currentSpotId());
        Row target = rows.get(targetKey);
        if (target == null) return ZLinkFrameworkErrorKind.NOT_FOUND;
        if (target.objectGeneration != membership.currentSpotGeneration()
                || !ownerLeaseIsLive.test(target.owner)
                || participantIsPrepared(ZLinkAuthorityKeyCodec.spot(membership.currentSpotId())))
            return ZLinkFrameworkErrorKind.UNAVAILABLE;
        if (authorities != null) {
            authorities.add(targetKey);
            owners.put(target.owner.ownerId(), target.owner);
        }
        var spot = snapshot(targetKey, target, clock.instant()).decodedAuthority().spot();
        return spot.user().isPresent()
                        && spot.spotId().equals(membership.currentSpotId())
                        && spot.state() == ZLinkServiceAuthorityPayloadCodec.State.READY
                ? null
                : ZLinkFrameworkErrorKind.UNAVAILABLE;
    }

    CompletionStage<Boolean> cleanupDiscarded(
            String key,
            ZLinkAuthoritySnapshot discarded,
            ZLinkLocationOwnerToken currentOwner,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(discarded, "discarded");
        Objects.requireNonNull(currentOwner, "currentOwner");
        if (!currentOwner.ownerId().equals(discarded.ownerId()))
            throw new IllegalArgumentException("Discard cleanup requires the same owner identity");
        return stateLane.runNowOrQueue(
                () -> {
                    if (cancellation.isCancellationRequested())
                        throw new java.util.concurrent.CancellationException();
                    Row current = rows.get(key);
                    if (current == null) return true;
                    var authority = snapshot(key, current, clock.instant());
                    if (!discarded.sameIncarnation(authority)) return true;
                    return releaseEndedReservationOnLane(
                            key, current, authority, null, currentOwner);
                });
    }

    CompletionStage<Boolean> releaseEndedReservation(
            String key, String expectedStoreVersion, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    Row current = rows.get(key);
                    return completed(
                            current != null
                                    && current.storeVersion.equals(expectedStoreVersion)
                                    && releaseEndedReservationOnLane(key, current));
                });
    }

    private boolean releaseEndedReservationOnLane(String key, Row current) {
        return releaseEndedReservationOnLane(key, current, null);
    }

    CompletionStage<Boolean> releaseEndedReservation(
            ZLinkObjectReservationRequest request,
            String expectedStoreVersion,
            ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    Row current = rows.get(request.authorityKey());
                    return completed(
                            current != null
                                    && current.storeVersion.equals(expectedStoreVersion)
                                    && current.allocation.objectKind() == request.objectKind()
                                    && current.allocation.stableType().equals(request.stableType())
                                    && releaseEndedReservationOnLane(
                                            request.authorityKey(), current, request));
                });
    }

    private boolean releaseEndedReservationOnLane(
            String key, Row current, ZLinkObjectReservationRequest request) {
        return releaseEndedReservationOnLane(
                key, current, snapshot(key, current, clock.instant()), request, null);
    }

    private boolean releaseEndedReservationOnLane(
            String key,
            Row current,
            ZLinkAuthoritySnapshot authority,
            ZLinkObjectReservationRequest request,
            ZLinkLocationOwnerToken discardedOwner) {
        boolean discarded = discardedOwner != null;
        boolean active = current.allocation.state() == ZLinkPlacementAllocationState.ACTIVE;
        boolean actorClosing = authority.actorClosing();
        if ((active && request == null && !discarded && !actorClosing)
                || (!active && discarded)
                || (!active
                        && (current.relocation != null
                                || participantIsPrepared(key)
                                || !Arrays.equals(
                                        current.payload,
                                        ZLinkCanonicalRelocationAuthorityStateCodec
                                                .applicationPayloadOrOriginal(current.payload)))))
            return false;
        boolean ownerLive = ownerLeaseIsLive.test(current.owner);
        boolean authorityOwnerWaiting = false;
        if (active && !ownerLive) {
            boolean steadyReady = !participantIsPrepared(key) && authority.steadyReady();
            authorityOwnerWaiting =
                    (discarded || steadyReady) && ownerLeaseWait.shouldWait(current.owner);
        }
        var descriptor =
                descriptorLookup.find(
                        current.allocation.descriptor(),
                        current.allocation.descriptorLifecycleGeneration(),
                        current.owner);
        List<String> members = List.of();
        boolean ownerLeaseReleaseBlocked = authorityOwnerWaiting;
        if (active) {
            if (ownerLive && (!discarded || !discardedOwner.equals(current.owner))) return false;
            if (current.relocation != null
                    || participantIsPrepared(key)
                    || !Arrays.equals(
                            current.payload,
                            ZLinkCanonicalRelocationAuthorityStateCodec
                                    .applicationPayloadOrOriginal(current.payload)))
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Ended authority requires relocation recovery");
            if (!discarded && !actorClosing) {
                var target = request.targetDescriptor();
                var targetDescriptor =
                        target.equals(current.allocation.descriptor())
                                ? descriptor
                                : descriptorLookup.find(
                                        target,
                                        request.targetDescriptorLifecycleGeneration(),
                                        request.targetOwner());
                ZLinkAuthorityCleanup.requireDisabledCreationPolicy(request, targetDescriptor);
            }
            if (current.allocation.objectKind() != ZLinkPlacementObjectKind.ACTOR) {
                var spot = authority.decodedAuthority().spot();
                if (!discarded
                        && (spot.state() != ZLinkServiceAuthorityPayloadCodec.State.READY
                                || spot.activationRecoveryState().isPresent())) {
                    throw new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            "Ended Spot authority is not reclaimable");
                }
                if (spot.user().isPresent()) {
                    var endedMembers =
                            endedSpotMembers(
                                    key,
                                    current,
                                    spot.spotId(),
                                    discarded ? null : request.targetDescriptor());
                    if (discarded && !endedMembers.members().isEmpty()) return false;
                    members = endedMembers.members();
                    ownerLeaseReleaseBlocked |= endedMembers.ownerLeaseReleaseBlocked();
                }
            }
            if (ownerLeaseReleaseBlocked && discarded) return false;
            if (ownerLeaseReleaseBlocked)
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "Owner lease is within its authority release wait");
        } else if (ownerLive
                && descriptor != null
                && descriptor.lifecycleGeneration()
                        == current.allocation.descriptorLifecycleGeneration()) return false;
        if (discarded && ownerLive) {
            var result =
                    compareExchangeOnLane(
                            key,
                            new ZLinkAuthorityExpectFound(current.storeVersion),
                            new ZLinkAuthorityDelete(),
                            () -> false);
            return result instanceof ZLinkAuthorityDeleted;
        }
        if (active) adjustActive(current.allocation, current.allocation.capacityBundle(), -1);
        else adjustPending(current.allocation, current.allocation.capacityBundle(), -1);
        var reservation = reservations.remove(key);
        if (reservation != null && !active) {
            reservation.state = State.ABORTED;
            removeCreationRequest(current.allocation, reservation);
        }
        rows.remove(key);
        for (String memberKey : members) {
            Row member = rows.remove(memberKey);
            adjustActive(member.allocation, member.allocation.capacityBundle(), -1);
            reservations.remove(memberKey);
        }
        return true;
    }

    /**
     * Every Actor membership of the old User Spot incarnation must belong to an ended-owner member
     * (location runtime §6.1): steady Ready, activated, outside any aggregate, and with an invalid
     * owner lease. The release must fit one provider batch; the key set mirrors the provider
     * repository batch (authority, owner lease, descriptor and capacity records).
     */
    private record EndedSpotMembers(List<String> members, boolean ownerLeaseReleaseBlocked) {}

    private EndedSpotMembers endedSpotMembers(
            String spotKey, Row spot, String spotId, ZLinkMeshNodeDescriptorKey creationTarget) {
        List<String> members = new ArrayList<>();
        Set<String> batchKeys = new HashSet<>();
        boolean ownerLeaseReleaseBlocked = false;
        batchKeys.add("authority:" + spotKey);
        batchKeys.add("owner:" + spot.owner.ownerId());
        batchKeys.add("descriptor:" + spot.allocation.descriptor());
        if (creationTarget != null) batchKeys.add("descriptor:" + creationTarget);
        batchKeys.add("capacity:" + spot.allocation.descriptor());
        for (var entry : rows.entrySet()) {
            Row row = entry.getValue();
            if (row.allocation.objectKind() != ZLinkPlacementObjectKind.ACTOR) continue;
            var authority = snapshot(entry.getKey(), row, clock.instant());
            var actor = authority.decodedAuthority().actor();
            if (actor.currentSpotKind() != systems.zlink.framework.spots.ZLinkSpotKind.USER.value()
                    || !actor.currentSpotId().equals(spotId)
                    || actor.currentSpotGeneration() != spot.objectGeneration) continue;
            if (creationTarget == null) return new EndedSpotMembers(List.of(entry.getKey()), false);
            if (row.relocation != null
                    || participantIsPrepared(entry.getKey())
                    || !authority.steadyReady())
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "User Spot still has a relocating or unactivated member");
            ownerLeaseReleaseBlocked |=
                    ownerLeaseIsLive.test(row.owner) || ownerLeaseWait.shouldWait(row.owner);
            members.add(entry.getKey());
            batchKeys.add("authority:" + entry.getKey());
            batchKeys.add("owner:" + row.owner.ownerId());
            batchKeys.add("capacity:" + row.allocation.descriptor());
        }
        if (batchKeys.size() > ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS)
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "User Spot member release exceeds one Location Store batch");
        return new EndedSpotMembers(members, ownerLeaseReleaseBlocked);
    }

    public CompletionStage<ZLinkObjectReserveResult> reserve(
            ZLinkObjectReservationRequest request, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    Instant now = clock.instant();
                    String key = request.authorityKey();
                    Row current = rows.get(key);
                    if (current != null
                            && (current.allocation.objectKind() != request.objectKind()
                                    || !current.allocation
                                            .stableType()
                                            .equals(request.stableType())))
                        return completed(new ZLinkObjectTypeMismatch(snapshot(key, current, now)));
                    if (current != null
                            && releaseEndedReservationOnLane(
                                    request.authorityKey(), current, request)) current = null;
                    if (current != null) {
                        if (current.allocation.state() == ZLinkPlacementAllocationState.PENDING) {
                            return completed(new ZLinkObjectConflict(snapshot(key, current, now)));
                        }
                        return completed(new ZLinkObjectAlreadyExists(snapshot(key, current, now)));
                    }
                    if (!ownerLeaseIsLive.test(request.targetOwner())) {
                        return completed(new ZLinkObjectConflict(new ZLinkAuthorityMissing(now)));
                    }
                    DescriptorAdmission admission =
                            descriptorAdmission(
                                    request.targetDescriptor(),
                                    request.targetDescriptorLifecycleGeneration(),
                                    request.targetOwner(),
                                    request.objectKind(),
                                    request.stableType(),
                                    request.capacityBundle());
                    if (admission == DescriptorAdmission.UNAVAILABLE) {
                        return completed(new ZLinkObjectConflict(new ZLinkAuthorityMissing(now)));
                    }
                    if (admission == DescriptorAdmission.CAPACITY_EXHAUSTED) {
                        return completed(new ZLinkPlacementCapacityExhausted());
                    }
                    if (objectGeneration == Long.MAX_VALUE
                            || authorityOwnerGeneration == Long.MAX_VALUE
                            || revision == Long.MAX_VALUE) {
                        return completed(new ZLinkObjectGenerationExhausted());
                    }
                    String reservationVersion = UUID.randomUUID().toString();
                    var pending = request.describeCreation(reservationVersion);
                    long nextGeneration = objectGeneration + 1;
                    long nextOwnerGeneration = authorityOwnerGeneration + 1;
                    String storeVersion = Long.toString(revision + 1);
                    ZLinkObjectReservation reservation =
                            new ZLinkObjectReservation(
                                    key,
                                    storeVersion,
                                    nextGeneration,
                                    nextOwnerGeneration,
                                    reservationVersion,
                                    request.targetDescriptor(),
                                    request.targetDescriptorLifecycleGeneration(),
                                    request.targetOwner());
                    var allocation =
                            new ZLinkPlacementAllocation(
                                    ZLinkPlacementAllocationState.PENDING,
                                    request.objectKind(),
                                    request.stableType(),
                                    request.targetDescriptor(),
                                    request.targetDescriptorLifecycleGeneration(),
                                    request.capacityBundle());
                    var row =
                            new Row(
                                    storeVersion,
                                    request.creatingPayload(),
                                    nextGeneration,
                                    nextOwnerGeneration,
                                    request.targetOwner(),
                                    allocation);
                    row.validate(pending);
                    revision++;
                    objectGeneration = nextGeneration;
                    authorityOwnerGeneration = nextOwnerGeneration;
                    rows.put(key, row);
                    adjustPending(allocation, request.capacityBundle(), 1);
                    if (allocation.objectKind() != ZLinkPlacementObjectKind.INSTANCE_SPOT) {
                        creationRequests.put(reservationVersion, request.creationRequest());
                    }
                    reservations.put(
                            request.authorityKey(),
                            new ReservationState(reservation, pending, State.PREPARED));
                    return completed(new ZLinkObjectReserved(reservation));
                });
    }

    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    return completed(commitLocked(reservation, readyPayload, null));
                });
    }

    public CompletionStage<ZLinkObjectCommitResult> commit(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        requireTerminal(reservation, terminal, ZLinkCreationTerminalState.CREATED);
        return inStateLane(
                () -> {
                    return completed(commitLocked(reservation, readyPayload, terminal));
                });
    }

    private ZLinkObjectCommitResult commitLocked(
            ZLinkObjectReservation reservation,
            byte[] readyPayload,
            ZLinkCreationOperationTerminal terminal) {
        if (terminal != null && activeTerminal(terminal.operation()) != null) {
            return terminalMatches(terminal)
                    ? ZLinkObjectCommitResult.ALREADY_COMMITTED
                    : ZLinkObjectCommitResult.STALE;
        }
        ReservationState state = reservations.get(reservation.authorityKey());
        if (!sameReservation(state, reservation)) {
            return terminalMatches(terminal)
                    ? ZLinkObjectCommitResult.ALREADY_COMMITTED
                    : ZLinkObjectCommitResult.STALE;
        }
        if (state.state == State.COMMITTED) {
            return terminal == null || terminalMatches(terminal)
                    ? ZLinkObjectCommitResult.ALREADY_COMMITTED
                    : ZLinkObjectCommitResult.STALE;
        }
        if (state.state == State.ABORTED) {
            return ZLinkObjectCommitResult.STALE;
        }
        if (!ownerLeaseIsLive.test(reservation.targetOwner())) {
            return ZLinkObjectCommitResult.STALE;
        }
        Row current = rows.get(reservation.authorityKey());
        if (!pendingReservationMatches(current, state.reservation)) {
            return ZLinkObjectCommitResult.STALE;
        }
        if (!descriptorIsCurrent(
                reservation.targetDescriptor(),
                reservation.targetDescriptorLifecycleGeneration(),
                reservation.targetOwner(),
                current.allocation.objectKind(),
                current.allocation.stableType())) {
            return ZLinkObjectCommitResult.STALE;
        }
        if (spotMembershipFailure(current.payload, readyPayload, null) != null)
            return ZLinkObjectCommitResult.STALE;
        if (!hasCounterRoom(revision, 1)) {
            return ZLinkObjectCommitResult.GENERATION_EXHAUSTED;
        }
        var ready =
                current.withPayloadAndAllocation(
                        Long.toString(revision + 1),
                        readyPayload,
                        withAllocationState(
                                current.allocation, ZLinkPlacementAllocationState.ACTIVE));
        ready.validate(null);
        revision++;
        rows.put(reservation.authorityKey(), ready);
        activateAllocation(current.allocation);
        removeCreationRequest(current.allocation, state);
        state.state = State.COMMITTED;
        if (terminal != null) {
            creationTerminals.put(terminal.operation(), terminal);
        }
        return ZLinkObjectCommitResult.COMMITTED;
    }

    public CompletionStage<ZLinkObjectRejectResult> reject(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        requireTerminal(reservation, terminal, ZLinkCreationTerminalState.REJECTED);
        return inStateLane(
                () -> {
                    if (activeTerminal(terminal.operation()) != null) {
                        return completed(
                                terminalMatches(terminal)
                                        ? ZLinkObjectRejectResult.ALREADY_REJECTED
                                        : ZLinkObjectRejectResult.STALE);
                    }
                    ReservationState state = reservations.get(reservation.authorityKey());
                    if (!sameReservation(state, reservation)) {
                        return completed(
                                terminalMatches(terminal)
                                        ? ZLinkObjectRejectResult.ALREADY_REJECTED
                                        : ZLinkObjectRejectResult.STALE);
                    }
                    if (state.state != State.PREPARED) {
                        return completed(ZLinkObjectRejectResult.STALE);
                    }
                    Row current = rows.get(reservation.authorityKey());
                    if (!pendingReservationMatches(current, state.reservation)) {
                        return completed(ZLinkObjectRejectResult.STALE);
                    }
                    if (!hasCounterRoom(revision, 1)) {
                        return completed(ZLinkObjectRejectResult.GENERATION_EXHAUSTED);
                    }
                    rows.remove(reservation.authorityKey());
                    adjustPending(current.allocation, current.allocation.capacityBundle(), -1);
                    removeCreationRequest(current.allocation, state);
                    state.state = State.ABORTED;
                    revision++;
                    creationTerminals.put(terminal.operation(), terminal);
                    return completed(ZLinkObjectRejectResult.REJECTED);
                });
    }

    public CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    ReservationState state = reservations.get(reservation.authorityKey());
                    if (!sameReservation(state, reservation)) {
                        return completed(ZLinkObjectAbortResult.STALE);
                    }
                    if (state.state == State.ABORTED) {
                        return completed(ZLinkObjectAbortResult.ALREADY_ABORTED);
                    }
                    if (state.state == State.COMMITTED) {
                        return completed(ZLinkObjectAbortResult.STALE);
                    }
                    Row current = rows.get(reservation.authorityKey());
                    if (!pendingReservationMatches(current, state.reservation)) {
                        return completed(ZLinkObjectAbortResult.STALE);
                    }
                    rows.remove(reservation.authorityKey());
                    adjustPending(current.allocation, current.allocation.capacityBundle(), -1);
                    removeCreationRequest(current.allocation, state);
                    state.state = State.ABORTED;
                    return completed(ZLinkObjectAbortResult.ABORTED);
                });
    }

    public CompletionStage<ZLinkObjectAbortResult> abort(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkStoreCancellation cancellation) {
        requireTerminal(reservation, terminal, ZLinkCreationTerminalState.FAILED);
        return inStateLane(
                () -> {
                    if (activeTerminal(terminal.operation()) != null) {
                        return completed(
                                terminalMatches(terminal)
                                        ? ZLinkObjectAbortResult.ALREADY_ABORTED
                                        : ZLinkObjectAbortResult.STALE);
                    }
                    ReservationState state = reservations.get(reservation.authorityKey());
                    if (!sameReservation(state, reservation)) {
                        return completed(
                                terminalMatches(terminal)
                                        ? ZLinkObjectAbortResult.ALREADY_ABORTED
                                        : ZLinkObjectAbortResult.STALE);
                    }
                    if (state.state == State.ABORTED) {
                        return completed(ZLinkObjectAbortResult.ALREADY_ABORTED);
                    }
                    if (state.state == State.COMMITTED) {
                        return completed(ZLinkObjectAbortResult.STALE);
                    }
                    Row current = rows.get(reservation.authorityKey());
                    if (!pendingReservationMatches(current, state.reservation)) {
                        return completed(ZLinkObjectAbortResult.STALE);
                    }
                    rows.remove(reservation.authorityKey());
                    adjustPending(current.allocation, current.allocation.capacityBundle(), -1);
                    removeCreationRequest(current.allocation, state);
                    state.state = State.ABORTED;
                    creationTerminals.put(terminal.operation(), terminal);
                    return completed(ZLinkObjectAbortResult.ABORTED);
                });
    }

    CompletionStage<Optional<byte[]>> readCreationRequest(
            String reservationId, ZLinkStoreCancellation cancellation) {
        return stateLane.runNowOrQueue(
                () -> {
                    if (cancellation.isCancellationRequested()) {
                        throw new java.util.concurrent.CancellationException();
                    }
                    return Optional.ofNullable(creationRequests.get(reservationId))
                            .map(byte[]::clone);
                });
    }

    private void removeCreationRequest(
            ZLinkPlacementAllocation allocation, ReservationState state) {
        if (allocation.objectKind() != ZLinkPlacementObjectKind.INSTANCE_SPOT) {
            creationRequests.remove(state.reservation.reservationVersion());
        }
    }

    public CompletionStage<ZLinkCreationTerminalReadResult> readCreationTerminal(
            ZLinkCreationOperationIdentity operation, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    ZLinkCreationOperationTerminal terminal = activeTerminal(operation);
                    if (terminal == null) {
                        return completed(new ZLinkCreationTerminalMissing());
                    }
                    return completed(new ZLinkCreationTerminalFound(terminal.terminalEnvelope()));
                });
    }

    private boolean terminalMatches(ZLinkCreationOperationTerminal terminal) {
        if (terminal == null) {
            return false;
        }
        ZLinkCreationOperationTerminal stored = activeTerminal(terminal.operation());
        return stored != null
                && stored.operation().equals(terminal.operation())
                && stored.reservation().equals(terminal.reservation())
                && stored.state() == terminal.state()
                && Arrays.equals(stored.terminalEnvelope(), terminal.terminalEnvelope())
                && stored.expiresAt().equals(terminal.expiresAt());
    }

    private ZLinkCreationOperationTerminal activeTerminal(
            ZLinkCreationOperationIdentity operation) {
        ZLinkCreationOperationTerminal terminal = creationTerminals.get(operation);
        if (terminal != null && !terminal.expiresAt().isAfter(clock.instant())) {
            creationTerminals.remove(operation);
            return null;
        }
        return terminal;
    }

    private void requireTerminal(
            ZLinkObjectReservation reservation,
            ZLinkCreationOperationTerminal terminal,
            ZLinkCreationTerminalState expectedState) {
        Objects.requireNonNull(terminal, "terminal");
        if (!reservation.equals(terminal.reservation())) {
            throw new IllegalArgumentException(
                    "terminal reservation must match the exact reservation");
        }
        if (terminal.state() != expectedState) {
            throw new IllegalArgumentException("terminal state must be " + expectedState);
        }
        if (!terminal.expiresAt().isAfter(clock.instant())) {
            throw new IllegalArgumentException(
                    "terminal expiresAt must be later than provider store time");
        }
    }

    private static boolean isEmptyMembership(byte[] membership) {
        return membership.length == 0 || Arrays.equals(membership, new byte[] {'[', ']'});
    }

    public CompletionStage<ZLinkAggregatePrepareResult> prepareAggregate(
            ZLinkAggregatePrepareRequest request, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    AggregateState existing = aggregates.get(request.aggregateId());
                    ZLinkAggregateFence fence =
                            new ZLinkAggregateFence(
                                    request.aggregateId(), request.aggregateGeneration());
                    if (existing != null) {
                        if (exactAggregateRequest(existing.request, request)) {
                            return completed(new ZLinkAggregateAlreadyPrepared(fence));
                        }
                        boolean nextCommittedGeneration =
                                existing.state == State.COMMITTED
                                        && existing.request.aggregateGeneration() != Long.MAX_VALUE
                                        && request.aggregateGeneration()
                                                == existing.request.aggregateGeneration() + 1;
                        if (!nextCommittedGeneration) {
                            return completed(
                                    existing.request.aggregateGeneration()
                                                    == request.aggregateGeneration()
                                            ? new ZLinkAggregateConflict()
                                            : new ZLinkAggregateStale());
                        }
                    }
                    if (!ownerLeaseIsLive.test(request.targetOwner())) {
                        return completed(new ZLinkAggregateConflict());
                    }
                    int ownerGenerationCount =
                            Math.toIntExact(
                                    request.participants().stream()
                                            .filter(
                                                    participant ->
                                                            participant.ownerTransition()
                                                                    == ZLinkAuthorityGenerationTransition
                                                                            .NEW_OWNER)
                                            .count());
                    if (ownerGenerationCount == 0
                            && request.participants().stream()
                                    .anyMatch(
                                            participant ->
                                                    !isEmptyMembership(
                                                            participant.membershipMutation()))) {
                        return completed(new ZLinkAggregateConflict());
                    }
                    if (!hasCounterRoom(authorityOwnerGeneration, ownerGenerationCount)
                            || !hasCounterRoom(revision, request.participants().size())) {
                        return completed(new ZLinkAggregateGenerationExhausted());
                    }
                    for (ZLinkAggregateParticipant participant : request.participants()) {
                        Row row = rows.get(participant.authorityKey());
                        if (row == null
                                || participantIsPrepared(participant.authorityKey())
                                || row.allocation.state() != ZLinkPlacementAllocationState.ACTIVE
                                || !row.storeVersion.equals(participant.casStoreVersion())
                                || (participant.ownerTransition()
                                                == ZLinkAuthorityGenerationTransition.NEW_OWNER
                                        && !targetSupportsAllocation(request, row.allocation))) {
                            return completed(new ZLinkAggregateConflict());
                        }
                    }
                    if (!aggregateBundleMatchesParticipants(request)
                            || descriptorAdmission(
                                            request.targetDescriptor(),
                                            request.targetDescriptorLifecycleGeneration(),
                                            request.targetOwner(),
                                            request.capacityBundle())
                                    != DescriptorAdmission.ACCEPTED) {
                        return completed(new ZLinkAggregateConflict());
                    }
                    validatePreparedAuthorities(request);
                    adjustPending(aggregateTargetAllocation(request), request.capacityBundle(), 1);
                    aggregates.put(
                            request.aggregateId(), new AggregateState(request, State.PREPARED));
                    return completed(new ZLinkAggregatePrepared(fence));
                });
    }

    private void validatePreparedAuthorities(ZLinkAggregatePrepareRequest request) {
        long nextOwnerGeneration = authorityOwnerGeneration;
        for (int index = 0; index < request.participants().size(); index++) {
            var participant = request.participants().get(index);
            var row = rows.get(participant.authorityKey());
            long ownerGeneration =
                    participant.ownerTransition() == ZLinkAuthorityGenerationTransition.NEW_OWNER
                            ? ++nextOwnerGeneration
                            : row.authorityOwnerGeneration;
            validateMarkedAuthority(row, request, index, ownerGeneration);
        }
    }

    private static void validateMarkedAuthority(
            Row row, ZLinkAggregatePrepareRequest request, int index, long targetOwnerGeneration) {
        ZLinkProviderLocationRepository.validateMarkedAuthorityRecord(
                row.payload,
                row.objectGeneration,
                row.authorityOwnerGeneration,
                row.owner,
                row.allocation,
                row.relocation,
                row.storeVersion,
                request,
                index,
                targetOwnerGeneration);
    }

    private static ZLinkAuthorityRelocation preparedRelocation(
            ZLinkAggregateParticipant participant, Row row) {
        return participant.relocation() != null
                        && participant.casStoreVersion().equals(row.storeVersion)
                ? participant.relocation()
                : row.relocation;
    }

    private AggregateState preparedAggregate(String authorityKey) {
        for (var aggregate : aggregates.values()) {
            if (aggregate.state == State.PREPARED
                    && aggregate.request.participantIndex(authorityKey) >= 0) {
                return aggregate;
            }
        }
        return null;
    }

    private boolean participantIsPrepared(String authorityKey) {
        return preparedAggregate(authorityKey) != null;
    }

    CompletionStage<ZLinkAggregateCommitResult> commitAggregate(
            ZLinkAggregateFence fence,
            List<ZLinkRelocationReplyRow> acceptedReplies,
            ZLinkStoreCancellation cancellation,
            String representativeKey,
            long targetAttemptGeneration,
            String representativeStoreVersion) {
        Objects.requireNonNull(representativeKey, "representativeKey");
        Objects.requireNonNull(representativeStoreVersion, "representativeStoreVersion");
        var replies = List.copyOf(acceptedReplies);
        return inStateLane(
                () -> {
                    AggregateState state = aggregates.get(fence.aggregateId());
                    if (!sameAggregate(state, fence)) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    var participants = state.request.participants();
                    if (participants.isEmpty()) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    var representativeParticipant =
                            participants.get(state.request.representativeIndex());
                    var representative = rows.get(representativeParticipant.authorityKey());
                    boolean committed = state.state == State.COMMITTED;
                    if (!representativeParticipant.authorityKey().equals(representativeKey)
                            || representative == null
                            || !ZLinkAuthorityRelocation.matchCommitAttempt(
                                            committed
                                                    ? representative.relocation
                                                    : preparedRelocation(
                                                            representativeParticipant,
                                                            representative),
                                            fence.aggregateId(),
                                            targetAttemptGeneration)
                                    .accepts(committed)) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    if (committed) {
                        return completed(ZLinkAggregateCommitResult.ALREADY_COMMITTED);
                    }
                    if (state.state != State.PREPARED) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    if (!ownerLeaseIsLive.test(state.request.targetOwner())) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    if (!aggregateStoreVersionsAreCurrent(
                            state.request, representativeKey, representativeStoreVersion)) {
                        return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    var membershipKeys = new HashSet<String>();
                    var owners = new HashMap<String, ZLinkLocationOwnerToken>();
                    var targetOwner = state.request.targetOwner();
                    owners.put(targetOwner.ownerId(), targetOwner);
                    for (var participant : state.request.participants()) {
                        var actor =
                                new ZLinkActorAuthorityPayloadCodec()
                                        .decode(participant.authorityPayload());
                        if (actor.isPresent()) {
                            var target =
                                    state.request.participants().stream()
                                            .filter(
                                                    spot ->
                                                            spot.authorityKey()
                                                                    .equals(
                                                                            ZLinkAuthorityKeyCodec
                                                                                    .spot(
                                                                                            actor.get()
                                                                                                    .currentSpotId())))
                                            .findFirst();
                            if (target.isPresent()) {
                                if (target.get().objectGeneration()
                                                != actor.get().currentSpotGeneration()
                                        || new ZLinkServiceAuthorityPayloadCodec()
                                                .decode(target.get().authorityPayload())
                                                .filter(
                                                        spot ->
                                                                spot.user().isPresent()
                                                                        && spot.spotId()
                                                                                .equals(
                                                                                        actor.get()
                                                                                                .currentSpotId()))
                                                .isEmpty())
                                    return completed(ZLinkAggregateCommitResult.STALE);
                                continue;
                            }
                        }
                        if (spotMembershipFailure(
                                        rows.get(participant.authorityKey()).payload,
                                        participant.authorityPayload(),
                                        state,
                                        membershipKeys,
                                        owners)
                                != null) return completed(ZLinkAggregateCommitResult.STALE);
                    }
                    int ownerGenerationCount =
                            Math.toIntExact(
                                    state.request.participants().stream()
                                            .filter(
                                                    participant ->
                                                            participant.ownerTransition()
                                                                    == ZLinkAuthorityGenerationTransition
                                                                            .NEW_OWNER)
                                            .count());
                    if (!hasCounterRoom(authorityOwnerGeneration, ownerGenerationCount)
                            || !hasCounterRoom(
                                    revision, (long) state.request.participants().size() + 1)) {
                        return completed(ZLinkAggregateCommitResult.GENERATION_EXHAUSTED);
                    }
                    var now = clock.instant();
                    var conditions = new ArrayList<ZLinkStoreCondition>();
                    conditions.add(
                            new ZLinkStoreVersionCondition(
                                    ZLinkAuthorityKeyCodec.storeKey(representativeKey),
                                    new ZLinkStoreVersion(representative.storeVersion)));
                    // This lane already owns the prepared marker. Its revision sizes the
                    // equivalent Store version condition without another CAS.
                    conditions.add(
                            ZLinkAggregateCommitBatch.markerCondition(
                                    fence, new ZLinkStoreVersion(Long.toString(revision))));
                    for (var key : membershipKeys) {
                        conditions.add(
                                new ZLinkStoreVersionCondition(
                                        ZLinkAuthorityKeyCodec.storeKey(key),
                                        new ZLinkStoreVersion(rows.get(key).storeVersion)));
                    }
                    for (var owner : owners.values()) {
                        conditions.add(
                                ZLinkOwnerLeaseRecordCodec.valueCondition(
                                        owner.ownerId(), owner.leaseGeneration()));
                    }
                    List<byte[]> committedPayloads;
                    try {
                        ZLinkAggregateCommitBatch.create(
                                fence,
                                state.request,
                                replies,
                                conditions,
                                index ->
                                        rows.get(
                                                        state.request
                                                                .participants()
                                                                .get(index)
                                                                .authorityKey())
                                                .allocation);
                        committedPayloads =
                                ZLinkAggregateRelocationCoordinator.committedAuthorityPayloads(
                                        state.request);
                    } catch (ZLinkFrameworkException failure) {
                        return CompletableFuture.failedFuture(failure);
                    }
                    for (var row : replies) {
                        var existing = relocationReplies.get(row.key());
                        if (existing != null && existing.expiresAt().isAfter(now)) {
                            return CompletableFuture.failedFuture(
                                    new ZLinkAggregateRelocationCoordinator
                                            .RelocationDataLostException(
                                            "Accepted relocation reply row already exists."));
                        }
                    }
                    var updatedRows = new ArrayList<Row>(state.request.participants().size());
                    long nextOwnerGeneration = authorityOwnerGeneration;
                    for (int index = 0; index < state.request.participants().size(); index++) {
                        var participant = state.request.participants().get(index);
                        Row current = rows.get(participant.authorityKey());
                        boolean changesOwner =
                                participant.ownerTransition()
                                        == ZLinkAuthorityGenerationTransition.NEW_OWNER;
                        var relocation = preparedRelocation(participant, current);
                        var updated =
                                new Row(
                                        Long.toString(revision + index + 1),
                                        committedPayloads.get(index),
                                        current.objectGeneration,
                                        changesOwner
                                                ? ++nextOwnerGeneration
                                                : current.authorityOwnerGeneration,
                                        changesOwner ? state.request.targetOwner() : current.owner,
                                        changesOwner
                                                ? aggregateTargetAllocation(
                                                        state.request, current.allocation)
                                                : current.allocation,
                                        relocation != null && relocation.prepared()
                                                ? relocation.phase("committed")
                                                : relocation);
                        updated.validate(null);
                        updatedRows.add(updated);
                    }
                    relocationReplies.values().removeIf(reply -> !reply.expiresAt().isAfter(now));
                    authorityOwnerGeneration = nextOwnerGeneration;
                    revision += updatedRows.size();
                    for (var row : replies) {
                        relocationReplies.put(row.key(), new Reply(row, now.plus(row.retention())));
                    }
                    for (int index = 0; index < updatedRows.size(); index++) {
                        var participant = state.request.participants().get(index);
                        Row current = rows.put(participant.authorityKey(), updatedRows.get(index));
                        membershipMutations.put(
                                participant.authorityKey(), participant.membershipMutation());
                        if (participant.ownerTransition()
                                == ZLinkAuthorityGenerationTransition.NEW_OWNER) {
                            adjustActive(
                                    current.allocation, current.allocation.capacityBundle(), -1);
                        }
                    }
                    adjustPending(
                            aggregateTargetAllocation(state.request),
                            state.request.capacityBundle(),
                            -1);
                    adjustActive(
                            aggregateTargetAllocation(state.request),
                            state.request.capacityBundle(),
                            1);
                    state.state = State.COMMITTED;
                    state.storeVersion = nextVersion();
                    return completed(ZLinkAggregateCommitResult.COMMITTED);
                });
    }

    CompletionStage<ZLinkRelocationReplyRow> updateRelocationReply(ZLinkRelocationReplyRow update) {
        return inStateLane(
                () -> {
                    Instant now = clock.instant();
                    var current = relocationReplies.get(update.key());
                    if (current == null || !current.expiresAt().isAfter(now)) {
                        relocationReplies.remove(update.key());
                        return CompletableFuture.failedFuture(
                                new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                                        "Accepted relocation reply row is missing."));
                    }
                    var next = update.transition(current.row(), now, current.expiresAt());
                    if (next == null) return completed(current.row());
                    if (!ownerLeaseIsLive.test(update.writer())) {
                        return CompletableFuture.failedFuture(
                                new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                                        "Relocation reply writer lease ended."));
                    }
                    relocationReplies.put(
                            update.key(), new Reply(next, now.plus(next.retention())));
                    return completed(next);
                });
    }

    CompletionStage<Optional<ZLinkRelocationReplyRow>> readRelocationReply(
            UUID relocationId, ZLinkRelocationReplyRow.Source source, String operationId) {
        return inStateLane(
                () -> {
                    var key = ZLinkRelocationReplyRow.key(relocationId, source, operationId);
                    var reply = relocationReplies.get(key);
                    if (reply == null || !reply.expiresAt().isAfter(clock.instant())) {
                        relocationReplies.remove(key);
                        return completed(Optional.empty());
                    }
                    return completed(Optional.of(reply.row()));
                });
    }

    CompletionStage<List<ZLinkRelocationReplyRow.Stored>> readActiveRelocationReplies(
            UUID relocationId) {
        return inStateLane(
                () -> {
                    Instant now = clock.instant();
                    relocationReplies.values().removeIf(reply -> !reply.expiresAt().isAfter(now));
                    return completed(
                            relocationReplies.values().stream()
                                    .filter(
                                            reply ->
                                                    reply.row().relocationId().equals(relocationId)
                                                            && !reply.row().terminal())
                                    .map(
                                            reply ->
                                                    new ZLinkRelocationReplyRow.Stored(
                                                            reply.row(), reply.expiresAt()))
                                    .toList());
                });
    }

    private record Reply(ZLinkRelocationReplyRow row, Instant expiresAt) {}

    public CompletionStage<ZLinkAggregateAbortResult> abortAggregate(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    AggregateState state = aggregates.get(fence.aggregateId());
                    if (!sameAggregate(state, fence)) {
                        return completed(ZLinkAggregateAbortResult.STALE);
                    }
                    if (state.state == State.ABORTED) {
                        return completed(ZLinkAggregateAbortResult.ALREADY_ABORTED);
                    }
                    if (state.state == State.COMMITTED) {
                        return completed(ZLinkAggregateAbortResult.STALE);
                    }
                    state.state = State.ABORTED;
                    adjustPending(
                            aggregateTargetAllocation(state.request),
                            state.request.capacityBundle(),
                            -1);
                    return completed(ZLinkAggregateAbortResult.ABORTED);
                });
    }

    public CompletionStage<Optional<ZLinkAggregateProgressSnapshot>> readAggregateProgress(
            ZLinkAggregateFence fence, ZLinkStoreCancellation cancellation) {
        return inStateLane(
                () -> {
                    AggregateState state = aggregates.get(fence.aggregateId());
                    if (!sameAggregate(state, fence) || state.state != State.COMMITTED) {
                        return completed(Optional.empty());
                    }
                    return completed(Optional.of(progressSnapshot(state, fence)));
                });
    }

    public CompletionStage<Boolean> removeAggregateProgress(
            ZLinkAggregateFence fence,
            String expectedStoreVersion,
            ZLinkStoreCancellation cancellation) {
        Objects.requireNonNull(expectedStoreVersion, "expectedStoreVersion");
        return inStateLane(
                () -> {
                    AggregateState state = aggregates.get(fence.aggregateId());
                    if (!sameAggregate(state, fence)
                            || state.state != State.COMMITTED
                            || !expectedStoreVersion.equals(state.storeVersion)
                            || !ownerLeaseIsLive.test(state.request.targetOwner())) {
                        return completed(false);
                    }
                    aggregates.remove(fence.aggregateId());
                    return completed(true);
                });
    }

    private static ZLinkAggregateProgressSnapshot progressSnapshot(
            AggregateState state, ZLinkAggregateFence fence) {
        return new ZLinkAggregateProgressSnapshot(fence, state.storeVersion, state.request);
    }

    private boolean matches(Row current, ZLinkAuthorityExpectation expectation) {
        return current != null
                && current.storeVersion.equals(
                        ((ZLinkAuthorityExpectFound) expectation).storeVersion());
    }

    private String nextVersion() {
        if (revision == Long.MAX_VALUE) {
            throw new ZLinkConfigurationException("authority Store revision is exhausted");
        }
        return Long.toString(++revision);
    }

    private static boolean sameReservation(
            ReservationState state, ZLinkObjectReservation reservation) {
        return state != null && state.reservation.equals(reservation);
    }

    private DescriptorAdmission descriptorAdmission(
            ZLinkMeshNodeDescriptorKey descriptorKey,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementObjectKind objectKind,
            String stableType,
            ZLinkPlacementCapacityBundle capacityBundle) {
        ZLinkMeshNodeDescriptor descriptor =
                descriptorLookup.find(descriptorKey, lifecycleGeneration, owner);
        if (descriptor == null
                || !descriptor.meshName().equals(descriptorKey.meshName())
                || !descriptor.rid().equals(descriptorKey.rid())
                || descriptor.lifecycleGeneration() != lifecycleGeneration
                || !descriptor.ownerId().equals(owner.ownerId())
                || descriptor.leaseGeneration() != owner.leaseGeneration()
                || descriptor.state()
                        != systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING
                || descriptor.objectRole() != ZLinkMeshNodeObjectRole.SERVER
                || descriptor.placementWeight() <= 0) {
            return DescriptorAdmission.UNAVAILABLE;
        }
        ZLinkObjectCapability capability =
                descriptor.objectCapabilities().stream()
                        .filter(
                                candidate ->
                                        candidate.objectKind() == objectKind
                                                && candidate.stableType().equals(stableType))
                        .findFirst()
                        .orElse(null);
        if (capability == null) {
            return DescriptorAdmission.UNAVAILABLE;
        }
        if (!bundleMatchesObject(capacityBundle, objectKind, stableType)) {
            return DescriptorAdmission.UNAVAILABLE;
        }
        return canReserve(descriptor, capacityBundle)
                ? DescriptorAdmission.ACCEPTED
                : DescriptorAdmission.CAPACITY_EXHAUSTED;
    }

    private boolean descriptorIsCurrent(
            ZLinkMeshNodeDescriptorKey descriptorKey,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementObjectKind objectKind,
            String stableType) {
        ZLinkMeshNodeDescriptor descriptor =
                descriptorLookup.find(descriptorKey, lifecycleGeneration, owner);
        return descriptor != null
                && descriptor.state()
                        == systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING
                && descriptor.objectRole() == ZLinkMeshNodeObjectRole.SERVER
                && descriptor.objectCapabilities().stream()
                        .anyMatch(
                                capability ->
                                        capability.objectKind() == objectKind
                                                && capability.stableType().equals(stableType));
    }

    private DescriptorAdmission descriptorAdmission(
            ZLinkMeshNodeDescriptorKey descriptorKey,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementCapacityBundle capacityBundle) {
        ZLinkMeshNodeDescriptor descriptor =
                descriptorLookup.find(descriptorKey, lifecycleGeneration, owner);
        if (descriptor == null
                || descriptor.lifecycleGeneration() != lifecycleGeneration
                || !descriptor.ownerId().equals(owner.ownerId())
                || descriptor.leaseGeneration() != owner.leaseGeneration()
                || descriptor.state()
                        != systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING
                || descriptor.objectRole() != ZLinkMeshNodeObjectRole.SERVER
                || descriptor.placementWeight() <= 0) {
            return DescriptorAdmission.UNAVAILABLE;
        }
        if (capacityBundle.spotType().isPresent()) {
            ZLinkSpotTypeCapacityDelta spot = capacityBundle.spotType().orElseThrow();
            boolean supported =
                    descriptor.objectCapabilities().stream()
                            .anyMatch(
                                    capability ->
                                            capability.objectKind() == spot.objectKind()
                                                    && capability
                                                            .stableType()
                                                            .equals(spot.stableType()));
            if (!supported) {
                return DescriptorAdmission.UNAVAILABLE;
            }
        }
        return canReserve(descriptor, capacityBundle)
                ? DescriptorAdmission.ACCEPTED
                : DescriptorAdmission.CAPACITY_EXHAUSTED;
    }

    private boolean canReserve(
            ZLinkMeshNodeDescriptor descriptor, ZLinkPlacementCapacityBundle bundle) {
        var nodeKey = new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid());
        CapacityCounter actors =
                capacityCounters.get(ZLinkCapacityCounters.identity(nodeKey, "actors"));
        CapacityCounter spots =
                capacityCounters.get(ZLinkCapacityCounters.identity(nodeKey, "spots"));
        if (!hasCapacity(actors, descriptor.capacity().actors().limit(), bundle.actorSlots())
                || !hasCapacity(spots, descriptor.capacity().spots().limit(), bundle.spotSlots())) {
            return false;
        }
        if (bundle.spotType().isEmpty()) {
            return true;
        }
        ZLinkSpotTypeCapacityDelta delta = bundle.spotType().orElseThrow();
        ZLinkObjectCapability capability =
                descriptor.objectCapabilities().stream()
                        .filter(
                                candidate ->
                                        candidate.objectKind() == delta.objectKind()
                                                && candidate
                                                        .stableType()
                                                        .equals(delta.stableType()))
                        .findFirst()
                        .orElse(null);
        if (capability == null) {
            return false;
        }
        CapacityCounter type =
                capacityCounters.get(
                        ZLinkCapacityCounters.identity(
                                nodeKey,
                                ZLinkCapacityCounters.spotType(
                                        delta.objectKind(), delta.stableType())));
        return hasCapacity(type, capability.spotLimit(), delta.slots());
    }

    private DescriptorAdmission descriptorAdmissionForStandaloneCommit(
            ZLinkMeshNodeDescriptorKey descriptorKey,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementCapacityBundle capacityBundle) {
        ZLinkMeshNodeDescriptor descriptor =
                descriptorLookup.find(descriptorKey, lifecycleGeneration, owner);
        if (descriptor == null) {
            return DescriptorAdmission.UNAVAILABLE;
        }
        return canReserve(descriptor, capacityBundle)
                ? DescriptorAdmission.ACCEPTED
                : DescriptorAdmission.CAPACITY_EXHAUSTED;
    }

    private static boolean hasCapacity(CapacityCounter counter, int limit, int requested) {
        long active = counter == null ? 0 : counter.active;
        long pending = counter == null ? 0 : counter.pending;
        return limit == 0 || active + pending + requested <= limit;
    }

    private static boolean bundleMatchesObject(
            ZLinkPlacementCapacityBundle bundle, ZLinkPlacementObjectKind kind, String stableType) {
        if (kind == ZLinkPlacementObjectKind.ACTOR) {
            return bundle.actorSlots() > 0
                    && bundle.spotSlots() == 0
                    && bundle.spotType().isEmpty();
        }
        return bundle.actorSlots() == 0
                && bundle.spotSlots() > 0
                && bundle.spotType()
                        .filter(
                                delta ->
                                        delta.objectKind() == kind
                                                && delta.stableType().equals(stableType)
                                                && delta.slots() == bundle.spotSlots())
                        .isPresent();
    }

    private ZLinkAuthorityWriteResult moveStandaloneActor(
            String key,
            Row current,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkAuthorityNewOwner move,
            Instant now) {
        var allocation =
                current.allocation.moveTo(
                        move.targetDescriptor(), move.targetDescriptorLifecycleGeneration());
        var target = move.targetOwner();
        if (!move.matches(snapshot)
                || participantIsPrepared(key)
                || !ownerLeaseIsLive.test(target)
                || descriptorAdmissionForStandaloneCommit(
                                move.targetDescriptor(),
                                move.targetDescriptorLifecycleGeneration(),
                                target,
                                current.allocation.descriptor().equals(move.targetDescriptor())
                                        ? ZLinkPlacementCapacityBundle.actor(0)
                                        : allocation.capacityBundle())
                        != DescriptorAdmission.ACCEPTED)
            return new ZLinkAuthorityConflict(snapshot);
        var failure = spotMembershipFailure(current.payload, move.payload(), null);
        if (failure != null) return new ZLinkAuthorityConflict(snapshot, failure);
        if (revision == Long.MAX_VALUE || authorityOwnerGeneration == Long.MAX_VALUE)
            return new ZLinkAuthorityGenerationExhausted();
        var replyConditions = new ArrayList<ZLinkStoreCondition>();
        var replyMutations = new ArrayList<ZLinkStoreMutation>();
        ZLinkAggregateCommitBatch.appendReplyRows(
                move.prepared().relocationId(),
                target,
                Set.of(key),
                move.acceptedReplies(),
                replyConditions,
                replyMutations);
        var moved =
                new Row(
                        Long.toString(revision + 1),
                        move.payload(),
                        current.objectGeneration,
                        authorityOwnerGeneration + 1,
                        target,
                        allocation,
                        move.prepared().phase("committed"));
        moved.validate(null);
        relocationReplies.values().removeIf(reply -> !reply.expiresAt().isAfter(now));
        for (var row : move.acceptedReplies()) {
            if (relocationReplies.containsKey(row.key())) {
                throw new ZLinkAggregateRelocationCoordinator.RelocationDataLostException(
                        "Accepted relocation reply row already exists.");
            }
        }
        for (var row : move.acceptedReplies()) {
            relocationReplies.put(row.key(), new Reply(row, now.plus(row.retention())));
        }
        revision++;
        authorityOwnerGeneration++;
        adjustActive(current.allocation, current.allocation.capacityBundle(), -1);
        adjustActive(allocation, allocation.capacityBundle(), 1);
        rows.put(key, moved);
        return stored(moved, now);
    }

    private static ZLinkPlacementAllocation aggregateTargetAllocation(
            ZLinkAggregatePrepareRequest request) {
        ZLinkSpotTypeCapacityDelta spotType = request.capacityBundle().spotType().orElse(null);
        return new ZLinkPlacementAllocation(
                ZLinkPlacementAllocationState.ACTIVE,
                spotType == null ? ZLinkPlacementObjectKind.ACTOR : spotType.objectKind(),
                spotType == null ? "aggregate-actors" : spotType.stableType(),
                request.targetDescriptor(),
                request.targetDescriptorLifecycleGeneration(),
                request.capacityBundle());
    }

    private static ZLinkPlacementAllocation aggregateTargetAllocation(
            ZLinkAggregatePrepareRequest request, ZLinkPlacementAllocation source) {
        return source.moveTo(
                request.targetDescriptor(), request.targetDescriptorLifecycleGeneration());
    }

    private boolean targetSupportsAllocation(
            ZLinkAggregatePrepareRequest request, ZLinkPlacementAllocation allocation) {
        ZLinkMeshNodeDescriptor descriptor =
                descriptorLookup.find(
                        request.targetDescriptor(),
                        request.targetDescriptorLifecycleGeneration(),
                        request.targetOwner());
        return descriptor != null
                && descriptor.objectCapabilities().stream()
                        .anyMatch(
                                capability ->
                                        capability.objectKind() == allocation.objectKind()
                                                && capability
                                                        .stableType()
                                                        .equals(allocation.stableType()));
    }

    private boolean aggregateBundleMatchesParticipants(ZLinkAggregatePrepareRequest request) {
        long actors = 0;
        long spots = 0;
        ZLinkSpotTypeCapacityDelta expectedSpotType = null;
        for (ZLinkAggregateParticipant participant : request.participants()) {
            if (participant.ownerTransition() != ZLinkAuthorityGenerationTransition.NEW_OWNER) {
                continue;
            }
            Row row = rows.get(participant.authorityKey());
            if (row == null) {
                return false;
            }
            ZLinkPlacementCapacityBundle bundle = row.allocation.capacityBundle();
            actors = Math.addExact(actors, bundle.actorSlots());
            spots = Math.addExact(spots, bundle.spotSlots());
            if (bundle.spotType().isPresent()) {
                ZLinkSpotTypeCapacityDelta current = bundle.spotType().orElseThrow();
                if (expectedSpotType != null
                        && (expectedSpotType.objectKind() != current.objectKind()
                                || !expectedSpotType.stableType().equals(current.stableType()))) {
                    return false;
                }
                expectedSpotType = current;
            }
        }
        ZLinkPlacementCapacityBundle requested = request.capacityBundle();
        return actors == requested.actorSlots()
                && spots == requested.spotSlots()
                && Objects.equals(expectedSpotType, requested.spotType().orElse(null));
    }

    private static boolean pendingReservationMatches(Row row, ZLinkObjectReservation reservation) {
        return row != null
                && row.storeVersion.equals(reservation.storeVersion())
                && row.objectGeneration == reservation.objectGeneration()
                && row.authorityOwnerGeneration == reservation.authorityOwnerGeneration()
                && row.owner.equals(reservation.targetOwner())
                && row.allocation.state() == ZLinkPlacementAllocationState.PENDING
                && row.allocation.descriptor().equals(reservation.targetDescriptor())
                && row.allocation.descriptorLifecycleGeneration()
                        == reservation.targetDescriptorLifecycleGeneration();
    }

    private static ZLinkPlacementAllocation withAllocationState(
            ZLinkPlacementAllocation allocation, ZLinkPlacementAllocationState state) {
        return new ZLinkPlacementAllocation(
                state,
                allocation.objectKind(),
                allocation.stableType(),
                allocation.descriptor(),
                allocation.descriptorLifecycleGeneration(),
                allocation.capacityBundle());
    }

    private void activateAllocation(ZLinkPlacementAllocation allocation) {
        adjustPending(allocation, allocation.capacityBundle(), -1);
        adjustActive(allocation, allocation.capacityBundle(), 1);
    }

    private void adjustPending(
            ZLinkPlacementAllocation allocation,
            ZLinkPlacementCapacityBundle bundle,
            int direction) {
        adjustBundle(allocation, bundle, direction, false);
    }

    private void adjustActive(
            ZLinkPlacementAllocation allocation,
            ZLinkPlacementCapacityBundle bundle,
            int direction) {
        adjustBundle(allocation, bundle, direction, true);
    }

    private void adjustBundle(
            ZLinkPlacementAllocation allocation,
            ZLinkPlacementCapacityBundle bundle,
            int direction,
            boolean active) {
        var nodeKey = allocation.descriptor();
        adjustCounter(
                capacityCounters.computeIfAbsent(
                        ZLinkCapacityCounters.identity(nodeKey, "actors"),
                        ignored -> new CapacityCounter()),
                (long) direction * bundle.actorSlots(),
                active);
        adjustCounter(
                capacityCounters.computeIfAbsent(
                        ZLinkCapacityCounters.identity(nodeKey, "spots"),
                        ignored -> new CapacityCounter()),
                (long) direction * bundle.spotSlots(),
                active);
        bundle.spotType()
                .ifPresent(
                        delta ->
                                adjustCounter(
                                        capacityCounters.computeIfAbsent(
                                                ZLinkCapacityCounters.identity(
                                                        nodeKey,
                                                        ZLinkCapacityCounters.spotType(
                                                                delta.objectKind(),
                                                                delta.stableType())),
                                                ignored -> new CapacityCounter()),
                                        (long) direction * delta.slots(),
                                        active));
    }

    private static void adjustCounter(CapacityCounter counter, long delta, boolean active) {
        long value = Math.addExact(active ? counter.active : counter.pending, delta);
        if (value < 0) {
            throw new IllegalStateException("placement capacity became negative");
        }
        if (active) {
            counter.active = value;
        } else {
            counter.pending = value;
        }
    }

    long activeCapacity(ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration) {
        return inStateLane(() -> activeCapacityOnLane(descriptor, lifecycleGeneration));
    }

    private long activeCapacityOnLane(
            ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration) {
        CapacityCounter actors =
                capacityCounters.get(ZLinkCapacityCounters.identity(descriptor, "actors"));
        CapacityCounter spots =
                capacityCounters.get(ZLinkCapacityCounters.identity(descriptor, "spots"));
        return (actors == null ? 0 : actors.active) + (spots == null ? 0 : spots.active);
    }

    long pendingCapacity(ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration) {
        return inStateLane(() -> pendingCapacityOnLane(descriptor, lifecycleGeneration));
    }

    private long pendingCapacityOnLane(
            ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration) {
        CapacityCounter actors =
                capacityCounters.get(ZLinkCapacityCounters.identity(descriptor, "actors"));
        CapacityCounter spots =
                capacityCounters.get(ZLinkCapacityCounters.identity(descriptor, "spots"));
        return (actors == null ? 0 : actors.pending) + (spots == null ? 0 : spots.pending);
    }

    long[] kindCapacity(
            ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration, boolean actors) {
        return inStateLane(() -> kindCapacityOnLane(descriptor, lifecycleGeneration, actors));
    }

    long[] kindCapacityOnLane(
            ZLinkMeshNodeDescriptorKey descriptor, long lifecycleGeneration, boolean actors) {
        CapacityCounter counter =
                capacityCounters.get(
                        ZLinkCapacityCounters.identity(descriptor, actors ? "actors" : "spots"));
        return counter == null ? new long[] {0, 0} : new long[] {counter.active, counter.pending};
    }

    long[] typeCapacity(
            ZLinkMeshNodeDescriptorKey descriptor,
            long lifecycleGeneration,
            ZLinkPlacementObjectKind kind,
            String stableType) {
        return inStateLane(
                () -> typeCapacityOnLane(descriptor, lifecycleGeneration, kind, stableType));
    }

    long[] typeCapacityOnLane(
            ZLinkMeshNodeDescriptorKey descriptor,
            long lifecycleGeneration,
            ZLinkPlacementObjectKind kind,
            String stableType) {
        CapacityCounter counter =
                capacityCounters.get(
                        ZLinkCapacityCounters.identity(
                                descriptor, ZLinkCapacityCounters.spotType(kind, stableType)));
        return counter == null ? new long[] {0, 0} : new long[] {counter.active, counter.pending};
    }

    byte[] membershipMutation(String authorityKey) {
        return inStateLane(() -> membershipMutationOnLane(authorityKey));
    }

    private byte[] membershipMutationOnLane(String authorityKey) {
        byte[] value = membershipMutations.get(authorityKey);
        return value == null ? null : value.clone();
    }

    private static boolean exactAggregateRequest(
            ZLinkAggregatePrepareRequest left, ZLinkAggregatePrepareRequest right) {
        if (!left.aggregateId().equals(right.aggregateId())
                || left.aggregateGeneration() != right.aggregateGeneration()
                || !left.targetOwner().equals(right.targetOwner())
                || !left.targetDescriptor().equals(right.targetDescriptor())
                || left.targetDescriptorLifecycleGeneration()
                        != right.targetDescriptorLifecycleGeneration()
                || !left.capacityBundle().equals(right.capacityBundle())
                || !Arrays.equals(left.inventoryDigest(), right.inventoryDigest())
                || left.participants().size() != right.participants().size()) {
            return false;
        }
        for (int index = 0; index < left.participants().size(); index++) {
            ZLinkAggregateParticipant first = left.participants().get(index);
            ZLinkAggregateParticipant second = right.participants().get(index);
            if (!first.authorityKey().equals(second.authorityKey())
                    || !first.expectedStoreVersion().equals(second.expectedStoreVersion())
                    || first.ownerTransition() != second.ownerTransition()
                    || !Arrays.equals(first.authorityPayload(), second.authorityPayload())
                    || !Arrays.equals(first.membershipMutation(), second.membershipMutation())) {
                return false;
            }
        }
        return true;
    }

    private static boolean hasCounterRoom(long current, long increments) {
        return increments >= 0 && current <= Long.MAX_VALUE - increments;
    }

    private boolean aggregateStoreVersionsAreCurrent(
            ZLinkAggregatePrepareRequest request,
            String representativeKey,
            String representativeStoreVersion) {
        for (ZLinkAggregateParticipant participant : request.participants()) {
            Row current = rows.get(participant.authorityKey());
            String expected =
                    participant.authorityKey().equals(representativeKey)
                            ? representativeStoreVersion
                            : participant.casStoreVersion();
            if (current == null || !current.storeVersion.equals(expected)) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameAggregate(AggregateState state, ZLinkAggregateFence fence) {
        return state != null && state.request.aggregateGeneration() == fence.aggregateGeneration();
    }

    private ZLinkAuthoritySnapshot scanSnapshot(String key, Row row, Instant now) {
        try {
            return snapshot(key, row, now);
        } catch (ZLinkFrameworkException failure) {
            if (failure.kind() != ZLinkFrameworkErrorKind.DATA_LOST) throw failure;
            return null;
        }
    }

    private ZLinkAuthoritySnapshot snapshot(String key, Row row, Instant now) {
        var decoded =
                ZLinkAuthoritySnapshot.DecodedAuthority.read(
                        row.payload, row.allocation.objectKind(), key);
        var aggregate = preparedAggregate(key);
        if (aggregate != null) {
            var request = aggregate.request;
            var participant = request.participants().get(request.participantIndex(key));
            var relocation = preparedRelocation(participant, row);
            if (relocation != null && relocation.relocationId().equals(request.aggregateId())) {
                return snapshot(row, now, relocation, request.aggregateGeneration(), decoded);
            }
        }
        return snapshot(row, now, row.relocation, 0, decoded);
    }

    private ZLinkAuthoritySnapshot snapshot(
            Row row,
            Instant now,
            ZLinkAuthorityRelocation relocation,
            long aggregateGeneration,
            ZLinkAuthoritySnapshot.DecodedAuthority decoded) {
        Optional<ZLinkPendingObjectCreation> pending = Optional.empty();
        if (row.allocation.state() == ZLinkPlacementAllocationState.PENDING) {
            ReservationState state =
                    reservations.values().stream()
                            .filter(
                                    value ->
                                            value.state == State.PREPARED
                                                    && pendingReservationMatches(
                                                            row, value.reservation))
                            .findFirst()
                            .orElse(null);
            if (state != null) {
                pending = Optional.of(state.pending);
            }
        }
        return new ZLinkAuthoritySnapshot(
                row.storeVersion,
                row.payload,
                row.objectGeneration,
                row.authorityOwnerGeneration,
                row.owner.ownerId(),
                row.owner.leaseGeneration(),
                row.allocation,
                pending,
                now,
                relocation,
                aggregateGeneration,
                decoded);
    }

    private static ZLinkAuthorityStored stored(Row row, Instant now) {
        return new ZLinkAuthorityStored(
                row.storeVersion,
                row.payload,
                row.objectGeneration,
                row.authorityOwnerGeneration,
                row.owner.ownerId(),
                row.owner.leaseGeneration(),
                row.allocation,
                now);
    }

    private static <T> CompletionStage<T> completed(T value) {
        return CompletableFuture.completedFuture(value);
    }

    private <T> T inStateLane(Supplier<T> work) {
        if (stateLane.isOnLane()) {
            return work.get();
        }
        return stateLane.awaitResult(work);
    }

    private record Row(
            String storeVersion,
            byte[] payload,
            long objectGeneration,
            long authorityOwnerGeneration,
            ZLinkLocationOwnerToken owner,
            ZLinkPlacementAllocation allocation,
            ZLinkAuthorityRelocation relocation) {
        private Row(
                String storeVersion,
                byte[] payload,
                long objectGeneration,
                long authorityOwnerGeneration,
                ZLinkLocationOwnerToken owner,
                ZLinkPlacementAllocation allocation) {
            this(
                    storeVersion,
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    owner,
                    allocation,
                    null);
        }

        private Row {
            payload = payload.clone();
        }

        private void validate(ZLinkPendingObjectCreation pending) {
            ZLinkProviderLocationRepository.validateAuthorityRecord(
                    payload,
                    objectGeneration,
                    authorityOwnerGeneration,
                    owner,
                    allocation,
                    pending,
                    relocation);
        }

        private Row withPayloadAndAllocation(
                String version, byte[] value, ZLinkPlacementAllocation nextAllocation) {
            return new Row(
                    version,
                    value,
                    objectGeneration,
                    authorityOwnerGeneration,
                    owner,
                    nextAllocation,
                    relocation);
        }
    }

    private static final class CapacityCounter {
        private long active;
        private long pending;
    }

    private enum DescriptorAdmission {
        ACCEPTED,
        UNAVAILABLE,
        CAPACITY_EXHAUSTED
    }

    private enum State {
        RESERVED,
        PREPARED,
        COMMITTED,
        ABORTED
    }

    private static final class ReservationState {
        private final ZLinkObjectReservation reservation;
        private final ZLinkPendingObjectCreation pending;
        private State state;

        private ReservationState(
                ZLinkObjectReservation reservation,
                ZLinkPendingObjectCreation pending,
                State state) {
            this.reservation = reservation;
            this.pending = pending;
            this.state = state;
        }
    }

    private static final class AggregateState {
        private ZLinkAggregatePrepareRequest request;
        private State state;
        private String storeVersion;

        private AggregateState(ZLinkAggregatePrepareRequest request, State state) {
            this.request = request;
            this.state = state;
        }
    }

    @FunctionalInterface
    interface DescriptorLookup {
        ZLinkMeshNodeDescriptor find(
                ZLinkMeshNodeDescriptorKey descriptor,
                long lifecycleGeneration,
                ZLinkLocationOwnerToken owner);
    }
}
