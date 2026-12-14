package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAggregateCommitTestFixture.withPreparedAttempt;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkRelocationReplyRow.State;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

final class ZLinkInMemoryAggregateCapacityTest {
    private static final Instant NOW = Instant.parse("2026-07-23T00:00:00Z");
    private static final ZLinkMeshNodeDescriptorKey SOURCE_DESCRIPTOR =
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("source-node"));
    private static final ZLinkMeshNodeDescriptorKey TARGET_DESCRIPTOR =
            new ZLinkMeshNodeDescriptorKey("mesh", RoutingId.from("target-node"));

    @Test
    void aggregateCommitProjectsSourceParticipantPayloadToTargetAuthority() throws Exception {
        var fixture = fixture();
        var sourcePayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "player",
                                "actor-1",
                                "room-a",
                                3,
                                1,
                                fixture.source.ownerId(),
                                fixture.source.leaseGeneration(),
                                "mesh",
                                SOURCE_DESCRIPTOR.rid(),
                                7);
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        fixture.key,
                                        fixture.current.objectGeneration(),
                                        fixture.current.authorityOwnerGeneration(),
                                        fixture.current.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        sourcePayload,
                                        new byte[] {'[', ']'})),
                        new byte[32],
                        TARGET_DESCRIPTOR,
                        9,
                        ZLinkPlacementCapacityBundle.actor(1),
                        fixture.target);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());

        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());

        var committed = current(fixture);
        assertEquals(
                "target",
                new ZLinkActorAuthorityPayloadCodec()
                        .decode(committed.payload())
                        .orElseThrow()
                        .ownerId());
        assertEquals(
                TARGET_DESCRIPTOR.rid(),
                new ZLinkActorAuthorityPayloadCodec()
                        .decode(committed.payload())
                        .orElseThrow()
                        .nodeRid());
        assertArrayEquals(
                sourcePayload,
                request.participants().getFirst().authorityPayload(),
                "the sealed participant bytes remain source-owned");
    }

    @RepeatedTest(20)
    void malformedParticipantFailsAggregateCommitWithoutChangingAuthority() throws Exception {
        var fixture = fixture();
        var request =
                aggregateRequest(
                        UUID.randomUUID(), fixture.current, fixture.target, new byte[] {1});
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .join());

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.store
                                        .commitAggregate(
                                                prepared.fence(),
                                                List.of(),
                                                () -> false,
                                                fixture.key,
                                                1,
                                                fixture.current.storeVersion())
                                        .toCompletableFuture()
                                        .join());

        var unchanged = current(fixture);
        assertAll(
                () ->
                        assertEquals(
                                ZLinkFrameworkErrorKind.DATA_LOST,
                                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                        .kind()),
                () -> assertEquals(fixture.current.storeVersion(), unchanged.storeVersion()),
                () -> assertArrayEquals(fixture.current.payload(), unchanged.payload()),
                () -> assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9)),
                () -> assertEquals(0, fixture.store.activeCapacity(TARGET_DESCRIPTOR, 9)),
                () ->
                        assertEquals(
                                ZLinkAggregateAbortResult.ABORTED,
                                fixture.store
                                        .abortAggregate(prepared.fence(), () -> false)
                                        .toCompletableFuture()
                                        .join()));
    }

    @Test
    void aggregateCommitRejectsPreservedParticipantAtDifferentTargetFence() throws Exception {
        var fixture = fixture();
        var request =
                new ZLinkAggregatePrepareRequest(
                        UUID.randomUUID(),
                        1,
                        List.of(
                                new ZLinkAggregateParticipant(
                                        fixture.key,
                                        fixture.current.objectGeneration(),
                                        fixture.current.authorityOwnerGeneration(),
                                        fixture.current.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.PRESERVE,
                                        sourceActorPayload(fixture, "actor-1"),
                                        new byte[] {'[', ']'})),
                        new byte[32],
                        TARGET_DESCRIPTOR,
                        9,
                        new ZLinkPlacementCapacityBundle(0, 0, Optional.empty()),
                        fixture.target);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());

        var failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                fixture.store
                                        .commitAggregate(
                                                prepared.fence(),
                                                List.of(),
                                                () -> false,
                                                fixture.key,
                                                1,
                                                fixture.current.storeVersion())
                                        .toCompletableFuture()
                                        .join());

        assertEquals("Preserved authority owner differs from target fence", failure.getMessage());
        assertEquals(fixture.current.storeVersion(), current(fixture).storeVersion());
        assertEquals(1, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
    }

    @ParameterizedTest
    @CsvSource({"2048, 6", "1750, 800"})
    void oversizedReplyBatchLeavesAuthorityAndReplyRowsUnchanged(int count, int ownerLength)
            throws Exception {
        var fixture = fixture();
        var request =
                aggregateRequest(
                        UUID.randomUUID(), fixture.current, fixture.target, new byte[] {2});
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());
        var source = new ZLinkRelocationReplyRow.Source("x".repeat(ownerLength), 1, "01", 1);
        var replies =
                IntStream.rangeClosed(1, count)
                        .mapToObj(
                                index ->
                                        new ZLinkRelocationReplyRow(
                                                request.aggregateId(),
                                                fixture.key,
                                                source,
                                                "%032x".formatted(index),
                                                Integer.toString(index),
                                                request.targetOwner(),
                                                State.ACCEPTED,
                                                null))
                        .toList();

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                fixture.store
                                        .commitAggregate(
                                                prepared.fence(),
                                                replies,
                                                () -> false,
                                                fixture.key,
                                                1,
                                                fixture.current.storeVersion())
                                        .toCompletableFuture()
                                        .join());

        assertEquals(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
        assertEquals(fixture.current.storeVersion(), current(fixture).storeVersion());
        assertEquals(
                Optional.empty(),
                fixture.store
                        .readRelocationReply(
                                request.aggregateId(), source, replies.getFirst().operationId())
                        .toCompletableFuture()
                        .join());
        assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void aggregateReservesCapacityUntilAggregateAbort() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);

        ZLinkAggregatePrepareRequest request =
                aggregateRequest(
                        UUID.randomUUID(), fixture.current, fixture.target, new byte[] {2});
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));

        assertInstanceOf(
                ZLinkAggregateAlreadyPrepared.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        request.aggregateId(),
                                        fixture.current,
                                        fixture.target,
                                        new byte[] {2}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkAggregateConflict.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        request.aggregateId(),
                                        fixture.current,
                                        fixture.target,
                                        new byte[] {9}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkAggregateConflict.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        UUID.randomUUID(),
                                        fixture.current,
                                        fixture.target,
                                        new byte[] {2}),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        fixture.targetLive.set(false);
        assertEquals(
                ZLinkAggregateCommitResult.STALE,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
        assertEquals(fixture.current.storeVersion(), current(fixture).storeVersion());
        assertEquals(1, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
        assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.store
                        .abortAggregate(prepared.fence(), () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkAggregateAbortResult.ALREADY_ABORTED,
                fixture.store
                        .abortAggregate(prepared.fence(), () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(fixture.current.storeVersion(), current(fixture).storeVersion());
        assertEquals(0, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void aggregateCommitConsumesCapacityAfterTargetDescriptorRemoval() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);

        ZLinkAggregatePrepareRequest request =
                aggregateRequest(
                        UUID.randomUUID(),
                        fixture.current,
                        fixture.target,
                        sourceActorPayload(fixture, "actor-1"));
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));

        assertInstanceOf(
                ZLinkAggregateAlreadyPrepared.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        request.aggregateId(),
                                        fixture.current,
                                        fixture.target,
                                        sourceActorPayload(fixture, "actor-1")),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkAggregateConflict.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        request.aggregateId(),
                                        fixture.current,
                                        fixture.target,
                                        new byte[] {9}),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkAggregateConflict.class,
                fixture.store
                        .prepareAggregate(
                                aggregateRequest(
                                        UUID.randomUUID(),
                                        fixture.current,
                                        fixture.target,
                                        new byte[] {2}),
                                () -> false)
                        .toCompletableFuture()
                        .get());

        fixture.targetDescriptor.set(null);
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
        assertEquals(fixture.target.ownerId(), current(fixture).ownerId());
        assertEquals(0, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
        assertEquals(1, fixture.store.activeCapacity(TARGET_DESCRIPTOR, 9));
        assertEquals(0, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void aggregateCommitAllowsTargetDescriptorNewLifecycleAfterPrepare() throws Exception {
        Fixture fixture = fixture();
        var request =
                aggregateRequest(
                        UUID.randomUUID(),
                        fixture.current,
                        fixture.target,
                        sourceActorPayload(fixture, "actor-1"));
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());
        fixture.targetDescriptor.set(descriptor(TARGET_DESCRIPTOR, 10, fixture.target));

        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void aggregateCommitAllowsStoppedTargetDescriptorAfterPrepare() throws Exception {
        Fixture fixture = fixture();
        var request =
                aggregateRequest(
                        UUID.randomUUID(),
                        fixture.current,
                        fixture.target,
                        sourceActorPayload(fixture, "actor-1"));
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(request, fixture.current), () -> false)
                                .toCompletableFuture()
                                .get());
        fixture.targetDescriptor.set(
                descriptor(
                        TARGET_DESCRIPTOR,
                        9,
                        fixture.target,
                        systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.STOPPED));

        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void aggregateRejectsDuplicateParticipantBeforeBindingCapacity() throws Exception {
        Fixture fixture = fixture();
        ZLinkAggregateParticipant participant =
                new ZLinkAggregateParticipant(
                        fixture.key,
                        fixture.current.objectGeneration(),
                        fixture.current.authorityOwnerGeneration(),
                        fixture.current.storeVersion(),
                        ZLinkAuthorityGenerationTransition.PRESERVE,
                        new byte[] {2},
                        new byte[] {3});
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new ZLinkAggregatePrepareRequest(
                                UUID.randomUUID(),
                                1,
                                List.of(participant, participant),
                                new byte[32],
                                TARGET_DESCRIPTOR,
                                9,
                                ZLinkPlacementCapacityBundle.actor(1),
                                fixture.target));
        assertEquals(fixture.current.storeVersion(), current(fixture).storeVersion());
    }

    @Test
    void aggregateCommitConsumesReservedBundleAndReplacesActiveAllocation() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                aggregateRequest(
                                                        UUID.randomUUID(),
                                                        fixture.current,
                                                        fixture.target,
                                                        sourceActorPayload(fixture, "actor-1")),
                                                fixture.current),
                                        () -> false)
                                .toCompletableFuture()
                                .get());

        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
        assertEquals(
                ZLinkAggregateCommitResult.ALREADY_COMMITTED,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());

        ZLinkAuthoritySnapshot current = current(fixture);
        assertEquals(fixture.target.ownerId(), current.ownerId());
        assertEquals(fixture.target.leaseGeneration(), current.ownerLeaseGeneration());
        assertEquals(fixture.current.objectGeneration(), current.objectGeneration());
        assertEquals(
                fixture.current.authorityOwnerGeneration() + 1, current.authorityOwnerGeneration());
        assertEquals(ZLinkPlacementAllocationState.ACTIVE, current.allocation().state());
        assertEquals(TARGET_DESCRIPTOR, current.allocation().descriptor());
        assertEquals(9, current.allocation().descriptorLifecycleGeneration());
        assertEquals(
                fixture.target.ownerId(),
                new ZLinkActorAuthorityPayloadCodec()
                        .decode(current.payload())
                        .orElseThrow()
                        .ownerId());
        assertArrayEquals(new byte[] {3}, fixture.store.membershipMutation(fixture.key));
        assertEquals(0, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
        assertEquals(1, fixture.store.activeCapacity(TARGET_DESCRIPTOR, 9));
        assertEquals(0, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void aggregateCommitRejectsExpiredExactTargetOwnerWithoutMutation() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);
        var prepared =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                aggregateRequest(
                                                        UUID.randomUUID(),
                                                        fixture.current,
                                                        fixture.target,
                                                        new byte[] {2}),
                                                fixture.current),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        fixture.targetLive.set(false);

        assertEquals(
                ZLinkAggregateCommitResult.STALE,
                fixture.store
                        .commitAggregate(
                                prepared.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
        ZLinkAuthoritySnapshot current = current(fixture);
        assertEquals(fixture.source.ownerId(), current.ownerId());
        assertEquals(fixture.current.storeVersion(), current.storeVersion());
        assertEquals(1, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
        assertEquals(1, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));

        assertEquals(
                ZLinkAggregateAbortResult.ABORTED,
                fixture.store
                        .abortAggregate(prepared.fence(), () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(0, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void nextGenerationPreserveAggregateChangesOnlyPayload() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);
        UUID aggregateId = UUID.randomUUID();
        var activated =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                aggregateRequest(
                                                        aggregateId,
                                                        fixture.current,
                                                        fixture.target,
                                                        sourceActorPayload(fixture, "actor-1")),
                                                fixture.current),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                activated.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                fixture.current.storeVersion())
                        .toCompletableFuture()
                        .get());
        ZLinkAuthoritySnapshot before = current(fixture);
        // Same target fence as the current owner, different application state.
        byte[] preserved =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                "player",
                                "actor-1",
                                "room-b",
                                4,
                                1,
                                fixture.target.ownerId(),
                                fixture.target.leaseGeneration(),
                                TARGET_DESCRIPTOR.meshName(),
                                TARGET_DESCRIPTOR.rid(),
                                9);

        var completed =
                assertInstanceOf(
                        ZLinkAggregatePrepared.class,
                        fixture.store
                                .prepareAggregate(
                                        withPreparedAttempt(
                                                new ZLinkAggregatePrepareRequest(
                                                        aggregateId,
                                                        2,
                                                        List.of(
                                                                new ZLinkAggregateParticipant(
                                                                        fixture.key,
                                                                        before.objectGeneration(),
                                                                        before
                                                                                .authorityOwnerGeneration(),
                                                                        before.storeVersion(),
                                                                        ZLinkAuthorityGenerationTransition
                                                                                .PRESERVE,
                                                                        preserved,
                                                                        new byte[0])),
                                                        new byte[32],
                                                        TARGET_DESCRIPTOR,
                                                        9,
                                                        new ZLinkPlacementCapacityBundle(
                                                                0, 0, Optional.empty()),
                                                        fixture.target),
                                                before),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        assertEquals(
                ZLinkAggregateCommitResult.COMMITTED,
                fixture.store
                        .commitAggregate(
                                completed.fence(),
                                java.util.List.of(),
                                () -> false,
                                fixture.key,
                                1,
                                before.storeVersion())
                        .toCompletableFuture()
                        .get());

        ZLinkAuthoritySnapshot after = current(fixture);
        assertArrayEquals(preserved, after.payload());
        assertEquals(before.ownerId(), after.ownerId());
        assertEquals(before.objectGeneration(), after.objectGeneration());
        assertEquals(before.authorityOwnerGeneration(), after.authorityOwnerGeneration());
        assertEquals(before.allocation(), after.allocation());
        assertEquals(1, fixture.store.activeCapacity(TARGET_DESCRIPTOR, 9));
        assertEquals(0, fixture.store.pendingCapacity(TARGET_DESCRIPTOR, 9));
    }

    @Test
    void deleteRequiresLiveCurrentOwnerAndRemovesActiveDelta() throws Exception {
        Fixture fixture = fixture();
        fixture.sourceLive.set(false);
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(fixture.current.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(1, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));

        fixture.sourceLive.set(true);
        assertInstanceOf(
                ZLinkAuthorityDeleted.class,
                fixture.store
                        .compareExchange(
                                fixture.key,
                                new ZLinkAuthorityExpectFound(fixture.current.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(0, fixture.store.activeCapacity(SOURCE_DESCRIPTOR, 7));
    }

    private static Fixture fixture() throws Exception {
        AtomicBoolean sourceLive = new AtomicBoolean(true);
        AtomicBoolean targetLive = new AtomicBoolean(true);
        AtomicReference<ZLinkMeshNodeDescriptor> targetDescriptor =
                new AtomicReference<>(
                        descriptor(TARGET_DESCRIPTOR, 9, new ZLinkLocationOwnerToken("target", 2)));
        ZLinkLocationOwnerToken source = new ZLinkLocationOwnerToken("source", 1);
        ZLinkLocationOwnerToken target = new ZLinkLocationOwnerToken("target", 2);
        ZLinkInMemoryAuthorityStore store =
                new ZLinkInMemoryAuthorityStore(
                        Clock.fixed(NOW, ZoneOffset.UTC),
                        owner ->
                                owner.equals(source)
                                        ? sourceLive.get()
                                        : !owner.equals(target) || targetLive.get(),
                        (descriptor, generation, owner) -> {
                            var current = targetDescriptor.get();
                            if (descriptor.equals(TARGET_DESCRIPTOR)) {
                                return current != null
                                                && current.lifecycleGeneration() == generation
                                                && current.ownerId().equals(owner.ownerId())
                                        ? current
                                        : null;
                            }
                            return descriptor(descriptor, generation, owner);
                        });
        String key = ZLinkAuthorityKeyCodec.actor("actor-1");
        ZLinkAuthoritySnapshot current = createActive(store, key, source);
        return new Fixture(
                store, key, source, target, current, sourceLive, targetLive, targetDescriptor);
    }

    private static ZLinkAuthoritySnapshot createActive(
            ZLinkInMemoryAuthorityStore store, String key, ZLinkLocationOwnerToken owner)
            throws Exception {
        String actorId = ZLinkAuthorityKeyCodec.actorId(key);
        var reserved =
                assertInstanceOf(
                                ZLinkObjectReserved.class,
                                store.reserve(
                                                new ZLinkObjectReservationRequest(
                                                        ZLinkPlacementObjectKind.ACTOR,
                                                        key,
                                                        "player",
                                                        new byte[32],
                                                        SOURCE_DESCRIPTOR,
                                                        7,
                                                        owner,
                                                        sourceActorPayload(
                                                                owner,
                                                                actorId,
                                                                ZLinkActorAuthorityPayloadCodec
                                                                        .State.CREATING),
                                                        ZLinkPlacementCapacityBundle.actor(1)),
                                                () -> false)
                                        .toCompletableFuture()
                                        .get())
                        .reservation();
        assertEquals(
                ZLinkPlacementAllocationState.PENDING,
                assertInstanceOf(
                                ZLinkAuthoritySnapshot.class,
                                store.read(key, () -> false).toCompletableFuture().get())
                        .allocation()
                        .state());
        assertEquals(
                ZLinkObjectCommitResult.COMMITTED,
                store.commit(
                                reserved,
                                sourceActorPayload(
                                        owner,
                                        actorId,
                                        ZLinkActorAuthorityPayloadCodec.State.READY),
                                () -> false)
                        .toCompletableFuture()
                        .get());
        assertEquals(0, store.pendingCapacity(SOURCE_DESCRIPTOR, 7));
        assertEquals(1, store.activeCapacity(SOURCE_DESCRIPTOR, 7));
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                store.read(key, () -> false).toCompletableFuture().get());
    }

    private static byte[] sourceActorPayload(Fixture fixture, String actorId) {
        return sourceActorPayload(
                fixture.source, actorId, ZLinkActorAuthorityPayloadCodec.State.READY);
    }

    private static byte[] sourceActorPayload(
            ZLinkLocationOwnerToken source,
            String actorId,
            ZLinkActorAuthorityPayloadCodec.State state) {
        return new ZLinkActorAuthorityPayloadCodec()
                .encode(
                        state,
                        "player",
                        actorId,
                        "room-a",
                        3,
                        1,
                        source.ownerId(),
                        source.leaseGeneration(),
                        "mesh",
                        SOURCE_DESCRIPTOR.rid(),
                        7);
    }

    private static ZLinkAggregatePrepareRequest aggregateRequest(
            UUID aggregateId,
            ZLinkAuthoritySnapshot current,
            ZLinkLocationOwnerToken target,
            byte[] payload) {
        return new ZLinkAggregatePrepareRequest(
                aggregateId,
                1,
                List.of(
                        new ZLinkAggregateParticipant(
                                ZLinkAuthorityKeyCodec.actor("actor-1"),
                                current.objectGeneration(),
                                current.authorityOwnerGeneration(),
                                current.storeVersion(),
                                ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                payload,
                                new byte[] {3})),
                new byte[32],
                TARGET_DESCRIPTOR,
                9,
                ZLinkPlacementCapacityBundle.actor(1),
                target);
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkMeshNodeDescriptorKey key,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner) {
        return descriptor(
                key,
                lifecycleGeneration,
                owner,
                systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState.SERVING);
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            ZLinkMeshNodeDescriptorKey key,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState state) {
        return new ZLinkMeshNodeDescriptor(
                key.meshName(),
                key.rid(),
                lifecycleGeneration,
                1,
                "tcp://127.0.0.1:7000",
                Map.of(),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                "player",
                                ZLinkObjectMaintenancePolicyKind.SNAPSHOT,
                                true,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-" + key.rid()),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 64),
                        new ZLinkCapacityUsage(0, 0, 0),
                        List.of()),
                new ZLinkActivationConcurrency(0, 128),
                Optional.empty(),
                state,
                "security",
                owner.ownerId(),
                owner.leaseGeneration(),
                NOW);
    }

    private static ZLinkAuthoritySnapshot current(Fixture fixture) throws Exception {
        return assertInstanceOf(
                ZLinkAuthoritySnapshot.class,
                fixture.store.read(fixture.key, () -> false).toCompletableFuture().get());
    }

    private record Fixture(
            ZLinkInMemoryAuthorityStore store,
            String key,
            ZLinkLocationOwnerToken source,
            ZLinkLocationOwnerToken target,
            ZLinkAuthoritySnapshot current,
            AtomicBoolean sourceLive,
            AtomicBoolean targetLive,
            AtomicReference<ZLinkMeshNodeDescriptor> targetDescriptor) {}
}
