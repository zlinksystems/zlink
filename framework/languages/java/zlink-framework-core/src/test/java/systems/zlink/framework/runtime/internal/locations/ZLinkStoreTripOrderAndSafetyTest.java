/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStorePut;
import systems.zlink.framework.locationprovider.ZLinkStoreReadFound;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreVersionCondition;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteConflict;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.locations.ZLinkActivationConcurrency;
import systems.zlink.framework.locations.ZLinkCapacityUsage;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.locations.ZLinkObjectCapability;
import systems.zlink.framework.locations.ZLinkObjectMaintenancePolicyKind;
import systems.zlink.framework.locations.ZLinkPlacementCapacity;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;

final class ZLinkStoreTripOrderAndSafetyTest {
    private static final String MESH = "trip-mesh";
    private static final String ACTOR_ID = "trip-actor";
    private static final String SPOT_ID = "trip-spot";
    private static final String ACTOR_TYPE = "player";
    private static final String SPOT_TYPE = "room";
    private static final String ACTOR_LOGICAL_KEY = ZLinkAuthorityKeyCodec.actor(ACTOR_ID);
    private static final String ACTOR_STORE_KEY =
            ZLinkAuthorityKeyCodec.storeKey(ACTOR_LOGICAL_KEY).value();
    private static final RoutingId SRC_RID = RoutingId.from("trip-src");
    private static final RoutingId DST_RID = RoutingId.from("trip-dst");
    private static final ZLinkStoreCancellation OPEN = () -> false;
    private static final systems.zlink.framework.locationprovider.ZLinkStoreCancellation
            PROVIDER_OPEN = () -> false;

    @Test
    void singlePhaseTransitionDoesNotReadSameAuthorityKeyTwice() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var recording = new RecordingStore(base);
        var repo = new ZLinkProviderLocationRepository(recording);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        putDescriptor(repo, srcDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var expected =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());

        var prepared =
                await(
                        coordinator.prepareSource(
                                List.of(expected),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));

        recording.clear();
        await(
                coordinator.captureSource(
                        List.of(expected), ACTOR_LOGICAL_KEY, prepared, fence, 1L, OPEN));

        assertEquals(
                0,
                recording.readsBeforeFirstWrite(ACTOR_STORE_KEY),
                "captureSource with already-read snapshot must not re-read the same authority key;"
                    + " ops="
                        + recording.ops);
    }

    @Test
    void advancePublishedAndCommitDoNotDuplicateAuthorityReads() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var recording = new RecordingStore(base);
        var repo = new ZLinkProviderLocationRepository(recording);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var dstOwner = claim(repo, "dst-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        var dstDesc = descriptor(DST_RID, 2, dstOwner, "inproc://trip-dst");
        putDescriptor(repo, srcDesc);
        putDescriptor(repo, dstDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);
        var dstSpot = reserveAndCommitSpot(repo, dstOwner, dstDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var expected =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());
        var preparing =
                await(
                        coordinator.prepareSource(
                                List.of(expected),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));
        var captured =
                await(
                        coordinator.captureSource(
                                List.of(expected), ACTOR_LOGICAL_KEY, preparing, fence, 1L, OPEN));
        var dstPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                SPOT_ID,
                                dstSpot.objectGeneration(),
                                ZLinkSpotKind.USER.value(),
                                dstOwner.ownerId(),
                                dstOwner.leaseGeneration(),
                                MESH,
                                DST_RID,
                                dstDesc.lifecycleGeneration());
        var request =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        ACTOR_LOGICAL_KEY,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        initial.objectGeneration(),
                                        initial.authorityOwnerGeneration(),
                                        captured.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        dstPayload,
                                        new byte[0])),
                        systems.zlink.framework.runtime.internal.service
                                .ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                                        relId)),
                        new ZLinkMeshNodeDescriptorKey(MESH, DST_RID),
                        dstDesc.lifecycleGeneration(),
                        ZLinkPlacementCapacityBundle.actor(1),
                        dstOwner,
                        captured.storeVersion());
        var prepared = await(coordinator.prepare(request, captured, OPEN));

        recording.clear();
        var published = await(coordinator.commit(prepared, List.of(), OPEN));
        assertTrue(
                published.targetOwnerGenerations().get(ACTOR_LOGICAL_KEY)
                        > initial.authorityOwnerGeneration());
        assertEquals(
                0,
                recording.readsBeforeFirstWrite(ACTOR_STORE_KEY),
                "commitStandaloneActor must not re-read the already-known authority row; ops="
                        + recording.ops);

        recording.clear();
        await(coordinator.advancePublished(List.of(expected), fence, "activating", OPEN));
        assertEquals(
                1,
                recording.readsBeforeFirstWrite(ACTOR_STORE_KEY),
                "advancePublished must read the authority row at most once per phase; ops="
                        + recording.ops);
    }

    @Test
    void concurrentAuthorityChangeBetweenReadAndWriteConflictsAndRereads() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var recording = new RecordingStore(base);
        var repo = new ZLinkProviderLocationRepository(recording);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        putDescriptor(repo, srcDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var expected =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());
        var preparing =
                await(
                        coordinator.prepareSource(
                                List.of(expected),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));

        var injected = new AtomicBoolean();
        var competedVersion = new String[1];
        recording.clear();
        recording.beforeWrite =
                (req, inner) -> {
                    if (injected.compareAndSet(false, true)
                            && req.mutations().stream()
                                    .anyMatch(m -> m.key().value().equals(ACTOR_STORE_KEY))) {
                        var current =
                                (ZLinkStoreReadFound)
                                        inner.read(
                                                        new ZLinkStoreKey(ACTOR_STORE_KEY),
                                                        PROVIDER_OPEN)
                                                .toCompletableFuture()
                                                .join();
                        var res =
                                (ZLinkStoreWriteApplied)
                                        inner.write(
                                                        new ZLinkStoreWriteRequest(
                                                                List.of(
                                                                        new ZLinkStoreVersionCondition(
                                                                                new ZLinkStoreKey(
                                                                                        ACTOR_STORE_KEY),
                                                                                current.value()
                                                                                        .version())),
                                                                List.of(
                                                                        new ZLinkStorePut(
                                                                                new ZLinkStoreKey(
                                                                                        ACTOR_STORE_KEY),
                                                                                current.value()
                                                                                        .bytes(),
                                                                                null))),
                                                        PROVIDER_OPEN)
                                                .toCompletableFuture()
                                                .join();
                        competedVersion[0] =
                                res.putVersions().get(new ZLinkStoreKey(ACTOR_STORE_KEY)).value();
                    }
                };

        var failure =
                assertThrows(
                        CompletionException.class,
                        () ->
                                coordinator
                                        .captureSource(
                                                List.of(expected),
                                                ACTOR_LOGICAL_KEY,
                                                preparing,
                                                fence,
                                                1L,
                                                OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertTrue(
                failure.getCause()
                        instanceof ZLinkAggregateRelocationCoordinator.AuthorityConflictException,
                "expected AuthorityConflictException, got " + failure.getCause());
        int firstWrite = -1;
        for (int i = 0; i < recording.ops.size(); i++) {
            if (recording.ops.get(i).startsWith("WRITE:")) {
                firstWrite = i;
                break;
            }
        }
        assertTrue(
                firstWrite >= 0, "expected a WRITE before conflict re-read; ops=" + recording.ops);
        int writeIdx = firstWrite;
        assertTrue(
                recording.ops.subList(writeIdx + 1, recording.ops.size()).stream()
                        .anyMatch(op -> op.equals("READ:" + ACTOR_STORE_KEY)),
                "repository must re-read authority row AFTER CAS conflict; ops=" + recording.ops);
        var after = (ZLinkAuthoritySnapshot) await(repo.read(ACTOR_LOGICAL_KEY, OPEN));
        assertEquals(competedVersion[0], after.storeVersion());
        assertEquals("preparing", after.relocation().phase());
    }

    @Test
    void staleKnownSnapshotEarlyConflictRereadsFreshAuthority() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var repo = new ZLinkProviderLocationRepository(base);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var dstOwner = claim(repo, "dst-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        var dstDesc = descriptor(DST_RID, 2, dstOwner, "inproc://trip-dst");
        putDescriptor(repo, srcDesc);
        putDescriptor(repo, dstDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);
        var dstSpot = reserveAndCommitSpot(repo, dstOwner, dstDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var expected =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());
        var preparing =
                await(
                        coordinator.prepareSource(
                                List.of(expected),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));
        var captured =
                await(
                        coordinator.captureSource(
                                List.of(expected), ACTOR_LOGICAL_KEY, preparing, fence, 1L, OPEN));
        var dstPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                SPOT_ID,
                                dstSpot.objectGeneration(),
                                ZLinkSpotKind.USER.value(),
                                dstOwner.ownerId(),
                                dstOwner.leaseGeneration(),
                                MESH,
                                DST_RID,
                                dstDesc.lifecycleGeneration());
        var request =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        ACTOR_LOGICAL_KEY,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        initial.objectGeneration(),
                                        initial.authorityOwnerGeneration(),
                                        captured.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        dstPayload,
                                        new byte[0])),
                        systems.zlink.framework.runtime.internal.service
                                .ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                                        relId)),
                        new ZLinkMeshNodeDescriptorKey(MESH, DST_RID),
                        dstDesc.lifecycleGeneration(),
                        ZLinkPlacementCapacityBundle.actor(1),
                        dstOwner,
                        captured.storeVersion());
        var prepared = await(coordinator.prepare(request, captured, OPEN));

        // First commit succeeds and publishes the new target owner.
        var firstPublished = await(coordinator.commit(prepared, List.of(), OPEN));
        // Now release target owner lease so a second commit hits early !live before CAS.
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED, await(repo.releaseOwnerLease(dstOwner)));

        // Re-committing with the same prepared (holding stale known snapshot) must re-read
        // the fresh committed authority and recognize the already-published move.
        var secondPublished = await(coordinator.commit(prepared, List.of(), OPEN));
        assertEquals(
                firstPublished.targetOwnerGenerations(), secondPublished.targetOwnerGenerations());
    }

    @Test
    void corruptSpotDoesNotIsolateWhenTargetLeaseIsInvalid() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var recording = new RecordingStore(base);
        var repo = new ZLinkProviderLocationRepository(recording);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var dstOwner = claim(repo, "dst-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        var dstDesc = descriptor(DST_RID, 2, dstOwner, "inproc://trip-dst");
        putDescriptor(repo, srcDesc);
        putDescriptor(repo, dstDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);
        var dstSpot = reserveAndCommitSpot(repo, dstOwner, dstDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var participant =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());
        var preparing =
                await(
                        coordinator.prepareSource(
                                List.of(participant),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));
        var captured =
                await(
                        coordinator.captureSource(
                                List.of(participant),
                                ACTOR_LOGICAL_KEY,
                                preparing,
                                fence,
                                1L,
                                OPEN));
        var dstPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                SPOT_ID,
                                dstSpot.objectGeneration(),
                                ZLinkSpotKind.USER.value(),
                                dstOwner.ownerId(),
                                dstOwner.leaseGeneration(),
                                MESH,
                                DST_RID,
                                dstDesc.lifecycleGeneration());
        var request =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        ACTOR_LOGICAL_KEY,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        initial.objectGeneration(),
                                        initial.authorityOwnerGeneration(),
                                        captured.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        dstPayload,
                                        new byte[0])),
                        systems.zlink.framework.runtime.internal.service
                                .ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                                        relId)),
                        new ZLinkMeshNodeDescriptorKey(MESH, DST_RID),
                        dstDesc.lifecycleGeneration(),
                        ZLinkPlacementCapacityBundle.actor(1),
                        dstOwner,
                        captured.storeVersion());
        var prepared = await(coordinator.prepare(request, captured, OPEN));

        // Corrupt the destination USER Spot row AND invalidate target owner lease.
        var spotKey = ZLinkAuthorityKeyCodec.storeKey(ZLinkAuthorityKeyCodec.spot(SPOT_ID));
        var writeCorrupt =
                await(
                        base.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        spotKey, new byte[] {1, 2, 3}, null))),
                                () -> false));
        assertInstanceOf(ZLinkStoreWriteApplied.class, writeCorrupt);
        assertEquals(
                ZLinkOwnerLeaseReleaseResult.RELEASED, await(repo.releaseOwnerLease(dstOwner)));

        recording.clear();
        var error =
                assertThrows(
                        CompletionException.class,
                        () ->
                                coordinator
                                        .commit(prepared, List.of(), OPEN)
                                        .toCompletableFuture()
                                        .join());
        assertInstanceOf(
                ZLinkAggregateRelocationCoordinator.AuthorityConflictException.class,
                error.getCause());
        assertTrue(
                recording.ops.stream().noneMatch(op -> op.startsWith("WRITE:")),
                "Invalid target lease must not trigger Spot isolation writes; ops="
                        + recording.ops);
    }

    @Test
    void advancePublishedValidationFailureWritesNoParticipant() throws Exception {
        var base = new ZLinkInMemoryLocationStore();
        var recording = new RecordingStore(base);
        var repo = new ZLinkProviderLocationRepository(recording);
        var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

        var srcOwner = claim(repo, "src-owner");
        var dstOwner = claim(repo, "dst-owner");
        var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
        var dstDesc = descriptor(DST_RID, 2, dstOwner, "inproc://trip-dst");
        putDescriptor(repo, srcDesc);
        putDescriptor(repo, dstDesc);
        var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);
        var dstSpot = reserveAndCommitSpot(repo, dstOwner, dstDesc);

        var relId = UUID.randomUUID();
        var fence = ZLinkAggregateFence.markerlessRelocation(relId);
        var validParticipant =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ACTOR_LOGICAL_KEY,
                        initial.objectGeneration(),
                        initial.authorityOwnerGeneration());
        var preparing =
                await(
                        coordinator.prepareSource(
                                List.of(validParticipant),
                                ACTOR_LOGICAL_KEY,
                                fence,
                                1L,
                                ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                OPEN));
        var captured =
                await(
                        coordinator.captureSource(
                                List.of(validParticipant),
                                ACTOR_LOGICAL_KEY,
                                preparing,
                                fence,
                                1L,
                                OPEN));
        var dstPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                SPOT_ID,
                                dstSpot.objectGeneration(),
                                ZLinkSpotKind.USER.value(),
                                dstOwner.ownerId(),
                                dstOwner.leaseGeneration(),
                                MESH,
                                DST_RID,
                                dstDesc.lifecycleGeneration());
        var request =
                new ZLinkAggregateRelocationCoordinator.Request(
                        relId,
                        1L,
                        1L,
                        List.of(
                                new ZLinkAggregateRelocationCoordinator.Participant(
                                        ACTOR_LOGICAL_KEY,
                                        ZLinkPlacementObjectKind.ACTOR,
                                        initial.objectGeneration(),
                                        initial.authorityOwnerGeneration(),
                                        captured.storeVersion(),
                                        ZLinkAuthorityGenerationTransition.NEW_OWNER,
                                        dstPayload,
                                        new byte[0])),
                        systems.zlink.framework.runtime.internal.service
                                .ZLinkRelocationStreamFixture.receive(
                                ZLinkCanonicalRelocationAuthorityStateCodecTestAccess.goldenRoot(
                                        relId)),
                        new ZLinkMeshNodeDescriptorKey(MESH, DST_RID),
                        dstDesc.lifecycleGeneration(),
                        ZLinkPlacementCapacityBundle.actor(1),
                        dstOwner,
                        captured.storeVersion());
        var prepared = await(coordinator.prepare(request, captured, OPEN));
        await(coordinator.commit(prepared, List.of(), OPEN));

        // Second participant has a mismatched objectGeneration so validation must fail before any
        // write.
        var invalidParticipant =
                new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                        ZLinkAuthorityKeyCodec.spot(SPOT_ID),
                        dstSpot.objectGeneration() + 99,
                        dstSpot.authorityOwnerGeneration());
        recording.clear();
        assertThrows(
                CompletionException.class,
                () ->
                        coordinator
                                .advancePublished(
                                        List.of(validParticipant, invalidParticipant),
                                        fence,
                                        "activating",
                                        OPEN)
                                .toCompletableFuture()
                                .join());
        assertTrue(
                recording.ops.stream().noneMatch(op -> op.startsWith("WRITE:")),
                "No participant may write when another participant fails validation; ops="
                        + recording.ops);
    }

    @Test
    void leaseLossOrIsolationAfterReadBlocksCommit() throws Exception {
        // Sub-case A: owner lease replaced between read and CAS write.
        {
            var base = new ZLinkInMemoryLocationStore();
            var recording = new RecordingStore(base);
            var repo = new ZLinkProviderLocationRepository(recording);
            var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

            var srcOwner = claim(repo, "src-owner");
            var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
            putDescriptor(repo, srcDesc);
            var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);

            var relId = UUID.randomUUID();
            var fence = ZLinkAggregateFence.markerlessRelocation(relId);
            var expected =
                    new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                            ACTOR_LOGICAL_KEY,
                            initial.objectGeneration(),
                            initial.authorityOwnerGeneration());
            var preparing =
                    await(
                            coordinator.prepareSource(
                                    List.of(expected),
                                    ACTOR_LOGICAL_KEY,
                                    fence,
                                    1L,
                                    ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                    OPEN));

            var injected = new AtomicBoolean();
            recording.beforeWrite =
                    (req, inner) -> {
                        if (injected.compareAndSet(false, true)
                                && req.mutations().stream()
                                        .anyMatch(m -> m.key().value().equals(ACTOR_STORE_KEY))) {
                            var released =
                                    repo.releaseOwnerLease(srcOwner).toCompletableFuture().join();
                            assertEquals(ZLinkOwnerLeaseReleaseResult.RELEASED, released);
                            var reclaimed =
                                    repo.claimOwnerLease("src-owner", Duration.ofSeconds(30))
                                            .toCompletableFuture()
                                            .join();
                            assertTrue(reclaimed instanceof ZLinkOwnerLeaseClaimed);
                        }
                    };
            assertThrows(
                    CompletionException.class,
                    () ->
                            coordinator
                                    .captureSource(
                                            List.of(expected),
                                            ACTOR_LOGICAL_KEY,
                                            preparing,
                                            fence,
                                            1L,
                                            OPEN)
                                    .toCompletableFuture()
                                    .join());
            var after = (ZLinkAuthoritySnapshot) await(repo.read(ACTOR_LOGICAL_KEY, OPEN));
            assertEquals("preparing", after.relocation().phase());
        }

        // Sub-case B: isolation marker inserted right before CAS write.
        {
            var base = new ZLinkInMemoryLocationStore();
            var recording = new RecordingStore(base);
            var repo = new ZLinkProviderLocationRepository(recording);
            var coordinator = new ZLinkAggregateRelocationCoordinator(repo, owner -> true);

            var srcOwner = claim(repo, "src-owner");
            var srcDesc = descriptor(SRC_RID, 1, srcOwner, "inproc://trip-src");
            putDescriptor(repo, srcDesc);
            var initial = reserveAndCommitActor(repo, srcOwner, srcDesc);

            var relId = UUID.randomUUID();
            var fence = ZLinkAggregateFence.markerlessRelocation(relId);
            var expected =
                    new ZLinkAggregateRelocationCoordinator.ExpectedParticipant(
                            ACTOR_LOGICAL_KEY,
                            initial.objectGeneration(),
                            initial.authorityOwnerGeneration());
            var preparing =
                    await(
                            coordinator.prepareSource(
                                    List.of(expected),
                                    ACTOR_LOGICAL_KEY,
                                    fence,
                                    1L,
                                    ZLinkAggregateRelocationCoordinator::inventoryAuthorityPayload,
                                    OPEN));

            var markerKey = ZLinkOpaqueRecordKey.of("authority-isolation", "actor", ACTOR_ID);
            var injected = new AtomicBoolean();
            var actorWrites = new AtomicInteger();
            var conflictSeen = new AtomicBoolean();
            var cancelled = new AtomicBoolean();
            recording.beforeWrite =
                    (req, inner) -> {
                        if (req.mutations().stream()
                                .anyMatch(m -> m.key().value().equals(ACTOR_STORE_KEY))) {
                            int attempt = actorWrites.incrementAndGet();
                            if (attempt == 1 && injected.compareAndSet(false, true)) {
                                inner.write(
                                                new ZLinkStoreWriteRequest(
                                                        List.of(),
                                                        List.of(
                                                                new ZLinkStorePut(
                                                                        markerKey,
                                                                        "{}"
                                                                                .getBytes(
                                                                                        StandardCharsets
                                                                                                .UTF_8),
                                                                        null))),
                                                PROVIDER_OPEN)
                                        .toCompletableFuture()
                                        .join();
                            } else if (attempt >= 2) {
                                // Stop after verifying attempt 1 conflicted due to the marker.
                                cancelled.set(true);
                            }
                        }
                    };
            recording.afterWrite =
                    (req, res) -> {
                        if (req.mutations().stream()
                                        .anyMatch(m -> m.key().value().equals(ACTOR_STORE_KEY))
                                && res instanceof ZLinkStoreWriteConflict
                                && !cancelled.get()) {
                            conflictSeen.set(true);
                        }
                    };
            assertThrows(
                    CompletionException.class,
                    () ->
                            coordinator
                                    .captureSource(
                                            List.of(expected),
                                            ACTOR_LOGICAL_KEY,
                                            preparing,
                                            fence,
                                            1L,
                                            cancelled::get)
                                    .toCompletableFuture()
                                    .join());
            assertTrue(
                    conflictSeen.get(),
                    "expected attempt 1 to fail with ZLinkStoreWriteConflict due to isolation"
                        + " marker");
            var raw =
                    (ZLinkStoreReadFound)
                            await(base.read(new ZLinkStoreKey(ACTOR_STORE_KEY), PROVIDER_OPEN));
            var body = new String(raw.value().bytes(), StandardCharsets.UTF_8);
            assertTrue(
                    body.contains("\"preparing\"") && !body.contains("\"captured\""),
                    "isolation marker must block CAS write, got: " + body);
        }
    }

    private static ZLinkLocationOwnerToken claim(ZLinkLocationRepository repo, String ownerId)
            throws Exception {
        return ((ZLinkOwnerLeaseClaimed)
                        await(repo.claimOwnerLease(ownerId, Duration.ofSeconds(30))))
                .token();
    }

    private static void putDescriptor(
            ZLinkLocationRepository repo, ZLinkMeshNodeDescriptor descriptor) throws Exception {
        await(repo.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM));
    }

    private static ZLinkAuthoritySnapshot reserveAndCommitActor(
            ZLinkLocationRepository repo,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor desc)
            throws Exception {
        var creatingPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.CREATING,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                "entry-src",
                                1L,
                                ZLinkSpotKind.ENTRY.value(),
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                desc.rid(),
                                desc.lifecycleGeneration());
        var req =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        ACTOR_LOGICAL_KEY,
                        ACTOR_TYPE,
                        new ZLinkCreationOperationIdentity(
                                desc.rid(), desc.lifecycleGeneration(), 1L, 1L),
                        new ZLinkMeshNodeDescriptorKey(MESH, desc.rid()),
                        desc.lifecycleGeneration(),
                        owner,
                        creatingPayload,
                        ZLinkPlacementCapacityBundle.actor(1));
        var reserved = ((ZLinkObjectReserved) await(repo.reserve(req, OPEN))).reservation();
        var readyPayload =
                new ZLinkActorAuthorityPayloadCodec()
                        .encode(
                                ZLinkActorAuthorityPayloadCodec.State.READY,
                                ACTOR_TYPE,
                                ACTOR_ID,
                                "entry-src",
                                1L,
                                ZLinkSpotKind.ENTRY.value(),
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                desc.rid(),
                                desc.lifecycleGeneration());
        await(repo.commit(reserved, readyPayload, OPEN));
        return (ZLinkAuthoritySnapshot) await(repo.read(ACTOR_LOGICAL_KEY, OPEN));
    }

    private static ZLinkAuthoritySnapshot reserveAndCommitSpot(
            ZLinkLocationRepository repo,
            ZLinkLocationOwnerToken owner,
            ZLinkMeshNodeDescriptor desc)
            throws Exception {
        var spotKey = ZLinkAuthorityKeyCodec.spot(SPOT_ID);
        var creatingPayload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                SPOT_TYPE,
                                SPOT_ID,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                desc.rid(),
                                desc.lifecycleGeneration());
        var req =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.USER_SPOT,
                        spotKey,
                        SPOT_TYPE,
                        new ZLinkCreationOperationIdentity(
                                desc.rid(), desc.lifecycleGeneration(), 1L, 2L),
                        new ZLinkMeshNodeDescriptorKey(MESH, desc.rid()),
                        desc.lifecycleGeneration(),
                        owner,
                        creatingPayload,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, SPOT_TYPE, 1));
        var reserved = ((ZLinkObjectReserved) await(repo.reserve(req, OPEN))).reservation();
        var readyPayload =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.READY,
                                SPOT_TYPE,
                                SPOT_ID,
                                owner.ownerId(),
                                owner.leaseGeneration(),
                                MESH,
                                desc.rid(),
                                desc.lifecycleGeneration());
        await(repo.commit(reserved, readyPayload, OPEN));
        return (ZLinkAuthoritySnapshot) await(repo.read(spotKey, OPEN));
    }

    private static ZLinkMeshNodeDescriptor descriptor(
            RoutingId rid,
            long lifecycleGeneration,
            ZLinkLocationOwnerToken owner,
            String endpoint) {
        return new ZLinkMeshNodeDescriptor(
                MESH,
                rid,
                lifecycleGeneration,
                1,
                endpoint,
                Map.of(MESH, 100),
                1,
                List.of(
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.USER_SPOT,
                                SPOT_TYPE,
                                ZLinkObjectMaintenancePolicyKind.DISABLED,
                                false,
                                0),
                        new ZLinkObjectCapability(
                                ZLinkPlacementObjectKind.ACTOR,
                                ACTOR_TYPE,
                                ZLinkObjectMaintenancePolicyKind.RECREATE,
                                false,
                                0)),
                ZLinkMeshNodeObjectRole.SERVER,
                Optional.of("entry-src"),
                100,
                new ZLinkPlacementCapacity(
                        new ZLinkCapacityUsage(0, 0, 64),
                        new ZLinkCapacityUsage(0, 0, 64),
                        List.of()),
                new ZLinkActivationConcurrency(0, 64),
                Optional.empty(),
                ZLinkFrameworkRuntimeState.SERVING,
                "sec",
                owner.ownerId(),
                owner.leaseGeneration(),
                Instant.now());
    }

    private static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static final class RecordingStore implements ZLinkLocationStore {
        private final ZLinkLocationStore inner;
        final List<String> ops = new CopyOnWriteArrayList<>();
        volatile BiConsumer<ZLinkStoreWriteRequest, ZLinkLocationStore> beforeWrite;
        volatile BiConsumer<ZLinkStoreWriteRequest, ZLinkStoreWriteResult> afterWrite;

        RecordingStore(ZLinkLocationStore inner) {
            this.inner = inner;
        }

        void clear() {
            ops.clear();
            beforeWrite = null;
            afterWrite = null;
        }

        long readsBeforeFirstWrite(String key) {
            long count = 0;
            for (String op : ops) {
                if (op.startsWith("WRITE:")) break;
                if (op.equals("READ:" + key)) count++;
            }
            return count;
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            ops.add("READ:" + key.value());
            return inner.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            var hook = beforeWrite;
            if (hook != null) hook.accept(request, inner);
            ops.add(
                    "WRITE:"
                            + request.mutations().stream()
                                    .map(m -> m.key().value())
                                    .reduce((a, b) -> a + "," + b)
                                    .orElse("empty"));
            return inner.write(request, cancellation)
                    .thenApply(
                            res -> {
                                var after = afterWrite;
                                if (after != null) after.accept(request, res);
                                return res;
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            ops.add("SCAN:" + request.prefix());
            return inner.scan(request, cancellation);
        }
    }
}
