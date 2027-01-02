package systems.zlink.framework.runtime.locations;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshotFixture.authoritySnapshot;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.*;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;

final class ZLinkAuthorityRecoveryContractTest {
    // The monotonic clock stands still, so no cleanup here can depend on this wait.
    private static final Duration RELEASE_WAIT = Duration.ofNanos(30);

    private static final class MutableClock extends Clock {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        volatile Runnable beforeRead;

        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        public Clock withZone(ZoneId zone) {
            return this;
        }

        public Instant instant() {
            Runnable action = beforeRead;
            if (action != null) action.run();
            return now;
        }
    }

    private static <T> T await(CompletionStage<T> stage) {
        return stage.toCompletableFuture().orTimeout(5, TimeUnit.SECONDS).join();
    }

    private static final class ProbeStore implements ZLinkLocationStore {
        final ZLinkLocationStore inner;
        final List<ZLinkStoreWriteRequest> writes = new ArrayList<>();
        final List<String> scanPrefixes = new ArrayList<>();
        int scannedItems;
        boolean failScan;
        boolean expireContinuation;
        Runnable onExpire;
        Runnable beforeWrite;

        ProbeStore(ZLinkLocationStore inner) {
            this.inner = inner;
        }

        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return inner.read(key, cancellation);
        }

        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            writes.add(request);
            var before = beforeWrite;
            beforeWrite = null;
            if (before != null) before.run();
            return inner.write(request, cancellation);
        }

        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            if (failScan)
                return CompletableFuture.failedFuture(
                        new IllegalStateException("injected scan failure"));
            if (expireContinuation && request.cursor() != null) {
                expireContinuation = false;
                if (onExpire != null) onExpire.run();
                return CompletableFuture.completedFuture(new ZLinkStoreScanExpired());
            }
            scanPrefixes.add(request.prefix());
            return inner.scan(
                            new ZLinkStoreScanRequest(request.prefix(), request.cursor(), 1),
                            cancellation)
                    .thenApply(
                            result -> {
                                if (result instanceof ZLinkStoreScanPageResult page)
                                    scannedItems += page.value().items().size();
                                return result;
                            });
        }
    }

    private static final class Fixture {
        final MutableClock clock = new MutableClock();
        final ZLinkInMemoryLocationStore raw =
                systems.zlink.framework.locations.ZLinkInMemoryLocationStoreTestAccess.create(
                        clock);
        final ProbeStore probe = new ProbeStore(raw);
        final ZLinkLocationRepository repository;
        ZLinkLocationOwnerToken owner;
        final ZLinkMeshNodeDescriptorKey node =
                new ZLinkMeshNodeDescriptorKey("game", RoutingId.from("node"));

        Fixture(boolean provider) {
            repository =
                    provider
                            ? new ZLinkProviderLocationRepository(probe, () -> 0L, RELEASE_WAIT)
                            : new ZLinkInMemoryLocationRepository(clock, () -> 0L, RELEASE_WAIT);
            owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(
                                            repository.claimOwnerLease(
                                                    "owner", Duration.ofSeconds(1))))
                            .token();
            publish(1);
        }

        long publishedLifecycle;
        long descriptorRevision;

        void publish(long lifecycle) {
            boolean renew = lifecycle == publishedLifecycle;
            var d =
                    new ZLinkMeshNodeDescriptor(
                            "game",
                            node.rid(),
                            lifecycle,
                            ++descriptorRevision,
                            "tcp://127.0.0.1:7100",
                            Map.of(),
                            1,
                            List.of(
                                    new ZLinkObjectCapability(
                                            ZLinkPlacementObjectKind.USER_SPOT,
                                            "room",
                                            ZLinkObjectMaintenancePolicyKind.DISABLED,
                                            false,
                                            0),
                                    new ZLinkObjectCapability(
                                            ZLinkPlacementObjectKind.ACTOR,
                                            "player",
                                            ZLinkObjectMaintenancePolicyKind.DISABLED,
                                            false,
                                            0)),
                            ZLinkMeshNodeObjectRole.SERVER,
                            Optional.of("entry"),
                            100,
                            new ZLinkPlacementCapacity(
                                    new ZLinkCapacityUsage(0, 0, 32),
                                    new ZLinkCapacityUsage(0, 0, 32),
                                    List.of()),
                            new ZLinkActivationConcurrency(0, 64),
                            Optional.empty(),
                            ZLinkFrameworkRuntimeState.SERVING,
                            "security",
                            owner.ownerId(),
                            owner.leaseGeneration(),
                            clock.instant());
            assertEquals(
                    ZLinkLocationWriteStatus.STORED,
                    await(
                                    repository.updateMeshNode(
                                            d,
                                            renew
                                                    ? ZLinkLocationWriteIntent.RENEW
                                                    : ZLinkLocationWriteIntent.NEW_CLAIM))
                            .status());
            publishedLifecycle = lifecycle;
        }

        void expireAndClaim() {
            clock.now = clock.now.plus(Duration.ofHours(2));
            owner =
                    assertInstanceOf(
                                    ZLinkOwnerLeaseClaimed.class,
                                    await(repository.claimOwnerLease("owner", Duration.ofHours(1))))
                            .token();
        }

        ZLinkAuthoritySnapshot read(String key) {
            return assertInstanceOf(
                    ZLinkAuthoritySnapshot.class, await(repository.read(key, () -> false)));
        }

        ZLinkObjectReservation reserve(String key, boolean actor, byte[] payload) {
            return assertInstanceOf(
                            ZLinkObjectReserved.class,
                            await(
                                    repository.reserve(
                                            new ZLinkObjectReservationRequest(
                                                    actor
                                                            ? ZLinkPlacementObjectKind.ACTOR
                                                            : ZLinkPlacementObjectKind.USER_SPOT,
                                                    key,
                                                    actor ? "player" : "room",
                                                    systems.zlink.framework.testing
                                                            .ZLinkTestCreationOperations.next(),
                                                    node,
                                                    1,
                                                    owner,
                                                    payload,
                                                    actor
                                                            ? ZLinkPlacementCapacityBundle.actor(1)
                                                            : ZLinkPlacementCapacityBundle.spot(
                                                                    ZLinkPlacementObjectKind
                                                                            .USER_SPOT,
                                                                    "room",
                                                                    1)),
                                            () -> false)))
                    .reservation();
        }

        ZLinkAuthoritySnapshot spot(String id) {
            String key = ZLinkAuthorityKeyCodec.spot(id);
            byte[] payload =
                    new ZLinkServiceAuthorityPayloadCodec()
                            .encodeUser(
                                    ZLinkServiceAuthorityPayloadCodec.State.READY,
                                    "room",
                                    id,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    "game",
                                    node.rid(),
                                    1);
            var reservation = reserve(key, false, payload);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(repository.commit(reservation, payload, () -> false)));
            return read(key);
        }

        ZLinkAuthoritySnapshot actor(String id, String spot, long generation) {
            String key = ZLinkAuthorityKeyCodec.actor(id);
            byte[] payload =
                    new ZLinkActorAuthorityPayloadCodec()
                            .encode(
                                    ZLinkActorAuthorityPayloadCodec.State.READY,
                                    "player",
                                    id,
                                    spot,
                                    generation,
                                    2,
                                    owner.ownerId(),
                                    owner.leaseGeneration(),
                                    "game",
                                    node.rid(),
                                    1);
            var reservation = reserve(key, true, payload);
            assertEquals(
                    ZLinkObjectCommitResult.COMMITTED,
                    await(repository.commit(reservation, payload, () -> false)));
            return read(key);
        }

        boolean cleanup(String key, ZLinkAuthoritySnapshot before) {
            return await(repository.cleanupDiscarded(key, before, owner, () -> false));
        }

        ZLinkPlacementCapacity capacity() {
            return await(repository.listMeshNodes("game", ZLinkPageRequest.firstPage()))
                    .items()
                    .getFirst()
                    .capacity();
        }
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void discardedMembersAreCleanedBeforeTheirSpotWithoutAWait() {
        assertAll(
                () -> discardedMembersAreCleanedBeforeTheirSpotWithoutAWait(false),
                () -> discardedMembersAreCleanedBeforeTheirSpotWithoutAWait(true));
    }

    private void discardedMembersAreCleanedBeforeTheirSpotWithoutAWait(boolean provider) {
        var f = new Fixture(provider);
        String spot = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        var actor = f.actor("a", "room", before.objectGeneration());
        var other = f.actor("b", "room", before.objectGeneration());
        f.expireAndClaim();
        assertFalse(f.cleanup(spot, before));
        assertTrue(f.cleanup(ZLinkAuthorityKeyCodec.actor("a"), actor));
        assertEquals(
                other.storeVersion(), f.read(ZLinkAuthorityKeyCodec.actor("b")).storeVersion());
        assertFalse(f.cleanup(spot, before));
        assertTrue(f.cleanup(ZLinkAuthorityKeyCodec.actor("b"), other));
        assertTrue(f.cleanup(spot, before));
        assertTrue(f.cleanup(spot, before));
        assertEquals(0, f.capacity().actors().active());
        assertEquals(0, f.capacity().spots().active());
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void discardedCleanupLeavesAnotherIncarnationAndAReservationUnchanged() {
        assertAll(
                () -> discardedCleanupLeavesAnotherIncarnationAndAReservationUnchanged(false),
                () -> discardedCleanupLeavesAnotherIncarnationAndAReservationUnchanged(true));
    }

    private void discardedCleanupLeavesAnotherIncarnationAndAReservationUnchanged(
            boolean provider) {
        var f = new Fixture(provider);
        String key = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        f.expireAndClaim();
        var capacity = f.capacity();
        for (int mismatch = 0; mismatch < 4; mismatch++) {
            var a = before.allocation();
            var another =
                    authoritySnapshot(
                            before.storeVersion(),
                            before.payload(),
                            before.objectGeneration() + (mismatch == 0 ? 1 : 0),
                            before.authorityOwnerGeneration() + (mismatch == 1 ? 1 : 0),
                            mismatch == 2 ? "other" : before.ownerId(),
                            before.ownerLeaseGeneration(),
                            mismatch == 3
                                    ? new ZLinkPlacementAllocation(
                                            a.state(),
                                            a.objectKind(),
                                            a.stableType(),
                                            a.descriptor(),
                                            2,
                                            a.capacityBundle())
                                    : a,
                            before.storeNow());
            assertTrue(f.cleanup(key, another), "the discarded incarnation is already gone");
            assertEquals(before.storeVersion(), f.read(key).storeVersion());
            assertEquals(capacity, f.capacity());
        }
        f.publish(1);
        String reserved = ZLinkAuthorityKeyCodec.spot("reserved");
        f.reserve(
                reserved,
                false,
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                                "room",
                                "reserved",
                                f.owner.ownerId(),
                                f.owner.leaseGeneration(),
                                f.node.meshName(),
                                f.node.rid(),
                                f.publishedLifecycle));
        var reservation = f.read(reserved);
        assertFalse(f.cleanup(reserved, reservation));
        assertEquals(reservation.storeVersion(), f.read(reserved).storeVersion());
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void onlyTheDiscardedCleanupRemovesARecordOfAnEndedLease() {
        assertAll(() -> invalidCleanup(false), () -> invalidCleanup(true));
    }

    private void invalidCleanup(boolean provider) {
        var f = new Fixture(provider);
        String key = ZLinkAuthorityKeyCodec.spot("discarded");
        var before = f.spot("discarded");
        f.expireAndClaim();
        assertInstanceOf(
                ZLinkAuthorityConflict.class,
                await(
                        f.repository.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityDelete(),
                                () -> false)));
        assertEquals(before.storeVersion(), f.read(key).storeVersion());
        assertTrue(f.cleanup(key, before));
        assertInstanceOf(ZLinkAuthorityMissing.class, await(f.repository.read(key, () -> false)));
        assertEquals(0, f.capacity().spots().active());
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void currentTokenCleanupUsesCurrentVersionAndOnlyOneActorBatch() {
        assertAll(() -> currentCleanup(false), () -> currentCleanup(true));
    }

    private void currentCleanup(boolean provider) {
        var f = new Fixture(provider);
        var spot = f.spot("room");
        var before = f.actor("a", "room", spot.objectGeneration());
        var other = f.actor("b", "room", spot.objectGeneration());
        String key = ZLinkAuthorityKeyCodec.actor("a");
        var updated =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        await(
                                f.repository.compareExchange(
                                        key,
                                        new ZLinkAuthorityExpectFound(before.storeVersion()),
                                        new ZLinkAuthorityPut(before.payload()),
                                        () -> false)));
        assertNotEquals(before.storeVersion(), updated.storeVersion());
        f.probe.writes.clear();
        assertTrue(f.cleanup(key, before));
        assertEquals(
                other.storeVersion(), f.read(ZLinkAuthorityKeyCodec.actor("b")).storeVersion());
        assertEquals(1, f.capacity().actors().active());
        if (provider) {
            assertEquals(1, f.probe.writes.size());
            var batch = f.probe.writes.getFirst();
            assertTrue(
                    batch.conditions()
                            .contains(
                                    new ZLinkStoreMissingCondition(
                                            new ZLinkStoreKey("authority-isolation\0actor\0a"))));
            assertEquals(4, batch.conditions().size());
            var authorityKey = ZLinkProviderAuthorityRepositoryTestAccess.authorityKey(key);
            var capacityKey =
                    new ZLinkStoreKey(
                            "zlink:v12:capacity\0"
                                    + f.node.meshName()
                                    + '\0'
                                    + f.node.rid().toHex()
                                    + "\0actors\0active");
            assertTrue(
                    batch.conditions()
                            .contains(
                                    new ZLinkStoreVersionCondition(
                                            authorityKey,
                                            new ZLinkStoreVersion(updated.storeVersion()))));
            assertEquals(
                    Set.of(new ZLinkStoreDelete(authorityKey), new ZLinkStoreAdd(capacityKey, -1)),
                    Set.copyOf(batch.mutations()));
            assertEquals(2, batch.mutations().size());
        }
    }

    @Test
    void spotMembershipSnapshotReadsOnlyActorAuthorities() {
        var f = new Fixture(true);
        String key = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        var unrelated = f.spot("unrelated-spot");
        f.actor("unrelated-actor", "unrelated-spot", unrelated.objectGeneration());
        f.probe.scanPrefixes.clear();
        f.probe.scannedItems = 0;
        assertTrue(f.cleanup(key, before));
        assertFalse(f.probe.scanPrefixes.isEmpty());
        for (String prefix : f.probe.scanPrefixes) assertEquals("authority\0actor\0", prefix);
        assertEquals(1, f.probe.scannedItems);
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void expiredOrFailedMembershipScanIsNeverZeroRows() {
        var f = new Fixture(true);
        String key = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        f.actor("unrelated-a", "other-room", 1);
        f.actor("unrelated-b", "other-room", 1);
        f.probe.failScan = true;
        assertThrows(CompletionException.class, () -> f.cleanup(key, before));
        assertEquals(before.storeVersion(), f.read(key).storeVersion());
        f.probe.failScan = false;
        f.probe.expireContinuation = true;
        f.probe.onExpire = () -> f.actor("late", "room", before.objectGeneration());
        assertFalse(f.cleanup(key, before));
        assertFalse(f.probe.expireContinuation);
        assertEquals(before.storeVersion(), f.read(key).storeVersion());
        var member = f.read(ZLinkAuthorityKeyCodec.actor("late"));
        assertTrue(f.cleanup(ZLinkAuthorityKeyCodec.actor("late"), member));
        assertTrue(f.cleanup(key, before));
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void anUnreadableAuthorityIsRetainedAndAClosingOneIsCleaned() {
        assertAll(() -> unreadableAndClosing(false), () -> unreadableAndClosing(true));
    }

    private void unreadableAndClosing(boolean provider) {
        var invalid = new Fixture(provider);
        var invalidSpot = invalid.spot("invalid");
        var member = invalid.actor("member", "invalid", invalidSpot.objectGeneration());
        String invalidKey = ZLinkAuthorityKeyCodec.spot("invalid");
        var corrupted =
                assertInstanceOf(
                        ZLinkAuthorityStored.class,
                        await(
                                invalid.repository.compareExchange(
                                        invalidKey,
                                        new ZLinkAuthorityExpectFound(invalidSpot.storeVersion()),
                                        new ZLinkAuthorityPut(new byte[] {1}),
                                        () -> false)));
        // Location runtime §3.4, spec/66 01855e2dfa and #66 condition 5
        // require DataLost and retention for unreadable records in either store.
        if (provider) {
            var key = ZLinkAuthorityKeyCodec.storeKey(invalidKey);
            var persisted =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                            await(invalid.raw.read(key, () -> false)));
            for (Runnable action :
                    List.<Runnable>of(
                            () -> invalid.read(invalidKey),
                            () -> invalid.cleanup(invalidKey, invalidSpot))) {
                Throwable failure = assertThrows(RuntimeException.class, action::run);
                while (failure instanceof CompletionException && failure.getCause() != null) {
                    failure = failure.getCause();
                }
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        failure)
                                .kind());
            }
            var retained =
                    assertInstanceOf(
                            systems.zlink.framework.locationprovider.ZLinkStoreReadFound.class,
                            await(invalid.raw.read(key, () -> false)));
            assertEquals(persisted.value().version(), retained.value().version());
            assertArrayEquals(persisted.value().bytes(), retained.value().bytes());
        } else {
            var rows =
                    (Map<?, ?>)
                            ((ZLinkInMemoryLocationRepository) invalid.repository).authority.rows;
            var persisted = rows.get(invalidKey);
            assertNotNull(persisted);
            for (Runnable action :
                    List.<Runnable>of(
                            () -> invalid.cleanup(invalidKey, invalidSpot),
                            () -> invalid.read(invalidKey),
                            () ->
                                    await(
                                            invalid.repository.compareExchange(
                                                    invalidKey,
                                                    new ZLinkAuthorityExpectFound(
                                                            corrupted.storeVersion()),
                                                    new ZLinkAuthorityPut(invalidSpot.payload()),
                                                    () -> false)))) {
                Throwable failure = assertThrows(RuntimeException.class, action::run);
                while (failure instanceof CompletionException && failure.getCause() != null) {
                    failure = failure.getCause();
                }
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DATA_LOST,
                        assertInstanceOf(
                                        systems.zlink.framework.errors.ZLinkFrameworkException
                                                .class,
                                        failure)
                                .kind());
            }
            assertSame(persisted, rows.get(invalidKey));
            var page =
                    assertInstanceOf(
                            ZLinkAuthorityPage.class,
                            await(invalid.repository.list("", Optional.empty(), 10, () -> false)));
            assertEquals(
                    List.of(ZLinkAuthorityKeyCodec.actor("member")),
                    page.items().stream().map(ZLinkAuthorityEntry::key).toList());
        }
        assertEquals(
                member.storeVersion(),
                invalid.read(ZLinkAuthorityKeyCodec.actor("member")).storeVersion());
        var f = new Fixture(provider);
        String key = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        byte[] closing =
                new ZLinkServiceAuthorityPayloadCodec()
                        .encodeUser(
                                ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                                "room",
                                "room",
                                f.owner.ownerId(),
                                f.owner.leaseGeneration(),
                                "game",
                                f.node.rid(),
                                1);
        assertInstanceOf(
                ZLinkAuthorityStored.class,
                await(
                        f.repository.compareExchange(
                                key,
                                new ZLinkAuthorityExpectFound(before.storeVersion()),
                                new ZLinkAuthorityPut(closing),
                                () -> false)));
        var closed = f.read(key);
        f.expireAndClaim();
        assertTrue(f.cleanup(key, closed));
        assertInstanceOf(ZLinkAuthorityMissing.class, await(f.repository.read(key, () -> false)));
        assertEquals(0, f.capacity().spots().active());
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void repositoryOperationsLeaveTheFrameworkLaneAvailable() {
        assertAll(
                () -> repositoryOperationsLeaveTheFrameworkLaneAvailable(false),
                () -> repositoryOperationsLeaveTheFrameworkLaneAvailable(true));
    }

    private void repositoryOperationsLeaveTheFrameworkLaneAvailable(boolean provider) {
        for (int operation = 0; operation < 3; operation++) {
            var f = new Fixture(provider);
            String key = ZLinkAuthorityKeyCodec.spot("lane");
            var before = f.spot("lane");
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            f.clock.beforeRead =
                    () -> {
                        f.clock.beforeRead = null;
                        entered.complete(null);
                        release.orTimeout(5, TimeUnit.SECONDS).join();
                    };
            var occupied =
                    CompletableFuture.supplyAsync(() -> await(f.repository.read(key, () -> false)));
            var lane = new systems.zlink.framework.runtime.internal.execution.ZLinkStateLane();
            final int selected = operation;
            try {
                entered.orTimeout(5, TimeUnit.SECONDS).join();
                var submitted =
                        lane.runAsync(
                                () ->
                                        switch (selected) {
                                            case 0 -> f.repository.read(key, () -> false);
                                            case 1 ->
                                                    f.repository.compareExchange(
                                                            key,
                                                            new ZLinkAuthorityExpectFound(
                                                                    before.storeVersion()),
                                                            new ZLinkAuthorityPut(before.payload()),
                                                            () -> false);
                                            default ->
                                                    f.repository.cleanupDiscarded(
                                                            key, before, f.owner, () -> false);
                                        });
                var unblocked = lane.runAsync(() -> release.complete(null));
                // Timeout guards detect deadlock; no elapsed-time policy is asserted.
                await(await(submitted));
                await(unblocked);
                await(occupied);
            } finally {
                release.complete(null);
                await(lane.closeAsync());
            }
        }
    }

    @RepeatedTest(value = 100, name = "{displayName} [{currentRepetition}/{totalRepetitions}]")
    void discardedCleanupRebuildsItsOriginalVersionAfterUnrelatedConflict() {
        var f = new Fixture(true);
        String key = ZLinkAuthorityKeyCodec.spot("room");
        var before = f.spot("room");
        f.expireAndClaim();
        f.probe.beforeWrite = () -> f.publish(1);
        assertTrue(f.cleanup(key, before));
        assertInstanceOf(ZLinkAuthorityMissing.class, await(f.repository.read(key, () -> false)));
        assertEquals(0, f.capacity().spots().active());
    }
}
