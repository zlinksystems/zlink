package systems.zlink.framework.locations;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.locations.ZLinkCreationOperationIdentity;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkMeshNodeDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReservationRequest;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectReserved;
import systems.zlink.framework.runtime.internal.locations.ZLinkOwnerLeaseClaimed;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkInMemoryLocationStoreSpecTest {
    private static final ZLinkStoreCancellation ACTIVE = () -> false;
    private static final String OWNER_COUNTER_KEY = "zlink:v11:owner-counter";
    private static final String GENERATION_FLOOR_KEY = "zlink:v12:generation-floor";

    @Test
    void separateInstancesIssueDifferentVersionsAndDoNotShareRecords() throws Exception {
        var first = new ZLinkInMemoryLocationStore();
        var second = new ZLinkInMemoryLocationStore();
        var key = new ZLinkStoreKey("spec.isolation/key");

        var firstWrite =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        first.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                key,
                                                                "one"
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                null))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        var secondWrite =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        second.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                key,
                                                                "two"
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                null))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());

        assertNotEquals(firstWrite.putVersions().get(key), secondWrite.putVersions().get(key));

        var onlyInFirst = new ZLinkStoreKey("spec.isolation/only-first");
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                first.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        onlyInFirst, new byte[] {1}, null))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                second.read(onlyInFirst, ACTIVE).toCompletableFuture().get());
    }

    @Test
    void storeNowFollowsMonotonicElapsedTimeAcrossSystemClockJumps() throws Exception {
        var wall = new AtomicReference<>(Instant.ofEpochMilli(1_700_000_000_000L));
        var monotonic = new AtomicLong(1_000_000_000L);
        var store = ZLinkInMemoryLocationStoreTestAccess.create(wall::get, monotonic::get);
        var key = new ZLinkStoreKey("spec.clock/key");

        var write =
                assertInstanceOf(
                        ZLinkStoreWriteApplied.class,
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                key,
                                                                "payload"
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                Duration.ofSeconds(10)))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());
        Instant originNow = write.storeNow();

        wall.set(originNow.plus(Duration.ofHours(2)));
        var afterForwardJump =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertEquals(originNow, afterForwardJump.value().storeNow());

        wall.set(originNow.minus(Duration.ofHours(5)));
        var afterBackwardJump =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertEquals(originNow, afterBackwardJump.value().storeNow());

        monotonic.addAndGet(Duration.ofSeconds(4).toNanos());
        var afterMonotonic =
                assertInstanceOf(
                        ZLinkStoreReadFound.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertEquals(originNow.plusSeconds(4), afterMonotonic.value().storeNow());

        monotonic.addAndGet(Duration.ofSeconds(6).toNanos());
        var expired =
                assertInstanceOf(
                        ZLinkStoreReadMissing.class,
                        store.read(key, ACTIVE).toCompletableFuture().get());
        assertEquals(originNow.plusSeconds(10), expired.storeNow());
    }

    @Test
    void freshInstanceSeedsOnlyCounterKeysAndClampsPreEpochClockToOne() throws Exception {
        long originMillis = 1_700_000_000_123L;
        var store =
                ZLinkInMemoryLocationStoreTestAccess.create(
                        () -> Instant.ofEpochMilli(originMillis), () -> 0L);

        var scan =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("", null, 100), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(scan.nextCursor());
        assertEquals(2, scan.items().size());
        assertEquals(OWNER_COUNTER_KEY, scan.items().get(0).key().value());
        assertEquals(
                Long.toString(originMillis),
                new String(scan.items().get(0).value().bytes(), StandardCharsets.UTF_8));
        assertNull(scan.items().get(0).value().expiresAt());
        assertEquals(GENERATION_FLOOR_KEY, scan.items().get(1).key().value());
        assertEquals(
                Long.toString(originMillis),
                new String(scan.items().get(1).value().bytes(), StandardCharsets.UTF_8));
        assertNull(scan.items().get(1).value().expiresAt());

        var preEpochStore =
                ZLinkInMemoryLocationStoreTestAccess.create(
                        () -> Instant.ofEpochMilli(-1_000L), () -> 0L);
        var preEpochScan =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                preEpochStore
                                        .scan(new ZLinkStoreScanRequest("", null, 100), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(preEpochScan.nextCursor());
        assertEquals(2, preEpochScan.items().size());
        assertEquals(
                "1",
                new String(preEpochScan.items().get(0).value().bytes(), StandardCharsets.UTF_8));
        assertEquals(
                "1",
                new String(preEpochScan.items().get(1).value().bytes(), StandardCharsets.UTF_8));
    }

    @Test
    void newInstanceAtLaterWallClockIssuesHigherObjectGeneration() throws Exception {
        var firstStore =
                ZLinkInMemoryLocationStoreTestAccess.create(
                        () -> Instant.ofEpochMilli(1_700_000_000_000L), () -> 0L);
        var firstRepo = new ZLinkProviderLocationRepository(firstStore);
        long firstGen = reserveActorGeneration(firstRepo, "actor-same-id");

        var secondStore =
                ZLinkInMemoryLocationStoreTestAccess.create(
                        () -> Instant.ofEpochMilli(firstGen + 100L), () -> 0L);
        var secondRepo = new ZLinkProviderLocationRepository(secondStore);
        long secondGen = reserveActorGeneration(secondRepo, "actor-same-id");

        assertTrue(secondGen > firstGen);
    }

    @Test
    void expiryIndexDoesNotAccumulateOnRepeatedRenewalsAndReclaimsUnreadExpiredEntries()
            throws Exception {
        var wall = Instant.ofEpochMilli(1_700_000_000_000L);
        var monotonic = new AtomicLong(0L);
        var store = ZLinkInMemoryLocationStoreTestAccess.create(() -> wall, monotonic::get);
        var renewed = new ZLinkStoreKey("spec.expiry/renewed");
        var unread = new ZLinkStoreKey("spec.expiry/unread");
        var probe = new ZLinkStoreKey("spec.expiry/probe");

        for (int i = 0; i < 100; i++) {
            monotonic.addAndGet(Duration.ofMillis(100).toNanos());
            assertInstanceOf(
                    ZLinkStoreWriteApplied.class,
                    store.write(
                                    new ZLinkStoreWriteRequest(
                                            List.of(),
                                            List.of(
                                                    new ZLinkStorePut(
                                                            renewed,
                                                            "lease"
                                                                    .getBytes(
                                                                            StandardCharsets.UTF_8),
                                                            Duration.ofSeconds(5)))),
                                    ACTIVE)
                            .toCompletableFuture()
                            .get());
        }
        assertEquals(
                1,
                ZLinkInMemoryLocationStoreTestAccess.expiryIndexSize(store)
                        .toCompletableFuture()
                        .get());

        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(), List.of(new ZLinkStoreDelete(renewed))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                0,
                ZLinkInMemoryLocationStoreTestAccess.expiryIndexSize(store)
                        .toCompletableFuture()
                        .get());

        int baselineEntries =
                ZLinkInMemoryLocationStoreTestAccess.entryCount(store).toCompletableFuture().get();
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        unread,
                                                        "temp".getBytes(StandardCharsets.UTF_8),
                                                        Duration.ofSeconds(2)))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                baselineEntries + 1,
                ZLinkInMemoryLocationStoreTestAccess.entryCount(store).toCompletableFuture().get());

        monotonic.addAndGet(Duration.ofSeconds(3).toNanos());
        assertInstanceOf(
                ZLinkStoreReadMissing.class, store.read(probe, ACTIVE).toCompletableFuture().get());
        assertEquals(
                baselineEntries,
                ZLinkInMemoryLocationStoreTestAccess.entryCount(store).toCompletableFuture().get());
        assertEquals(
                0,
                ZLinkInMemoryLocationStoreTestAccess.expiryIndexSize(store)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void scanRetentionStartsAfterBuildingTheFirstPage() throws Exception {
        var monotonic = new AtomicLong();
        var step = new AtomicLong();
        var store =
                ZLinkInMemoryLocationStoreTestAccess.create(
                        () -> Instant.EPOCH, () -> monotonic.getAndAdd(step.getAndSet(0L)));
        step.set(Duration.ofSeconds(5).toNanos());
        var first =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("", null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNotNull(first.nextCursor());

        assertEquals(Instant.EPOCH, first.storeNow());
        monotonic.addAndGet(Duration.ofSeconds(59).toNanos());
        var second =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(
                                                new ZLinkStoreScanRequest(
                                                        "", first.nextCursor(), 1),
                                                ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertEquals(first.storeNow(), second.storeNow());
        assertNull(second.nextCursor());
    }

    @Test
    void scanSnapshotsAreRetainedOnlyWhenPaginatedAndEvictedAfterOneMinute() throws Exception {
        var wall = Instant.ofEpochMilli(1_700_000_000_000L);
        var monotonic = new AtomicLong(0L);
        var store = ZLinkInMemoryLocationStoreTestAccess.create(() -> wall, monotonic::get);
        String prefix = "spec.scan/";
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey(prefix + "a"),
                                                        new byte[] {1},
                                                        null),
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey(prefix + "b"),
                                                        new byte[] {2},
                                                        null))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());

        var singlePage =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest(prefix, null, 10), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(singlePage.nextCursor());
        assertEquals(
                0,
                ZLinkInMemoryLocationStoreTestAccess.activeSnapshotCount(store)
                        .toCompletableFuture()
                        .get());

        var firstPage =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest(prefix, null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNotNull(firstPage.nextCursor());
        assertEquals(
                1,
                ZLinkInMemoryLocationStoreTestAccess.activeSnapshotCount(store)
                        .toCompletableFuture()
                        .get());

        monotonic.addAndGet(Duration.ofMinutes(1).toNanos());
        var secondPage =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(
                                                new ZLinkStoreScanRequest(
                                                        prefix, firstPage.nextCursor(), 1),
                                                ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(secondPage.nextCursor());
        assertEquals(
                0,
                ZLinkInMemoryLocationStoreTestAccess.activeSnapshotCount(store)
                        .toCompletableFuture()
                        .get());

        var abandoned =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest(prefix, null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNotNull(abandoned.nextCursor());
        assertEquals(
                1,
                ZLinkInMemoryLocationStoreTestAccess.activeSnapshotCount(store)
                        .toCompletableFuture()
                        .get());

        monotonic.addAndGet(Duration.ofMinutes(1).plusMillis(1).toNanos());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                store.read(new ZLinkStoreKey("spec.scan/probe"), ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertEquals(
                0,
                ZLinkInMemoryLocationStoreTestAccess.activeSnapshotCount(store)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkStoreScanExpired.class,
                store.scan(new ZLinkStoreScanRequest(prefix, abandoned.nextCursor(), 1), ACTIVE)
                        .toCompletableFuture()
                        .get());
    }

    @Test
    void publicConstructorSeedsOnlyCounterKeys() throws Exception {
        var store = new ZLinkInMemoryLocationStore();

        var scan =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest("", null, 100), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(scan.nextCursor());
        assertEquals(2, scan.items().size());
        assertEquals(OWNER_COUNTER_KEY, scan.items().get(0).key().value());
        assertTrue(
                Long.parseLong(
                                new String(
                                        scan.items().get(0).value().bytes(),
                                        StandardCharsets.UTF_8))
                        >= 1L);
        assertNull(scan.items().get(0).value().expiresAt());
        assertEquals(GENERATION_FLOOR_KEY, scan.items().get(1).key().value());
        assertTrue(
                Long.parseLong(
                                new String(
                                        scan.items().get(1).value().bytes(),
                                        StandardCharsets.UTF_8))
                        >= 1L);
        assertNull(scan.items().get(1).value().expiresAt());
    }

    @Test
    void failedWriteWithOverflowingRetentionDoesNotPartiallyApply() throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        var firstKey = new ZLinkStoreKey("spec.atomic/first");
        var secondKey = new ZLinkStoreKey("spec.atomic/second");

        assertThrows(
                ExecutionException.class,
                () ->
                        store.write(
                                        new ZLinkStoreWriteRequest(
                                                List.of(),
                                                List.of(
                                                        new ZLinkStorePut(
                                                                firstKey,
                                                                "first"
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                null),
                                                        new ZLinkStorePut(
                                                                secondKey,
                                                                "second"
                                                                        .getBytes(
                                                                                StandardCharsets
                                                                                        .UTF_8),
                                                                Duration.ofSeconds(
                                                                        Long.MAX_VALUE)))),
                                        ACTIVE)
                                .toCompletableFuture()
                                .get());

        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                store.read(firstKey, ACTIVE).toCompletableFuture().get());
        assertInstanceOf(
                ZLinkStoreReadMissing.class,
                store.read(secondKey, ACTIVE).toCompletableFuture().get());
    }

    @Test
    void scanRejectsUnissuableCursorOffsetsWithoutInvalidatingSnapshot() throws Exception {
        var store = new ZLinkInMemoryLocationStore();
        String prefix = "spec.cursor/";
        assertInstanceOf(
                ZLinkStoreWriteApplied.class,
                store.write(
                                new ZLinkStoreWriteRequest(
                                        List.of(),
                                        List.of(
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey(prefix + "a"),
                                                        new byte[] {1},
                                                        null),
                                                new ZLinkStorePut(
                                                        new ZLinkStoreKey(prefix + "b"),
                                                        new byte[] {2},
                                                        null))),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());

        var firstPage =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(new ZLinkStoreScanRequest(prefix, null, 1), ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNotNull(firstPage.nextCursor());
        String snapshotId = firstPage.nextCursor().value().split(":", 2)[0];

        assertInstanceOf(
                ZLinkStoreScanExpired.class,
                store.scan(
                                new ZLinkStoreScanRequest(
                                        prefix, new ZLinkStoreScanCursor(snapshotId + ":0"), 1),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());
        assertInstanceOf(
                ZLinkStoreScanExpired.class,
                store.scan(
                                new ZLinkStoreScanRequest(
                                        prefix, new ZLinkStoreScanCursor(snapshotId + ":2"), 1),
                                ACTIVE)
                        .toCompletableFuture()
                        .get());

        var secondPage =
                assertInstanceOf(
                                ZLinkStoreScanPageResult.class,
                                store.scan(
                                                new ZLinkStoreScanRequest(
                                                        prefix, firstPage.nextCursor(), 1),
                                                ACTIVE)
                                        .toCompletableFuture()
                                        .get())
                        .value();
        assertNull(secondPage.nextCursor());
        assertEquals(1, secondPage.items().size());
        assertEquals(prefix + "b", secondPage.items().get(0).key().value());
    }

    private static long reserveActorGeneration(ZLinkProviderLocationRepository repo, String actorId)
            throws Exception {
        var claimed =
                assertInstanceOf(
                        ZLinkOwnerLeaseClaimed.class,
                        repo.claimOwnerLease("owner-1", Duration.ofSeconds(30))
                                .toCompletableFuture()
                                .get());
        var nodeRid = RoutingId.from("node-1");
        var descriptor =
                new ZLinkMeshNodeDescriptor(
                        "mesh-a",
                        nodeRid,
                        1L,
                        1,
                        "tcp://127.0.0.1:5001",
                        Map.of("mesh-a", 100),
                        1,
                        List.of(
                                new ZLinkObjectCapability(
                                        ZLinkPlacementObjectKind.ACTOR,
                                        "actor-type",
                                        ZLinkObjectMaintenancePolicyKind.DISABLED,
                                        false,
                                        0)),
                        ZLinkMeshNodeObjectRole.SERVER,
                        Optional.of("mesh-a-entry-00000000-0000-4000-8000-000000000001"),
                        100,
                        new ZLinkPlacementCapacity(
                                new ZLinkCapacityUsage(0, 0, 8),
                                new ZLinkCapacityUsage(0, 0, 0),
                                List.of()),
                        new ZLinkActivationConcurrency(0, 128),
                        Optional.empty(),
                        ZLinkFrameworkRuntimeState.SERVING,
                        "security",
                        claimed.token().ownerId(),
                        claimed.token().leaseGeneration(),
                        Instant.ofEpochMilli(1_700_000_000_000L));
        assertEquals(
                ZLinkLocationWriteStatus.STORED,
                repo.updateMeshNode(descriptor, ZLinkLocationWriteIntent.NEW_CLAIM)
                        .toCompletableFuture()
                        .get()
                        .status());
        var reserved =
                assertInstanceOf(
                        ZLinkObjectReserved.class,
                        repo.reserve(
                                        new ZLinkObjectReservationRequest(
                                                ZLinkPlacementObjectKind.ACTOR,
                                                ZLinkAuthorityKeyCodec.actor(actorId),
                                                "actor-type",
                                                new ZLinkCreationOperationIdentity(
                                                        nodeRid, 1L, 0L, 1L),
                                                new ZLinkMeshNodeDescriptorKey("mesh-a", nodeRid),
                                                1L,
                                                claimed.token(),
                                                new byte[] {1},
                                                ZLinkPlacementCapacityBundle.actor(1)),
                                        () -> false)
                                .toCompletableFuture()
                                .get());
        return reserved.reservation().objectGeneration();
    }
}
